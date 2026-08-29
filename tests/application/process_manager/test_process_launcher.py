"""Tests for process launcher functionality."""

import asyncio
import contextlib
import json
import subprocess
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest import mock
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import UUID

import psutil
import pytest
from pydantic import BaseModel

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import CoreProcessStartupError
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.launcher import _PersistedProcessSnapshot
from snapper.application.process_manager.launcher import _PersistedRestartRefresh
from snapper.application.process_manager.launcher import _PersistedRestartSource
from snapper.application.process_manager.launcher import is_market_data_publisher
from snapper.application.process_manager.launcher import is_zmq_broker
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.models import ProcessStartAttestation
from snapper.application.process_manager.models import ProcessStartResult
from snapper.application.process_manager.models import ProcessStopResult
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.models import SpawnerStatusSnapshot
from snapper.application.process_manager.models import process_configuration_digest
from snapper.application.process_manager.registry import discover_processes
from snapper.application.process_manager.registry import get_registered_processes
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.application.process_manager.registry_syncer import _mint_missing_seeded_identities
from snapper.application.process_manager.registry_syncer import (
    _seeded_identity_params_for_registry_name,
)
from snapper.application.process_manager.spawner import ProcessSpawnerService
from snapper.application.process_manager.strategy_scope import StrategyGrantScopeError
from snapper.application.process_manager.strategy_scope import StrategyLabelAmbiguousError
from snapper.application.process_manager.strategy_scope import StrategyLabelInvalidError
from snapper.application.process_manager.strategy_scope import StrategyLabelUnresolvedError
from snapper.application.process_manager.strategy_scope import StrategyProcessClassification
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryCatalog
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryContext
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import (
    build_strategy_process_registry_catalog,
)
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import (
    reference_identity_params_for_registry_name,
)
from snapper.application.process_manager.strategy_scope import resolve_classified_strategy_scope
from snapper.application.process_manager.strategy_scope import resolve_strategy_process_scope
from snapper.config.app import AppSettings
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.config.settings import get_settings
from snapper.core.ids import is_uuid7
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatusEnum
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.core.types import StartProcessStatusEnum
from snapper.core.types import StopProcessStatusEnum
from snapper.data.models import ProcessRun
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OperatorRow
from snapper.data.repository_types import UserOperatorMembershipRow
from snapper.data.repository_types import WalletCredentialRow
from snapper.data.repository_types import WalletRow


def _trust_supplied_reconcile_configs(factory: ProcessLauncherService) -> None:
    """Make catalogue-only unit tests bypass the independent Setting reload."""
    original = factory._resolve_reconcile_start_input

    async def _resolve(
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None,
        _registry_catalog: StrategyProcessRegistryCatalog | None,
    ) -> _PersistedRestartRefresh | None:
        return await original(config, classification, None)

    factory._resolve_reconcile_start_input = AsyncMock(side_effect=_resolve)


class TestProcessConfig:
    """Unit tests for ProcessConfigModel creation and attributes."""

    def test_process_config_creation(self) -> None:
        """Verify ProcessConfigModel stores all provided attributes.

        Given: A full set of process configuration parameters,
        When: ProcessConfigModel is instantiated with these parameters,
        Then: All attributes are correctly stored and accessible.
        """
        config = ProcessConfigModel(
            name="zmq_broker",
            enabled=True,
            mode="thread",
            class_path="snapper.ipc.zmq_broker.ZmqBrokerThread",
            method="run",
            parameters={"endpoint": "tcp://0.0.0.0:5555"},
            note="Test broker",
        )
        assert config.name == "zmq_broker"
        assert config.enabled is True
        assert config.mode == "thread"
        assert config.class_path == "snapper.ipc.zmq_broker.ZmqBrokerThread"
        assert config.method == "run"
        assert config.parameters == {"endpoint": "tcp://0.0.0.0:5555"}
        assert config.note == "Test broker"

    def test_process_config_without_note(self) -> None:
        """Verify ProcessConfigModel defaults note to None when not provided.

        Given: Process configuration parameters without a note field,
        When: ProcessConfigModel is instantiated,
        Then: The note attribute defaults to None.
        """
        config = ProcessConfigModel(
            name="test",
            enabled=False,
            mode="process",
            class_path="test.Class",
            method="start",
            parameters={"key": "value"},
        )
        assert config.note is None


class TestProcessFactoryInit:
    """Unit tests for ProcessLauncherService initialization."""

    def test_init(self) -> None:
        """Verify ProcessLauncherService initializes with empty tracking dicts.

        Given: A mock settings object,
        When: ProcessLauncherService is instantiated,
        Then: Settings are stored and tracking dictionaries are empty.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        assert factory.settings is settings
        assert factory.started_processes == {}
        assert factory.process_tasks == {}
        assert factory.process_lifecycles == {}


class TestImportClass:
    """Unit tests for ProcessLauncherService.import_class method."""

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    def test_import_class_from_registry(self, mock_get_registry: MagicMock) -> None:
        """Verify import_class retrieves class from process registry.

        Given: A process class registered in the process registry,
        When: import_class is called with matching class_path and process_name,
        Then: The class reference from the registry is returned.
        """
        mock_class = MagicMock(spec=type)
        mock_get_registry.return_value = {
            "zmq_broker": ProcessRegistryEntry(
                class_ref=mock_class,
                class_path="snapper.ipc.zmq_broker.ZmqBrokerThread",
                method="run",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        result = factory.import_class(
            "snapper.ipc.zmq_broker.ZmqBrokerThread", process_name="zmq_broker"
        )
        assert result is mock_class
        mock_get_registry.assert_called_once()

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    def test_import_class_registry_not_a_class(self, mock_get_registry: MagicMock) -> None:
        """Verify import_class raises TypeError for non-class registry entry.

        Given: A registry entry with class_ref that is not a class type,
        When: import_class is called for that entry,
        Then: TypeError is raised with 'is not a class' message.
        """
        mock_get_registry.return_value = {
            "bad_entry": ProcessRegistryEntry(
                class_ref="not_a_class",
                class_path="test.BadClass",
                method="run",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        with pytest.raises(TypeError, match="is not a class"):
            factory.import_class("test.BadClass", process_name="bad_entry")

    @patch("snapper.application.process_manager.config_resolver.importlib.import_module")
    def test_import_class_via_importlib(self, mock_import: MagicMock) -> None:
        """Verify import_class falls back to importlib when not in registry.

        Given: A class_path not found in registry but valid module exists,
        When: import_class is called without process_name,
        Then: Class is imported via importlib.import_module.
        """
        mock_class = MagicMock(spec=type)
        mock_module = MagicMock()
        mock_module.ZmqBrokerThread = mock_class
        mock_import.return_value = mock_module
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        result = factory.import_class("snapper.ipc.zmq_broker.ZmqBrokerThread")
        assert result is mock_class
        mock_import.assert_called_once_with("snapper.ipc.zmq_broker")

    @patch("snapper.application.process_manager.config_resolver.importlib.import_module")
    def test_import_class_module_not_found(self, mock_import: MagicMock) -> None:
        """Verify import_class raises ImportError for nonexistent module.

        Given: A class_path referencing a nonexistent module,
        When: import_class is called,
        Then: ImportError is raised with 'Failed to import class' message.
        """
        mock_import.side_effect = ModuleNotFoundError("No module named 'nonexistent'")
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        with pytest.raises(ImportError, match="Failed to import class"):
            factory.import_class("nonexistent.module.Class")

    @patch("snapper.application.process_manager.config_resolver.importlib.import_module")
    def test_import_class_attribute_error(self, mock_import: MagicMock) -> None:
        """Verify import_class raises ImportError for missing class attribute.

        Given: A valid module that lacks the specified class attribute,
        When: import_class is called for that class,
        Then: ImportError is raised with 'Failed to import class' message.
        """
        mock_module = MagicMock()
        del mock_module.NonexistentClass
        mock_import.return_value = mock_module
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        with pytest.raises(ImportError, match="Failed to import class"):
            factory.import_class("snapper.ipc.zmq_broker.NonexistentClass")

    @patch("snapper.application.process_manager.config_resolver.importlib.import_module")
    def test_import_class_not_a_type(self, mock_import: MagicMock) -> None:
        """Verify import_class raises TypeError when attribute is not a class.

        Given: A module attribute that is a string instead of a class,
        When: import_class is called for that attribute,
        Then: TypeError is raised with 'is not a class' message.
        """
        mock_module = MagicMock()
        mock_module.NotAClass = "some_string"
        mock_import.return_value = mock_module
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        with pytest.raises(TypeError, match="is not a class"):
            factory.import_class("snapper.ipc.zmq_broker.NotAClass")


class TestStartProcess:
    """Unit tests for ProcessLauncherService.start_process method."""

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_disabled_still_runs(self, mock_import: MagicMock) -> None:
        """Verify disabled process config still gets started by start_process.

        Given: A process config with enabled=False,
        When: start_process is called with that config,
        Then: The process is still started and tracked in started_processes.
        """

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_instance.run = long_running_task
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="disabled_process",
            enabled=False,
            mode="thread",
            class_path="test.Class",
            method="run",
            parameters={},
        )
        await factory.start_process(config)
        mock_import.assert_called_once_with("test.Class", "disabled_process", None)
        assert "disabled_process" in factory.started_processes
        task = factory.process_tasks["disabled_process"]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_empty_parameters_allowed(self, mock_import: MagicMock) -> None:
        """Verify start_process handles empty parameters correctly.

        Given: A process config with empty parameters dictionary,
        When: start_process is called,
        Then: Class is instantiated without keyword arguments and process starts.
        """

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_instance.run = long_running_task
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="no_kwargs",
            enabled=True,
            mode="thread",
            class_path="test.Class",
            method="run",
            parameters={},
        )
        await factory.start_process(config)
        mock_class.assert_called_once_with()
        assert "no_kwargs" in factory.started_processes
        task = factory.process_tasks["no_kwargs"]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_async_method_thread_mode(self, mock_import: MagicMock) -> None:
        """Verify start_process handles async method in thread mode.

        Given: A process with async run method and mode='thread',
        When: start_process is called with parameters,
        Then: Process is started as asyncio task and tracked correctly.
        """

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_instance.run = long_running_task
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="async_process",
            enabled=True,
            mode="thread",
            class_path="test.AsyncClass",
            method="run",
            parameters={"key": "value"},
        )
        await factory.start_process(config)
        mock_import.assert_called_once_with("test.AsyncClass", "async_process", None)
        mock_class.assert_called_once_with(key="value")
        assert "async_process" in factory.started_processes
        assert "async_process" in factory.process_tasks
        task = factory.process_tasks["async_process"]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_strategy_delegate_tags_do_not_force_process_mode(
        self,
        mock_import: MagicMock,
    ) -> None:
        """Effective strategy role outranks incidental delegate routing tags."""

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        process_class = MagicMock()
        process_instance = MagicMock()
        process_instance.run = long_running_task
        process_class.return_value = process_instance
        mock_import.return_value = process_class
        factory = ProcessLauncherService(MagicMock())
        config = ProcessConfigModel(
            name="strategy_delegate_collision",
            enabled=True,
            mode="thread",
            class_path="test.StrategyDelegate",
            method="run",
            parameters={},
            role=ProcessRoleEnum.STRATEGY,
            tags=("delegate", "runner"),
        )

        await factory.start_process(config)

        task = factory.process_tasks[config.name]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_core_delegate_tags_still_require_process_mode(self) -> None:
        """The delegate runtime constraint remains active for non-strategies."""
        factory = ProcessLauncherService(MagicMock())
        config = ProcessConfigModel(
            name="unregistered_delegate_runtime",
            enabled=True,
            mode="thread",
            class_path="test.Delegate",
            method="run",
            parameters={},
            role=ProcessRoleEnum.CORE,
            tags=("delegate", "runner"),
        )

        with pytest.raises(ValueError, match="requires process mode"):
            await factory.start_process(config)

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_async_task_cancelled_in_grace_window_raises_cancelled(
        self, mock_import: MagicMock
    ) -> None:
        """Cancellation during the 100ms startup grace surfaces cleanly.

        Given: A process whose async ``run`` task gets cancelled
            within the 100ms grace window after ``start_process``
            launches it (e.g. by a concurrent ``stop_all_processes``),
        When: ``start_process`` examines ``task.done()``,
        Then: It raises :class:`asyncio.CancelledError` with a clear
            message instead of letting the bare ``task.exception()``
            call leak the cancellation as an uncaught
            :class:`BaseException`.
        """

        async def cancellable_task() -> None:
            await asyncio.sleep(60)

        cancel_target: dict[str, asyncio.Task[object]] = {}

        async def patched_sleep(_seconds: float) -> None:
            task = cancel_target.get("task")
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_instance.run = cancellable_task
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="grace_cancel_proc",
            enabled=True,
            mode="thread",
            class_path="test.GraceCancel",
            method="run",
            parameters={},
        )
        original_create_task = asyncio.create_task

        def capturing_create_task(coro: object) -> asyncio.Task[object]:
            task = original_create_task(cast(Any, coro))
            cancel_target["task"] = task
            return task

        with (
            mock.patch("asyncio.create_task", side_effect=capturing_create_task),
            mock.patch("asyncio.sleep", side_effect=patched_sleep),
            pytest.raises(asyncio.CancelledError),
        ):
            await factory.start_process(config)

    @pytest.mark.asyncio
    async def test_start_process_async_method_process_mode(self) -> None:
        """Verify start_process spawns subprocess in process mode.

        Given: A process config with mode='process' and valid class_path,
        When: start_process is called,
        Then: Process is spawned via ProcessSpawnerService and tracked.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="process_mode",
            enabled=True,
            mode="process",
            class_path="tests.application.process_manager.test_process_spawner.DummyProcess",
            method="start",
            parameters={"duration": 0.5},
        )
        await factory.start_process(config)
        assert "process_mode" in factory.started_processes
        if isinstance(factory.started_processes["process_mode"], ProcessInstanceInfo):
            factory.spawner.terminate("process_mode")

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_sync_method(self, mock_import: MagicMock) -> None:
        """Verify start_process runs sync method via executor.

        Given: A process with synchronous run method,
        When: start_process is called in thread mode,
        Then: Its executor task owns completion and removes the finished instance.
        """
        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_method = MagicMock()
        mock_instance.run = mock_method
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="sync_process",
            enabled=True,
            mode="thread",
            class_path="test.SyncClass",
            method="run",
            parameters={"config": "value"},
        )
        with patch("asyncio.get_event_loop") as mock_loop:
            mock_loop.return_value.run_in_executor = AsyncMock()
            await factory.start_process(config)
        assert "sync_process" not in factory.started_processes
        assert "sync_process" not in factory.process_tasks
        mock_loop.return_value.run_in_executor.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_with_note(self, mock_import: MagicMock) -> None:
        """Verify start_process accepts config with optional note field.

        Given: A process config that includes a note field,
        When: start_process is called,
        Then: Process starts successfully regardless of note presence.
        """

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        mock_class = MagicMock()
        mock_instance = MagicMock()
        mock_instance.run = long_running_task
        mock_class.return_value = mock_instance
        mock_import.return_value = mock_class
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="noted_process",
            enabled=True,
            mode="thread",
            class_path="test.NotedClass",
            method="run",
            parameters={"key": "value"},
            note="This is a test note",
        )
        await factory.start_process(config)
        assert "noted_process" in factory.started_processes
        task = factory.process_tasks["noted_process"]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    async def test_start_process_import_error_raises(self, mock_import: MagicMock) -> None:
        """Verify start_process propagates ImportError and skips tracking.

        Given: import_class raises ImportError,
        When: start_process is called,
        Then: ImportError is raised and process is not added to started_processes.
        """
        mock_import.side_effect = ImportError("Failed to import")
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        config = ProcessConfigModel(
            name="error_process",
            enabled=True,
            mode="thread",
            class_path="test.ErrorClass",
            method="run",
            parameters={"key": "value"},
        )
        with pytest.raises(ImportError, match="Failed to import"):
            await factory.start_process(config)
        assert "error_process" not in factory.started_processes


class TestStartAllProcesses:
    """Unit tests for ProcessLauncherService.start_all_processes method."""

    @pytest.mark.asyncio
    @patch(
        "snapper.application.process_manager.launcher.ProcessLauncherService.get_process_configs"
    )
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    async def test_start_all_processes(
        self, mock_start: AsyncMock, mock_get_configs: AsyncMock
    ) -> None:
        """Verify start_all_processes starts only enabled processes.

        Given: Three process configs where one is disabled,
        When: start_all_processes is called,
        Then: Only enabled processes are started via start_process.
        """
        config1 = ProcessConfigModel(
            name="process1",
            enabled=True,
            mode="thread",
            class_path="test.Class1",
            method="run",
            parameters={"key": "value"},
        )
        config2 = ProcessConfigModel(
            name="process2",
            enabled=False,
            mode="thread",
            class_path="test.Class2",
            method="run",
            parameters={"key": "value"},
        )
        config3 = ProcessConfigModel(
            name="process3",
            enabled=True,
            mode="thread",
            class_path="test.Class3",
            method="run",
            parameters={"key": "value"},
        )
        mock_get_configs.return_value = [config1, config2, config3]
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        await factory.start_all_processes()
        assert mock_start.call_count == 2
        mock_start.assert_any_call(config1)
        mock_start.assert_any_call(config3)

    @pytest.mark.asyncio
    @patch(
        "snapper.application.process_manager.launcher.ProcessLauncherService.get_process_configs"
    )
    async def test_start_all_processes_empty(self, mock_get_configs: AsyncMock) -> None:
        """Verify start_all_processes handles empty config list gracefully.

        Given: No process configurations available,
        When: start_all_processes is called,
        Then: No processes are started and started_processes remains empty.
        """
        mock_get_configs.return_value = []
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        await factory.start_all_processes()
        assert factory.started_processes == {}

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.import_class")
    @patch(
        "snapper.application.process_manager.launcher.ProcessLauncherService.get_process_configs"
    )
    async def test_start_all_processes_continues_on_failure(
        self, mock_get_configs: AsyncMock, mock_import: MagicMock
    ) -> None:
        """Verify start_all_processes continues starting other processes on failure.

        Given: Multiple enabled process configs where one fails to import,
        When: start_all_processes is called,
        Then: Remaining processes are still started despite the failure.
        """

        async def long_running_task() -> None:
            await asyncio.sleep(10)

        config1 = ProcessConfigModel(
            name="good_process",
            enabled=True,
            mode="thread",
            class_path="test.GoodClass",
            method="run",
            parameters={},
        )
        config2 = ProcessConfigModel(
            name="bad_process",
            enabled=True,
            mode="thread",
            class_path="test.BadClass",
            method="run",
            parameters={},
            role=ProcessRoleEnum.TASK,
        )
        config3 = ProcessConfigModel(
            name="another_good_process",
            enabled=True,
            mode="thread",
            class_path="test.AnotherGoodClass",
            method="run",
            parameters={},
        )
        mock_get_configs.return_value = [config1, config2, config3]
        mock_good_class = MagicMock()
        mock_good_instance = MagicMock()
        mock_good_instance.run = long_running_task
        mock_good_class.return_value = mock_good_instance
        mock_another_good_class = MagicMock()
        mock_another_good_instance = MagicMock()
        mock_another_good_instance.run = long_running_task
        mock_another_good_class.return_value = mock_another_good_instance

        def import_side_effect(
            class_path: str,
            process_name: str | None = None,
            template_name: str | None = None,
        ) -> MagicMock:
            if "BadClass" in class_path:
                raise ImportError("Failed to import bad class")
            elif "AnotherGoodClass" in class_path:
                return mock_another_good_class
            else:
                return mock_good_class

        mock_import.side_effect = import_side_effect
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        await factory.start_all_processes()
        assert "good_process" in factory.started_processes
        assert "another_good_process" in factory.started_processes
        assert "bad_process" not in factory.started_processes
        for process_name in ("good_process", "another_good_process"):
            task = factory.process_tasks[process_name]
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    @pytest.mark.asyncio
    async def test_start_all_processes_resolves_strategy_wallet_for_operator(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart resolves an empty strategy wallet in operator scope."""
        config = _strategy_autostart_config()
        repository = _WalletLookupRepository(operator_wallets=[_wallet_row("wallet-live")])
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        await factory.start_all_processes()

        start_mock.assert_awaited_once()
        await_args = start_mock.await_args
        assert await_args is not None
        started_config = await_args.args[0]
        assert isinstance(started_config, ProcessConfigModel)
        assert started_config.parameters["wallet_public_id"] == "wallet-live"
        assert config.parameters["wallet_public_id"] == ""
        assert repository.operator_public_ids == ["op-1"]
        assert repository.operator_lookup_count == 1
        assert repository.active_lookup_count == 0

    @pytest.mark.asyncio
    async def test_start_all_processes_resolves_strategy_wallet_from_admin_catalog(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart resolves a paper strategy wallet from admin scope."""
        config = _strategy_autostart_config(operator_public_id="", exchange="paper")
        repository = _WalletLookupRepository(
            active_wallets=[
                _wallet_row("wallet-paper", is_paper=True),
                _wallet_row("wallet-live"),
            ]
        )
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        await factory.start_all_processes()

        start_mock.assert_awaited_once()
        await_args = start_mock.await_args
        assert await_args is not None
        started_config = await_args.args[0]
        assert isinstance(started_config, ProcessConfigModel)
        assert started_config.parameters["wallet_public_id"] == "wallet-paper"
        assert repository.active_lookup_count == 1
        assert repository.operator_lookup_count == 0

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_live_empty_wallet_without_operator(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart skips a live strategy with no accountable operator."""
        config = _strategy_autostart_config(operator_public_id="")
        repository = _WalletLookupRepository(active_wallets=[_wallet_row("wallet-live")])
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        assert repository.active_lookup_count == 0
        assert repository.operator_lookup_count == 0
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            "operator_public_id required for live strategy wallet resolution",
        )

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_ambiguous_strategy_wallet(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart skips one strategy and warns when wallet lookup is ambiguous."""
        config = _strategy_autostart_config()
        repository = _WalletLookupRepository(
            operator_wallets=[_wallet_row("wallet-a"), _wallet_row("wallet-b")]
        )
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        warning_mock.assert_called_once_with(
            "strategy {} not started: wallet unresolved/ambiguous; set wallet_public_id",
            "strategy",
        )

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_registry_identity_conflict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart never arms or spawns a mode-dependent class identity.

        Given: A registered strategy name whose persisted dynamic class differs.
        When: Autostart classifies the enabled process.
        Then: It reports the exact conflict without arming desired state or start.
        """
        config = _strategy_autostart_config()
        config.class_path = "dynamic.OtherProcess"
        registry = {
            "strategy": ProcessRegistryEntry(
                class_ref=type("RegisteredStrategy", (), {}),
                class_path="registered.StrategyProcess",
                method="start",
                description="",
                priority=50,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode="thread",
            )
        }
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        arm_mock = mock.MagicMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_arm_desired_running", arm_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: registry)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        arm_mock.assert_not_called()
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            "conflicting persisted process registry identities",
        )

    @pytest.mark.asyncio
    async def test_core_only_identity_conflict_remains_boot_and_health_failure(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A damaged CORE identity cannot disappear into strategy ownership."""
        config = ProcessConfigModel(
            name="critical_core",
            enabled=True,
            mode="thread",
            class_path="persisted.DifferentCore",
            method="start",
            parameters={},
            role=ProcessRoleEnum.CORE,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        )
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=type("TrustedCore", (), {}),
                class_path="trusted.Core",
                method="start",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        factory = ProcessLauncherService(_create_settings())
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", MagicMock())
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: registry)
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )

        with pytest.raises(CoreProcessStartupError) as exc_info:
            await factory.start_all_processes()

        assert exc_info.value.failed_processes == [config.name]
        start_mock.assert_not_awaited()
        summary = await factory.build_process_summary_items()
        assert summary[0].role == ProcessRoleEnum.CORE.value
        assert await factory.get_core_health() == HealthStatusEnum.ERROR

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_live_explicit_wallet_without_operator(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart skips an explicit live wallet without an operator."""
        config = _strategy_autostart_config(operator_public_id="", wallet_public_id="wallet-pinned")
        repository = _WalletLookupRepository()
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        assert repository.active_lookup_count == 0
        assert repository.operator_lookup_count == 0
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            "wallet_public_id supplied without operator_public_id",
        )

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_explicit_strategy_wallet_without_grant(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart skips an explicit strategy wallet without an active grant."""
        config = _strategy_autostart_config(wallet_public_id="wallet-pinned")
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        repository.list_active_scope_grants_for_wallet.assert_awaited_once()
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            "Operator 'op-1' has no active scope grant on wallet 'wallet-pinned'",
        )

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_autoresolved_wallet_without_output_coverage(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart skips a resolved wallet whose grant does not cover outputs."""
        config = _strategy_autostart_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"operator_public_id": "op-1"}]
        )
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-other"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        repository.list_active_scope_grants_for_wallet.assert_awaited_once()
        repository.list_grant_covered_instrument_public_ids.assert_awaited_once()
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            (
                "Operator 'op-1' has no active grant covering instruments "
                "['orders.BTC-USD'] on wallet 'wallet-live'"
            ),
        )

    @pytest.mark.asyncio
    async def test_start_all_processes_starts_valid_single_wallet_strategy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart starts a strategy after complete wallet and grant enforcement."""
        config = _strategy_autostart_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"operator_public_id": "op-1"}]
        )
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        await factory.start_all_processes()

        start_mock.assert_awaited_once()
        await_args = start_mock.await_args
        assert await_args is not None
        started_config = await_args.args[0]
        assert isinstance(started_config, ProcessConfigModel)
        assert started_config.parameters["wallet_public_id"] == "wallet-live"
        repository.list_active_scope_grants_for_wallet.assert_awaited_once()
        repository.list_grant_covered_instrument_public_ids.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_reconcile_start_fails_closed_when_grant_revoked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 grant-revoked: the reconcile start path fails closed on a REAL revoked grant.

        The boot path proves the grant gate; this drives the SAME real resolver
        (enforce_classified_strategy_scope_complete via _prepare_owned_config_for_start)
        through the RECONCILE start path. With a live grant a reconcile start
        spawns the strategy; once the grant is revoked (empty active grants) the
        next reconcile start raises and counts a reconcile failure instead of
        spawning — a real revoked grant, not a synthetic exception injected at
        the scope boundary.
        """
        config = _strategy_autostart_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"operator_public_id": "op-1"}]
        )
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        factory.start_process = AsyncMock()
        factory._start_native_process_monitoring = MagicMock()
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        await factory._reconcile_one(config)
        factory.start_process.assert_awaited_once()

        repository.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        with pytest.raises(StrategyGrantScopeError):
            await factory._reconcile_one(config)
        assert factory.start_process.await_count == 1
        assert factory._reconcile_start_failures.get("strategy") == 1

    @pytest.mark.asyncio
    async def test_reconcile_start_fails_closed_when_wallet_label_revoked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 grant-revoked: a revoked wallet label fails the reconcile start closed.

        Given: A strategy config pinning ``wallet_public_id='label:main'`` while the
            operator's accessible-wallet catalogue contains NO active wallet at all
            (the labelled wallet was revoked), so the negative is unambiguous and
            does not accidentally pin the paper/live mode filter; the downstream
            grant and output-coverage legs are mocked to PASS so the label
            resolver is the ONLY gate that can fail here,
        When: The reconcile start path resolves the config through the REAL label
            resolver (``_resolve_wallet_label`` via ``_prepare_owned_config_for_start``),
        Then: It raises exactly StrategyLabelUnresolvedError (not any downstream
            scope error), ``start_process`` is never awaited — in particular never
            with the raw ``label:``-carrying parameters — and exactly one
            reconcile start failure is counted.
        """
        config = _strategy_autostart_config(wallet_public_id="label:main")
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(return_value=[])
        repository.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"operator_public_id": "op-1"}]
        )
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        factory.start_process = AsyncMock()
        factory._start_native_process_monitoring = MagicMock()
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        with pytest.raises(StrategyLabelUnresolvedError):
            await factory._reconcile_one(config)

        factory.start_process.assert_not_awaited()
        assert factory._reconcile_start_failures.get("strategy") == 1

    @pytest.mark.asyncio
    async def test_reconcile_scope_failure_leaves_no_desired_running_residue(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 grant-revoked: scope resolution precedes desired-RUNNING arming.

        Given: A strategy config whose resolved wallet has NO active scope grants
            (revoked before the process ever started) while output coverage is
            mocked to PASS, so the grant gate is the ONLY gate that can fail,
        When: A reconcile start attempt fails closed inside the real resolver,
        Then: It raises exactly StrategyGrantScopeError and no ``_desired_state``
            RUNNING residue is armed for the name —
            ``_prepare_owned_config_for_start`` runs BEFORE ``_arm_desired_running``
            in ``_reconcile_start_owned``, so a failed-closed start leaves nothing
            for the watchdog to respawn from — and the spawn never happened.
        """
        config = _strategy_autostart_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        factory.start_process = AsyncMock()
        factory._start_native_process_monitoring = MagicMock()
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        with pytest.raises(StrategyGrantScopeError):
            await factory._reconcile_one(config)

        assert "strategy" not in factory._desired_state
        factory.start_process.assert_not_awaited()
        assert factory._reconcile_start_failures.get("strategy") == 1

    @pytest.mark.asyncio
    async def test_reconcile_loop_survives_grant_revoked_and_converges_siblings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 grant-revoked: a failing-scope strategy never stalls the pass.

        Given: A desired-state catalogue holding a grant-revoked strategy config
            (output coverage mocked to PASS so the grant gate is the ONLY gate
            that can fail) followed by a healthy non-strategy sibling, neither
            running,
        When: ``reconcile_desired_state`` runs one full tick,
        Then: The pass returns without raising (per-config exceptions are
            fail-soft), the healthy sibling IS started, the strategy is NOT,
            only the strategy accrues a reconcile start failure, and the single
            swallowed exception logged by the fail-soft branch is exactly
            StrategyGrantScopeError — pinning WHICH gate failed the strategy.
        """
        strategy = _strategy_autostart_config()
        healthy = ProcessConfigModel(
            name="backfill",
            enabled=True,
            mode="thread",
            class_path="snapper.fake.Backfill",
            method="start",
            parameters={"exchange": "kraken"},
            role=ProcessRoleEnum.TASK,
        )
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        _trust_supplied_reconcile_configs(factory)
        factory.get_process_configs = AsyncMock(return_value=[strategy, healthy])
        factory.autostart_includes = MagicMock(return_value=True)
        factory.start_process = AsyncMock()
        factory._start_native_process_monitoring = MagicMock()
        error_mock = MagicMock()
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module.logger, "error", error_mock)

        await factory.reconcile_desired_state()

        factory.start_process.assert_awaited_once()
        started = {call.args[0].name for call in factory.start_process.await_args_list}
        assert started == {"backfill"}
        assert factory._reconcile_start_failures == {"strategy": 1}
        assert error_mock.call_count == 1
        assert error_mock.call_args.args[1] == "strategy"
        assert isinstance(error_mock.call_args.args[2], StrategyGrantScopeError)

    @pytest.mark.asyncio
    async def test_reconcile_grant_revoked_parks_after_budget_and_stops_retrying(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 grant-revoked: fail-closed is level-triggered, not a hot retry loop.

        Given: A strategy config whose wallet grant stays revoked across every
            reconcile attempt while output coverage is mocked to PASS, so the
            grant gate is the ONLY gate that can fail,
        When: Reconcile starts fail ``_RECONCILE_START_FAILURE_BUDGET``
            consecutive times — each raising exactly StrategyGrantScopeError
            after a REAL scope-resolution attempt — and one further tick runs,
        Then: The name is parked and the further tick is a true no-op: no spawn
            and no additional scope-resolution repository reads (wallet or
            grant lookups) — the parked no-op branch ends the carousel until
            an operator recovers it.
        """
        config = _strategy_autostart_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        factory = ProcessLauncherService(_create_settings())
        factory.start_process = AsyncMock()
        factory._start_native_process_monitoring = MagicMock()
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)

        for _ in range(launcher_module._RECONCILE_START_FAILURE_BUDGET):
            with pytest.raises(StrategyGrantScopeError):
                await factory._reconcile_one(config)

        assert factory.is_parked("strategy") is True
        wallet_reads_before = repository.list_accessible_wallets_for_operators.await_count
        grant_reads_before = repository.list_active_scope_grants_for_wallet.await_count
        assert wallet_reads_before == launcher_module._RECONCILE_START_FAILURE_BUDGET

        await factory._reconcile_one(config)

        factory.start_process.assert_not_awaited()
        assert factory.is_parked("strategy") is True
        assert repository.list_accessible_wallets_for_operators.await_count == wallet_reads_before
        assert repository.list_active_scope_grants_for_wallet.await_count == grant_reads_before

    @pytest.mark.asyncio
    async def test_start_all_processes_enforces_registry_strategy_over_core_row(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart treats registry strategy classification as authoritative."""
        config = _strategy_autostart_config(role=ProcessRoleEnum.CORE)
        repository = _WalletLookupRepository(operator_wallets=[_wallet_row("wallet-live")])
        registry = {
            "strategy": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="snapper.fake.StrategyProcess",
                method="start",
                description="",
                priority=50,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode="thread",
            )
        }
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: registry)

        await factory.start_all_processes()

        start_mock.assert_awaited_once()
        await_args = start_mock.await_args
        assert await_args is not None
        started_config = await_args.args[0]
        assert isinstance(started_config, ProcessConfigModel)
        assert started_config.role is ProcessRoleEnum.STRATEGY
        assert started_config.parameters["wallet_public_id"] == "wallet-live"

    @pytest.mark.asyncio
    async def test_start_all_processes_leaves_non_strategy_unchanged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart does not apply wallet resolution to non-strategy configs."""
        config = ProcessConfigModel(
            name="backfill",
            enabled=True,
            mode="thread",
            class_path="snapper.fake.Backfill",
            method="start",
            parameters={"exchange": "kraken"},
            role=ProcessRoleEnum.TASK,
        )
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        get_repository_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", get_repository_mock)

        await factory.start_all_processes()

        start_mock.assert_awaited_once_with(config)
        get_repository_mock.assert_not_called()

    @pytest.mark.asyncio
    async def test_start_all_processes_skips_unclassified_strategy_shape(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Autostart fails closed when strategy-shaped params lack trusted role."""
        config = _strategy_autostart_config(role=ProcessRoleEnum.CORE)
        factory = ProcessLauncherService(_create_settings())
        start_mock = mock.AsyncMock()
        warning_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module.logger, "warning", warning_mock)

        await factory.start_all_processes()

        start_mock.assert_not_awaited()
        warning_mock.assert_called_once_with(
            "process {} not started: strategy scope resolution failed: {}",
            "strategy",
            "unable to classify persisted strategy process",
        )


class TestStopAllProcesses:
    """Test suite for ProcessLauncherService.stop_all_processes method."""

    @pytest.mark.asyncio
    async def test_stop_all_processes_with_tasks(self) -> None:
        """Verify all tracked tasks are cancelled and cleaned up.

        Given: Factory with multiple async tasks in process_tasks.
        When: stop_all_processes is called.
        Then: All tasks are cancelled and tracking dicts cleared.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        task1 = asyncio.create_task(asyncio.sleep(100))
        task2 = asyncio.create_task(asyncio.sleep(100))
        factory.process_tasks["task1"] = task1
        factory.process_tasks["task2"] = task2
        factory.started_processes["task1"] = MagicMock(spec=[])
        factory.started_processes["task2"] = MagicMock(spec=[])
        await factory.stop_all_processes()
        assert factory.process_tasks == {}
        assert factory.started_processes == {}
        assert task1.cancelled()
        assert task2.cancelled()

    @pytest.mark.asyncio
    async def test_stop_all_processes_with_stop_method(self) -> None:
        """Verify async stop method is awaited on process instance.

        Given: Factory with process having async stop method.
        When: stop_all_processes is called.
        Then: stop method is awaited and process removed.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock()
        mock_instance.stop = AsyncMock()
        factory.started_processes["process1"] = mock_instance
        await factory.stop_all_processes()
        mock_instance.stop.assert_awaited_once()
        assert factory.started_processes == {}

    @pytest.mark.asyncio
    async def test_stop_all_processes_with_sync_stop_method(self) -> None:
        """Verify synchronous stop method is called on process instance.

        Given: Factory with process having sync stop method.
        When: stop_all_processes is called.
        Then: stop method is called and process removed.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock()
        mock_instance.stop = MagicMock()
        factory.started_processes["process1"] = mock_instance
        await factory.stop_all_processes()
        mock_instance.stop.assert_called_once()
        assert factory.started_processes == {}

    @pytest.mark.asyncio
    async def test_stop_all_processes_stop_error(self) -> None:
        """Verify stop errors are handled gracefully.

        Given: Factory with process whose stop method raises exception.
        When: stop_all_processes is called.
        Then: Error is caught and process still removed from tracking.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock()
        mock_instance.stop = MagicMock(side_effect=Exception("Stop failed"))
        factory.started_processes["failing_process"] = mock_instance
        await factory.stop_all_processes()
        assert factory.started_processes == {}


class TestStartProcessByName:
    """Test suite for ProcessLauncherService.start_process_by_name method."""

    @pytest.mark.asyncio
    async def test_start_process_by_name_already_running(self) -> None:
        """Verify already_running status returned for running process.

        Given: Process already exists in started_processes.
        When: start_process_by_name is called with same name.
        Then: Returns status 'already_running' without restarting.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        factory.started_processes["zmq_broker"] = MagicMock()
        result = await factory.start_process_by_name("zmq_broker")
        assert result.status == "already_running"
        assert "already running" in result.message

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_not_found(self, mock_get_repo: MagicMock) -> None:
        """Verify error status when process config not found in database.

        Given: No configuration exists for the requested process name.
        When: start_process_by_name is called.
        Then: Returns status 'error' with 'not found' message.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("nonexistent")
        assert result.status == "error"
        assert "not found" in result.message

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_success(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify successful process start returns success.

        Given: Valid process configuration in database.
        When: start_process_by_name is called.
        Then: Returns 'success', calls start_process with correct config.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "snapper.ipc.zmq_broker.ZmqBrokerThread",
                "method": "run",
                "mode": "thread",
                "parameters": {"endpoint": "tcp://0.0.0.0:5555"},
                "enabled": False,
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("manual_start_success")
        assert result.status == "success"
        assert "started successfully" in result.message
        mock_start.assert_awaited_once()
        call_config = mock_start.call_args[0][0]
        assert call_config.enabled is False

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_one_shot_stays_disabled(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify one_shot lifecycle processes report executed successfully.

        Given: Process config with lifecycle='one_shot' and enabled=False.
        When: start_process_by_name is called.
        Then: Process executes, returns 'success' with 'executed successfully'.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "snapper.services.symbol_updater.SymbolUpdaterService",
                "method": "start",
                "mode": "thread",
                "parameters": {"update_threshold_hours": 6},
                "enabled": False,
                "lifecycle": "one_shot",
                "restart_nonce": "nonce-once",
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)

        async def _complete_one_shot(completed: ProcessConfigModel) -> None:
            factory._record_terminal_no_restart(completed)
            factory._clear_watchdog_state("symbol_updater")

        mock_start.side_effect = _complete_one_shot
        result = await factory.start_process_by_name("symbol_updater")
        assert result.status == "success"
        assert "executed successfully" in result.message
        mock_start.assert_awaited_once()
        call_config = mock_start.call_args[0][0]
        assert call_config.enabled is False
        assert call_config.lifecycle == ProcessLifecycleEnum.ONE_SHOT
        assert factory._terminal_no_restart_generation["symbol_updater"] == (
            factory._config_generation(call_config)
        )
        assert factory._last_applied_restart_nonce["symbol_updater"] == "nonce-once"
        assert "symbol_updater" not in factory._persisted_restart_sources

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_refuses_external_broker(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify manual REST start cannot spawn a duplicate local broker.

        Given: ``zmq_broker_embedded=False`` (a dedicated broker container
            owns the bus) and a persisted broker config row,
        When: start_process_by_name is called for ``zmq_broker``,
        Then: The start is refused with the broker-container message and
            no process is started — the external-owner invariant must not
            be a UI-only guard.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "snapper.messaging.infrastructure.broker.ZmqBrokerProcess",
                "method": "start",
                "mode": "thread",
                "parameters": {},
                "enabled": True,
                "tags": ["zmq", "broker", "infrastructure"],
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        settings.zmq_broker_embedded = False
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("zmq_broker")
        assert result.status == "error"
        assert "dedicated broker container" in result.message
        mock_start.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_refuses_external_strategy(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify manual REST start cannot run a strategy owned externally.

        Given: ``strategies_embedded=False`` and a persisted role-STRATEGY
            config row,
        When: start_process_by_name is called,
        Then: The start is refused with the strategies-container message
            and no process starts — the same strategy must never run in
            two containers.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "snapper.strategies.process_wrapper.create_strategy_process.<locals>.X",
                "method": "start",
                "mode": "thread",
                "parameters": {},
                "enabled": True,
                "role": "strategy",
                "tags": ["strategy", "HeartbeatConsult"],
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        settings.zmq_broker_embedded = True
        settings.strategies_embedded = False
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("external_strategy")
        assert result.status == "error"
        assert "strategies container" in result.message
        mock_start.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_refuses_external_feed_publisher(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify manual REST start cannot spawn a duplicate feed publisher.

        Given: the ``API`` autostart profile (the feed container owns the
            publishers) and a persisted market-data publisher config row,
        When: start_process_by_name is called for the publisher,
        Then: The start is refused with the feed-container message and no
            process starts — starting a duplicate on the API node would
            open a second exchange connection. The refusal reads the raw
            tags, so it holds even when the builder drops resolved tags
            for a schema-less config.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "snapper.infrastructure.market_data.publisher.MarketDataPublisher",
                "method": "start",
                "mode": "process",
                "parameters": {},
                "enabled": True,
                "tags": ["market-data", "publisher", "kraken_equities"],
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        settings.process_autostart_profile = ProcessAutostartProfileEnum.API
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("external_feed_publisher")
        assert result.status == "error"
        assert "feed container" in result.message
        mock_start.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_with_overrides(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify config overrides are applied at runtime.

        Given: Process config in database with default values.
        When: start_process_by_name called with mode and parameters overrides.
        Then: Overrides applied to config passed to start_process.
        """
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "test.Class",
                "method": "run",
                "mode": "thread",
                "parameters": {"default": "value"},
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name(
            "test_process",
            mode="process",
            parameters={"override": "value"},
        )
        assert result.status == "success"
        call_config = mock_start.call_args[0][0]
        assert call_config.mode == "process"
        assert call_config.parameters == {"override": "value"}

    @pytest.mark.asyncio
    @patch("snapper.application.process_manager.launcher.ProcessLauncherService.start_process")
    @patch("snapper.application.process_manager.launcher.get_repository")
    async def test_start_process_by_name_start_fails(
        self, mock_get_repo: MagicMock, mock_start: AsyncMock
    ) -> None:
        """Verify error handling when start_process raises exception.

        Given: Valid config but start_process mock raises RuntimeError.
        When: start_process_by_name is called.
        Then: Returns status 'error' with exception message.
        """
        mock_start.side_effect = Exception("Failed to start")
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(
            {
                "class": "test.Class",
                "method": "run",
                "parameters": {"key": "value"},
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_repo.session.return_value.__aexit__.return_value = AsyncMock()
        mock_get_repo.return_value = mock_repo
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        result = await factory.start_process_by_name("failing_process")
        assert result.status == "error"
        assert "Failed to start" in result.message


class TestStopProcessByName:
    """Test suite for ProcessLauncherService.stop_process_by_name method."""

    @pytest.mark.asyncio
    async def test_stop_process_by_name_not_running(self) -> None:
        """Verify not_running status for process not in started_processes.

        Given: Process name not in started_processes dict.
        When: stop_process_by_name is called.
        Then: Returns status 'not_running'.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        result = await factory.stop_process_by_name("nonexistent")
        assert result.status == "not_running"
        assert "not running" in result.message

    @pytest.mark.asyncio
    async def test_stop_process_by_name_success(self) -> None:
        """Verify successful stop removes process from tracking.

        Given: Running process with async stop method.
        When: stop_process_by_name is called.
        Then: Process stopped, removed from tracking.
        """
        mock_instance = MagicMock()
        mock_instance.stop = AsyncMock()
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        factory.started_processes["test_process"] = mock_instance
        factory._finalize_process_run = AsyncMock()
        result = await factory.stop_process_by_name("test_process")
        assert result.status == "success"
        assert "stopped successfully" in result.message
        mock_instance.stop.assert_awaited_once()
        assert "test_process" not in factory.started_processes

    @pytest.mark.asyncio
    async def test_stop_process_by_name_with_task(self) -> None:
        """Verify process with associated task cancels task on stop.

        Given: Running process with associated asyncio task.
        When: stop_process_by_name is called.
        Then: Task cancelled, process removed from tracking.
        """
        mock_instance = MagicMock(spec=[])
        mock_instance.stop = AsyncMock()
        task = asyncio.create_task(asyncio.sleep(100))
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        factory.started_processes["task_process"] = mock_instance
        factory.process_tasks["task_process"] = task
        factory._finalize_process_run = AsyncMock()
        result = await factory.stop_process_by_name("task_process")
        assert result.status == "success"
        assert "stopped successfully" in result.message
        assert task.cancelled()
        assert "task_process" not in factory.process_tasks
        assert "task_process" not in factory.started_processes

    @pytest.mark.asyncio
    async def test_stop_process_by_name_stop_error(self) -> None:
        """Verify stop errors return error status with message.

        Given: Running process whose stop method raises exception.
        When: stop_process_by_name is called.
        Then: Returns status 'error' with exception message.
        """
        mock_instance = MagicMock()
        mock_instance.stop = AsyncMock(side_effect=Exception("Stop failed"))
        settings = MagicMock()
        settings.db_url = "sqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        factory.started_processes["failing_process"] = mock_instance
        result = await factory.stop_process_by_name("failing_process")
        assert result.status == "error"
        assert "Stop failed" in result.message


class TestGetProcessStatus:
    """Test suite for ProcessLauncherService.get_process_status method."""

    @pytest.mark.asyncio
    async def test_get_process_status_not_running(self) -> None:
        """Verify status for non-running process shows running=False.

        Given: Process name not in started_processes.
        When: get_process_status is called.
        Then: Returns dict with running=False, no details.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        result = await factory.get_process_status("nonexistent")
        assert result.name == "nonexistent"
        assert result.running is False
        assert result.details is None

    @pytest.mark.asyncio
    async def test_get_process_status_running_simple(self) -> None:
        """Verify status for running process without get_status method.

        Given: Process in started_processes without get_status method.
        When: get_process_status is called.
        Then: Returns dict with running=True, no details.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock(spec=[])
        factory.started_processes["running_process"] = mock_instance
        result = await factory.get_process_status("running_process")
        assert result.name == "running_process"
        assert result.running is True
        assert result.details is None

    @pytest.mark.asyncio
    async def test_get_process_status_with_details(self) -> None:
        """Verify status includes details from process get_status method.

        Given: Process in started_processes with get_status method.
        When: get_process_status is called.
        Then: Returns running=True with details from get_status.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock()
        mock_instance.get_status = MagicMock(return_value={"custom": "status", "count": 42})
        factory.started_processes["detailed_process"] = mock_instance
        result = await factory.get_process_status("detailed_process")
        assert result.name == "detailed_process"
        assert result.running is True
        assert result.details == {"custom": "status", "count": 42}
        mock_instance.get_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_process_status_get_status_fails(self) -> None:
        """Verify error in get_status is handled gracefully.

        Given: Process with get_status method that raises exception.
        When: get_process_status is called.
        Then: Returns running=True without details, no exception raised.
        """
        settings = MagicMock()
        factory = ProcessLauncherService(settings)
        mock_instance = MagicMock()
        mock_instance.get_status = MagicMock(side_effect=Exception("Status error"))
        factory.started_processes["error_process"] = mock_instance
        result = await factory.get_process_status("error_process")
        assert result.name == "error_process"
        assert result.running is True
        assert result.details is None


@dataclass
class _DummySettingsService:
    """Test dummy for settings service."""

    def get_setting(self, key: str, default: Any) -> Any:
        return default


def _create_settings() -> AppSettings:
    bootstrap = BootstrapSettingsLoader()
    return AppSettings(bootstrap, _DummySettingsService())


def _wallet_row(public_id: str, *, is_paper: bool = False, label: str | None = None) -> WalletRow:
    """Build a wallet row for autostart wallet-resolution tests."""
    return WalletRow(
        public_id=public_id,
        label=label if label is not None else public_id,
        description=None,
        is_paper=is_paper,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        session_id="test-session",
        sequence_id=1,
    )


def _operator_row(public_id: str, *, label: str | None = None) -> OperatorRow:
    """Build an operator row for label-resolution tests."""
    return OperatorRow(
        public_id=public_id,
        label=label if label is not None else public_id,
        description=None,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        session_id="test-session",
        sequence_id=1,
    )


class _WalletLookupRepository:
    """Wallet-resolution repository double for autostart tests."""

    def __init__(
        self,
        *,
        active_wallets: list[WalletRow] | None = None,
        operator_wallets: list[WalletRow] | None = None,
        active_operators: list[OperatorRow] | None = None,
        active_users: dict[str, str] | None = None,
        memberships: dict[str, list[str]] | None = None,
    ) -> None:
        """Store wallet, operator, and user lookup fixtures."""
        self.active_wallets = active_wallets or []
        self.operator_wallets = operator_wallets or []
        self.active_operators = active_operators or []
        self.active_users = active_users or {}
        self.memberships = memberships or {}
        self.active_lookup_count = 0
        self.operator_lookup_count = 0
        self.operator_catalogue_lookup_count = 0
        self.operator_public_ids: list[str] = []

    async def list_active_wallets(self, as_of: datetime) -> list[WalletRow]:
        """Return active wallet fixtures."""
        self.active_lookup_count += 1
        return list(self.active_wallets)

    async def list_accessible_wallets_for_operators(
        self,
        operator_public_ids: list[str],
        as_of: datetime,
    ) -> list[WalletRow]:
        """Return operator-scoped wallet fixtures."""
        self.operator_lookup_count += 1
        self.operator_public_ids = list(operator_public_ids)
        return list(self.operator_wallets)

    async def list_active_operators(self, as_of: datetime) -> list[OperatorRow]:
        """Return active operator fixtures."""
        self.operator_catalogue_lookup_count += 1
        return list(self.active_operators)

    async def get_active_user_public_id_by_username(
        self, username: str, as_of: datetime
    ) -> str | None:
        """Return the fixture user public id for a username, or None."""
        return self.active_users.get(username)

    async def get_user_operator_memberships(
        self, user_public_id: str, as_of: datetime
    ) -> list[UserOperatorMembershipRow]:
        """Return fixture operator memberships for a user."""
        return [
            UserOperatorMembershipRow(
                public_id=f"membership-{operator_public_id}",
                user_public_id=user_public_id,
                operator_public_id=operator_public_id,
                is_primary=False,
                timestamp=as_of,
                session_id="test-session",
                sequence_id=1,
            )
            for operator_public_id in self.memberships.get(user_public_id, [])
        ]


def _strategy_autostart_config(
    *,
    operator_public_id: str = "op-1",
    wallet_public_id: str = "",
    exchange: str | None = "kraken",
    role: ProcessRoleEnum = ProcessRoleEnum.STRATEGY,
) -> ProcessConfigModel:
    """Build an enabled strategy config for autostart tests."""
    parameters: JsonObject = {
        "name": "strategy",
        "inputs": ["candles.BTC-USD"],
        "outputs": ["orders.BTC-USD"],
        "operator_public_id": operator_public_id,
        "wallet_public_id": wallet_public_id,
    }
    if exchange is not None:
        parameters["exchange"] = exchange
    return ProcessConfigModel(
        name="strategy",
        enabled=True,
        mode="thread",
        class_path="snapper.fake.StrategyProcess",
        method="start",
        parameters=parameters,
        role=role,
    )


def test_classify_strategy_process_rejects_non_string_parameter_key() -> None:
    """Reject strategy-shaped parameters with non-string keys.

    Given: Strategy-shaped persisted parameters with a non-string key,
    When: The shared classifier runs,
    Then: It fails closed with the persisted-parameter error.
    """
    raw_parameters: dict[object, object] = {
        "name": "strategy",
        "inputs": ["candles.BTC-USD"],
        "outputs": ["orders.BTC-USD"],
        1: "invalid",
    }
    with pytest.raises(StrategyScopeError) as exc_info:
        classify_strategy_process(
            raw_role=ProcessRoleEnum.STRATEGY,
            class_path="",
            raw_parameters=raw_parameters,
        )
    assert exc_info.value.detail == "invalid persisted strategy parameters"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_skips_non_strategy() -> None:
    """Return an empty wallet scope for classified non-strategies.

    Given: A classification that is not a strategy,
    When: The shared wallet-scope resolver runs,
    Then: It returns an empty scope without touching wallet lookups.
    """
    repository = _WalletLookupRepository(active_wallets=[_wallet_row("wallet-live")])
    classification = StrategyProcessClassification(
        treat_as_strategy=False,
        parameters=None,
        row_role=ProcessRoleEnum.CORE,
        registry_role=None,
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=True,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.treat_as_strategy is False
    assert scope.parameters is None
    assert repository.active_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_rejects_live_admin_lookup_without_operator() -> (
    None
):
    """Live strategies cannot admin-resolve a wallet without an operator.

    Given: Strategy parameters with live exchange and no operator,
    When: The shared resolver is called with admin lookup allowed,
    Then: It fails closed before querying the wallet catalogue.
    """
    repository = _WalletLookupRepository(active_wallets=[_wallet_row("wallet-live")])
    classification = StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=dict(_strategy_autostart_config(operator_public_id="").parameters),
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
    )
    with pytest.raises(StrategyScopeError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=True,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )
    assert (
        exc_info.value.detail == "operator_public_id required for live strategy wallet resolution"
    )
    assert repository.active_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_rejects_live_explicit_wallet_without_operator() -> (
    None
):
    """Live explicit wallets still require an accountable operator.

    Given: Strategy parameters with live exchange, explicit wallet, and no operator,
    When: The shared resolver is called with explicit wallets otherwise allowed,
    Then: It fails closed before returning the wallet override.
    """
    repository = _WalletLookupRepository()
    classification = StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=dict(
            _strategy_autostart_config(
                operator_public_id="",
                wallet_public_id="wallet-pinned",
            ).parameters
        ),
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
    )
    with pytest.raises(StrategyScopeError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=True,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )
    assert exc_info.value.detail == "wallet_public_id supplied without operator_public_id"
    assert repository.active_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_rejects_paper_without_operator_when_no_fallback() -> (
    None
):
    """Paper strategies need an allowed fallback when no operator is pinned.

    Given: Paper strategy parameters with no operator and no wallet,
    When: The shared resolver forbids both unscoped paper and admin lookup,
    Then: It rejects the launch before querying wallets.
    """
    repository = _WalletLookupRepository(
        active_wallets=[_wallet_row("wallet-paper", is_paper=True)]
    )
    classification = StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=dict(
            _strategy_autostart_config(
                operator_public_id="",
                exchange="paper",
            ).parameters
        ),
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
    )
    with pytest.raises(StrategyScopeError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )
    assert (
        exc_info.value.detail == "operator_public_id required for live strategy wallet resolution"
    )
    assert repository.active_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_allows_paper_explicit_wallet_without_operator() -> (
    None
):
    """Paper explicit wallet launches can bypass operator binding when allowed.

    Given: Paper strategy parameters with a wallet and no operator,
    When: Explicit wallets without operators are allowed,
    Then: The resolver returns the pinned wallet without catalog lookup.
    """
    repository = _WalletLookupRepository()
    classification = StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=dict(
            _strategy_autostart_config(
                operator_public_id="",
                wallet_public_id="wallet-paper",
                exchange="paper",
            ).parameters
        ),
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=[],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.treat_as_strategy is True
    assert scope.operator_public_id == ""
    assert scope.wallet_public_id == "wallet-paper"
    assert repository.active_lookup_count == 0
    assert repository.operator_lookup_count == 0


def _label_classification(
    *,
    operator_public_id: str,
    wallet_public_id: str = "wallet-explicit",
    exchange: str = "paper",
) -> StrategyProcessClassification:
    """Build a strategy classification for label-resolution tests."""
    return StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=dict(
            _strategy_autostart_config(
                operator_public_id=operator_public_id,
                wallet_public_id=wallet_public_id,
                exchange=exchange,
            ).parameters
        ),
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
    )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_resolves_operator_and_wallet_labels() -> None:
    """A label: operator and wallet both resolve to canonical public IDs.

    Given: Paper strategy params pinning both scope fields by label with
        decoy rows carrying other labels,
    When: The resolver runs against a matching active catalogue,
    Then: Each reference resolves to its single active public ID and the
        wallet lookup is scoped to the resolved operator, not the label.
    """
    repository = _WalletLookupRepository(
        operator_wallets=[
            _wallet_row("wallet-uuid", is_paper=True, label="paper"),
            _wallet_row("wallet-decoy", is_paper=True, label="other"),
        ],
        active_operators=[
            _operator_row("op-uuid", label="desk"),
            _operator_row("op-other", label="other"),
        ],
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=_label_classification(
            operator_public_id="label:desk",
            wallet_public_id="label:paper",
        ),
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.operator_public_id == "op-uuid"
    assert scope.wallet_public_id == "wallet-uuid"
    assert repository.operator_public_ids == ["op-uuid"]


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_operator_label_with_explicit_wallet() -> None:
    """An operator label resolves while a non-label wallet passes through.

    Given: An operator pinned by label alongside an explicit wallet ID,
    When: The resolver runs,
    Then: The operator resolves and the explicit wallet is used unchanged.
    """
    repository = _WalletLookupRepository(active_operators=[_operator_row("op-uuid", label="desk")])
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=_label_classification(
            operator_public_id="label:desk",
            wallet_public_id="wallet-explicit",
        ),
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.operator_public_id == "op-uuid"
    assert scope.wallet_public_id == "wallet-explicit"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_operator_label_unresolved() -> None:
    """An operator label with no active match fails closed.

    Given: An operator label absent from the active catalogue,
    When: The resolver runs,
    Then: It raises rather than launching unscoped.
    """
    repository = _WalletLookupRepository(active_operators=[_operator_row("op-uuid", label="desk")])
    unmatched_operator_classification = _label_classification(operator_public_id="label:missing")
    with pytest.raises(StrategyLabelUnresolvedError):
        await resolve_classified_strategy_scope(
            repository,
            classification=unmatched_operator_classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_operator_label_ambiguous() -> None:
    """An operator label matching multiple active rows fails closed.

    Given: Two active operators sharing a label,
    When: The resolver runs on that label,
    Then: It raises rather than picking one arbitrarily.
    """
    repository = _WalletLookupRepository(
        active_operators=[
            _operator_row("op-a", label="desk"),
            _operator_row("op-b", label="desk"),
        ]
    )
    ambiguous_operator_classification = _label_classification(operator_public_id="label:desk")
    with pytest.raises(StrategyLabelAmbiguousError):
        await resolve_classified_strategy_scope(
            repository,
            classification=ambiguous_operator_classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_operator_label_blank_rejected() -> None:
    """A blank operator label reference is rejected before any lookup.

    Given: An operator reference that is empty after the prefix,
    When: The resolver runs,
    Then: It raises the invalid-label error without touching the catalogue.
    """
    repository = _WalletLookupRepository()
    blank_operator_classification = _label_classification(operator_public_id="label:   ")
    with pytest.raises(StrategyLabelInvalidError):
        await resolve_classified_strategy_scope(
            repository,
            classification=blank_operator_classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )
    assert repository.operator_catalogue_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_operator_label_out_of_principal_scope() -> None:
    """An operator label outside caller scope resolves to nothing.

    Given: An operator whose label matches but whose ID is outside the
        caller's operator memberships,
    When: The resolver runs with a principal scope,
    Then: It fails closed rather than resolving across scope.
    """
    repository = _WalletLookupRepository(active_operators=[_operator_row("op-uuid", label="desk")])
    out_of_scope_operator_classification = _label_classification(operator_public_id="label:desk")
    with pytest.raises(StrategyLabelUnresolvedError):
        await resolve_classified_strategy_scope(
            repository,
            classification=out_of_scope_operator_classification,
            principal_operator_public_ids=["other-op"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_wallet_label_mode_filtered() -> None:
    """A wallet label matching only a wrong-mode wallet fails closed.

    Given: A paper strategy whose wallet label matches only a live wallet,
    When: The resolver applies the paper/live mode filter,
    Then: It fails closed rather than binding the wrong-mode wallet.
    """
    repository = _WalletLookupRepository(
        operator_wallets=[_wallet_row("wallet-live", is_paper=False, label="shared")],
        active_operators=[_operator_row("op-uuid", label="desk")],
    )
    wrong_mode_wallet_classification = _label_classification(
        operator_public_id="label:desk",
        wallet_public_id="label:shared",
    )
    with pytest.raises(StrategyLabelUnresolvedError):
        await resolve_classified_strategy_scope(
            repository,
            classification=wrong_mode_wallet_classification,
            principal_operator_public_ids=["op-uuid"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_wallet_label_admin_catalogue() -> None:
    """A wallet label with no operator resolves via the admin catalogue.

    Given: A paper strategy with no operator pinning a wallet by label,
    When: The resolver runs,
    Then: It resolves the label against the active wallet catalogue.
    """
    repository = _WalletLookupRepository(
        active_wallets=[_wallet_row("wallet-uuid", is_paper=True, label="paper")]
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=_label_classification(
            operator_public_id="",
            wallet_public_id="label:paper",
        ),
        principal_operator_public_ids=[],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.wallet_public_id == "wallet-uuid"
    assert repository.active_lookup_count == 1
    assert repository.operator_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_wallet_label_ambiguous() -> None:
    """A wallet label matching multiple active wallets fails closed.

    Given: Two active paper wallets sharing a label,
    When: The resolver runs on that label,
    Then: It raises rather than picking one arbitrarily.
    """
    repository = _WalletLookupRepository(
        active_wallets=[
            _wallet_row("wallet-a", is_paper=True, label="paper"),
            _wallet_row("wallet-b", is_paper=True, label="paper"),
        ]
    )
    ambiguous_wallet_classification = _label_classification(
        operator_public_id="",
        wallet_public_id="label:paper",
    )
    with pytest.raises(StrategyLabelAmbiguousError):
        await resolve_classified_strategy_scope(
            repository,
            classification=ambiguous_wallet_classification,
            principal_operator_public_ids=[],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_wallet_label_blank_rejected() -> None:
    """A blank wallet label reference is rejected before any lookup.

    Given: A wallet reference that is empty after the prefix,
    When: The resolver runs,
    Then: It raises the invalid-label error without touching the catalogue.
    """
    repository = _WalletLookupRepository()
    blank_wallet_classification = _label_classification(
        operator_public_id="",
        wallet_public_id="label:",
    )
    with pytest.raises(StrategyLabelInvalidError):
        await resolve_classified_strategy_scope(
            repository,
            classification=blank_wallet_classification,
            principal_operator_public_ids=[],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )
    assert repository.active_lookup_count == 0


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_non_label_values_pass_through() -> None:
    """Non-label scope values bypass resolution entirely.

    Given: Explicit non-label operator and wallet IDs,
    When: The resolver runs,
    Then: Both pass through unchanged and no catalogue lookup happens.
    """
    repository = _WalletLookupRepository()
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=_label_classification(
            operator_public_id="op-uuid",
            wallet_public_id="wallet-explicit",
        ),
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.operator_public_id == "op-uuid"
    assert scope.wallet_public_id == "wallet-explicit"
    assert repository.operator_catalogue_lookup_count == 0
    assert repository.active_lookup_count == 0


def test_reference_identity_params_for_registry_name_reads_registered_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registered scoped strategy exposes its nested reference metadata.

    Given: a registered process declaring a user reference param,
    When: looking its reference-identity params up by registry name,
    Then: the declared ``{param: kind}`` mapping is returned.
    """
    entry = MagicMock(
        role=ProcessRoleEnum.STRATEGY,
        class_path="snapper.fake.StrategyProcess",
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: {"scoped_strat": entry},
    )
    assert reference_identity_params_for_registry_name("scoped_strat") == {
        "ai_review_user_public_id": "user"
    }


def test_reference_identity_params_for_registry_name_empty_for_unknown_or_none() -> None:
    """Unknown, empty, and None registry names all resolve to no metadata.

    Given: a name absent from the registry, the empty string, and None,
    When: looking their reference-identity params up,
    Then: each returns an empty mapping (fail-safe passthrough).
    """
    assert reference_identity_params_for_registry_name("no_such_process") == {}
    assert reference_identity_params_for_registry_name("") == {}
    assert reference_identity_params_for_registry_name(None) == {}


def test_classify_strategy_process_attaches_reference_identity_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registry name attaches the strategy's declared nested references.

    Given: strategy-shaped params classified with a registry name whose
        process declares a user reference param,
    When: the classifier runs,
    Then: the classification carries the declared reference-identity params.
    """
    entry = MagicMock(
        role=ProcessRoleEnum.STRATEGY,
        class_path="snapper.fake.StrategyProcess",
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: {"scoped_strat": entry},
    )
    classification = classify_strategy_process(
        raw_role="strategy",
        class_path="snapper.fake.StrategyProcess",
        raw_parameters={"inputs": ["candles.BTC-USD"], "outputs": ["orders.BTC-USD"]},
        registry_context=StrategyProcessRegistryContext(registry_name="scoped_strat"),
    )
    assert classification.reference_identity_params == {"ai_review_user_public_id": "user"}


def test_classify_strategy_process_without_registry_name_has_empty_reference_params() -> None:
    """Omitting the registry name leaves the nested references empty.

    Given: strategy-shaped params classified without a registry name,
    When: the classifier runs,
    Then: the classification carries no reference-identity params.
    """
    classification = classify_strategy_process(
        raw_role="strategy",
        class_path="snapper.fake.StrategyProcess",
        raw_parameters={"inputs": ["candles.BTC-USD"], "outputs": ["orders.BTC-USD"]},
    )
    assert classification.reference_identity_params == {}


def _nested_ref_classification(
    *,
    operator_public_id: str,
    params: JsonObject,
    reference_identity_params: dict[str, str],
    wallet_public_id: str = "wallet-explicit",
    exchange: str = "paper",
) -> StrategyProcessClassification:
    """Build a strategy classification carrying nested reference params."""
    parameters = dict(
        _strategy_autostart_config(
            operator_public_id=operator_public_id,
            wallet_public_id=wallet_public_id,
            exchange=exchange,
        ).parameters
    )
    parameters["params"] = params
    return StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=parameters,
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
        reference_identity_params=reference_identity_params,
    )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_resolves_nested_user_label() -> None:
    """A nested user label resolves to the member user's public id.

    Given: a strategy pinning ``ai_review_user_public_id`` by username whose
        user holds a membership on the resolved operator,
    When: the resolver runs,
    Then: the nested param is rewritten to the resolved user public id and
        the original classification's params are left untouched.
    """
    repository = _WalletLookupRepository(
        active_users={"alice": "user-alice"},
        memberships={"user-alice": ["op-uuid"]},
    )
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"ai_review_user_public_id": "label:alice"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.parameters is not None
    resolved_params = scope.parameters["params"]
    assert isinstance(resolved_params, dict)
    assert resolved_params["ai_review_user_public_id"] == "user-alice"
    assert classification.parameters is not None
    original_params = classification.parameters["params"]
    assert isinstance(original_params, dict)
    assert original_params["ai_review_user_public_id"] == "label:alice"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_user_label_unknown_fails_closed() -> None:
    """An unknown nested username fails closed.

    Given: a nested user label whose username is absent from the catalogue,
    When: the resolver runs,
    Then: it raises rather than launching with an unresolved reference.
    """
    repository = _WalletLookupRepository(active_users={}, memberships={})
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"ai_review_user_public_id": "label:ghost"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    with pytest.raises(StrategyLabelUnresolvedError):
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=["op-uuid"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_user_label_non_member_fails_closed() -> (
    None
):
    """A nested user outside the resolved operator's members fails closed.

    Given: a resolvable username whose only membership is on another operator,
    When: the resolver runs against the strategy's operator,
    Then: it raises so a strategy can never bind an out-of-operator user.
    """
    repository = _WalletLookupRepository(
        active_users={"alice": "user-alice"},
        memberships={"user-alice": ["op-other"]},
    )
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"ai_review_user_public_id": "label:alice"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    with pytest.raises(StrategyLabelUnresolvedError):
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=["op-uuid"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_user_label_without_operator_fails_closed() -> (
    None
):
    """A nested user label with no resolved operator fails closed.

    Given: a paper strategy with no operator resolving its wallet via the
        admin catalogue and a nested user label,
    When: the resolver reaches the nested step with an empty operator,
    Then: it refuses to resolve the user without an operator to scope it.
    """
    repository = _WalletLookupRepository(
        active_wallets=[_wallet_row("wallet-paper", is_paper=True)],
        active_users={"alice": "user-alice"},
        memberships={"user-alice": ["op-uuid"]},
    )
    classification = _nested_ref_classification(
        operator_public_id="",
        wallet_public_id="",
        params={"ai_review_user_public_id": "label:alice"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    with pytest.raises(StrategyLabelUnresolvedError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=True,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=True,
        )
    assert "without a resolved operator" in exc_info.value.detail


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_user_label_blank_rejected() -> None:
    """A blank nested user label is rejected before any lookup.

    Given: a nested user reference that is empty after the label prefix,
    When: the resolver runs,
    Then: it raises the invalid-label error without querying the catalogue.
    """
    repository = _WalletLookupRepository(active_users={"alice": "user-alice"})
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"ai_review_user_public_id": "label:   "},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    with pytest.raises(StrategyLabelInvalidError):
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=["op-uuid"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_non_label_value_passes_through() -> None:
    """A nested non-label identity value is left untouched.

    Given: a nested user param already holding a canonical id (no prefix),
    When: the resolver runs,
    Then: the value passes through and no user lookup happens.
    """
    repository = _WalletLookupRepository(active_users={"alice": "user-alice"})
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"ai_review_user_public_id": "user-explicit"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.parameters is not None
    resolved_params = scope.parameters["params"]
    assert isinstance(resolved_params, dict)
    assert resolved_params["ai_review_user_public_id"] == "user-explicit"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_params_missing_is_noop() -> None:
    """A declared reference with no nested ``params`` dict is a safe no-op.

    Given: a classification declaring a user reference but carrying no
        nested ``params`` mapping,
    When: the resolver runs,
    Then: it returns the resolved scope without raising or mutating params.
    """
    repository = _WalletLookupRepository(active_users={"alice": "user-alice"})
    parameters = dict(
        _strategy_autostart_config(
            operator_public_id="op-uuid",
            wallet_public_id="wallet-explicit",
            exchange="paper",
        ).parameters
    )
    classification = StrategyProcessClassification(
        treat_as_strategy=True,
        parameters=parameters,
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.operator_public_id == "op-uuid"
    assert scope.parameters is not None
    assert "params" not in scope.parameters


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_unknown_kind_rejected() -> None:
    """A declared reference of an unknown kind fails closed.

    Given: a nested reference whose declared kind is neither user, operator,
        nor wallet,
    When: the resolver reaches the nested step with a label value,
    Then: it raises the invalid-label error rather than skipping the ref.
    """
    repository = _WalletLookupRepository()
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"mystery_public_id": "label:whatever"},
        reference_identity_params={"mystery_public_id": "bogus"},
    )
    with pytest.raises(StrategyLabelInvalidError):
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=["op-uuid"],
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=False,
        )


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_operator_kind_reuses_operator_resolver() -> (
    None
):
    """A nested operator-kind reference reuses the operator-label resolver.

    Given: a nested reference declared as an operator kind pinned by label,
    When: the resolver runs against a matching operator catalogue,
    Then: the nested value resolves to the operator public id.
    """
    repository = _WalletLookupRepository(active_operators=[_operator_row("op-desk", label="desk")])
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"delegate_operator_public_id": "label:desk"},
        reference_identity_params={"delegate_operator_public_id": "operator"},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.parameters is not None
    resolved_params = scope.parameters["params"]
    assert isinstance(resolved_params, dict)
    assert resolved_params["delegate_operator_public_id"] == "op-desk"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_nested_wallet_kind_reuses_wallet_resolver() -> (
    None
):
    """A nested wallet-kind reference reuses the wallet-label resolver.

    Given: a nested reference declared as a wallet kind pinned by label,
    When: the resolver runs against the resolved operator's wallet catalogue,
    Then: the nested value resolves to the mode-matched wallet public id.
    """
    repository = _WalletLookupRepository(
        operator_wallets=[_wallet_row("wallet-mm", is_paper=True, label="mm")]
    )
    classification = _nested_ref_classification(
        operator_public_id="op-uuid",
        params={"maker_wallet_public_id": "label:mm"},
        reference_identity_params={"maker_wallet_public_id": "wallet"},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=["op-uuid"],
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.parameters is not None
    resolved_params = scope.parameters["params"]
    assert isinstance(resolved_params, dict)
    assert resolved_params["maker_wallet_public_id"] == "wallet-mm"


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_unscoped_paper_user_ref_fails_closed() -> None:
    """A nested user label on the unscoped-paper early return fails closed.

    Given: a paper strategy with no operator and no wallet taking the
        unscoped-paper early return, plus a nested user label,
    When: the resolver runs,
    Then: the nested step still runs before returning and refuses the
        user reference for want of a resolved operator, rather than
        deferring an unresolved label to the strategy constructor.
    """
    repository = _WalletLookupRepository(
        active_users={"alice": "user-alice"},
        memberships={"user-alice": ["op-uuid"]},
    )
    classification = _nested_ref_classification(
        operator_public_id="",
        wallet_public_id="",
        params={"ai_review_user_public_id": "label:alice"},
        reference_identity_params={"ai_review_user_public_id": "user"},
    )
    with pytest.raises(StrategyLabelUnresolvedError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=True,
            require_operator_for_explicit_wallet=False,
        )
    assert "without a resolved operator" in exc_info.value.detail


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_unscoped_paper_no_refs_returns_scope() -> None:
    """The unscoped-paper early return still returns when no refs are declared.

    Given: a paper strategy with no operator, no wallet, and no declared
        nested references,
    When: the resolver takes the unscoped-paper early return,
    Then: the no-op nested step passes and the empty-operator scope returns.
    """
    repository = _WalletLookupRepository()
    classification = _nested_ref_classification(
        operator_public_id="",
        wallet_public_id="",
        params={"ai_review_user_public_id": ""},
        reference_identity_params={},
    )
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=True,
        require_operator_for_explicit_wallet=False,
    )
    assert scope.treat_as_strategy is True
    assert scope.operator_public_id == ""
    assert scope.wallet_public_id == ""


@pytest.mark.asyncio
async def test_resolve_classified_strategy_scope_unscoped_paper_wallet_ref_fails_closed() -> None:
    """A nested wallet/operator label also fails closed with no operator.

    Given: an unscoped-paper strategy declaring a nested WALLET reference by
        label but no resolved operator,
    When: the resolver takes the unscoped-paper early return,
    Then: it refuses to resolve the wallet reference unscoped rather than
        binding an arbitrary active paper wallet through params.
    """
    repository = _WalletLookupRepository(
        active_wallets=[_wallet_row("wallet-any", is_paper=True, label="mm")]
    )
    classification = _nested_ref_classification(
        operator_public_id="",
        wallet_public_id="",
        params={"maker_wallet_public_id": "label:mm"},
        reference_identity_params={"maker_wallet_public_id": "wallet"},
    )
    with pytest.raises(StrategyLabelUnresolvedError) as exc_info:
        await resolve_classified_strategy_scope(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=True,
            require_operator_for_explicit_wallet=False,
        )
    assert "without a resolved operator" in exc_info.value.detail


@pytest.mark.asyncio
async def test_resolve_strategy_process_scope_classifies_non_strategy() -> None:
    """Classify-and-resolve returns an empty scope for non-strategies.

    Given: A persisted process role that is not a strategy,
    When: The classify-and-resolve helper runs,
    Then: It returns an empty scope without binding any wallet.
    """
    scope = await resolve_strategy_process_scope(
        _WalletLookupRepository(),
        raw_role=ProcessRoleEnum.CORE,
        class_path="",
        raw_parameters={"exchange": "kraken"},
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=True,
    )
    assert scope.treat_as_strategy is False
    assert scope.parameters is None
    assert scope.operator_public_id == ""
    assert scope.wallet_public_id == ""
    assert scope.mode is None


def _stub_run_tracking(factory: ProcessLauncherService) -> None:
    cast(Any, factory)._create_process_run_record = mock.AsyncMock(return_value="test-run-id")
    cast(Any, factory)._update_process_run_record = mock.AsyncMock(return_value=None)
    cast(Any, factory)._run_recorder.update_run_record = mock.AsyncMock(return_value=None)


class SyncProcess:
    """Helper class for testing synchronous process start."""

    def __init__(self, tracker: list[str]) -> None:
        """Initialize with tracker list for recording invocations."""
        self.tracker = tracker

    def start(self) -> None:
        """Record sync invocation to tracker."""
        self.tracker.append("sync")


class AsyncProcess:
    """Helper class for testing async process start with delay."""

    def __init__(self, tracker: list[str]) -> None:
        """Initialize with tracker list for recording invocations."""
        self.tracker = tracker

    async def start(self) -> None:
        """Record async invocation and sleep to simulate long-running task."""
        self.tracker.append("async")
        await asyncio.sleep(10)


class FailingAsyncProcess:
    """Helper class for testing async process that fails after delay."""

    def __init__(self, tracker: list[str]) -> None:
        """Initialize with tracker list for recording invocations."""
        self.tracker = tracker

    async def start(self) -> None:
        """Record invocation, delay, then raise RuntimeError."""
        self.tracker.append("failing")
        await asyncio.sleep(0.2)
        raise RuntimeError("boom")


class ImmediateFailAsyncProcess:
    """Helper class for testing async process that fails immediately."""

    def __init__(self, tracker: list[str]) -> None:
        """Initialize with tracker list for recording invocations."""
        self.tracker = tracker

    async def start(self) -> None:
        """Record invocation and immediately raise RuntimeError."""
        self.tracker.append("fail")
        raise RuntimeError("boom-immediate")


class _DummyResult:
    """Test dummy for SQLAlchemy result."""

    def __init__(self, setting: Setting | list[Setting] | None) -> None:
        self.setting = setting

    def scalar_one_or_none(self) -> Setting | None:
        if isinstance(self.setting, list):
            return self.setting[0] if self.setting else None
        return self.setting

    def scalars(self) -> _DummyResult:
        return self

    def all(self) -> list[Setting]:
        if self.setting is None:
            return []
        if isinstance(self.setting, list):
            return self.setting
        return [self.setting]

    def first(self) -> Setting | None:
        """Return the first result or None."""
        if self.setting is None:
            return None
        if isinstance(self.setting, list):
            return self.setting[0] if self.setting else None
        return self.setting


class _DummySession:
    """Test dummy for async database session."""

    def __init__(self, setting: Setting | list[Setting] | None) -> None:
        self.setting = setting
        self.commit_called = False
        self.added: list[Any] = []

    async def __aenter__(self) -> _DummySession:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False

    async def execute(self, _stmt: Any) -> _DummyResult:
        return _DummyResult(self.setting)

    async def commit(self) -> None:
        self.commit_called = True

    def add(self, _item: Any) -> None:
        self.added.append(_item)


class _DummyRepository:
    """Test dummy for database repository."""

    def __init__(self, setting: Setting | list[Setting] | None) -> None:
        self.setting = setting
        self.last_session: _DummySession | None = None

    def session(self) -> contextlib.AbstractAsyncContextManager[_DummySession]:
        self.last_session = _DummySession(self.setting)
        return self.last_session


class _RunsResult:
    """Test stub for process runs result."""

    def __init__(self, runs: list[Any]) -> None:
        self.runs = runs

    def scalars(self) -> _RunsResult:
        return self

    def all(self) -> list[Any]:
        return self.runs


class _RunsSession:
    """Test stub for process runs session."""

    def __init__(self, runs: list[Any]) -> None:
        self.runs = runs
        self.committed = False

    async def __aenter__(self) -> _RunsSession:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False

    async def execute(self, _stmt: Any) -> _RunsResult:
        return _RunsResult(self.runs)

    async def commit(self) -> None:
        self.committed = True

    def add(self, _item: Any) -> None:
        return None


class _RunsRepository:
    """Test stub for process runs repository."""

    def __init__(self, runs: list[Any]) -> None:
        self.runs = runs
        self.last_session: _RunsSession | None = None

    def session(self) -> contextlib.AbstractAsyncContextManager[_RunsSession]:
        self.last_session = _RunsSession(self.runs)
        return self.last_session


@pytest.mark.asyncio
async def test_start_process_process_mode_filters_parameters() -> None:
    """Verify process mode spawns via ProcessSpawner with filtered parameters.

    Given: ProcessConfig with mode='process' and parameters.
    When: start_process is called.
    Then: ProcessSpawner.spawn called with parameters, process tracked.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    spawn_mock = spawner_mock.spawn
    spawn_mock.return_value = SimpleNamespace(pid=1234)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    config = ProcessConfigModel(
        name="os_process",
        enabled=True,
        mode="process",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={"keep": "value"},
    )
    await factory.start_process(config)
    spawn_mock.assert_called_once_with(
        name="os_process",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={"keep": "value"},
        template_name=None,
        role=ProcessRoleEnum.CORE,
    )
    assert factory.started_processes["os_process"].pid == 1234
    assert factory.process_tasks == {}
    assert factory.active_runs["os_process"] == "test-run-id"


@pytest.mark.asyncio
async def test_start_process_tracks_trusted_effective_strategy_role(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct starts carry a registry-strengthened role through runtime state.

    Given: A persisted CORE self-claim whose exact registered class is STRATEGY.
    When: The lock-free start primitive launches it as a subprocess.
    Then: Spawn metadata, watchdog state, and strategy snapshot selection use STRATEGY.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    spawner_mock.spawn.return_value = SimpleNamespace(pid=1234)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    factory._emit_summary_snapshot = AsyncMock()
    factory._emit_strategy_list_snapshot = AsyncMock()
    config = ProcessConfigModel(
        name="runtime_strategy",
        enabled=True,
        mode="process",
        class_path=f"{SyncProcess.__module__}.SyncProcess",
        method="start",
        parameters={},
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("strategy",),
    )
    registry = {
        config.name: ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path=config.class_path,
            method=config.method,
            description="runtime role test",
            priority=50,
            lifecycle=config.lifecycle,
            role=ProcessRoleEnum.STRATEGY,
            tags=config.tags,
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode=config.mode,
        )
    }
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: registry,
    )

    await factory.start_process(config)

    assert config.role is ProcessRoleEnum.CORE
    assert factory.process_roles[config.name] is ProcessRoleEnum.STRATEGY
    assert factory._restart_configs[config.name].role is ProcessRoleEnum.STRATEGY
    spawner_mock.spawn.assert_called_once_with(
        name=config.name,
        class_path=config.class_path,
        method=config.method,
        parameters={},
        template_name=None,
        role=ProcessRoleEnum.STRATEGY,
    )
    factory._emit_strategy_list_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_process_async_method_creates_task() -> None:
    """Verify async method creates tracked asyncio task.

    Given: ProcessConfig with async start method.
    When: start_process is called.
    Then: Task created, tracked in process_tasks, instance stored.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    tracker: list[str] = []
    config = ProcessConfigModel(
        name="async_proc",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.AsyncProcess",
        method="start",
        parameters=cast(JsonObject, {"tracker": tracker}),
    )
    await factory.start_process(config)
    assert tracker == ["async"]
    assert "async_proc" in factory.process_tasks
    task = factory.process_tasks["async_proc"]
    assert isinstance(task, asyncio.Task)
    assert not task.cancelled()
    assert factory.started_processes["async_proc"].tracker is tracker
    assert factory.active_runs["async_proc"] == "test-run-id"
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_start_process_sync_method_uses_executor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync method runs in executor without blocking event loop.

    Given: ProcessConfig with sync start method and mode='thread'.
    When: start_process is called.
    Then: Method runs via the executor and finished tracking is cleaned.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    tracker: list[str] = []
    config = ProcessConfigModel(
        name="sync_proc",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters=cast(JsonObject, {"tracker": tracker}),
    )

    class DummyLoop:
        def __init__(self) -> None:
            self.called = False

        async def run_in_executor(self, _executor: Any, func: Any) -> None:
            self.called = True
            func()

    dummy_loop = DummyLoop()
    monkeypatch.setattr(asyncio, "get_event_loop", lambda: dummy_loop)
    await factory.start_process(config)
    assert tracker == ["sync"]
    assert dummy_loop.called
    assert "sync_proc" not in factory.started_processes
    assert "sync_proc" not in factory.process_tasks
    assert "sync_proc" not in factory.active_runs


@pytest.mark.asyncio
async def test_start_process_async_failure_cleans_up() -> None:
    """Verify async process failure triggers cleanup of all tracking.

    Given: Async process that fails after short delay.
    When: start_process is called and process fails.
    Then: Process removed from all tracking dicts.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    tracker: list[str] = []
    config = ProcessConfigModel(
        name="failing_proc",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.FailingAsyncProcess",
        method="start",
        parameters=cast(JsonObject, {"tracker": tracker}),
    )
    await factory.start_process(config)
    for _ in range(20):
        if "failing_proc" not in factory.process_tasks:
            break
        await asyncio.sleep(0.01)
    for _ in range(20):
        if "failing_proc" not in factory.started_processes:
            break
        await asyncio.sleep(0.01)
    assert tracker == ["failing"]
    assert "failing_proc" not in factory.started_processes
    assert "failing_proc" not in factory.process_tasks
    assert "failing_proc" not in factory.process_lifecycles
    assert "failing_proc" not in factory.active_runs


@pytest.mark.asyncio
async def test_start_process_by_name_handles_missing_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify error returned when process setting not in database.

    Given: Repository returns None for setting lookup.
    When: start_process_by_name is called.
    Then: Returns status 'error' with 'not found' message.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    repo = _DummyRepository(None)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    result = await factory.start_process_by_name(
        "nonexistent",
        expected_attestation=ProcessStartAttestation(
            exists=True,
            configuration_digest="authorized-digest",
            treat_as_strategy=False,
            class_path="test.Process",
            method="start",
            template=None,
        ),
    )
    assert result.status == "error"
    assert "not found" in result.message


@pytest.mark.asyncio
async def test_start_process_by_name_when_already_running() -> None:
    """Verify already_running status when process exists in started_processes.

    Given: Process already in started_processes dict.
    When: start_process_by_name is called.
    Then: Returns status 'already_running'.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.started_processes["worker"] = SimpleNamespace()
    result = await factory.start_process_by_name("worker")
    assert result.status == "already_running"


@pytest.mark.asyncio
async def test_start_process_by_name_reports_start_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify start_process exception is caught and reported as error.

    Given: Valid config but start_process raises RuntimeError.
    When: start_process_by_name is called.
    Then: Returns status 'error' with error message.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory).start_process = mock.AsyncMock(side_effect=RuntimeError("boom"))
    raw_config = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
    }
    setting = Setting(
        key="process_worker", value=json.dumps(raw_config), session_id="test-session", sequence_id=1
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes",
        lambda: {
            "drop_tags": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        },
    )
    result = await factory.start_process_by_name("worker")
    assert result.status == "error"
    assert "Failed to start process 'worker'" in result.message


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "invalid_value"),
    [
        ("class", ""),
        ("parameters", [["injected", 7]]),
    ],
)
async def test_start_process_by_name_rejects_raw_stop_only_snapshot_before_mutation(
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    invalid_value: object,
) -> None:
    """A damaged disabled row cannot launch through a trusted registry fallback.

    Given: A disabled persisted row with a malformed launch field.
    When: A manual start requests its trusted registry name.
    Then: Launch is rejected without mutating lifecycle state.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    start_mock = mock.AsyncMock()
    cancel_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    monkeypatch.setattr(factory, "_cancel_pending_restart", cancel_mock)
    raw_config = {
        "enabled": False,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "method": "start",
        "parameters": {},
    }
    raw_config[field] = invalid_value
    setting = Setting(
        key="process_registered_worker",
        value=json.dumps(raw_config),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    entry = ProcessRegistryEntry(
        class_ref=SyncProcess,
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        description="registered test process",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
    monkeypatch.setattr(
        launcher_module,
        "get_registered_processes",
        lambda: {setting.key.removeprefix("process_"): entry},
    )
    factory._terminal_no_restart_generation["registered_worker"] = "terminal-generation"
    factory._desired_state["registered_worker"] = _DesiredState.STOPPED

    result = await factory.start_process_by_name("registered_worker", mode="process")

    assert result.status == "error"
    assert "damaged disabled configuration" in result.message
    start_mock.assert_not_awaited()
    cancel_mock.assert_not_awaited()
    assert factory._terminal_no_restart_generation["registered_worker"] == "terminal-generation"
    assert factory._desired_state["registered_worker"] is _DesiredState.STOPPED


@pytest.mark.asyncio
async def test_start_process_by_name_one_shot_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify one_shot lifecycle returns 'executed successfully' message.

    Given: Process config with lifecycle=one_shot.
    When: start_process_by_name is called.
    Then: Returns success with 'executed successfully' message.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory).start_process = mock.AsyncMock()
    raw_config = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "lifecycle": ProcessLifecycleEnum.ONE_SHOT.value,
    }
    setting = Setting(
        key="process_once", value=json.dumps(raw_config), session_id="test-session", sequence_id=1
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name(
        "once",
        expected_attestation=ProcessStartAttestation(
            exists=True,
            configuration_digest=process_configuration_digest(setting.value),
            treat_as_strategy=False,
            class_path=raw_config["class"],
            method="start",
            template=None,
        ),
    )
    assert result.status == "success"
    assert "executed successfully" in result.message
    cast(mock.AsyncMock, factory.start_process).assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "raced_value"),
    [
        ("class", "test.OtherProcess"),
        ("method", "stop"),
        ("mode", "process"),
        ("parameters", {"changed": True}),
        ("role", "task"),
        ("tags", ["market-data", "publisher"]),
        ("template", "other-template"),
    ],
)
async def test_start_process_by_name_rejects_exact_snapshot_change(
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    raced_value: object,
) -> None:
    """Every persisted launch-field race is refused without lifecycle mutation.

    Given: An authorized process snapshot and a changed persisted launch field.
    When: The process start re-attests the exact configuration.
    Then: It rejects the race without starting or changing lifecycle markers.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    start_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    authorized_config: dict[str, object] = {
        "enabled": True,
        "mode": "thread",
        "class": "test.Process",
        "method": "start",
        "parameters": {},
        "role": "core",
        "tags": [],
        "template": None,
    }
    raced_config = dict(authorized_config)
    raced_config[field] = raced_value
    setting = Setting(
        key="process_worker",
        value=json.dumps(raced_config),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
    factory._terminal_no_restart_generation["worker"] = "terminal-generation"
    factory._desired_state["worker"] = _DesiredState.STOPPED

    result = await factory.start_process_by_name(
        "worker",
        expected_attestation=ProcessStartAttestation(
            exists=True,
            configuration_digest=process_configuration_digest(json.dumps(authorized_config)),
            treat_as_strategy=False,
            class_path="test.Process",
            method="start",
            template=None,
        ),
    )

    assert result.status == "error"
    assert "configuration changed after authorization" in result.message
    start_mock.assert_not_awaited()
    assert factory._terminal_no_restart_generation["worker"] == "terminal-generation"
    assert factory._desired_state["worker"] is _DesiredState.STOPPED


@pytest.mark.asyncio
async def test_start_process_by_name_rejects_absent_snapshot_when_row_appears(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absent preflight cannot authorize a process row created before launch.

    Given: Authorization for an absent row that appears before dispatch.
    When: The manual start rechecks the persisted setting.
    Then: It rejects the changed configuration without starting the process.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    start_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    setting = Setting(
        key="process_worker",
        value="{malformed-after-preflight",
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
    factory._terminal_no_restart_generation["worker"] = "terminal-generation"

    result = await factory.start_process_by_name(
        "worker",
        expected_attestation=ProcessStartAttestation(
            exists=False,
            configuration_digest=None,
            treat_as_strategy=False,
            class_path=None,
            method=None,
            template=None,
        ),
    )

    assert result.status == "error"
    assert "configuration changed after authorization" in result.message
    start_mock.assert_not_awaited()
    assert factory._terminal_no_restart_generation["worker"] == "terminal-generation"


@pytest.mark.asyncio
async def test_executor_start_rechecks_reserved_setting_before_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raced persisted executor identity blocks synthetic dispatch.

    Given: An absent synthetic executor attestation and a newly persisted collision.
    When: The executor start rechecks the reserved setting.
    Then: It rejects dispatch without changing terminal state.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    dispatch_mock = mock.AsyncMock()
    monkeypatch.setattr(
        factory,
        "_start_per_wallet_instance_by_name_unchecked",
        dispatch_mock,
    )
    name = "executor_kraken_w0000000000a1"
    setting = Setting(
        key=f"process_{name}",
        value='["malformed-shape"]',
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
    factory._terminal_no_restart_generation[name] = "terminal-generation"

    result = await factory.start_process_by_name(
        name,
        expected_attestation=ProcessStartAttestation(
            exists=False,
            configuration_digest=None,
            treat_as_strategy=False,
            class_path=None,
            method=None,
            template=None,
        ),
    )

    assert result.status == "error"
    assert "configuration changed after authorization" in result.message
    dispatch_mock.assert_not_awaited()
    assert factory._terminal_no_restart_generation[name] == "terminal-generation"


@pytest.mark.asyncio
async def test_executor_start_without_attestation_rejects_persisted_collision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trusted internal callers cannot bypass the reserved-setting collision.

    Given: A synthetic executor name with a persisted setting collision.
    When: An internal caller starts it without an external attestation.
    Then: The reserved identity is rejected before synthetic dispatch.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    dispatch_mock = mock.AsyncMock()
    monkeypatch.setattr(
        factory,
        "_start_per_wallet_instance_by_name_unchecked",
        dispatch_mock,
    )
    name = "executor_kraken_w0000000000a1"
    setting = Setting(
        key=f"process_{name}",
        value="malformed persisted collision",
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
    factory.started_processes[name] = MagicMock()

    result = await factory.start_process_by_name(name)

    assert result.status == "error"
    assert "synthetic executor identities are reserved" in result.message
    dispatch_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_executor_start_dispatches_after_matching_absent_attestation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unchanged synthetic absence authorizes the per-wallet resolver.

    Given: An absent synthetic executor setting and matching attestation.
    When: The per-wallet instance is started.
    Then: Dispatch reaches the credential-backed resolver exactly once.
    """
    factory = ProcessLauncherService(_create_settings())
    name = "executor_kraken_w0000000000a1"
    dispatch_result = ProcessStartResult(status="success", message="started")
    dispatch_mock = mock.AsyncMock(return_value=dispatch_result)
    monkeypatch.setattr(
        factory,
        "_start_per_wallet_instance_by_name_unchecked",
        dispatch_mock,
    )
    monkeypatch.setattr(
        launcher_module,
        "get_repository",
        lambda _url: _DummyRepository(None),
    )

    result = await factory.start_process_by_name(
        name,
        expected_attestation=ProcessStartAttestation(
            exists=False,
            configuration_digest=None,
            treat_as_strategy=False,
            class_path=None,
            method=None,
            template=None,
        ),
    )

    assert result is dispatch_result
    dispatch_mock.assert_awaited_once_with(
        name,
        mode=None,
        observed_stop_generation=0,
    )


@pytest.mark.asyncio
async def test_executor_start_rejects_non_absent_attestation_when_row_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A persisted authorization cannot be reused for a synthetic instance.

    Given: A persisted-row attestation for an absent synthetic executor name.
    When: The instance start rechecks the setting boundary.
    Then: It rejects the mismatched authorization without dispatch.
    """
    factory = ProcessLauncherService(_create_settings())
    name = "executor_kraken_w0000000000a1"
    dispatch_mock = mock.AsyncMock()
    monkeypatch.setattr(
        factory,
        "_start_per_wallet_instance_by_name_unchecked",
        dispatch_mock,
    )
    monkeypatch.setattr(
        launcher_module,
        "get_repository",
        lambda _url: _DummyRepository(None),
    )

    result = await factory.start_process_by_name(
        name,
        expected_attestation=ProcessStartAttestation(
            exists=True,
            configuration_digest="stale-digest",
            treat_as_strategy=False,
            class_path="test.Stale",
            method="start",
            template=None,
        ),
    )

    assert result.status == "error"
    assert "configuration changed after authorization" in result.message
    dispatch_mock.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "setting_value",
    [
        "not-json{",
        '["not", "an", "object"]',
        "{}",
        '{"class": "test.Process", "mode": "bogus"}',
    ],
)
async def test_start_process_by_name_controls_malformed_object_errors(
    monkeypatch: pytest.MonkeyPatch,
    setting_value: str,
) -> None:
    """Missing required fields and invalid modes return ERROR instead of 500.

    Given: A malformed persisted process configuration object.
    When: The process is started by name.
    Then: A controlled error is returned without invoking the start primitive.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    start_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    setting = Setting(
        key="process_bad",
        value=setting_value,
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)

    result = await factory.start_process_by_name("bad")

    assert result.status == "error"
    assert "invalid persisted configuration" in result.message
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "executor_source",
    ["executor_kraken", "executor_kraken_w0000000000a1"],
)
async def test_start_process_by_name_rejects_legacy_executor_template_clone(
    monkeypatch: pytest.MonkeyPatch,
    executor_source: str,
) -> None:
    """A pre-existing ordinary row cannot execute an executor template.

    Given: An ordinary persisted row cloned from a reserved executor identity.
    When: A manual start resolves its template.
    Then: It is rejected before the process primitive runs.
    """
    factory = ProcessLauncherService(_create_settings())
    start_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    setting = Setting(
        key="process_legacy_clone",
        value=json.dumps(
            {
                "class": "test.Executor",
                "mode": "thread",
                "template": executor_source,
                "parameters": {"wallet_public_id": "wallet-foreign"},
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)

    result = await factory.start_process_by_name("legacy_clone")

    assert result.status == "error"
    assert "executor templates are reserved" in result.message
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_start_process_by_name_rejects_executor_runtime_class_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unregistered ordinary row cannot select an executor class path.

    Given: An ordinary row whose class path matches a registered executor.
    When: A manual start validates the runtime boundary.
    Then: It refuses the credential-backed class before launch.
    """
    factory = ProcessLauncherService(_create_settings())
    start_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)
    entry = ProcessRegistryEntry(
        class_ref=SyncProcess,
        class_path="trusted.KrakenExecutor",
        method="start",
        description="executor",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("executor",),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    registry = {"executor_kraken": entry}
    setting = Setting(
        key="process_legacy_executor",
        value=json.dumps(
            {
                "class": entry.class_path,
                "mode": "thread",
                "parameters": {"wallet_public_id": "wallet-foreign"},
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    monkeypatch.setattr(
        launcher_module,
        "get_repository",
        lambda _url: _DummyRepository(setting),
    )
    monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: registry)
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: registry,
    )

    result = await factory.start_process_by_name("legacy_executor")

    assert result.status == "error"
    assert "credential-backed executor runtime" in result.message
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_in_process_start_rejects_dynamic_executor_class_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolved re-exports and subclasses are checked at the launch boundary.

    Given: An ordinary config resolving to an executor runtime alias.
    When: The in-process launch seam imports the class.
    Then: It rejects the runtime before registering an instance.
    """
    factory = ProcessLauncherService(_create_settings())
    entry = ProcessRegistryEntry(
        class_ref=ProcessSpawnerService,
        class_path="trusted.KrakenExecutor",
        method="start",
        description="executor",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("executor",),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    monkeypatch.setattr(
        launcher_module,
        "get_registered_processes",
        lambda: {"executor_kraken": entry},
    )
    config = ProcessConfigModel(
        name="ordinary",
        enabled=True,
        mode="thread",
        class_path="snapper.application.process_manager.spawner.ProcessSpawnerService",
        method="start",
        parameters={},
    )

    with pytest.raises(ValueError, match="credential-backed executor runtime"):
        await factory._start_in_process(config)

    assert factory.started_processes == {}


@pytest.mark.asyncio
async def test_in_process_start_rejects_synthetic_name_for_ordinary_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The innermost launch seam also rejects a synthetic ordinary runtime.

    Given: A synthetic executor name backed by an ordinary class.
    When: The in-process launch seam validates the config.
    Then: It rejects the mismatch without registering an instance.
    """
    factory = ProcessLauncherService(_create_settings())
    monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
    config = ProcessConfigModel(
        name="executor_kraken_w0000000000a1",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={"tracker": []},
    )

    with pytest.raises(ValueError, match="requires a credential-backed executor runtime"):
        await factory._start_in_process(config)

    assert factory.started_processes == {}


@pytest.mark.asyncio
async def test_start_process_primitive_rejects_ordinary_executor_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lock-free primitive enforces the executor boundary itself.

    Given: An ordinary config using a registered executor runtime.
    When: The low-level start primitive is called directly.
    Then: It rejects the config without creating process or run state.
    """
    factory = ProcessLauncherService(_create_settings())
    entry = ProcessRegistryEntry(
        class_ref=SyncProcess,
        class_path="trusted.KrakenExecutor",
        method="start",
        description="executor",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("executor",),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    monkeypatch.setattr(
        launcher_module,
        "get_registered_processes",
        lambda: {"executor_kraken": entry},
    )
    config = ProcessConfigModel(
        name="ordinary",
        enabled=True,
        mode="thread",
        class_path=entry.class_path,
        method="start",
        parameters={},
    )

    with pytest.raises(ValueError, match="credential-backed executor runtime"):
        await factory.start_process(config)

    assert factory.started_processes == {}
    assert factory.active_runs == {}


@pytest.mark.asyncio
async def test_start_process_primitive_rejects_nonexecutor_under_synthetic_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reserved instance name cannot disguise an arbitrary runtime class.

    Given: A synthetic executor name backed by a non-executor class.
    When: The low-level start primitive is called directly.
    Then: It rejects the config without creating process or run state.
    """
    factory = ProcessLauncherService(_create_settings())
    monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
    config = ProcessConfigModel(
        name="executor_kraken_w0000000000a1",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={},
    )

    with pytest.raises(ValueError, match="requires a credential-backed executor runtime"):
        await factory.start_process(config)

    assert factory.started_processes == {}
    assert factory.active_runs == {}


@pytest.mark.asyncio
async def test_start_process_primitive_rejects_bare_executor_template(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct internal calls cannot execute a config-only template name.

    Given: A bare executor template config.
    When: The low-level start primitive is called directly.
    Then: It rejects the config without creating process or run state.
    """
    factory = ProcessLauncherService(_create_settings())
    monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
    config = ProcessConfigModel(
        name="executor_kraken",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={"tracker": []},
    )

    with pytest.raises(ValueError, match="config-only executor template"):
        await factory.start_process(config)

    assert factory.started_processes == {}
    assert factory.active_runs == {}


@pytest.mark.asyncio
async def test_start_process_by_name_updates_config_and_persists_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify overrides update config and persist to database.

    Given: Config with invalid lifecycle/role/tags in database.
    When: start_process_by_name called with overrides and autostart=True.
    Then: Overrides applied, metadata fixed from registry, db committed.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory).start_process = mock.AsyncMock()
    mock_start = cast(mock.AsyncMock, factory.start_process)
    raw_config = {
        "enabled": False,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "lifecycle": "invalid",
        "role": "invalid",
        "tags": "oops",
    }
    setting = Setting(
        key="process_worker", value=json.dumps(raw_config), session_id="test-session", sequence_id=1
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes",
        lambda: {
            "worker": ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
                method="start",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.ONE_SHOT,
                role=ProcessRoleEnum.CORE,
                tags=("a", "b"),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        },
    )
    result = await factory.start_process_by_name(
        "worker",
        mode="process",
        parameters={"x": 1},
    )
    assert result.status == "success"
    assert mock_start.called
    call_config = mock_start.call_args[0][0]
    assert call_config.mode == "process"
    assert call_config.parameters == {"x": 1}


@pytest.mark.asyncio
async def test_start_process_by_name_keeps_tags_when_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify existing tags in config are preserved on start.

    Given: Config with tags=['keep'] and parameters_schema in database.
    When: start_process_by_name is called.
    Then: Tags remain ('keep',) in the ProcessConfigModel passed to start_process.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "tags": ["keep"],
        "parameters_schema": {},
    }
    setting = Setting(
        key="process_tagged",
        value=json.dumps(config_dict),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name("tagged")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.tags == ("keep",)


@pytest.mark.asyncio
async def test_start_process_by_name_preserves_restart_nonce(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a persisted restart_nonce survives the start-by-name config build.

    Given: A config carrying restart_nonce in its Setting JSON,
    When: start_process_by_name rebuilds the ProcessConfigModel,
    Then: restart_nonce reaches the model passed to start_process (and thus
        the watchdog's ``_restart_configs``), so the reconcile loop's
        last-applied nonce tracking is not silently reset — the P4-class
        drop-bug guard on the manual-start path.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "restart_nonce": "op-restart-777",
    }
    setting = Setting(
        key="process_noncey",
        value=json.dumps(config_dict),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name("noncey")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.restart_nonce == "op-restart-777"


@pytest.mark.asyncio
async def test_stop_process_by_name_not_running() -> None:
    """Verify not_running status for process not in started_processes.

    Given: Process name not tracked in started_processes.
    When: stop_process_by_name is called.
    Then: Returns status 'not_running'.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    result = await factory.stop_process_by_name("worker")
    assert result.status == "not_running"


@pytest.mark.asyncio
async def test_stop_process_by_name_async_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify async stop method awaited and process removed from tracking.

    Given: Running process with async stop method.
    When: stop_process_by_name is called.
    Then: stop awaited, process removed from tracking.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _AsyncProcess:
        def __init__(self) -> None:
            self.stopped = False

        async def stop(self) -> None:
            self.stopped = True

    proc = _AsyncProcess()
    factory.started_processes["worker"] = proc
    monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
    result = await factory.stop_process_by_name("worker")
    assert result.status == "success"
    assert "stopped successfully" in result.message
    assert proc.stopped is True
    assert "worker" not in factory.started_processes


@pytest.mark.asyncio
async def test_stop_process_by_name_with_coroutine_stop_and_no_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stop works when db setting is missing.

    Given: Running process with done task, no db setting.
    When: stop_process_by_name is called.
    Then: Process stopped and removed, no db error.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _Process:
        def __init__(self) -> None:
            self.stopped = False

        async def stop(self) -> None:
            self.stopped = True

    proc = _Process()
    done_task = asyncio.create_task(asyncio.sleep(0))
    await done_task
    factory.process_tasks["worker"] = done_task
    factory.started_processes["worker"] = proc
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository",
        lambda _url: _DummyRepository(None),
    )
    monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
    result = await factory.stop_process_by_name("worker")
    assert result.status == "success"
    assert proc.stopped is True
    assert "worker" not in factory.started_processes


@pytest.mark.asyncio
async def test_stop_process_by_name_when_instance_is_none_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify None instance is cleaned up from tracking on stop.

    Given: Process tracked but instance is None.
    When: stop_process_by_name is called.
    Then: Process removed from tracking.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.started_processes["ghost"] = None
    monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
    result = await factory.stop_process_by_name("ghost")
    assert result.status == "success"
    assert "stopped successfully" in result.message
    assert "ghost" not in factory.started_processes


@pytest.mark.asyncio
async def test_stop_process_by_name_when_stop_handler_removes_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stop handles process that removes itself during stop.

    Given: Process whose stop method removes itself from started_processes.
    When: stop_process_by_name is called.
    Then: Returns success, process not in tracking.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _SelfRemoving:
        def __init__(self, launcher: ProcessLauncherService) -> None:
            self.launcher = launcher

        async def stop(self) -> None:
            self.launcher.started_processes.pop("selfrem", None)

    proc = _SelfRemoving(factory)
    factory.started_processes["selfrem"] = proc
    setting = Setting(
        key="process_selfrem",
        value=json.dumps({"class": "x", "enabled": True, "parameters": {}}),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
    result = await factory.stop_process_by_name("selfrem")
    assert result.status == "success"
    assert "selfrem" not in factory.started_processes


@pytest.mark.asyncio
async def test_handle_task_completion_unexpected_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify successful completion finalizes run and cleans up.

    Given: Completed task for long_running process.
    When: _handle_task_completion is called.
    Then: Finalize called with SUCCEEDED, process removed from tracking.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    task = asyncio.create_task(asyncio.sleep(0))
    await task
    factory.process_tasks["job"] = task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["job"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", task)
    finalize_mock.assert_awaited_once_with("job", ProcessRunStatusEnum.SUCCEEDED, error=None)
    assert "job" not in factory.started_processes
    assert "job" not in factory.process_tasks


@pytest.mark.asyncio
async def test_handle_task_completion_skips_finalize_on_generator_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify GeneratorExit does not trigger finalize.

    Given: Task that raised GeneratorExit.
    When: _handle_task_completion is called.
    Then: Finalize not called, process cleaned up.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    async def _gen_exit() -> None:
        raise GeneratorExit()

    task = asyncio.create_task(_gen_exit())
    with contextlib.suppress(GeneratorExit):
        await task
    factory.process_tasks["job"] = task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["job"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", task)
    finalize_mock.assert_not_awaited()
    assert "job" not in factory.started_processes
    assert "job" not in factory.process_tasks


@pytest.mark.asyncio
async def test_handle_task_completion_cancelled_finalizes_run_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify cancelled tasks finalize their DB run record.

    Given: A task that was cancelled (e.g. by ``stop_all_processes``),
    When: ``_handle_task_completion`` is called via the done-callback,
    Then: ``_finalize_process_run`` IS called with CANCELLED so the
        DB run record does not stay stuck as "running" — guards
        ``task.exception()`` raising ``CancelledError`` (a
        ``BaseException`` not caught by the surrounding ``except
        Exception``).
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    async def _runs_until_cancelled() -> None:
        await asyncio.sleep(60)

    task = asyncio.create_task(_runs_until_cancelled())
    await asyncio.sleep(0)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    factory.process_tasks["job"] = task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["job"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", task)
    finalize_mock.assert_awaited_once_with("job", ProcessRunStatusEnum.CANCELLED, error=None)
    assert "job" not in factory.started_processes
    assert "job" not in factory.process_tasks


@pytest.mark.asyncio
async def test_handle_task_completion_failure_records_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify task exception finalizes with FAILED status and error.

    Given: Task that raised RuntimeError('boom').
    When: _handle_task_completion is called.
    Then: Finalize called with FAILED and error='boom'.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    async def _boom() -> None:
        raise RuntimeError("boom")

    task = asyncio.create_task(_boom())
    with contextlib.suppress(RuntimeError):
        await task
    factory.process_tasks["job"] = task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["job"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", task)
    finalize_mock.assert_awaited_once_with("job", ProcessRunStatusEnum.FAILED, error="boom")
    assert "job" not in factory.started_processes
    assert "job" not in factory.process_tasks


@pytest.mark.asyncio
async def test_handle_task_completion_logs_finalize_error_and_keeps_other_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify finalize error logged but other task preserved.

    Given: Task completed but finalize raises error, another task exists.
    When: _handle_task_completion is called with old task.
    Then: Error logged, other task kept in process_tasks.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    completed_task = asyncio.create_task(asyncio.sleep(0))
    await completed_task
    other_task = asyncio.create_task(asyncio.sleep(0))
    await other_task
    factory.process_tasks["job"] = other_task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.ONE_SHOT
    factory.process_roles["job"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock(side_effect=RuntimeError("finalize-error"))
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", completed_task)
    assert factory.process_tasks.get("job") is other_task


@pytest.mark.asyncio
async def test_handle_task_completion_suppresses_cancelled_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify CancelledError during finalize is suppressed.

    Given: Finalize mock raises CancelledError.
    When: _handle_task_completion is called.
    Then: Error suppressed, process removed from tracking.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    task = asyncio.create_task(asyncio.sleep(0))
    await task
    factory.process_tasks["job"] = task
    factory.started_processes["job"] = object()
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.ONE_SHOT
    factory.process_roles["job"] = ProcessRoleEnum.CORE

    class _CaughtCancelledError(Exception):
        pass

    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.asyncio.CancelledError",
        _CaughtCancelledError,
    )
    finalize_mock = mock.AsyncMock(side_effect=_CaughtCancelledError())
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_task_completion("job", task)
    assert "job" not in factory.process_tasks


def test_import_class_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify import_class raises appropriate errors for invalid inputs.

    Given: Registry with invalid class_ref or missing module.
    When: import_class is called.
    Then: Raises TypeError for invalid ref, ImportError for missing module.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_registered_processes",
        lambda: {
            "bad": ProcessRegistryEntry(
                class_ref=object(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        },
    )
    with pytest.raises(TypeError):
        factory.import_class("module.Class", process_name="bad")
    with pytest.raises(ImportError):
        factory.import_class("no.such.module.Missing")


@pytest.mark.asyncio
async def test_monitor_native_processes_exits_when_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify monitor loop exits when no native processes tracked.

    Given: No ProcessInstanceInfo in started_processes.
    When: _monitor_native_processes is called.
    Then: Loop sleeps once and returns.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.spawner = cast(
        ProcessSpawnerService, mock.create_autospec(ProcessSpawnerService, instance=True)
    )
    sleep_mock = mock.AsyncMock()
    monkeypatch.setattr("snapper.application.process_manager.launcher.asyncio.sleep", sleep_mock)
    await factory._monitor_native_processes()
    sleep_mock.assert_awaited()


@pytest.mark.asyncio
async def test_monitor_native_processes_skips_running_and_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify monitor exits loop when process clears from tracking.

    Given: A native process in started_processes that reports running status,
    When: _monitor_native_processes is called and process clears itself,
    Then: The monitor sleeps once and exits the loop.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=3,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
    )
    factory.started_processes["native"] = proc_info

    def status_running(_name: str) -> SpawnerStatusSnapshot:
        factory.started_processes.clear()
        return SpawnerStatusSnapshot(name=_name, running=True)

    spawner_mock.get_status.side_effect = status_running
    sleep_calls: list[float] = []

    async def sleep_fake(delay: float) -> None:
        sleep_calls.append(delay)

    monkeypatch.setattr("snapper.application.process_manager.launcher.asyncio.sleep", sleep_fake)
    await factory._monitor_native_processes()
    assert sleep_calls[0] == 5


@pytest.mark.asyncio
async def test_handle_process_completion_expected_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify expected termination finalizes as CANCELLED status.

    Given: A native process marked in expected_terminations set,
    When: _handle_process_completion is called after process exit,
    Then: Run is finalized with CANCELLED status and process is cleaned up.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=123,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=1)),
    )
    factory.started_processes["native"] = proc_info
    factory.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["native"] = ProcessRoleEnum.CORE
    factory.expected_terminations.add("native")
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_process_completion("native", proc_info)
    finalize_mock.assert_awaited_once_with(
        "native", ProcessRunStatusEnum.CANCELLED, error=None, exit_code=1
    )
    assert "native" not in factory.started_processes
    spawner_mock.cleanup.assert_called_once_with("native")


@pytest.mark.asyncio
async def test_handle_process_completion_unexpected_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify unexpected exit finalizes as FAILED with exit code.

    Given: A native process not in expected_terminations with non-zero exit,
    When: _handle_process_completion is called,
    Then: Run is finalized with FAILED status, exit code on the run-event
        payload, AND a stringified ``error="exit_code=N"`` for the DB run
        record (the launcher still folds the code into error to preserve
        the earlier update_run_record contract).
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=123,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=2)),
    )
    factory.started_processes["native"] = proc_info
    factory.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["native"] = ProcessRoleEnum.CORE
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_process_completion("native", proc_info)
    finalize_mock.assert_awaited_once_with(
        "native", ProcessRunStatusEnum.FAILED, error="exit_code=2", exit_code=2
    )
    assert "native" not in factory.started_processes
    spawner_mock.cleanup.assert_called_once_with("native")


@pytest.mark.asyncio
async def test_handle_process_completion_logs_finalize_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify finalize error is caught and process still cleaned up.

    Given: A process completion where _finalize_process_run raises exception,
    When: _handle_process_completion is called,
    Then: Error is logged but process is still removed and cleaned up.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=9,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
    )
    factory.started_processes["native"] = proc_info
    factory.process_lifecycles["native"] = ProcessLifecycleEnum.ONE_SHOT
    factory.process_roles["native"] = ProcessRoleEnum.CORE
    factory.expected_terminations.add("native")
    finalize_mock = mock.AsyncMock(side_effect=RuntimeError("finalize-fail"))
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_process_completion("native", proc_info)
    assert "native" not in factory.started_processes
    spawner_mock.cleanup.assert_called_once_with("native")


@pytest.mark.asyncio
async def test_start_all_processes_continues_on_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify start_all_processes continues after individual failures.

    Given: Multiple process configs where one raises error during start,
    When: start_all_processes is called,
    Then: Other processes are started and monitoring is initiated.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory)._start_native_process_monitoring = mock.Mock()
    config_ok = ProcessConfigModel(
        name="ok",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={},
    )
    config_fail = ProcessConfigModel(
        name="fail",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={},
        role=ProcessRoleEnum.TASK,
    )
    config_disabled = ProcessConfigModel(
        name="disabled",
        enabled=False,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={},
    )
    monkeypatch.setattr(
        factory,
        "get_process_configs",
        mock.AsyncMock(return_value=[config_ok, config_fail, config_disabled]),
    )
    start_process_mock = mock.AsyncMock(side_effect=[None, RuntimeError("boom")])
    monkeypatch.setattr(factory, "start_process", start_process_mock)
    await factory.start_all_processes()
    assert start_process_mock.await_count == 2
    cast(mock.Mock, factory._start_native_process_monitoring).assert_called_once()


@pytest.mark.asyncio
async def test_stop_all_processes_cancels_tasks_and_processes() -> None:
    """Verify stop_all_processes cancels tasks and terminates native processes.

    Given: Factory with async tasks and native processes tracked,
    When: stop_all_processes is called,
    Then: Tasks are cancelled, native processes terminated, and tracking cleared.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    task = asyncio.create_task(asyncio.sleep(1))
    factory.process_tasks["async_task"] = task
    factory.started_processes["async_task"] = object()
    factory.process_lifecycles["async_task"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["async_task"] = ProcessRoleEnum.CORE
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=123,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        spawner=spawner_mock,
    )
    factory.started_processes["native"] = proc_info
    factory.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["native"] = ProcessRoleEnum.CORE
    await factory.stop_all_processes()
    assert factory.started_processes == {}
    assert factory.process_tasks == {}
    assert factory.expected_terminations == set()
    spawner_mock.terminate.assert_called_once_with("native")
    spawner_mock.cleanup.assert_called_with("native")


@pytest.mark.asyncio
async def test_stop_all_processes_handles_done_tasks_and_cleanup_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stop_all_processes handles done tasks and cleanup errors.

    Given: A completed task and native process with failing cleanup,
    When: stop_all_processes is called,
    Then: Done tasks are skipped, cleanup errors are caught, tracking cleared.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    spawner_mock.cleanup.side_effect = RuntimeError("cleanup-fail")
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    done_task = asyncio.create_task(asyncio.sleep(0))
    await done_task
    factory.process_tasks["done"] = done_task
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=2,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        spawner=spawner_mock,
    )
    factory.started_processes["native"] = proc_info
    await factory.stop_all_processes()
    spawner_mock.terminate.assert_called_once_with("native")
    spawner_mock.cleanup.assert_called_with("native")
    assert factory.started_processes == {}
    assert factory.process_tasks == {}


@pytest.mark.asyncio
async def test_stop_all_processes_when_nothing_tracked() -> None:
    """Verify stop_all_processes handles empty tracking gracefully.

    Given: Factory with no processes or tasks tracked,
    When: stop_all_processes is called,
    Then: Method completes without error and tracking remains empty.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.spawner = cast(
        ProcessSpawnerService, mock.create_autospec(ProcessSpawnerService, instance=True)
    )
    await factory.stop_all_processes()
    assert factory.expected_terminations == set()
    assert factory.started_processes == {}
    assert factory.process_tasks == {}


@pytest.mark.asyncio
async def test_get_process_configs_uses_metadata_parameters_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_process_configs applies registry parameters_schema.

    Given: A process config without schema and registry with schema defined,
    When: get_process_configs is called,
    Then: Config receives parameters_schema from registry metadata.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    setting = Setting(
        key="process_demo",
        value=json.dumps({"class": "module.Class"}),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository([setting])
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_registered_processes",
        lambda: {
            "demo": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema={"field": "value"},
                enabled=True,
                mode="thread",
            )
        },
    )
    configs = await factory.get_process_configs()
    assert configs[0].parameters_schema == {"field": "value"}


@pytest.mark.asyncio
async def test_get_process_configs_preserves_existing_parameters_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify existing parameters_schema is not overwritten by registry.

    Given: A process config with existing schema and registry with different schema,
    When: get_process_configs is called,
    Then: Config keeps its own parameters_schema, registry is ignored.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    setting = Setting(
        key="process_demo",
        value=json.dumps({"class": "module.Class", "parameters_schema": {"own": True}}),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository([setting])
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_registered_processes",
        lambda: {
            "demo": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema={"other": False},
                enabled=True,
                mode="thread",
            )
        },
    )
    configs = await factory.get_process_configs()
    assert configs[0].parameters_schema == {"own": True}


@pytest.mark.asyncio
async def test_start_process_process_mode_with_note(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify start_process in process mode spawns subprocess correctly.

    Given: A process config with mode='process' and note field,
    When: start_process is called,
    Then: Spawner.spawn is called and process is tracked by PID.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    _stub_run_tracking(factory)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    proc_info = ProcessInstanceInfo(
        name="proc",
        pid=99,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
    )
    spawner_mock.spawn.return_value = proc_info
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    config = ProcessConfigModel(
        name="proc",
        enabled=True,
        mode="process",
        class_path="module.Class",
        method="start",
        parameters={},
        note="remember",
    )
    await factory.start_process(config)
    assert factory.started_processes["proc"].pid == 99


@pytest.mark.asyncio
async def test_start_process_immediate_async_failure_raises() -> None:
    """Verify immediate async failure raises exception and clears run.

    Given: An async process that fails immediately upon start,
    When: start_process is called,
    Then: RuntimeError is raised and process is not tracked in active_runs.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    tracker: list[str] = []
    config = ProcessConfigModel(
        name="immediate",
        enabled=True,
        mode="thread",
        class_path="tests.application.process_manager.test_process_launcher.ImmediateFailAsyncProcess",
        method="start",
        parameters=cast(JsonObject, {"tracker": tracker}),
    )
    with pytest.raises(RuntimeError, match="boom-immediate"):
        await factory.start_process(config)
    assert "immediate" not in factory.active_runs
    assert tracker == ["fail"]


@pytest.mark.asyncio
async def test_start_process_rejects_invalid_mode() -> None:
    """Verify start_process raises ValueError for invalid mode.

    Given: A sync process config with mode='sequential' (not a valid ProcessMode),
    When: start_process is called,
    Then: ValueError is raised describing valid modes.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    _stub_run_tracking(factory)
    config = ProcessConfigModel(
        name="sync_non_thread",
        enabled=True,
        mode="sequential",
        class_path="tests.application.process_manager.test_process_launcher.SyncProcess",
        method="start",
        parameters={},
    )
    with pytest.raises(ValueError, match="Invalid mode 'sequential'"):
        await factory.start_process(config)


@pytest.mark.asyncio
async def test_register_task_completion_handles_returned_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify task completion handler chains returned task objects.

    Given: A task that returns another task as its result,
    When: _register_task_completion callback fires,
    Then: Returned task is tracked and completion handler called for it.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    completion_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_handle_task_completion", completion_mock)

    async def inner() -> str:
        return "done"

    async def outer() -> asyncio.Task[str]:
        return asyncio.create_task(inner())

    outer_task = asyncio.create_task(outer())
    factory.process_tasks["chain"] = outer_task
    factory._register_task_completion("chain", outer_task)
    await outer_task
    await asyncio.sleep(0)
    chained = factory.process_tasks["chain"]
    assert isinstance(chained, asyncio.Task)
    await chained
    await asyncio.sleep(0.01)
    assert completion_mock.await_count >= 1


@pytest.mark.asyncio
async def test_register_task_completion_handles_returned_coroutine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify task completion handler chains returned coroutine objects.

    Given: A task that returns a coroutine (not wrapped in task) as result,
    When: _register_task_completion callback fires,
    Then: Coroutine is wrapped in task, tracked, and completion handler called.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    completion_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_handle_task_completion", completion_mock)

    async def inner() -> str:
        return "ok"

    async def outer() -> Any:
        return inner()

    outer_task = asyncio.create_task(outer())
    factory.process_tasks["coroutine_chain"] = outer_task
    factory._register_task_completion("coroutine_chain", outer_task)
    await outer_task
    await asyncio.sleep(0)
    chained = factory.process_tasks["coroutine_chain"]
    assert isinstance(chained, asyncio.Task)
    await chained
    await asyncio.sleep(0)
    assert completion_mock.await_count >= 1


@pytest.mark.asyncio
async def test_monitor_native_processes_handles_cancelled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify monitor exits cleanly on CancelledError.

    Given: A native process being monitored and sleep raises CancelledError,
    When: _monitor_native_processes is called,
    Then: Monitor exits without adding itself to process_tasks.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.spawner = cast(
        ProcessSpawnerService, mock.create_autospec(ProcessSpawnerService, instance=True)
    )
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
    )
    factory.started_processes["native"] = proc_info

    async def sleep_cancel(_delay: float) -> None:
        raise asyncio.CancelledError()

    monkeypatch.setattr("snapper.application.process_manager.launcher.asyncio.sleep", sleep_cancel)
    with pytest.raises(asyncio.CancelledError):
        await factory._monitor_native_processes()
    assert "_native_monitor" not in factory.process_tasks


@pytest.mark.asyncio
async def test_monitor_native_processes_logs_error_and_recovers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify monitor recovers from errors with extended sleep interval.

    Given: A native process where get_status raises RuntimeError,
    When: _monitor_native_processes is called,
    Then: Error is caught, extended sleep (10s) occurs, loop continues.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
    )
    factory.started_processes["native"] = proc_info

    def status_side_effect(_name: str) -> SpawnerStatusSnapshot:
        factory.started_processes.clear()
        raise RuntimeError("broken")

    spawner_mock.get_status.side_effect = status_side_effect
    sleep_calls: list[float] = []

    async def sleep_fake(delay: float) -> None:
        sleep_calls.append(delay)
        if delay == 10:
            raise asyncio.CancelledError()

    monkeypatch.setattr("snapper.application.process_manager.launcher.asyncio.sleep", sleep_fake)
    with contextlib.suppress(asyncio.CancelledError):
        await factory._monitor_native_processes()
    assert 10 in sleep_calls


@pytest.mark.asyncio
async def test_handle_process_completion_warns_for_long_running_non_native(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify long-running process completion finalizes with success.

    Given: A long-running process with attached spawner that completes,
    When: _handle_process_completion is called,
    Then: Run is finalized with SUCCEEDED status and process removed.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.spawner = cast(
        ProcessSpawnerService, mock.create_autospec(ProcessSpawnerService, instance=True)
    )
    proc_info = ProcessInstanceInfo(
        name="job",
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        spawner=factory.spawner,
    )
    factory.started_processes["job"] = proc_info
    factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
    finalize_mock = mock.AsyncMock()
    monkeypatch.setattr(factory, "_finalize_process_run", finalize_mock)
    await factory._handle_process_completion("job", proc_info)
    finalize_mock.assert_awaited_once_with(
        "job", ProcessRunStatusEnum.SUCCEEDED, error=None, exit_code=0
    )
    assert "job" not in factory.started_processes


@pytest.mark.asyncio
async def test_start_process_by_name_removes_empty_tags_and_updates_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify empty tags resolved to empty tuple and schema preserved.

    Given: A config with empty tags array and existing parameters_schema,
    When: start_process_by_name is called,
    Then: ProcessConfigModel has empty tags and parameters_schema from config.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "tags": [],
        "parameters_schema": {"p": 1},
    }
    setting = Setting(
        key="process_clean", value=json.dumps(config_dict), session_id="test-session", sequence_id=1
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name("clean")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.tags == ()
    assert call_config.parameters_schema == {"p": 1}


@pytest.mark.asyncio
async def test_start_process_by_name_skips_persisting_schema_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify parameters_schema is None when not present in config or registry.

    Given: A config without parameters_schema field,
    When: start_process_by_name is called,
    Then: ProcessConfigModel has parameters_schema=None.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
    }
    setting = Setting(
        key="process_plain", value=json.dumps(config_dict), session_id="test-session", sequence_id=1
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name("plain")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.parameters_schema is None


@pytest.mark.asyncio
async def test_start_process_by_name_removes_stale_tags_without_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stale tags are cleared when no schema in registry.

    Given: A config with tags but registry has no parameters_schema,
    When: start_process_by_name is called,
    Then: ProcessConfigModel has empty tags tuple.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
        "tags": ["stale"],
    }
    setting = Setting(
        key="process_drop_tags",
        value=json.dumps(config_dict),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    result = await factory.start_process_by_name("drop_tags")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.tags == ()


@pytest.mark.asyncio
async def test_start_process_by_name_drops_metadata_tags_when_schema_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify metadata tags are dropped when schema is absent.

    Given: A config without tags and registry with tags but no schema,
    When: start_process_by_name is called,
    Then: ProcessConfigModel has empty tags tuple.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    mock_start = mock.AsyncMock()
    cast(Any, factory).start_process = mock_start
    config_dict = {
        "enabled": True,
        "mode": "thread",
        "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
        "parameters": {},
    }
    setting = Setting(
        key="process_meta_drop",
        value=json.dumps(config_dict),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes",
        lambda: {
            "meta_drop": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=("meta",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        },
    )
    result = await factory.start_process_by_name("meta_drop")
    assert result.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.tags == ()


@pytest.mark.asyncio
async def test_stop_process_by_name_cancels_task_and_terminates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify stop cancels task, terminates native process, and cleans up.

    Given: A native process with associated task tracked by factory,
    When: stop_process_by_name is called,
    Then: Task cancelled, spawner terminate/cleanup called, tracking cleared.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    task = asyncio.create_task(asyncio.sleep(0.05))
    factory.process_tasks["native"] = task
    proc_info = ProcessInstanceInfo(
        name="native",
        pid=5,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        spawner=spawner_mock,
    )
    factory.started_processes["native"] = proc_info
    setting = Setting(
        key="process_native",
        value=json.dumps({"class": "x", "enabled": True, "parameters": {}}),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_repository", lambda _url: repo
    )
    monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
    result = await factory.stop_process_by_name("native")
    assert result.status == "success"
    spawner_mock.terminate.assert_called_once_with("native")
    spawner_mock.cleanup.assert_called_once_with("native")
    assert "native" not in factory.process_tasks


@pytest.mark.asyncio
async def test_get_process_status_handles_get_status_error() -> None:
    """Verify get_process_status handles get_status method errors gracefully.

    Given: A process instance whose get_status raises RuntimeError,
    When: get_process_status is called,
    Then: Status shows running=True with active_run_id, no exception raised.
    """

    class _BadStatus:
        def get_status(self) -> None:
            raise RuntimeError("boom")

    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    factory.started_processes["bad"] = _BadStatus()
    factory.process_roles["bad"] = ProcessRoleEnum.CORE
    factory.process_lifecycles["bad"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.active_runs["bad"] = "run-id"
    status = await factory.get_process_status("bad")
    assert status.running is True
    assert status.active_public_id == "run-id"


@pytest.mark.asyncio
async def test_get_recent_runs_with_filter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_recent_runs filters by process name.

    Given: A repository with process runs for specific process name,
    When: get_recent_runs is called with name filter,
    Then: Only matching runs are returned in result list.
    """
    now = datetime.now(UTC)
    runs = [
        SimpleNamespace(
            public_id="1",
            session_id="test-sid",
            sequence_id=1,
            timestamp=now,
            process_name="demo",
            status="ok",
            role="core",
            lifecycle="long_running",
            parameters=None,
            result=None,
            error=None,
            tags=["t"],
            started_at=now,
            completed_at=None,
        )
    ]
    repo = _RunsRepository(runs)
    monkeypatch.setattr(
        "snapper.application.process_manager.run_recorder.get_repository", lambda _url: repo
    )
    factory = ProcessLauncherService(_create_settings())
    result = await factory.get_recent_runs(name="demo")
    assert result[0]["process_name"] == "demo"


class _RegistryClass:
    """Test class for registry operations."""

    @classmethod
    def get_default_parameters(cls, _settings: Any) -> dict[str, Any]:
        return {"default": True}


@pytest.mark.asyncio
async def test_sync_registry_creates_missing_configs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify sync creates config for registry entry missing from database.

    Given: A registered process not present in database settings,
    When: sync_registry_to_database is called,
    Then: Config is created with default parameters and schema from registry.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    create_mock = mock.AsyncMock()
    monkeypatch.setattr(factory._registry_syncer, "_create_process_config_in_db", create_mock)
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClass,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("x",),
        parameters_model=None,
        parameters_schema={"schema": True},
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"new_proc": entry},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository",
        lambda _url: _DummyRepository(None),
    )
    await factory.sync_registry_to_database()
    defaults_arg = create_mock.call_args.kwargs["defaults"]
    assert defaults_arg["parameters"] == {"default": True}
    assert defaults_arg["parameters_schema"] == {"schema": True}
    create_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_sync_registry_skips_synthetic_executor_instance_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Private registry sync may persist templates, never runtime instances.

    Given: A registry entry using a reserved synthetic executor instance name.
    When: The private registry sync attempts to persist the entry.
    Then: It skips the runtime identity without opening a repository session.
    """
    factory = ProcessLauncherService(_create_settings())
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClass,
        class_path="module.Executor",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("executor",),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    repository = _DummyRepository(None)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"executor_kraken_w0000000000a1": entry},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository",
        lambda _url: repository,
    )
    sync_mock = mock.AsyncMock()
    monkeypatch.setattr(factory._registry_syncer, "_sync_new_process", sync_mock)

    await factory.sync_registry_to_database()

    sync_mock.assert_not_awaited()
    assert repository.last_session is None


class _SeededRegistryClass:
    """Scoped-strategy test class whose defaults carry an empty seeded id."""

    @classmethod
    def get_default_parameters(cls, _settings: Any) -> dict[str, Any]:
        """Return defaults with an empty seeded-identity param."""
        return {"params": {"ai_review_strategy_public_id": ""}}


def _seeded_entry() -> ProcessRegistryEntry:
    """Build a scoped-strategy registry entry declaring a seeded param."""
    return ProcessRegistryEntry(
        class_ref=_SeededRegistryClass,
        class_path="module.Seeded",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=("strategy",),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
        seeded_identity_params=("ai_review_strategy_public_id",),
    )


def test_mint_missing_seeded_identities_fills_empty() -> None:
    """An empty seeded param is minted to a canonical UUID7.

    Given: A nested params dict whose seeded key is empty,
    When: The normalizer runs for that seeded key,
    Then: The key is filled with a canonical UUID7 and a mint is reported.
    """
    parameters: dict[str, Any] = {"params": {"ai_review_strategy_public_id": ""}}
    assert _mint_missing_seeded_identities(parameters, ("ai_review_strategy_public_id",)) is True
    assert is_uuid7(parameters["params"]["ai_review_strategy_public_id"])


def test_mint_missing_seeded_identities_skips_populated() -> None:
    """A populated seeded param is never rotated.

    Given: A nested params dict whose seeded key already holds a value,
    When: The normalizer runs for that seeded key,
    Then: The value is left unchanged and no mint is reported.
    """
    existing = "01890000-0000-7000-8000-000000000000"
    parameters: dict[str, Any] = {"params": {"ai_review_strategy_public_id": existing}}
    assert _mint_missing_seeded_identities(parameters, ("ai_review_strategy_public_id",)) is False
    assert parameters["params"]["ai_review_strategy_public_id"] == existing


def test_mint_missing_seeded_identities_mints_only_empty_of_several() -> None:
    """Only the empty key of several declared seeded params is minted.

    Given: Two seeded keys where one is populated and one is empty,
    When: The normalizer runs for both keys,
    Then: The empty key is minted and the populated key is left unchanged.
    """
    existing = "01890000-0000-7000-8000-000000000000"
    parameters: dict[str, Any] = {"params": {"seeded_a": existing, "seeded_b": ""}}
    assert _mint_missing_seeded_identities(parameters, ("seeded_a", "seeded_b")) is True
    assert parameters["params"]["seeded_a"] == existing
    assert is_uuid7(parameters["params"]["seeded_b"])


def test_mint_missing_seeded_identities_no_declared_params() -> None:
    """No declared seeded params is a no-op.

    Given: An empty seeded-param declaration,
    When: The normalizer runs,
    Then: Nothing is minted and no change is reported.
    """
    parameters: dict[str, Any] = {"params": {"ai_review_strategy_public_id": ""}}
    assert _mint_missing_seeded_identities(parameters, ()) is False
    assert parameters["params"]["ai_review_strategy_public_id"] == ""


def test_mint_missing_seeded_identities_non_dict_parameters() -> None:
    """A non-dict parameters value is a no-op.

    Given: A parameters value that is not a dict,
    When: The normalizer runs,
    Then: It fails closed to a no-op without raising.
    """
    assert _mint_missing_seeded_identities(None, ("ai_review_strategy_public_id",)) is False


def test_mint_missing_seeded_identities_non_dict_nested_params() -> None:
    """Parameters without a nested params dict is a no-op.

    Given: A parameters dict whose ``params`` value is not a dict,
    When: The normalizer runs,
    Then: It fails closed to a no-op without raising.
    """
    parameters: dict[str, Any] = {"params": "not-a-dict"}
    assert _mint_missing_seeded_identities(parameters, ("ai_review_strategy_public_id",)) is False


def test_seeded_identity_params_for_registry_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry-name lookup returns the registered entry's seeded params.

    Given: A registry with one scoped-strategy entry declaring a seeded param,
    When: The lookup runs for the matching and a non-matching registry name,
    Then: It returns the seeded params for the match and empty otherwise
        (a class-path lookup would be ambiguous across shared wrapper paths).
    """
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"seeded": _seeded_entry()},
    )
    assert _seeded_identity_params_for_registry_name("seeded") == ("ai_review_strategy_public_id",)
    assert _seeded_identity_params_for_registry_name("unknown") == ()


@pytest.mark.asyncio
async def test_sync_registry_mints_seeded_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync mints an empty scoped-strategy seeded id at config creation.

    Given: A scoped-strategy registry entry whose defaults carry an empty
        seeded-identity param,
    When: sync_registry_to_database creates its config,
    Then: the persisted defaults carry a minted canonical UUID7.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    create_mock = mock.AsyncMock()
    monkeypatch.setattr(factory._registry_syncer, "_create_process_config_in_db", create_mock)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"seeded_proc": _seeded_entry()},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository",
        lambda _url: _DummyRepository(None),
    )
    await factory.sync_registry_to_database()
    defaults_arg = create_mock.call_args.kwargs["defaults"]
    assert is_uuid7(defaults_arg["parameters"]["params"]["ai_review_strategy_public_id"])


def test_apply_entry_updates_backfills_seeded_identity() -> None:
    """A missing seeded id is back-filled even when parameters are non-empty.

    Given: An existing config whose parameters are already populated (so the
        parameter-sync path early-returns) but whose seeded token is empty,
    When: _apply_entry_updates runs for the scoped-strategy entry,
    Then: it mints the token and reports the config changed, proving the
        back-fill is independent of the non-empty-parameters early return.
    """
    syncer = ProcessRegistrySyncer(_create_settings())
    config_dict: dict[str, Any] = {
        "parameters": {"name": "x", "params": {"ai_review_strategy_public_id": ""}},
        "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
        "role": ProcessRoleEnum.STRATEGY.value,
        "tags": ["strategy"],
    }
    changed = syncer._apply_entry_updates("seeded_proc", config_dict, _seeded_entry())
    assert changed is True
    assert is_uuid7(config_dict["parameters"]["params"]["ai_review_strategy_public_id"])


class _RegistryClassFailingKwargs:
    """Test class that fails when getting default parameters."""

    @classmethod
    def get_default_parameters(cls, _settings: Any) -> dict[str, Any]:
        raise RuntimeError("nope")


@pytest.mark.asyncio
async def test_sync_registry_creates_missing_configs_even_when_parameters_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync creates config even when get_default_parameters fails.

    Given: A registered process whose get_default_parameters raises exception,
    When: sync_registry_to_database is called,
    Then: Config is created with empty parameters instead of failing.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    create_mock = mock.AsyncMock()
    monkeypatch.setattr(factory._registry_syncer, "_create_process_config_in_db", create_mock)
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClassFailingKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"new_proc": entry},
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository",
        lambda _url: _DummyRepository(None),
    )
    await factory.sync_registry_to_database()
    defaults_arg = create_mock.call_args.kwargs["defaults"]
    assert defaults_arg["parameters"] == {}


class _RegistryNoKwargs:
    """Test class without get_default_parameters method."""

    pass


@pytest.mark.asyncio
async def test_sync_registry_skips_update_when_no_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify sync does not commit when config matches registry.

    Given: An existing config that matches registry metadata exactly,
    When: sync_registry_to_database is called,
    Then: No changes are made and session is not committed.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_existing",
        value=json.dumps(
            {
                "enabled": False,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryNoKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"existing": entry},
    )
    await factory.sync_registry_to_database()
    updated_setting = cast(Setting, repo.setting)
    assert json.loads(updated_setting.value)["parameters"] == {}


class _RegistryClassNoKwargs:
    """Test class with default parameters returning filled value."""

    @classmethod
    def get_default_parameters(cls, _settings: Any) -> dict[str, Any]:
        return {"filled": True}


@pytest.mark.asyncio
async def test_sync_registry_updates_existing_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify sync updates existing config with registry metadata.

    Given: An existing config with different lifecycle and missing tags/schema,
    When: sync_registry_to_database is called,
    Then: Config is updated with parameters, lifecycle, tags, and schema.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_existing",
        value=json.dumps(
            {
                "enabled": False,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClassNoKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        role=ProcessRoleEnum.CORE,
        tags=("a",),
        parameters_model=None,
        parameters_schema={"shape": "x"},
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"existing": entry},
    )
    await factory.sync_registry_to_database()
    assert repo.last_session is not None
    new_row = repo.last_session.added[-1]
    updated = json.loads(new_row.value)
    assert updated["parameters"] == {"filled": True}
    assert updated["lifecycle"] == ProcessLifecycleEnum.ONE_SHOT.value
    assert updated["tags"] == ["a"]
    assert updated["parameters_schema"] == {"shape": "x"}


@pytest.mark.asyncio
async def test_sync_registry_adds_tags_and_schema_when_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync adds missing tags and schema from registry.

    Given: An existing config without tags and parameters_schema,
    When: sync_registry_to_database is called with registry containing both,
    Then: Tags and schema are added to config and committed.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_existing",
        value=json.dumps(
            {
                "enabled": False,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClass,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("sync",),
        parameters_model=None,
        parameters_schema={"p": 1},
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"existing": entry},
    )
    await factory.sync_registry_to_database()
    assert repo.last_session is not None
    assert repo.last_session.commit_called is True
    new_row = repo.last_session.added[-1]
    updated = json.loads(new_row.value)
    assert updated["tags"] == ["sync"]
    assert updated["parameters_schema"] == {"p": 1}


class _RegistryClassKwargsFailingUpdate:
    """Test class that raises during parameters retrieval."""

    @classmethod
    def get_default_parameters(cls, _settings: Any) -> dict[str, Any]:
        raise RuntimeError("nope")


class _TwoPhaseRepository:
    """Test repository that returns different sessions on subsequent calls."""

    def __init__(self, setting: Setting) -> None:
        self.setting = setting
        self.first_session: _DummySession | None = None
        self.second_session: _DummySession | None = None

    def session(self) -> contextlib.AbstractAsyncContextManager[_DummySession]:
        if self.first_session is None:
            self.first_session = _DummySession(self.setting)
            return self.first_session
        self.second_session = _DummySession(None)
        return self.second_session


@pytest.mark.asyncio
async def test_sync_registry_update_handles_default_parameters_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync handles get_default_parameters failure during update.

    Given: An existing config where registry class get_default_parameters raises,
    When: sync_registry_to_database is called,
    Then: Update uses empty parameters and does not commit invalid state.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_existing",
        value=json.dumps(
            {
                "enabled": False,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClassKwargsFailingUpdate,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"existing": entry},
    )
    await factory.sync_registry_to_database()
    updated_setting = cast(Setting, repo.setting)
    persisted = json.loads(updated_setting.value)
    assert persisted["parameters"] == {}
    assert repo.last_session is not None
    assert repo.last_session.commit_called is False


@pytest.mark.asyncio
async def test_sync_registry_update_handles_missing_record_on_second_fetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync inserts fresh row when record deleted between fetch and update.

    Given: A config that exists on first fetch but is deleted before update,
    When: sync_registry_to_database is called,
    Then: close_and_insert inserts a fresh row and second session commits.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_existing",
        value=json.dumps(
            {
                "enabled": False,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.ONE_SHOT.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _TwoPhaseRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryClassNoKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        role=ProcessRoleEnum.CORE,
        tags=("t",),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"existing": entry},
    )
    await factory.sync_registry_to_database()
    assert repo.first_session is not None
    assert repo.first_session.commit_called is False
    assert repo.second_session is not None
    assert repo.second_session.commit_called is True


@pytest.mark.asyncio
async def test_sync_registry_handles_invalid_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify sync skips config with invalid JSON value.

    Given: A setting with malformed JSON value,
    When: sync_registry_to_database is called,
    Then: Setting is skipped and value remains unchanged.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    bad_setting = Setting(key="process_bad", value="{", session_id="test-session", sequence_id=1)
    repo = _DummyRepository(bad_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryNoKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"bad": entry},
    )
    await factory.sync_registry_to_database()
    assert cast(Setting, repo.setting).value == "{"


class _RegistryWithTagsAlready:
    """Test class with pre-existing tags for sync testing."""

    pass


@pytest.mark.asyncio
async def test_sync_registry_skips_tag_update_when_already_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync does not update tags when already matching.

    Given: A config with tags that match registry tags exactly,
    When: sync_registry_to_database is called,
    Then: Tags remain unchanged and session is not committed.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_tagged",
        value=json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "tags": ["keep"],
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryWithTagsAlready,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("keep",),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"tagged": entry},
    )
    await factory.sync_registry_to_database()
    updated_setting = cast(Setting, repo.setting)
    persisted = json.loads(updated_setting.value)
    assert persisted["tags"] == ["keep"]
    assert repo.last_session is not None
    assert repo.last_session.commit_called is False


@pytest.mark.asyncio
async def test_sync_registry_adds_missing_tags_from_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sync adds tags from registry when config has none.

    Given: A config without tags and registry with tags defined,
    When: sync_registry_to_database is called,
    Then: Tags from registry are added to persisted config.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing_setting = Setting(
        key="process_tagless",
        value=json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "module.Class",
                "method": "start",
                "parameters": {},
                "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
                "role": ProcessRoleEnum.CORE.value,
            }
        ),
        session_id="test-session",
        sequence_id=1,
    )
    repo = _DummyRepository(existing_setting)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    entry = ProcessRegistryEntry(
        class_ref=_RegistryNoKwargs,
        class_path="module.Class",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("new",),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {"tagless": entry},
    )
    await factory.sync_registry_to_database()
    assert repo.last_session is not None
    new_row = repo.last_session.added[-1]
    persisted = json.loads(new_row.value)
    assert persisted["tags"] == ["new"]


@pytest.mark.asyncio
async def test_create_process_config_in_db_includes_tags_and_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _create_process_config_in_db persists tags and schema.

    Given: Defaults dict containing tags and parameters_schema,
    When: _create_process_config_in_db is called,
    Then: Setting is added with tags and schema in JSON value.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _CaptureSession(_RunsSession):
        def __init__(self) -> None:
            super().__init__([])
            self.added_items: list[Any] = []

        async def __aenter__(self) -> _CaptureSession:
            return self

        def add(self, item: Any) -> None:
            self.added_items.append(item)

    class _CaptureRepo:
        def __init__(self) -> None:
            self.session_obj = _CaptureSession()

        def session(self) -> contextlib.AbstractAsyncContextManager[_CaptureSession]:
            return self.session_obj

    repo = _CaptureRepo()
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    await factory._registry_syncer._create_process_config_in_db(
        name="new",
        class_path="module.Class",
        method="start",
        defaults={
            "enabled": True,
            "mode": "thread",
            "parameters": {"k": 1},
            "lifecycle": ProcessLifecycleEnum.ONE_SHOT,
            "role": ProcessRoleEnum.CORE,
            "tags": ["t"],
            "parameters_schema": {"p": True},
        },
    )
    assert repo.session_obj.committed is True
    assert len(repo.session_obj.added_items) == 1
    added = repo.session_obj.added_items[0]
    assert json.loads(added.value)["tags"] == ["t"]
    assert json.loads(added.value)["parameters_schema"] == {"p": True}


@pytest.mark.asyncio
async def test_create_process_config_persists_template(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the public create path persists the source template name.

    Given: create_process_config called with a template,
    When: The Setting row JSON is captured,
    Then: It carries the "template" key for later class resolution.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _CaptureSession(_RunsSession):
        def __init__(self) -> None:
            super().__init__([])
            self.added_items: list[Any] = []

        async def __aenter__(self) -> _CaptureSession:
            return self

        def add(self, item: Any) -> None:
            self.added_items.append(item)

        async def execute(self, *args: Any, **kwargs: Any) -> Any:
            result = MagicMock()
            result.scalar_one_or_none.return_value = None
            return result

    class _CaptureRepo:
        def __init__(self) -> None:
            self.session_obj = _CaptureSession()

        def session(self) -> contextlib.AbstractAsyncContextManager[_CaptureSession]:
            return self.session_obj

    repo = _CaptureRepo()
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    factory._emit_configured_snapshot = AsyncMock()
    factory._emit_summary_snapshot = AsyncMock()
    factory._emit_strategy_list_snapshot = AsyncMock()
    await factory.create_process_config(
        name="strategy_from_template",
        class_path="snapper.strategies.process_wrapper.create_strategy_process.<locals>.X",
        method="start",
        enabled=False,
        mode="thread",
        parameters={},
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=("strategy",),
        template="strategy_heartbeat_consult_btc_1h",
    )
    added = repo.session_obj.added_items[0]
    assert json.loads(added.value)["template"] == "strategy_heartbeat_consult_btc_1h"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "template"),
    [
        ("executor_kraken", None),
        ("executor_kraken_w0000000000a1", None),
        ("ordinary", "executor_kraken"),
        ("ordinary", "executor_kraken_w0000000000a1"),
    ],
)
async def test_create_process_config_rejects_reserved_executor_identities(
    name: str,
    template: str | None,
) -> None:
    """The persistence service enforces executor namespace ownership.

    Given: A requested config using a reserved executor name or template.
    When: The persistence service creates the process config.
    Then: It rejects the identity before writing a Setting.
    """
    factory = ProcessLauncherService(_create_settings())

    with pytest.raises(ValueError, match="executor.*reserved|Executor.*reserved"):
        await factory.create_process_config(
            name=name,
            class_path="test.Process",
            method="start",
            enabled=False,
            mode="thread",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            template=template,
        )


@pytest.mark.asyncio
async def test_create_process_config_rejects_executor_runtime_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The persistence boundary rejects ordinary aliases of executor classes.

    Given: An ordinary process name resolving to a registered executor class.
    When: The persistence service creates its config.
    Then: It rejects the runtime alias before writing a Setting.
    """
    executor_class = type("KrakenExecutor", (), {})
    executor_entry = ProcessRegistryEntry(
        class_ref=executor_class,
        class_path="trusted.KrakenExecutor",
        method="start",
        description="executor",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=("executor",),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    alias_entry = ProcessRegistryEntry(
        class_ref=executor_class,
        class_path="trusted.KrakenExecutorAlias",
        method="start",
        description="alias",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_registered_processes",
        lambda: {
            "executor_kraken": executor_entry,
            "ordinary_alias": alias_entry,
        },
    )
    factory = ProcessLauncherService(_create_settings())

    with pytest.raises(ValueError, match="credential-backed executor runtime"):
        await factory.create_process_config(
            name="ordinary",
            class_path=alias_entry.class_path,
            method="start",
            enabled=False,
            mode="thread",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            template="ordinary_alias",
        )


@pytest.mark.asyncio
async def test_create_process_config_in_db_omits_absent_optional_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _create_process_config_in_db omits absent optional fields.

    Given: Defaults dict without tags and parameters_schema,
    When: _create_process_config_in_db is called,
    Then: Persisted JSON does not include tags or parameters_schema keys.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)

    class _MinimalSession(_RunsSession):
        def __init__(self) -> None:
            super().__init__([])
            self.added_item: Any | None = None

        async def __aenter__(self) -> _MinimalSession:
            return self

        def add(self, item: Any) -> None:
            self.added_item = item

    class _MinimalRepo:
        def __init__(self) -> None:
            self.session_obj = _MinimalSession()

        def session(self) -> contextlib.AbstractAsyncContextManager[_MinimalSession]:
            return self.session_obj

    repo = _MinimalRepo()
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    await factory._registry_syncer._create_process_config_in_db(
        name="minimal",
        class_path="module.Class",
        method="start",
        defaults={
            "enabled": True,
            "mode": "thread",
            "parameters": {},
            "lifecycle": ProcessLifecycleEnum.LONG_RUNNING,
            "role": ProcessRoleEnum.CORE,
        },
    )
    saved = json.loads(cast(Setting, repo.session_obj.added_item).value)
    assert "tags" not in saved
    assert "parameters_schema" not in saved


@pytest.mark.asyncio
async def test_create_process_config_raises_if_exists(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify create_process_config raises ValueError for duplicate name.

    Given: A process config already exists in database,
    When: create_process_config is called with same name,
    Then: ValueError is raised indicating duplicate.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    existing = Setting(key="process_dup", value="{}", session_id="test-session", sequence_id=1)
    repo = _DummyRepository(existing)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    with pytest.raises(ValueError):
        await factory.create_process_config(
            name="dup",
            class_path="module.Class",
            method="start",
            enabled=True,
            mode="thread",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
        )


class TestProcessFactoryDatabasePersistence:
    """Test suite for ProcessLauncherService database persistence methods."""

    @pytest.fixture
    def factory(self) -> ProcessLauncherService:
        """Provide a ProcessLauncherService instance with real settings."""
        settings = get_settings()
        return ProcessLauncherService(settings)

    @pytest.fixture
    def sample_config(self) -> ProcessConfigModel:
        """Provide a sample ProcessConfigModel for testing persistence."""
        return ProcessConfigModel(
            name="test_process",
            enabled=True,
            mode="thread",
            class_path="test.module.TestClass",
            method="start",
            parameters={"param": "value"},
            note="Test process",
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("test", "coverage"),
            parameters_schema={"type": "object"},
        )

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_create_process_run_record_success(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        sample_config: ProcessConfigModel,
    ) -> None:
        """Verify _create_process_run_record persists run to database.

        Given: A ProcessConfigModel and parameters dict,
        When: _create_process_run_record is called,
        Then: A ProcessRun is added to session with correct attributes and committed.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.add = MagicMock()
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        parameters: dict[str, Any] = {"mode": "thread", "parameters": {"param": "value"}}
        run_id = await factory._create_process_run_record(sample_config, parameters)
        assert isinstance(UUID(run_id), UUID)
        mock_session.add.assert_called_once()
        added_run = mock_session.add.call_args[0][0]
        assert isinstance(added_run, ProcessRun)
        assert added_run.public_id == run_id
        assert added_run.process_name == "test_process"
        assert added_run.role == ProcessRoleEnum.CORE.value
        assert added_run.lifecycle == ProcessLifecycleEnum.LONG_RUNNING.value
        assert added_run.status == ProcessRunStatusEnum.RUNNING.value
        assert added_run.parameters == parameters
        assert added_run.tags == ["test", "coverage"]
        assert isinstance(added_run.started_at, datetime)
        mock_session.commit.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_create_process_run_record_with_none_parameters(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        sample_config: ProcessConfigModel,
    ) -> None:
        """Verify _create_process_run_record handles None parameters.

        Given: A ProcessConfigModel and None as parameters,
        When: _create_process_run_record is called,
        Then: The ProcessRun is created with parameters set to None.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.add = MagicMock()
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        run_id = await factory._create_process_run_record(sample_config, None)
        assert isinstance(UUID(run_id), UUID)
        added_run = mock_session.add.call_args[0][0]
        assert added_run.parameters is None

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_update_process_run_record_success(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _update_process_run_record close+inserts with result.

        Given: An existing ProcessRun in the database,
        When: _update_process_run_record is called with SUCCEEDED status and result,
        Then: Old row closed via UPDATE, new row added with updated fields.
        """
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 10
        mock_process_run.public_id = "test-run-id-123"
        mock_process_run.process_name = "test"
        mock_process_run.role = "worker"
        mock_process_run.lifecycle = "transient"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        result_data: dict[str, Any] = {"output": "success", "metrics": {"count": 42}}
        await factory._update_process_run_record(
            "test-run-id-123",
            ProcessRunStatusEnum.SUCCEEDED,
            result=result_data,
        )
        assert mock_session.execute.call_count == 2
        mock_session.add.assert_called_once()
        mock_session.commit.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_update_process_run_record_with_error(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _update_process_run_record close+inserts with error.

        Given: An existing ProcessRun in the database,
        When: _update_process_run_record is called with FAILED status and error,
        Then: Old row closed, new row added with error field.
        """
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 11
        mock_process_run.public_id = "test-run-id-456"
        mock_process_run.process_name = "test"
        mock_process_run.role = "worker"
        mock_process_run.lifecycle = "transient"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        await factory._update_process_run_record(
            "test-run-id-456",
            ProcessRunStatusEnum.FAILED,
            error="Connection failed: timeout after 30s",
        )
        assert mock_session.execute.call_count == 2
        mock_session.add.assert_called_once()
        mock_session.commit.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_update_process_run_record_truncates_long_error(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _update_process_run_record truncates error to 1024 chars.

        Given: An error message longer than 1024 characters,
        When: _update_process_run_record is called with the long error,
        Then: The new row's error is truncated to exactly 1024 characters.
        """
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 12
        mock_process_run.public_id = "test-id"
        mock_process_run.process_name = "test"
        mock_process_run.role = "worker"
        mock_process_run.lifecycle = "transient"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        long_error = "X" * 2000
        await factory._update_process_run_record(
            "test-id",
            ProcessRunStatusEnum.FAILED,
            error=long_error,
        )
        added_obj = mock_session.add.call_args[0][0]
        assert len(added_obj.error) == 1024

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_update_process_run_record_handles_missing_run(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _update_process_run_record handles non-existent run gracefully.

        Given: A run_id that does not exist in the database,
        When: _update_process_run_record is called,
        Then: No commit is performed and no error is raised.
        """
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        await factory._update_process_run_record(
            "nonexistent-run-id",
            ProcessRunStatusEnum.SUCCEEDED,
        )
        mock_session.commit.assert_not_called()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_finalize_process_run_success(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _finalize_process_run close+inserts and removes from active_runs.

        Given: A process with an active run tracked in factory.active_runs,
        When: _finalize_process_run is called with SUCCEEDED status,
        Then: Old row closed, new row added, run removed from active_runs.
        """
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 13
        mock_process_run.public_id = "run-id-789"
        mock_process_run.process_name = "test_process"
        mock_process_run.role = "worker"
        mock_process_run.lifecycle = "transient"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.active_runs["test_process"] = "run-id-789"
        await factory._finalize_process_run(
            "test_process",
            ProcessRunStatusEnum.SUCCEEDED,
            result={"status": "done"},
        )
        assert "test_process" not in factory.active_runs
        mock_session.add.assert_called_once()
        mock_session.commit.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_finalize_process_run_no_active_run(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Verify _finalize_process_run does nothing when no active run exists.

        Given: A process name not present in factory.active_runs,
        When: _finalize_process_run is called,
        Then: No database session is created and method returns silently.
        """
        mock_repo = MagicMock()
        mock_get_repo.return_value = mock_repo
        await factory._finalize_process_run(
            "nonexistent_process",
            ProcessRunStatusEnum.SUCCEEDED,
        )
        mock_repo.session.assert_not_called()


@pytest.mark.asyncio
@patch("snapper.application.process_manager.launcher.get_registered_processes")
@patch("snapper.application.process_manager.launcher.get_repository")
async def test_start_process_by_name_clears_tags_when_schema_missing(
    mock_get_repo: MagicMock,
    mock_get_registry: MagicMock,
) -> None:
    """Verify tags cleared in ProcessConfigModel when schema is missing.

    Given: A registered process with tags but no parameters_schema,
    When: start_process_by_name is called,
    Then: ProcessConfigModel has empty tags, correct lifecycle/role/mode/parameters.
    """
    factory = ProcessLauncherService(get_settings())
    mock_get_registry.return_value = {
        "test_process": ProcessRegistryEntry(
            class_path="test.module.TestClass",
            class_ref=MagicMock(),
            method="start",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("legacy",),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="thread",
        )
    }
    existing_config: dict[str, Any] = {
        "enabled": True,
        "mode": "thread",
        "class": "test.module.TestClass",
        "method": "start",
        "parameters": {},
        "tags": ["stale"],
    }
    setting = MagicMock()
    setting.value = json.dumps(existing_config)
    select_result = MagicMock()
    select_result.scalar_one_or_none.return_value = setting
    session = AsyncMock()
    session.add = MagicMock()
    session.execute.return_value = select_result
    mock_repo = MagicMock()
    mock_repo.session.return_value.__aenter__.return_value = session
    mock_get_repo.return_value = mock_repo
    mock_start = AsyncMock()
    cast(Any, factory).start_process = mock_start
    cast(Any, factory)._start_native_process_monitoring = MagicMock()
    response = await factory.start_process_by_name("test_process")
    assert response.status == "success"
    call_config = mock_start.call_args[0][0]
    assert call_config.tags == ()
    assert call_config.lifecycle == ProcessLifecycleEnum.LONG_RUNNING
    assert call_config.mode == "thread"
    assert call_config.parameters == {}
    assert call_config.role == ProcessRoleEnum.CORE


@pytest.mark.asyncio
@patch("snapper.application.process_manager.registry_syncer.get_registered_processes")
@patch("snapper.application.process_manager.registry_syncer.get_repository")
async def test_sync_registry_to_database_adds_missing_tags(
    mock_get_repo: MagicMock,
    mock_get_registry: MagicMock,
) -> None:
    """Verify sync adds tags and schema from registry to existing config.

    Given: An existing config without tags and registry with tags and schema,
    When: sync_registry_to_database is called,
    Then: Tags and schema are added and changes committed to database.
    """
    factory = ProcessLauncherService(get_settings())

    class DummyProcess:
        pass

    mock_get_registry.return_value = {
        "reg_process": ProcessRegistryEntry(
            class_ref=DummyProcess,
            class_path="test.module.RegClass",
            method="start",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("alpha", "beta"),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=True,
            mode="thread",
        )
    }
    existing_value: dict[str, Any] = {
        "enabled": True,
        "mode": "thread",
        "class": "test.module.RegClass",
        "method": "start",
        "parameters": {},
        "lifecycle": ProcessLifecycleEnum.LONG_RUNNING.value,
        "role": ProcessRoleEnum.CORE.value,
    }
    existing_setting = MagicMock()
    existing_setting.value = json.dumps(existing_value)
    existing_setting.timestamp = None
    existing_setting.updated_by = None
    first_result = MagicMock()
    first_result.scalar_one_or_none.return_value = existing_setting
    update_result = MagicMock()
    update_result.scalar_one_or_none.return_value = existing_setting
    first_session = AsyncMock()
    first_session.execute.return_value = first_result
    update_session = AsyncMock()
    update_session.add = MagicMock()
    update_session.execute.return_value = update_result
    update_session.commit = AsyncMock()
    mock_repo = MagicMock()
    mock_repo.session.return_value.__aenter__.side_effect = [first_session, update_session]
    mock_get_repo.return_value = mock_repo
    await factory.sync_registry_to_database()
    update_session.add.assert_called_once()
    new_row = update_session.add.call_args[0][0]
    updated_config = json.loads(new_row.value)
    assert updated_config["tags"] == ["alpha", "beta"]
    assert updated_config["parameters_schema"] == {"type": "object"}
    assert new_row.updated_by == "sync_registry"
    update_session.commit.assert_awaited_once()


class TestProcessFactoryConfigLoading:
    """Test suite for process configuration loading from database."""

    @pytest.fixture
    def factory(self) -> ProcessLauncherService:
        """Provide ProcessLauncherService instance."""
        settings = get_settings()
        return ProcessLauncherService(settings)

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_success(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test process config loading parses all fields correctly.

        Given: Database contains valid process configuration with all fields.
        When: get_process_configs is called.
        Then: Returns ProcessConfig with correctly parsed fields.
        """
        mock_registry: dict[str, ProcessRegistryEntry] = {
            "test_process": ProcessRegistryEntry(
                class_ref=MagicMock(),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=("test", "coverage"),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode="thread",
            )
        }
        mock_get_registry.return_value = mock_registry
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting = MagicMock()
        mock_setting.key = "process_test_process"
        mock_setting.value = """{
            "enabled": true,
            "mode": "thread",
            "class": "test.module.TestClass",
            "method": "start",
            "parameters": {"param": "value"},
            "note": "Test process"
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_setting]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        config = configs[0]
        assert config.name == "test_process"
        assert config.enabled is True
        assert config.mode == "thread"
        assert config.class_path == "test.module.TestClass"
        assert config.method == "start"
        assert config.parameters == {"param": "value"}
        assert config.note == "Test process"
        assert config.lifecycle == ProcessLifecycleEnum.LONG_RUNNING
        assert config.role == ProcessRoleEnum.CORE
        assert config.tags == ("test", "coverage")
        assert config.parameters_schema == {"type": "object"}

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_removes_only_the_key_prefix(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Embedded ``process_`` text remains part of the canonical name."""
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        row = MagicMock()
        row.key = "process_process_executor_shadow"
        row.value = '{"class": "test.Shadow", "mode": "thread"}'
        result = MagicMock()
        result.scalars.return_value.all.return_value = [row]
        mock_session.execute.return_value = result

        configs = await factory.get_process_configs()

        assert [config.name for config in configs] == ["process_executor_shadow"]

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_unknown_lifecycle_defaults(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test unknown lifecycle value defaults to LONG_RUNNING.

        Given: Database config has invalid lifecycle value.
        When: get_process_configs is called.
        Then: ProcessConfig uses LONG_RUNNING as default lifecycle.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = """{
            "enabled": true,
            "mode": "thread",
            "class": "test.TestClass",
            "lifecycle": "invalid_lifecycle_value"
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_setting]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        assert configs[0].lifecycle == ProcessLifecycleEnum.LONG_RUNNING

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_unknown_role_defaults(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test unknown role value defaults to CORE.

        Given: Database config has invalid role value.
        When: get_process_configs is called.
        Then: ProcessConfig uses CORE as default role.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = """{
            "enabled": true,
            "mode": "thread",
            "class": "test.TestClass",
            "role": "invalid_role_value"
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_setting]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        assert configs[0].role == ProcessRoleEnum.CORE

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_handles_tags_conversion(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test tags list is converted to tuple.

        Given: Database config has tags as JSON array.
        When: get_process_configs is called.
        Then: ProcessConfig.tags is a tuple of strings.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = """{
            "enabled": true,
            "mode": "thread",
            "class": "test.TestClass",
            "tags": ["tag1", "tag2", "tag3"]
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_setting]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        assert configs[0].tags == ("tag1", "tag2", "tag3")
        assert isinstance(configs[0].tags, tuple)

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_skips_invalid_json(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test invalid JSON configs are skipped gracefully.

        Given: Database contains both valid and invalid JSON configs.
        When: get_process_configs is called.
        Then: Only valid configs are returned, invalid ones skipped.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting_invalid = MagicMock()
        mock_setting_invalid.key = "process_invalid"
        mock_setting_invalid.value = "{ invalid json"
        mock_setting_valid = MagicMock()
        mock_setting_valid.key = "process_valid"
        mock_setting_valid.value = """{
            "enabled": true,
            "mode": "thread",
            "class": "test.TestClass"
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [
            mock_setting_invalid,
            mock_setting_valid,
        ]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        assert configs[0].name == "valid"

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_isolates_non_objects_and_invalid_modes(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """One malformed Setting cannot abort the complete process catalogue.

        Given: Valid JSON rows with list/null top levels and an invalid mode,
            followed by one healthy process object.
        When: The shared loader builds the catalogue.
        Then: Every malformed row is isolated and the healthy sibling remains.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        invalid_rows = []
        for index, value in enumerate(
            (
                '["not", "an", "object"]',
                "null",
                '{"class": "test.BadMode", "mode": "bogus"}',
                '{"class": [], "mode": "thread"}',
                '{"class": "test.BadMethod", "method": []}',
                '{"class": "test.BadEnabled", "enabled": "yes"}',
            )
        ):
            row = MagicMock()
            row.key = f"process_invalid_{index}"
            row.value = value
            invalid_rows.append(row)
        valid_row = MagicMock()
        valid_row.key = "process_valid"
        valid_row.value = (
            '{"class": "test.Valid", "mode": "thread", "note": 123, "parameters_schema": 1}'
        )
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [*invalid_rows, valid_row]
        mock_session.execute.return_value = mock_result

        configs = await factory.get_process_configs()

        assert [config.name for config in configs] == ["valid"]
        assert configs[0].note is None
        assert configs[0].parameters_schema is None

    @patch("snapper.application.process_manager.config_resolver.get_registered_processes")
    @patch("snapper.application.process_manager.config_resolver.get_repository")
    async def test_get_process_configs_skips_missing_required_fields(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test configs missing required fields are skipped.

        Given: Database config is missing 'class' field.
        When: get_process_configs is called.
        Then: Config is skipped and empty list returned.
        """
        mock_get_registry.return_value = {}
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_setting = MagicMock()
        mock_setting.key = "process_incomplete"
        mock_setting.value = """{
            "enabled": true,
            "mode": "thread"
        }"""
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_setting]
        mock_session.execute.return_value = mock_result
        configs = await factory.get_process_configs()
        assert len(configs) == 0


class TestProcessFactoryNativeProcessCompletion:
    """Test suite for native process completion handling."""

    @pytest.fixture
    def factory(self) -> ProcessLauncherService:
        """Provide ProcessLauncherService instance."""
        settings = get_settings()
        return ProcessLauncherService(settings)

    @pytest.fixture
    def mock_process_info(self) -> MagicMock:
        """Provide mock ProcessInstanceInfo with exit code 0."""
        mock_info = MagicMock(spec=ProcessInstanceInfo)
        mock_info.process = MagicMock()
        mock_info.process.returncode = 0
        return mock_info

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_success_exit_code_zero(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        mock_process_info: MagicMock,
    ) -> None:
        """Test successful completion with exit code 0 marks run as SUCCEEDED.

        Given: Process completes with exit code 0.
        When: _handle_process_completion is called.
        Then: Process is removed from tracking and run status is SUCCEEDED.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 20
        mock_process_run.public_id = "run-id-123"
        mock_process_run.process_name = "test_process"
        mock_process_run.role = "core"
        mock_process_run.lifecycle = "one_shot"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.started_processes["test_process"] = mock_process_info
        factory.process_lifecycles["test_process"] = ProcessLifecycleEnum.ONE_SHOT
        factory.process_roles["test_process"] = ProcessRoleEnum.CORE
        factory.active_runs["test_process"] = "run-id-123"
        mock_process_info.process.returncode = 0
        await factory._handle_process_completion("test_process", mock_process_info)
        assert "test_process" not in factory.started_processes
        assert "test_process" not in factory.process_lifecycles
        assert "test_process" not in factory.process_roles
        assert "test_process" not in factory.active_runs
        mock_session.add.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_failure_exit_code_nonzero(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        mock_process_info: MagicMock,
    ) -> None:
        """Test non-zero exit code marks run as FAILED with error message.

        Given: Process completes with exit code 1.
        When: _handle_process_completion is called.
        Then: Run status is FAILED and error contains exit code.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 21
        mock_process_run.public_id = "run-id-456"
        mock_process_run.process_name = "test_process"
        mock_process_run.role = "core"
        mock_process_run.lifecycle = "long_running"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.started_processes["test_process"] = mock_process_info
        factory.process_lifecycles["test_process"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["test_process"] = ProcessRoleEnum.CORE
        factory.active_runs["test_process"] = "run-id-456"
        mock_process_info.process.returncode = 1
        await factory._handle_process_completion("test_process", mock_process_info)
        assert "test_process" not in factory.started_processes
        mock_session.add.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_expected_termination(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        mock_process_info: MagicMock,
    ) -> None:
        """Test expected termination marks run as CANCELLED.

        Given: Process is in expected_terminations set.
        When: _handle_process_completion is called.
        Then: Run status is CANCELLED and process removed from set.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 22
        mock_process_run.public_id = "run-id-789"
        mock_process_run.process_name = "test_process"
        mock_process_run.role = "core"
        mock_process_run.lifecycle = "long_running"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.started_processes["test_process"] = mock_process_info
        factory.process_lifecycles["test_process"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.expected_terminations.add("test_process")
        factory.active_runs["test_process"] = "run-id-789"
        mock_process_info.process.returncode = 0
        await factory._handle_process_completion("test_process", mock_process_info)
        assert "test_process" not in factory.expected_terminations
        mock_session.add.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_long_running_unexpected_exit(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        mock_process_info: MagicMock,
    ) -> None:
        """Test long-running process unexpected exit with code 0.

        Given: Long-running process exits unexpectedly with code 0.
        When: _handle_process_completion is called.
        Then: Run status is SUCCEEDED.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.add = MagicMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock()
        mock_process_run.id = 23
        mock_process_run.public_id = "run-id-999"
        mock_process_run.process_name = "test_process"
        mock_process_run.role = "core"
        mock_process_run.lifecycle = "long_running"
        mock_process_run.parameters = None
        mock_process_run.result = None
        mock_process_run.error = None
        mock_process_run.tags = []
        mock_process_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.started_processes["test_process"] = mock_process_info
        factory.process_lifecycles["test_process"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.active_runs["test_process"] = "run-id-999"
        mock_process_info.process.returncode = 0
        await factory._handle_process_completion("test_process", mock_process_info)
        mock_session.add.assert_called_once()

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_non_processinfo_object(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test completion handling for non-ProcessInstanceInfo objects.

        Given: Started process is a plain object, not ProcessInstanceInfo.
        When: _handle_process_completion is called.
        Then: Process is cleaned up from tracking dictionaries.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        plain_object = object()
        factory.started_processes["test_process"] = plain_object
        factory.process_lifecycles["test_process"] = ProcessLifecycleEnum.ONE_SHOT
        factory.active_runs["test_process"] = "run-id-abc"
        await factory._handle_process_completion("test_process", plain_object)
        assert "test_process" not in factory.started_processes
        assert "test_process" not in factory.process_lifecycles

    @patch("snapper.application.process_manager.run_recorder.get_repository")
    async def test_handle_process_completion_cleanup_exception_suppressed(
        self,
        mock_get_repo: MagicMock,
        factory: ProcessLauncherService,
        mock_process_info: MagicMock,
    ) -> None:
        """Test cleanup exceptions are suppressed during completion.

        Given: Spawner cleanup raises RuntimeError.
        When: _handle_process_completion is called.
        Then: Exception is suppressed and process is removed from tracking.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        mock_process_run = MagicMock(spec=ProcessRun)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_process_run
        mock_session.execute.return_value = mock_result
        factory.started_processes["test_process"] = mock_process_info
        factory.active_runs["test_process"] = "run-id-def"
        mock_cleanup = MagicMock(side_effect=RuntimeError("Cleanup failed"))
        factory.spawner.cleanup = mock_cleanup
        mock_process_info.process.returncode = 0
        await factory._handle_process_completion("test_process", mock_process_info)
        mock_cleanup.assert_called_once_with("test_process")
        assert "test_process" not in factory.started_processes


class TestProcessFactoryRegistrySync:
    """Test suite for registry synchronization to database."""

    @pytest.fixture
    def factory(self) -> ProcessLauncherService:
        """Provide ProcessLauncherService instance."""
        settings = get_settings()
        return ProcessLauncherService(settings)

    @pytest.fixture
    def mock_process_class(self) -> type:
        """Provide mock process class with get_default_parameters method."""

        class MockProcess:
            @staticmethod
            def get_default_parameters(settings: Any) -> dict[str, Any]:
                return {"param1": "value1", "param2": 42}

        return MockProcess

    @patch("snapper.application.process_manager.registry_syncer.get_registered_processes")
    @patch("snapper.application.process_manager.registry_syncer.get_repository")
    async def test_sync_registry_creates_new_config(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
        mock_process_class: type,
    ) -> None:
        """Test sync creates new database config for registered process.

        Given: Registry contains process not in database.
        When: sync_registry_to_database is called.
        Then: New setting is created with all fields from registry.
        """
        mock_registry: dict[str, ProcessRegistryEntry] = {
            "new_process": ProcessRegistryEntry(
                class_ref=mock_process_class,
                class_path="test.module.MockProcess",
                method="start",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=("test", "new"),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode="thread",
            )
        }
        mock_get_registry.return_value = mock_registry
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.add = MagicMock()
        mock_session.commit = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None

        async def execute_stub(*args: Any, **kwargs: Any) -> Any:
            return mock_result

        mock_session.execute = execute_stub

        @asynccontextmanager
        async def session_cm() -> AsyncIterator[MagicMock]:
            yield mock_session

        mock_repo.session.side_effect = session_cm
        mock_get_repo.return_value = mock_repo
        await factory.sync_registry_to_database()
        mock_session.add.assert_called_once()
        added_setting = mock_session.add.call_args[0][0]
        assert added_setting.key == "process_new_process"
        config_dict = json.loads(added_setting.value)
        assert config_dict["enabled"] is True
        assert config_dict["class"] == "test.module.MockProcess"
        assert config_dict["method"] == "start"
        assert config_dict["parameters"] == {"param1": "value1", "param2": 42}
        assert config_dict["lifecycle"] == ProcessLifecycleEnum.LONG_RUNNING.value
        assert config_dict["role"] == ProcessRoleEnum.CORE.value
        assert config_dict["tags"] == ["test", "new"]
        assert config_dict["parameters_schema"] == {"type": "object"}

    @patch("snapper.application.process_manager.registry_syncer.get_registered_processes")
    @patch("snapper.application.process_manager.registry_syncer.get_repository")
    async def test_sync_registry_updates_empty_parameters(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
        mock_process_class: type,
    ) -> None:
        """Test sync updates existing config with empty parameters.

        Given: Database config has empty parameters dict.
        When: sync_registry_to_database is called.
        Then: Config is updated with default parameters from process class.
        """
        mock_registry: dict[str, ProcessRegistryEntry] = {
            "existing_process": ProcessRegistryEntry(
                class_ref=mock_process_class,
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.ONE_SHOT,
                role=ProcessRoleEnum.BACKTEST,
                tags=("updated",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        mock_get_registry.return_value = mock_registry
        mock_repo = MagicMock()
        existing_setting = MagicMock()
        existing_setting.key = "process_existing_process"
        existing_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.module.MockProcess",
                "parameters": {},
                "lifecycle": "long_running",
                "role": "core",
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = existing_setting
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.execute.return_value = mock_result
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        await factory.sync_registry_to_database()
        mock_session.add.assert_called_once()
        new_row = mock_session.add.call_args[0][0]
        updated_config = json.loads(new_row.value)
        assert updated_config["parameters"] == {"param1": "value1", "param2": 42}
        assert updated_config["lifecycle"] == ProcessLifecycleEnum.ONE_SHOT.value
        assert updated_config["role"] == ProcessRoleEnum.BACKTEST.value
        mock_session.commit.assert_called()

    @patch("snapper.application.process_manager.registry_syncer.get_registered_processes")
    @patch("snapper.application.process_manager.registry_syncer.get_repository")
    async def test_sync_registry_skips_config_with_existing_parameters(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test sync skips config that already has parameters.

        Given: Database config has non-empty parameters.
        When: sync_registry_to_database is called.
        Then: Existing parameters are preserved, not overwritten.
        """
        mock_registry: dict[str, ProcessRegistryEntry] = {
            "process_with_kwargs": ProcessRegistryEntry(
                class_ref=type("DummyClass", (), {}),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        mock_get_registry.return_value = mock_registry
        mock_repo = MagicMock()
        existing_setting = MagicMock()
        existing_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.Class",
                "parameters": {"existing": "value"},
                "lifecycle": "long_running",
                "role": "core",
            }
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = existing_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        await factory.sync_registry_to_database()
        original_config = json.loads(existing_setting.value)
        assert original_config["parameters"] == {"existing": "value"}

    @patch("snapper.application.process_manager.registry_syncer.get_registered_processes")
    @patch("snapper.application.process_manager.registry_syncer.get_repository")
    async def test_sync_registry_handles_json_decode_error(
        self,
        mock_get_repo: MagicMock,
        mock_get_registry: MagicMock,
        factory: ProcessLauncherService,
    ) -> None:
        """Test sync handles corrupted JSON in existing config.

        Given: Database config contains invalid JSON.
        When: sync_registry_to_database is called.
        Then: Error is handled gracefully without raising exception.
        """
        mock_registry: dict[str, ProcessRegistryEntry] = {
            "corrupted_process": ProcessRegistryEntry(
                class_ref=type("TestClass", (), {}),
                class_path="",
                method="",
                description="",
                priority=0,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode="thread",
            )
        }
        mock_get_registry.return_value = mock_registry
        mock_repo = MagicMock()
        existing_setting = MagicMock()
        existing_setting.key = "process_corrupted_process"
        existing_setting.value = "{ invalid json"
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = existing_setting
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_repo.session.return_value.__aenter__.return_value = mock_session
        mock_get_repo.return_value = mock_repo
        await factory.sync_registry_to_database()


@pytest.mark.asyncio
async def test_start_all_processes_core_failure_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify CoreProcessStartupError raised when enabled CORE fails.

    Given: An enabled CORE process that raises on start,
    When: start_all_processes is called,
    Then: CoreProcessStartupError is raised with the failed process name.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory)._start_native_process_monitoring = mock.Mock()
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
    monkeypatch.setattr(factory, "start_process", mock.AsyncMock(side_effect=RuntimeError("boom")))
    with pytest.raises(CoreProcessStartupError) as exc_info:
        await factory.start_all_processes()
    assert "zmq_broker" in exc_info.value.failed_processes
    factory.start_process.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_all_processes_non_core_failure_continues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify non-CORE failure does not raise.

    Given: An enabled TASK process that raises on start,
    When: start_all_processes is called,
    Then: No exception is raised.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory)._start_native_process_monitoring = mock.Mock()
    config = ProcessConfigModel(
        name="backfill",
        enabled=True,
        mode="thread",
        class_path="test.Backfill",
        method="start",
        parameters={},
        role=ProcessRoleEnum.TASK,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    monkeypatch.setattr(factory, "start_process", mock.AsyncMock(side_effect=RuntimeError("boom")))
    await factory.start_all_processes()


@pytest.mark.asyncio
async def test_start_all_processes_one_shot_core_failure_does_not_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify one-shot CORE failure does not abort startup.

    Given: An enabled ONE_SHOT CORE process that raises on start,
    When: start_all_processes is called,
    Then: No CoreProcessStartupError is raised (one-shot CORE is not fail-closed).
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    cast(Any, factory)._start_native_process_monitoring = mock.Mock()
    config = ProcessConfigModel(
        name="init_db",
        enabled=True,
        mode="thread",
        class_path="test.InitDb",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    monkeypatch.setattr(factory, "start_process", mock.AsyncMock(side_effect=RuntimeError("boom")))
    await factory.start_all_processes()


@pytest.mark.asyncio
async def test_start_all_completed_one_shot_does_not_restore_persisted_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Boot bookkeeping preserves a completed thread ONE_SHOT cleanup.

    Given: A thread one-shot that records its terminal generation during boot.
    When: The boot launcher finishes bookkeeping for the completed process.
    Then: It preserves terminal cleanup without restoring restart source state.
    """
    factory = ProcessLauncherService(_create_settings())
    config = ProcessConfigModel(
        name="init_once",
        enabled=True,
        mode="thread",
        class_path="test.InitOnce",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_nonce="nonce-once",
    )
    monkeypatch.setattr(
        factory,
        "get_process_configs",
        AsyncMock(return_value=[config]),
    )

    async def _complete_one_shot(started: ProcessConfigModel) -> None:
        factory._record_terminal_no_restart(started)
        factory._clear_watchdog_state(started.name)

    monkeypatch.setattr(factory, "start_process", AsyncMock(side_effect=_complete_one_shot))
    monkeypatch.setattr(factory, "_start_native_process_monitoring", MagicMock())

    await factory.start_all_processes()

    assert config.name not in factory._desired_state
    assert config.name not in factory._persisted_restart_sources
    assert factory._terminal_no_restart_generation[config.name] == (
        factory._config_generation(config)
    )
    assert factory._last_applied_restart_nonce[config.name] == "nonce-once"


@pytest.mark.asyncio
async def test_reconcile_completed_strategy_uses_persisted_terminal_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A scoped ONE_SHOT terminal marker matches its raw persisted config.

    Given: A scoped one-shot whose prepared wallet differs from persisted JSON.
    When: Reconcile observes the completed raw generation again.
    Then: It adopts the terminal marker and does not restart the process.
    """
    name = "scoped_once"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    persisted = ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.ScopedOnce",
        method="start",
        parameters={
            "operator_public_id": "operator-a",
            "wallet_public_id": "label:desk-wallet",
        },
        role=ProcessRoleEnum.STRATEGY,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_nonce="nonce-once",
        tags=("strategy",),
    )
    prepared = replace(
        persisted,
        parameters={
            "operator_public_id": "operator-a",
            "wallet_public_id": "019f0000-0000-7000-8000-000000000001",
        },
    )
    serialized = json.dumps({"revision": "persisted"})
    registry_catalog = build_strategy_process_registry_catalog({})
    monkeypatch.setattr(
        factory,
        "_load_current_persisted_snapshot",
        AsyncMock(return_value=_PersistedProcessSnapshot(serialized, persisted)),
    )
    monkeypatch.setattr(
        factory,
        "_load_process_setting_value_by_name",
        AsyncMock(return_value=serialized),
    )
    monkeypatch.setattr(
        factory,
        "_prepare_owned_config_for_start",
        AsyncMock(return_value=prepared),
    )

    async def _complete_one_shot(started_config: ProcessConfigModel) -> None:
        factory._record_terminal_no_restart(started_config)
        factory._clear_watchdog_state(started_config.name)

    start_mock = AsyncMock(side_effect=_complete_one_shot)
    monkeypatch.setattr(factory, "start_process", start_mock)
    monkeypatch.setattr(factory, "_start_native_process_monitoring", MagicMock())

    started = await factory._reconcile_start_owned(
        persisted,
        registry_catalog=registry_catalog,
    )

    assert started is True
    assert factory._terminal_no_restart_generation[name] == factory._config_generation(persisted)
    assert factory._last_applied_restart_nonce[name] == "nonce-once"
    assert name not in factory._persisted_restart_sources
    start_mock.reset_mock()

    await factory._reconcile_one(persisted)

    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_queued_local_start_rechecks_current_foreign_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale local reconcile cannot start after a persisted ownership handoff.

    Given: A queued local config whose persisted owner becomes foreign.
    When: Reconcile re-attests ownership under the name lock.
    Then: It refuses the stale start without arming desired state.
    """
    name = "ownership_handoff"
    factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
    stale_local = ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Worker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    current_foreign = replace(stale_local, role=ProcessRoleEnum.STRATEGY)
    serialized = json.dumps({"role": "strategy"})
    registry_catalog = build_strategy_process_registry_catalog({})
    monkeypatch.setattr(
        factory,
        "_load_current_persisted_snapshot",
        AsyncMock(return_value=_PersistedProcessSnapshot(serialized, current_foreign)),
    )
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)

    started = await factory._reconcile_start_owned(
        stale_local,
        registry_catalog=registry_catalog,
    )

    assert started is False
    start_mock.assert_not_awaited()
    assert name not in factory._desired_state


@pytest.mark.asyncio
async def test_reconcile_queued_start_rechecks_current_config_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale reconcile does not substitute a newly edited local config.

    Given: A queued config whose persisted generation is edited before start.
    When: Reconcile reloads the exact current snapshot.
    Then: It rejects the stale decision rather than launching the new config.
    """
    name = "config_edit"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    stale = ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Worker",
        method="start",
        parameters={"revision": 1},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    current = replace(stale, parameters={"revision": 2})
    serialized = json.dumps({"revision": 2})
    registry_catalog = build_strategy_process_registry_catalog({})
    monkeypatch.setattr(
        factory,
        "_load_current_persisted_snapshot",
        AsyncMock(return_value=_PersistedProcessSnapshot(serialized, current)),
    )
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)

    started = await factory._reconcile_start_owned(
        stale,
        registry_catalog=registry_catalog,
    )

    assert started is False
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_strategy_rechecks_exact_setting_after_scope_await(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Setting edit during grant validation blocks the queued strategy start.

    Given: A strategy Setting that changes while scope validation awaits.
    When: Reconcile performs its final exact-value recheck.
    Then: It refuses the stale launch without starting the strategy.
    """
    name = "scope_edit"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Strategy",
        method="start",
        parameters={
            "operator_public_id": "operator-a",
            "wallet_public_id": "wallet-a",
        },
        role=ProcessRoleEnum.STRATEGY,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        tags=("strategy",),
    )
    serialized = json.dumps({"revision": 1})
    changed = json.dumps({"revision": 2})
    registry_catalog = build_strategy_process_registry_catalog({})
    entered_scope = asyncio.Event()
    release_scope = asyncio.Event()

    async def _prepare(
        pending: ProcessConfigModel,
        _classification: StrategyProcessClassification,
        _catalog: object,
    ) -> ProcessConfigModel:
        entered_scope.set()
        await release_scope.wait()
        return pending

    monkeypatch.setattr(
        factory,
        "_load_current_persisted_snapshot",
        AsyncMock(return_value=_PersistedProcessSnapshot(serialized, config)),
    )
    setting_loader = AsyncMock(return_value=serialized)
    monkeypatch.setattr(factory, "_load_process_setting_value_by_name", setting_loader)
    monkeypatch.setattr(factory, "_prepare_owned_config_for_start", _prepare)
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "start_process", start_mock)

    start_task = asyncio.create_task(
        factory._reconcile_start_owned(
            config,
            registry_catalog=registry_catalog,
        )
    )
    await entered_scope.wait()
    setting_loader.return_value = changed
    release_scope.set()

    started = await start_task

    assert started is False
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_restart_attests_under_lock_before_destructive_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale restart candidate cannot stop the valid live predecessor.

    Given: A nonce restart candidate superseded before its locked attestation.
    When: Reconcile evaluates the queued restart.
    Then: It preserves the predecessor, budgets, fence, and pending recovery.
    """
    name = "stale_restart_candidate"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    current = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.Worker",
        method="start",
        parameters={"revision": 1},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-1",
    )
    observed = replace(current, restart_nonce="nonce-2")
    serialized = json.dumps({"revision": 1, "restart_nonce": "nonce-1"})
    registry_catalog = build_strategy_process_registry_catalog({})
    predecessor = MagicMock(spec=RegisterableProcess)
    factory.started_processes[name] = predecessor
    factory._desired_state[name] = _DesiredState.RUNNING
    factory._last_applied_restart_nonce[name] = "nonce-1"
    factory._restart_attempts[name] = 3
    factory._total_failed_restarts[name] = 7
    pending_restart = MagicMock()
    pending_restart.done.return_value = False
    factory._restart_tasks[name] = pending_restart
    events: list[tuple[str, bool]] = []

    async def _load_snapshot(process_name: str) -> _PersistedProcessSnapshot:
        assert process_name == name
        events.append(("attest", factory._restart_lock_for(name).locked()))
        return _PersistedProcessSnapshot(serialized, current)

    async def _destructive_public_stop(process_name: str) -> MagicMock:
        assert process_name == name
        events.append(("stop", factory._restart_lock_for(name).locked()))
        factory.started_processes.pop(name, None)
        factory._desired_state.pop(name, None)
        return MagicMock()

    snapshot_loader = AsyncMock(side_effect=_load_snapshot)
    public_stop = AsyncMock(side_effect=_destructive_public_stop)
    locked_stop = AsyncMock()
    cancel_restart = AsyncMock()
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
    monkeypatch.setattr(factory, "stop_process_by_name", public_stop)
    monkeypatch.setattr(factory, "_stop_process_by_name_locked", locked_stop)
    monkeypatch.setattr(factory, "_cancel_restart_tasks_locked", cancel_restart)
    monkeypatch.setattr(factory, "start_process", start_mock)

    await factory._reconcile_one(
        observed,
        registry_catalog=registry_catalog,
    )

    assert events == [("attest", True)]
    public_stop.assert_not_awaited()
    locked_stop.assert_not_awaited()
    cancel_restart.assert_not_awaited()
    start_mock.assert_not_awaited()
    snapshot_loader.assert_awaited_once_with(name)
    assert factory.started_processes[name] is predecessor
    assert factory._desired_state[name] is _DesiredState.RUNNING
    assert factory._last_applied_restart_nonce[name] == "nonce-1"
    assert factory._stop_request_generation.get(name, 0) == 0
    assert factory._restart_attempts[name] == 3
    assert factory._total_failed_restarts[name] == 7
    assert factory._restart_tasks[name] is pending_restart


@pytest.mark.asyncio
async def test_reconcile_restart_rechecks_setting_after_recovery_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Setting edit during recovery cancellation blocks destructive stop.

    Given: A valid nonce restart whose recovery cancellation is still awaiting.
    When: The exact Setting changes before cancellation returns.
    Then: The second attestation preserves the live predecessor without spawning.
    """
    name = "setting_changed_during_cancel"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    current = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.Worker",
        method="start",
        parameters={"revision": 1},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-1",
    )
    requested = replace(current, restart_nonce="nonce-2")
    serialized_current = json.dumps({"revision": 1, "restart_nonce": "nonce-1"})
    serialized_requested = json.dumps({"revision": 1, "restart_nonce": "nonce-2"})
    persisted = {"serialized": serialized_requested, "config": requested}
    predecessor = MagicMock(spec=RegisterableProcess)
    factory.started_processes[name] = predecessor
    factory._desired_state[name] = _DesiredState.RUNNING
    factory._last_applied_restart_nonce[name] = "nonce-1"
    cancel_entered = asyncio.Event()
    release_cancel = asyncio.Event()

    async def _load_snapshot(process_name: str) -> _PersistedProcessSnapshot:
        assert process_name == name
        assert factory._restart_lock_for(name).locked() is True
        return _PersistedProcessSnapshot(
            cast(str, persisted["serialized"]),
            cast(ProcessConfigModel, persisted["config"]),
        )

    async def _load_exact(process_name: str) -> str:
        assert process_name == name
        return cast(str, persisted["serialized"])

    async def _cancel_recovery(process_name: str) -> None:
        assert process_name == name
        cancel_entered.set()
        await release_cancel.wait()

    snapshot_loader, exact_loader, locked_stop, start_mock = (
        AsyncMock(side_effect=_load_snapshot),
        AsyncMock(side_effect=_load_exact),
        AsyncMock(),
        AsyncMock(),
    )
    for attribute, value in (
        ("_load_current_persisted_snapshot", snapshot_loader),
        ("_load_process_setting_value_by_name", exact_loader),
        (
            "_prepare_owned_config_for_start",
            AsyncMock(side_effect=lambda pending, *_args: pending),
        ),
        ("_cancel_restart_tasks_locked", _cancel_recovery),
        ("_stop_process_by_name_locked", locked_stop),
        ("start_process", start_mock),
    ):
        monkeypatch.setattr(factory, attribute, value)

    restart_task = asyncio.create_task(
        factory._reconcile_restart(
            requested,
            registry_catalog=build_strategy_process_registry_catalog({}),
        )
    )
    try:
        await cancel_entered.wait()
        persisted.update(serialized=serialized_current, config=current)
        release_cancel.set()
        restarted = await restart_task
    finally:
        release_cancel.set()
        if not restart_task.done():
            restart_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await restart_task

    assert restarted is False
    assert snapshot_loader.await_count == 2
    assert exact_loader.await_count == 1
    locked_stop.assert_not_awaited()
    start_mock.assert_not_awaited()
    assert factory.started_processes[name] is predecessor
    assert factory._last_applied_restart_nonce[name] == "nonce-1"


@pytest.mark.asyncio
async def test_reconcile_restart_rechecks_setting_after_destructive_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Setting that changes during stop cannot spawn the stale successor.

    Given: A valid nonce restart whose Setting changes while stop is awaiting.
    When: Reconcile re-attests after the destructive stop boundary.
    Then: It leaves the predecessor stopped without spawning the stale successor.
    """
    name = "setting_changed_during_stop"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    current = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.Worker",
        method="start",
        parameters={"revision": 1},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-1",
    )
    observed = replace(current, restart_nonce="nonce-2")
    serialized_current = json.dumps({"revision": 1, "restart_nonce": "nonce-1"})
    serialized_observed = json.dumps({"revision": 1, "restart_nonce": "nonce-2"})
    registry_catalog = build_strategy_process_registry_catalog({})
    factory.started_processes[name] = MagicMock(spec=RegisterableProcess)
    factory._desired_state[name] = _DesiredState.RUNNING
    factory._last_applied_restart_nonce[name] = "nonce-1"
    persisted = {"serialized": serialized_observed, "config": observed}
    stop_entered = asyncio.Event()
    release_stop = asyncio.Event()

    async def _load_snapshot(process_name: str) -> _PersistedProcessSnapshot:
        assert process_name == name
        assert factory._restart_lock_for(name).locked() is True
        return _PersistedProcessSnapshot(
            cast(str, persisted["serialized"]),
            cast(ProcessConfigModel, persisted["config"]),
        )

    async def _load_exact(process_name: str) -> str:
        assert process_name == name
        assert factory._restart_lock_for(name).locked() is True
        return cast(str, persisted["serialized"])

    async def _stop_locked(process_name: str) -> tuple[ProcessStopResult, bool]:
        assert process_name == name
        assert factory._restart_lock_for(name).locked() is True
        stop_entered.set()
        await release_stop.wait()
        factory.started_processes.pop(name, None)
        factory._clear_watchdog_state(name)
        return (
            ProcessStopResult(
                status=StopProcessStatusEnum.SUCCESS,
                message=f"Process '{name}' stopped successfully",
            ),
            False,
        )

    snapshot_loader, exact_loader, prepare_mock, locked_stop, start_mock = (
        AsyncMock(side_effect=_load_snapshot),
        AsyncMock(side_effect=_load_exact),
        AsyncMock(side_effect=lambda pending, *_args: pending),
        AsyncMock(side_effect=_stop_locked),
        AsyncMock(),
    )
    for attribute, value in (
        ("_load_current_persisted_snapshot", snapshot_loader),
        ("_load_process_setting_value_by_name", exact_loader),
        ("_prepare_owned_config_for_start", prepare_mock),
        ("_stop_process_by_name_locked", locked_stop),
        ("_emit_summary_snapshot", AsyncMock()),
        ("start_process", start_mock),
    ):
        monkeypatch.setattr(factory, attribute, value)

    restart_task = asyncio.create_task(
        factory._reconcile_restart(
            observed,
            registry_catalog=registry_catalog,
        )
    )
    try:
        await stop_entered.wait()
        persisted.update(serialized=serialized_current, config=current)
        release_stop.set()
        restarted = await restart_task
    finally:
        release_stop.set()
        if not restart_task.done():
            restart_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await restart_task

    assert restarted is False
    locked_stop.assert_awaited_once_with(name)
    start_mock.assert_not_awaited()
    assert (
        snapshot_loader.await_count,
        exact_loader.await_count,
        factory._last_applied_restart_nonce[name],
        factory._stop_request_generation[name],
        name in factory.started_processes,
        factory._restart_lock_for(name).locked(),
    ) == (3, 2, "nonce-1", 1, False, False)


@pytest.mark.asyncio
async def test_reconcile_restart_commits_process_before_cancelled_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation after native spawn cannot bounce the successor again.

    Given: A nonce restart whose PROCESS successor is installed successfully.
    When: The first post-spawn summary await is cancelled.
    Then: Cancellation propagates, the nonce is applied, and the next tick is a no-op.
    """
    name = "process_commit_before_summary"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    previous = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path="test.Worker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-1",
    )
    requested = replace(previous, restart_nonce="nonce-2")
    serialized = json.dumps({"mode": "process", "restart_nonce": "nonce-2"})
    predecessor = MagicMock(spec=RegisterableProcess)
    successor = MagicMock(spec=ProcessInstanceInfo)
    successor.pid = 4321
    successor.launch_generation = None
    successor.run_public_id = None
    factory.started_processes[name] = predecessor
    factory._desired_state[name] = _DesiredState.RUNNING
    factory._last_applied_restart_nonce[name] = "nonce-1"
    summary_calls = 0

    async def _load_snapshot(process_name: str) -> _PersistedProcessSnapshot:
        assert process_name == name
        return _PersistedProcessSnapshot(serialized, requested)

    async def _stop_locked(process_name: str) -> tuple[ProcessStopResult, bool]:
        assert process_name == name
        factory.started_processes.pop(name, None)
        factory._clear_watchdog_state(name)
        return (
            ProcessStopResult(
                status=StopProcessStatusEnum.SUCCESS,
                message=f"Process '{name}' stopped successfully",
            ),
            False,
        )

    async def _summary() -> None:
        nonlocal summary_calls
        summary_calls += 1
        if summary_calls == 2:
            raise asyncio.CancelledError

    snapshot_loader = AsyncMock(side_effect=_load_snapshot)
    exact_loader = AsyncMock(return_value=serialized)
    locked_stop = AsyncMock(side_effect=_stop_locked)
    spawn_mock = MagicMock(return_value=successor)
    monitor_mock = MagicMock()
    monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
    monkeypatch.setattr(factory, "_load_process_setting_value_by_name", exact_loader)
    monkeypatch.setattr(
        factory,
        "_prepare_owned_config_for_start",
        AsyncMock(side_effect=lambda pending, *_args: pending),
    )
    monkeypatch.setattr(factory, "_stop_process_by_name_locked", locked_stop)
    monkeypatch.setattr(factory, "_cancel_restart_tasks_locked", AsyncMock())
    monkeypatch.setattr(factory, "_try_create_run_record", AsyncMock(return_value=None))
    monkeypatch.setattr(factory, "_emit_summary_snapshot", _summary)
    monkeypatch.setattr(factory, "_start_native_process_monitoring", monitor_mock)
    monkeypatch.setattr(factory.spawner, "spawn", spawn_mock)

    with pytest.raises(asyncio.CancelledError):
        await factory._reconcile_restart(
            requested,
            registry_catalog=build_strategy_process_registry_catalog({}),
        )

    assert factory.started_processes[name] is successor
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert factory._persisted_restart_sources[name].configuration_digest == (
        process_configuration_digest(serialized)
    )

    await factory._reconcile_one(
        requested,
        registry_catalog=build_strategy_process_registry_catalog({}),
    )

    locked_stop.assert_awaited_once_with(name)
    assert spawn_mock.call_count == 1
    assert summary_calls == 2
    monitor_mock.assert_called()


@pytest.mark.asyncio
async def test_async_task_commit_survives_cancelled_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An async retained owner survives cancellation after dispatch.

    Given: A persisted async process whose task crossed the launch commit.
    When: Its post-start summary await is cancelled.
    Then: Source and nonce remain applied and reconcile cannot duplicate it.
    """
    name = "async_commit_before_summary"
    tracker: list[str] = []
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="tests.application.process_manager.test_process_launcher.AsyncProcess",
        method="start",
        parameters=cast(JsonObject, {"tracker": tracker}),
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-2",
    )
    source = factory._persisted_restart_source(config)
    resolved = _PersistedRestartRefresh(config, config, source)
    summary_entered = asyncio.Event()

    async def _blocked_summary() -> None:
        summary_entered.set()
        await asyncio.Event().wait()

    factory._arm_desired_running(name)
    monkeypatch.setattr(factory, "_try_create_run_record", AsyncMock(return_value=None))
    monkeypatch.setattr(factory, "_emit_summary_snapshot", _blocked_summary)
    start_task = asyncio.create_task(factory._apply_persisted_launch_transaction(resolved, 0))
    await summary_entered.wait()
    child_task = factory.process_tasks[name]
    start_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await start_task

    assert tracker == ["async"]
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert factory._persisted_restart_sources[name] == source
    assert factory.process_tasks[name] is child_task

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()

    monkeypatch.setattr(factory, "_emit_summary_snapshot", AsyncMock())
    factory.expected_terminations.add(name)
    child_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await child_task
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_sync_one_shot_commit_survives_cancel_and_finalize_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dispatched sync one-shot remains single-run through cancellation.

    Given: A sync ONE_SHOT whose tracked executor owner is still in flight.
    When: Reconcile is cancelled and later run finalization fails.
    Then: The nonce and terminal generation persist and no tick executes it twice.
    """
    name = "sync_one_shot_commit"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.SyncOnce",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
        restart_nonce="nonce-2",
    )
    source = factory._persisted_restart_source(config)
    resolved = _PersistedRestartRefresh(
        launch_config=config,
        persisted_config=config,
        source=source,
    )
    entered = asyncio.Event()
    release = asyncio.Event()
    completion = asyncio.Event()
    run_count = 0

    class SyncOnce:
        """Synchronous one-shot used by the launch-commit regression."""

        def start(self) -> None:
            """Record exactly one body execution."""
            nonlocal run_count
            run_count += 1

    async def _run_sync(method: object) -> None:
        assert callable(method)
        method()
        entered.set()
        await release.wait()

    async def _create_run(_config: ProcessConfigModel) -> str:
        factory.active_runs[name] = "run-sync-once"
        factory.active_run_started_at[name] = datetime.now(UTC)
        return "run-sync-once"

    async def _start_locked() -> bool:
        async with factory._restart_lock_for(name):
            return bool(await factory._start_resolved_reconcile_locked(config, resolved, 0))

    original_cleanup = factory._cleanup_task_tracking

    def _cleanup(name_to_clean: str, task_to_clean: asyncio.Task[object]) -> None:
        original_cleanup(name_to_clean, task_to_clean)
        completion.set()

    finalizer = AsyncMock(side_effect=RuntimeError("finalize unavailable"))
    for attribute, value in (
        ("import_class", lambda *_args: SyncOnce),
        ("_run_sync_method_in_executor", _run_sync),
        ("_try_create_run_record", _create_run),
        ("_emit_summary_snapshot", AsyncMock()),
        ("_cleanup_task_tracking", _cleanup),
    ):
        monkeypatch.setattr(factory, attribute, value)
    monkeypatch.setattr(
        factory._run_recorder,
        "update_run_record",
        finalizer,
    )

    start_task = asyncio.create_task(_start_locked())
    await entered.wait()
    child_task = factory.process_tasks[name]
    start_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await start_task

    assert run_count == 1
    assert factory.started_processes[name].__class__ is SyncOnce
    assert factory._last_applied_restart_nonce[name] == "nonce-2"

    await factory._reconcile_one(config)
    assert run_count == 1

    release.set()
    await child_task
    await asyncio.wait_for(completion.wait(), timeout=1.0)

    finalizer.assert_awaited_once()
    assert name not in factory.process_tasks
    assert name not in factory.started_processes
    assert name not in factory._desired_state
    assert factory._terminal_no_restart_generation[name] == source.effective_generation
    assert factory._last_applied_restart_nonce[name] == "nonce-2"

    await factory._reconcile_one(config)
    assert run_count == 1


def _core_process_classification() -> StrategyProcessClassification:
    """Build the non-strategy classification used by manual-start regressions."""
    return StrategyProcessClassification(
        treat_as_strategy=False,
        parameters=None,
        row_role=ProcessRoleEnum.CORE,
        registry_role=None,
    )


@pytest.mark.asyncio
async def test_manual_one_shot_failure_preserves_terminal_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pre-dispatch manual failure cannot consume a terminal generation.

    Given: An unmanaged completed ONE_SHOT with an unchanged persisted marker.
    When: A deliberate manual rerun fails before dispatch commits.
    Then: The exact old marker and unmanaged resting state are restored.
    """
    name = "manual_terminal_failure"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.OneShot",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
        restart_nonce="nonce-1",
    )
    serialized = json.dumps({"lifecycle": "one_shot", "restart_nonce": "nonce-1"})
    terminal_generation = factory._config_generation(config)
    factory._terminal_no_restart_generation[name] = terminal_generation
    monkeypatch.setattr(
        factory,
        "_load_matching_process_setting_value",
        AsyncMock(return_value=serialized),
    )
    monkeypatch.setattr(
        factory,
        "_start_in_process",
        AsyncMock(side_effect=RuntimeError("import failed")),
    )
    monkeypatch.setattr(factory, "_try_create_run_record", AsyncMock(return_value=None))

    result = await factory._start_loaded_process_by_name(
        config,
        _core_process_classification(),
        expected_configuration_digest=process_configuration_digest(serialized),
        persisted_source_config=config,
        observed_stop_generation=0,
    )

    assert result.status is StartProcessStatusEnum.ERROR
    assert factory._terminal_no_restart_generation[name] == terminal_generation
    assert name not in factory._desired_state
    assert name not in factory._persisted_restart_sources
    assert name not in factory._launch_commit_generation

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_one_shot_cancel_preserves_terminal_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation before dispatch restores the manual terminal boundary.

    Given: An unmanaged completed ONE_SHOT and a blocked pre-dispatch start.
    When: The manual-start coroutine is cancelled before any launch commits.
    Then: Cancellation propagates without losing the marker or arming recovery.
    """
    name = "manual_terminal_cancel"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.OneShot",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
        restart_nonce="nonce-1",
    )
    serialized = json.dumps({"lifecycle": "one_shot", "restart_nonce": "nonce-1"})
    terminal_generation = factory._config_generation(config)
    factory._terminal_no_restart_generation[name] = terminal_generation
    entered = asyncio.Event()

    async def _block_before_dispatch(_config: ProcessConfigModel) -> None:
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(
        factory,
        "_load_matching_process_setting_value",
        AsyncMock(return_value=serialized),
    )
    monkeypatch.setattr(factory, "_start_in_process", _block_before_dispatch)
    monkeypatch.setattr(factory, "_try_create_run_record", AsyncMock(return_value=None))

    start_task = asyncio.create_task(
        factory._start_loaded_process_by_name(
            config,
            _core_process_classification(),
            expected_configuration_digest=process_configuration_digest(serialized),
            persisted_source_config=config,
            observed_stop_generation=0,
        )
    )
    await entered.wait()
    start_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await start_task

    assert factory._terminal_no_restart_generation[name] == terminal_generation
    assert name not in factory._desired_state
    assert name not in factory._persisted_restart_sources
    assert name not in factory._launch_commit_generation


@pytest.mark.asyncio
async def test_manual_persisted_cancel_settles_commit_under_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual persisted cancellation settles its retained owner atomically.

    Given: A manual persisted start whose owner has committed.
    When: Cancellation lands in post-start work.
    Then: It propagates after source and nonce settle under the name lock.
    """
    name = "manual_persisted_commit_cancel"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = replace(
        _watchdog_config(name=name, tags=()),
        mode=ProcessModeEnum.THREAD,
        restart_nonce="nonce-2",
    )
    serialized = json.dumps({"restart_nonce": "nonce-2"})
    successor = MagicMock(spec=RegisterableProcess)

    async def _cancel_after_commit(launch_config: ProcessConfigModel) -> None:
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory._restart_configs[name] = launch_config
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)
        raise asyncio.CancelledError

    original_settle = factory._settle_interrupted_persisted_launch

    async def _locked_settle(
        resolved: _PersistedRestartRefresh,
        observed_launch_generation: int,
        observed_stop_generation: int,
    ) -> bool:
        assert factory._restart_lock_for(name).locked()
        settled = await original_settle(
            resolved,
            observed_launch_generation,
            observed_stop_generation,
        )
        assert isinstance(settled, bool)
        return settled

    monkeypatch.setattr(
        factory,
        "_load_matching_process_setting_value",
        AsyncMock(return_value=serialized),
    )
    monkeypatch.setattr(factory, "start_process", AsyncMock(side_effect=_cancel_after_commit))
    monkeypatch.setattr(factory, "_settle_interrupted_persisted_launch", _locked_settle)

    with pytest.raises(asyncio.CancelledError):
        await factory._start_loaded_process_by_name(
            config,
            _core_process_classification(),
            expected_configuration_digest=process_configuration_digest(serialized),
            persisted_source_config=config,
            observed_stop_generation=0,
        )

    assert factory.started_processes[name] is successor
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert name in factory._persisted_restart_sources

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_synthetic_cancel_preserves_committed_instance_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual synthetic cancellation preserves its exact committed owner.

    Given: A per-wallet executor whose launch owner has committed.
    When: Cancellation lands before the manual response is built.
    Then: The owner, config, and watchdog remain live under the name lock.
    """
    name = "executor_kraken_w0000000000a1"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = _watchdog_config(name=name)
    successor = MagicMock(spec=RegisterableProcess)

    async def _cancel_after_commit(launch_config: ProcessConfigModel) -> None:
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory._restart_configs[name] = launch_config
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)
        raise asyncio.CancelledError

    original_stop_check = factory._restart_spawn_was_overtaken_by_stop

    def _locked_stop_check(process_name: str, observed_stop_generation: int) -> bool:
        assert factory._restart_lock_for(name).locked()
        stop_won = original_stop_check(process_name, observed_stop_generation)
        assert isinstance(stop_won, bool)
        return stop_won

    monkeypatch.setattr(
        factory,
        "_load_process_setting_value_by_name",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(factory, "start_process", AsyncMock(side_effect=_cancel_after_commit))
    monkeypatch.setattr(factory, "_restart_spawn_was_overtaken_by_stop", _locked_stop_check)

    with pytest.raises(asyncio.CancelledError):
        await factory._start_prepared_per_wallet_instance(name, config, 0)

    assert factory.started_processes[name] is successor
    assert factory.instance_configs[name] is config
    assert factory._restart_configs[name] is config
    assert factory._desired_state[name] is _DesiredState.RUNNING

    await factory._delayed_restart(name, 0.0)
    cast(AsyncMock, factory.start_process).assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("entrypoint", ["persisted", "synthetic"])
async def test_manual_cancelled_stop_cannot_teardown_queued_successor(
    monkeypatch: pytest.MonkeyPatch,
    entrypoint: str,
) -> None:
    """Stale cancellation teardown cannot pop a later manual successor.

    Given: A stop wins after owner A commits while manual successor B queues.
    When: Cancellation settlement awaits A's stop.
    Then: The name lock delays B until A is removed, so B remains installed.
    """
    name = (
        "manual_persisted_stop_cancel"
        if entrypoint == "persisted"
        else "executor_kraken_w0000000000a1"
    )
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = _watchdog_config(name=name, tags=())
    serialized = json.dumps({"name": name})
    old_owner = MagicMock(spec=RegisterableProcess)
    new_owner = MagicMock(spec=RegisterableProcess)
    stop_entered = asyncio.Event()
    release_stop = asyncio.Event()
    successor_installed = asyncio.Event()

    async def _blocked_stop() -> None:
        stop_entered.set()
        await release_stop.wait()

    old_owner.stop = AsyncMock(side_effect=_blocked_stop)

    async def _cancel_after_stopped_commit(launch_config: ProcessConfigModel) -> None:
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory._restart_configs[name] = launch_config
        factory.started_processes[name] = old_owner
        factory._record_launch_commit(name)
        factory._desired_state[name] = _DesiredState.STOPPED
        factory._stop_request_generation[name] = 1
        raise asyncio.CancelledError

    monkeypatch.setattr(
        factory, "start_process", AsyncMock(side_effect=_cancel_after_stopped_commit)
    )
    if entrypoint == "persisted":
        monkeypatch.setattr(
            factory,
            "_load_matching_process_setting_value",
            AsyncMock(return_value=serialized),
        )
        start_task = asyncio.create_task(
            factory._start_loaded_process_by_name(
                config,
                _core_process_classification(),
                expected_configuration_digest=process_configuration_digest(serialized),
                persisted_source_config=config,
                observed_stop_generation=0,
            )
        )
    else:
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=None),
        )
        start_task = asyncio.create_task(
            factory._start_prepared_per_wallet_instance(name, config, 0)
        )

    await stop_entered.wait()

    async def _install_successor() -> None:
        async with factory._restart_lock_for(name):
            factory.started_processes[name] = new_owner
            factory._desired_state[name] = _DesiredState.RUNNING
            if entrypoint == "synthetic":
                factory.instance_configs[name] = config
            successor_installed.set()

    install_task = asyncio.create_task(_install_successor())
    await asyncio.sleep(0)
    assert not successor_installed.is_set()
    release_stop.set()
    with pytest.raises(asyncio.CancelledError):
        await start_task
    await install_task

    old_owner.stop.assert_awaited_once_with()
    assert factory.started_processes[name] is new_owner
    assert successor_installed.is_set()


@pytest.mark.asyncio
async def test_direct_one_shot_marker_precedes_run_finalize_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct one-shot finalization commits terminal intent first.

    Given: A completed non-native ONE_SHOT whose run finalizer will fail.
    When: The direct post-start finalizer runs.
    Then: Its terminal marker and cleared watchdog state survive the failure.
    """
    name = "direct_terminal_finalize_failure"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.OneShot",
        method="start",
        parameters={},
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
    )
    factory.started_processes[name] = MagicMock(spec=RegisterableProcess)
    _arm_watchdog(factory, config)
    monkeypatch.setattr(
        factory,
        "_finalize_process_run",
        AsyncMock(side_effect=RuntimeError("finalize unavailable")),
    )

    with pytest.raises(RuntimeError, match="finalize unavailable"):
        await factory._finalize_one_shot(config)

    assert factory._terminal_no_restart_generation[name] == factory._config_generation(config)
    assert name not in factory._desired_state
    assert name not in factory.started_processes

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_already_running_preserves_terminal_marker_during_finalize(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A manual start cannot erase terminal intent during task cleanup.

    Given: A ONE_SHOT completion blocked after recording its terminal marker.
    When: Manual start observes the still-tracked dead owner as already running.
    Then: Cleanup and unchanged reconcile preserve the no-restart decision.
    """
    name = "terminal_finalize_manual_race"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = replace(
        _watchdog_config(name=name, lifecycle=ProcessLifecycleEnum.ONE_SHOT, tags=()),
        mode=ProcessModeEnum.THREAD,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
    )
    serialized = json.dumps({"lifecycle": "one_shot"})
    owner = MagicMock(spec=RegisterableProcess)
    finalizer_entered = asyncio.Event()
    release_finalizer = asyncio.Event()

    async def _completed() -> None:
        return None

    async def _blocked_finalize(*_args: object, **_kwargs: object) -> None:
        finalizer_entered.set()
        await release_finalizer.wait()

    completed_task = asyncio.create_task(_completed())
    await completed_task
    factory.started_processes[name] = owner
    factory.process_tasks[name] = completed_task
    factory.process_lifecycles[name] = ProcessLifecycleEnum.ONE_SHOT
    factory.process_roles[name] = ProcessRoleEnum.CORE
    factory._launch_generation[name] = 1
    factory._launch_commit_generation[name] = 1
    _arm_watchdog(factory, config)
    factory._persisted_restart_sources[name] = factory._persisted_restart_source(config)
    monkeypatch.setattr(factory, "_finalize_process_run", _blocked_finalize)
    monkeypatch.setattr(factory, "_emit_summary_snapshot", AsyncMock())
    monkeypatch.setattr(
        factory,
        "_load_matching_process_setting_value",
        AsyncMock(return_value=serialized),
    )

    completion = asyncio.create_task(
        factory._handle_task_completion(name, completed_task, launch_generation=1)
    )
    await finalizer_entered.wait()
    terminal_generation = factory._terminal_no_restart_generation[name]

    result = await factory._start_loaded_process_by_name(
        config,
        _core_process_classification(),
        expected_configuration_digest=process_configuration_digest(serialized),
        persisted_source_config=config,
        observed_stop_generation=0,
    )
    assert result.status == "already_running"
    assert factory._terminal_no_restart_generation[name] == terminal_generation

    release_finalizer.set()
    await completion
    assert name not in factory.started_processes
    assert factory._terminal_no_restart_generation[name] == terminal_generation

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()


@pytest.mark.asyncio
async def test_native_terminal_marker_precedes_run_finalize_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native terminal intent survives a failed run-record finalization.

    Given: A completed native ONE_SHOT whose DB run finalizer will fail.
    When: Native completion handling resolves its clean exit.
    Then: The terminal marker is already durable and reconcile cannot rerun it.
    """
    name = "native_terminal_finalize_failure"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path="test.NativeOnce",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
    )
    proc_info = ProcessInstanceInfo(
        name=name,
        pid=4321,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        run_public_id="native-run",
        launch_generation=1,
    )
    factory.started_processes[name] = proc_info
    factory.process_lifecycles[name] = ProcessLifecycleEnum.ONE_SHOT
    factory.process_roles[name] = ProcessRoleEnum.CORE
    factory._restart_configs[name] = config
    factory._arm_desired_running(name)
    factory._launch_generation[name] = 1
    factory._launch_commit_generation[name] = 1
    monkeypatch.setattr(factory.spawner, "cleanup", MagicMock())
    monkeypatch.setattr(
        factory,
        "_finalize_process_run",
        AsyncMock(side_effect=RuntimeError("finalize unavailable")),
    )

    await factory._handle_process_completion(name, proc_info)

    assert factory._terminal_no_restart_generation[name] == factory._config_generation(config)
    assert name not in factory._desired_state
    assert name not in factory.started_processes

    reconcile_start = AsyncMock()
    monkeypatch.setattr(factory, "_reconcile_start_owned", reconcile_start)
    await factory._reconcile_one(config)
    reconcile_start.assert_not_awaited()


@pytest.mark.asyncio
async def test_native_restart_survives_run_finalize_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native restart scheduling survives a failed run-record finalizer.

    Given: A failed native LONG_RUNNING process under ALWAYS policy.
    When: Its run-record finalization raises.
    Then: The watchdog still accounts the death and schedules one restart.
    """
    name = "native_restart_finalize_failure"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = _watchdog_config(name=name)
    proc_info = ProcessInstanceInfo(
        name=name,
        pid=4322,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=1)),
        run_public_id="native-failed-run",
        launch_generation=1,
    )
    factory.started_processes[name] = proc_info
    factory.process_lifecycles[name] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles[name] = ProcessRoleEnum.CORE
    factory._launch_generation[name] = 1
    factory._launch_commit_generation[name] = 1
    _arm_watchdog(factory, config, uptime_start=launcher_module._monotonic())
    schedule_restart = MagicMock()
    monkeypatch.setattr(factory.spawner, "cleanup", MagicMock())
    monkeypatch.setattr(factory, "_schedule_delayed_restart", schedule_restart)
    monkeypatch.setattr(
        factory,
        "_finalize_process_run",
        AsyncMock(side_effect=RuntimeError("finalize unavailable")),
    )

    await factory._handle_process_completion(name, proc_info)

    schedule_restart.assert_called_once_with(name)
    assert factory._restart_attempts[name] == 1
    assert factory._desired_state[name] is _DesiredState.RUNNING
    assert name not in factory._terminal_no_restart_generation
    assert name not in factory.started_processes


@pytest.mark.asyncio
@pytest.mark.parametrize("entrypoint", ["all", "feed"])
@pytest.mark.parametrize("failure_type", [RuntimeError, asyncio.CancelledError])
async def test_boot_entrypoint_records_nonce_after_post_commit_failure(
    monkeypatch: pytest.MonkeyPatch,
    entrypoint: str,
    failure_type: type[BaseException],
) -> None:
    """Boot entrypoints preserve an exact launch across post-commit failure.

    Given: An enabled persisted publisher whose launch owner is installed.
    When: A later start await fails or is cancelled during either boot path.
    Then: Cancellation propagates, but source and nonce prevent a duplicate.
    """
    name = f"{entrypoint}_post_commit"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = replace(
        _watchdog_config(name=name, role=ProcessRoleEnum.TASK),
        restart_nonce="nonce-2",
    )
    successor = MagicMock(spec=RegisterableProcess)

    async def _post_commit_failure(launch_config: ProcessConfigModel) -> None:
        assert launch_config.name == name
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)
        raise failure_type("summary unavailable")

    start_mock = AsyncMock(side_effect=_post_commit_failure)
    monkeypatch.setattr(factory, "get_process_configs", AsyncMock(return_value=[config]))
    monkeypatch.setattr(factory, "start_process", start_mock)
    monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)

    async def _start_entrypoint() -> None:
        if entrypoint == "all":
            await factory.start_all_processes()
        else:
            await factory.start_feed_publishers()

    if issubclass(failure_type, asyncio.CancelledError):
        with pytest.raises(asyncio.CancelledError):
            await _start_entrypoint()
    else:
        await _start_entrypoint()

    assert factory.started_processes[name] is successor
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert name in factory._persisted_restart_sources

    await factory._reconcile_one(config)
    assert start_mock.await_count == 1


@pytest.mark.asyncio
async def test_delayed_restart_records_nonce_after_post_commit_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Watchdog recovery cannot duplicate a committed persisted successor.

    Given: A persisted delayed restart whose launch owner is installed.
    When: Its first post-commit await raises an ordinary exception.
    Then: Recovery treats the launch as applied without scheduling a duplicate.
    """
    name = "delayed_post_commit"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = replace(_watchdog_config(name=name), restart_nonce="nonce-2")
    source = factory._persisted_restart_source(config)
    resolved = _PersistedRestartRefresh(
        launch_config=config,
        persisted_config=config,
        source=source,
    )
    successor = MagicMock(spec=RegisterableProcess)
    _arm_watchdog(factory, config)

    async def _post_commit_failure(launch_config: ProcessConfigModel) -> None:
        assert launch_config.name == name
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)
        raise RuntimeError("summary unavailable")

    start_mock = AsyncMock(side_effect=_post_commit_failure)
    monkeypatch.setattr(
        factory,
        "_resolve_delayed_restart_input",
        AsyncMock(return_value=(config, resolved)),
    )
    monkeypatch.setattr(factory, "start_process", start_mock)

    await factory._delayed_restart(name, 0.0)

    assert factory.started_processes[name] is successor
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert factory._persisted_restart_sources[name] == source
    assert factory._restart_attempts.get(name, 0) == 0
    assert name not in factory._restart_tasks

    await factory._reconcile_one(config)
    assert start_mock.await_count == 1


@pytest.mark.asyncio
async def test_synthetic_delayed_restart_does_not_burn_budget_after_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A synthetic retained successor cannot be counted as failed.

    Given: Executor recovery one attempt below both parking ceilings.
    When: Its owner commits before an ordinary post-start failure.
    Then: No budget is burned, no retry is stacked, and it stays unparked.
    """
    name = "executor_kraken_w0000000000a1"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = _watchdog_config(name=name)
    successor = MagicMock(spec=RegisterableProcess)
    _arm_watchdog(factory, config)
    factory._restart_attempts[name] = launcher_module._MAX_RESTART_ATTEMPTS - 1
    factory._total_failed_restarts[name] = launcher_module._MAX_TOTAL_FAILED_RESTARTS - 1

    async def _post_commit_failure(launch_config: ProcessConfigModel) -> None:
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory._restart_configs[name] = launch_config
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)
        raise RuntimeError("summary unavailable")

    start_mock = AsyncMock(side_effect=_post_commit_failure)
    monkeypatch.setattr(
        factory, "_load_process_setting_value_by_name", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(factory, "start_process", start_mock)

    await factory._delayed_restart(name, 0.0)

    assert factory.started_processes[name] is successor
    assert factory._restart_attempts[name] == launcher_module._MAX_RESTART_ATTEMPTS - 1
    assert factory._total_failed_restarts[name] == launcher_module._MAX_TOTAL_FAILED_RESTARTS - 1
    assert name not in factory._restart_tasks
    assert not factory.is_parked(name)
    assert not factory._feed_failure_event.is_set()

    await factory._delayed_restart(name, 0.0)
    assert start_mock.await_count == 1


@pytest.mark.asyncio
async def test_synthetic_delayed_restart_rearms_native_monitor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A successful delayed PROCESS spawn always re-arms its monitor.

    Given: A synthetic executor recovering after the old monitor exited.
    When: The delayed restart installs its native owner.
    Then: Commit-local monitoring is started before recovery returns.
    """
    name = "executor_kraken_w0000000000a1"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    config = _watchdog_config(name=name)
    successor = MagicMock(spec=ProcessInstanceInfo)
    _arm_watchdog(factory, config)

    async def _successful_start(launch_config: ProcessConfigModel) -> None:
        factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
        factory._restart_configs[name] = launch_config
        factory.started_processes[name] = successor
        factory._record_launch_commit(name)

    monitor_mock = MagicMock()
    monkeypatch.setattr(
        factory, "_load_process_setting_value_by_name", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(factory, "start_process", AsyncMock(side_effect=_successful_start))
    monkeypatch.setattr(factory, "_start_native_process_monitoring", monitor_mock)

    await factory._delayed_restart(name, 0.0)

    assert factory.started_processes[name] is successor
    monitor_mock.assert_called_once_with()


@pytest.mark.asyncio
async def test_reconcile_restart_waiting_on_lock_preserves_manual_successor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A manual successor applying the nonce wins over a queued restart.

    Given: A queued nonce restart waiting behind a successful manual start.
    When: The restart acquires the name lock after the nonce was applied.
    Then: It preserves the successor without reading, stopping, or fencing it.
    """
    name = "manual_successor_wins"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    previous = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.Worker",
        method="start",
        parameters={"revision": 1},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_nonce="nonce-1",
    )
    requested = replace(previous, restart_nonce="nonce-2")
    successor = MagicMock(spec=RegisterableProcess)
    factory._last_applied_restart_nonce[name] = "nonce-1"
    snapshot_loader = AsyncMock()
    exact_loader = AsyncMock()
    locked_stop = AsyncMock()
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
    monkeypatch.setattr(factory, "_load_process_setting_value_by_name", exact_loader)
    monkeypatch.setattr(factory, "_stop_process_by_name_locked", locked_stop)
    monkeypatch.setattr(factory, "start_process", start_mock)

    name_lock = factory._restart_lock_for(name)
    async with name_lock:
        restart_task = asyncio.create_task(
            factory._reconcile_restart(
                requested,
                registry_catalog=build_strategy_process_registry_catalog({}),
            )
        )
        await asyncio.sleep(0)
        assert restart_task.done() is False
        factory.started_processes[name] = successor
        factory._desired_state[name] = _DesiredState.RUNNING
        factory._record_applied_nonce(requested)

    restarted = await restart_task

    assert restarted is True
    snapshot_loader.assert_not_awaited()
    exact_loader.assert_not_awaited()
    locked_stop.assert_not_awaited()
    start_mock.assert_not_awaited()
    assert factory.started_processes[name] is successor
    assert factory._desired_state[name] is _DesiredState.RUNNING
    assert factory._last_applied_restart_nonce[name] == "nonce-2"
    assert factory._stop_request_generation.get(name, 0) == 0
    assert factory._restart_lock_for(name).locked() is False


@pytest.mark.asyncio
async def test_reconcile_rejected_nonce_bounce_preserves_terminal_marker_aba(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transient nonce cannot resurrect a completed one-shot generation.

    Given: A completed one-shot generation observed through a nonce ABA bounce.
    When: Reconcile sees the transient and then terminal values.
    Then: It preserves and adopts the terminal marker without restarting.
    """
    name = "terminal_nonce_aba"
    factory = ProcessLauncherService(_settings_with_profile("all"))
    terminal = ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="test.OneShot",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        restart_nonce="nonce-1",
    )
    transient = replace(terminal, restart_nonce="nonce-2")
    serialized = json.dumps({"lifecycle": "one_shot", "restart_nonce": "nonce-1"})
    registry_catalog = build_strategy_process_registry_catalog({})
    factory._record_terminal_no_restart(terminal)
    factory._record_applied_nonce(terminal)
    snapshot_loader = AsyncMock(
        return_value=_PersistedProcessSnapshot(serialized, terminal),
    )
    exact_loader = AsyncMock(return_value=serialized)
    prepare_mock = AsyncMock(return_value=terminal)
    start_mock = AsyncMock()
    monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
    monkeypatch.setattr(factory, "_load_process_setting_value_by_name", exact_loader)
    monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare_mock)
    monkeypatch.setattr(factory, "start_process", start_mock)

    await factory._reconcile_one(
        transient,
        registry_catalog=registry_catalog,
    )

    assert factory._terminal_no_restart_generation[name] == factory._config_generation(terminal)
    assert factory._last_applied_restart_nonce[name] == "nonce-1"
    start_mock.assert_not_awaited()

    await factory._reconcile_one(
        terminal,
        registry_catalog=registry_catalog,
    )

    assert factory._terminal_no_restart_generation[name] == factory._config_generation(terminal)
    assert factory._last_applied_restart_nonce[name] == "nonce-1"
    assert factory._reconcile_attempted_nonce[name] == "nonce-1"
    snapshot_loader.assert_awaited_once_with(name)
    exact_loader.assert_not_awaited()
    prepare_mock.assert_not_awaited()
    start_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_core_health_all_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify healthy when all enabled long-running CORE running.

    Given: An enabled long-running CORE process is in started_processes,
    When: get_core_health is called,
    Then: Returns "healthy".
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    factory.started_processes["zmq_broker"] = mock.MagicMock()
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_core_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify error when enabled long-running CORE is missing.

    Given: An enabled long-running CORE process is NOT in started_processes,
    When: get_core_health is called,
    Then: Returns "error".
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "error"


@pytest.mark.asyncio
async def test_malformed_registered_strategy_is_projected_out_of_core_health(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed trusted strategies never masquerade as missing CORE services.

    Given: A persisted CORE self-claim whose exact registry identity is
        STRATEGY and whose parameter container is malformed.
    When: Launcher summary and CORE health status are built.
    Then: The status row reports STRATEGY and the absent strategy does not
        poison the CORE health result.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="malformed_strategy",
        enabled=True,
        mode="thread",
        class_path="test.MalformedStrategy",
        method="start",
        parameters=cast(JsonObject, ["not", "an", "object"]),
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    registry = {
        config.name: ProcessRegistryEntry(
            class_ref=type("MalformedStrategy", (), {}),
            class_path=config.class_path,
            method=config.method,
            description="malformed strategy",
            priority=50,
            lifecycle=config.lifecycle,
            role=ProcessRoleEnum.STRATEGY,
            tags=("strategy",),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=True,
            mode=config.mode,
        )
    }
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: registry,
    )

    items = await factory.build_process_summary_items()

    assert len(items) == 1
    assert items[0].role == ProcessRoleEnum.STRATEGY.value
    assert await factory.get_core_health() == HealthStatusEnum.HEALTHY


@pytest.mark.asyncio
async def test_get_core_health_terminal_clean_core_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a terminal-clean-tombstoned enabled CORE reads as healthy, not error.

    Given: An enabled long-running CORE process not in started_processes but
        tombstoned at its CURRENT config generation (a benign idle-exit the
        reconcile loop deliberately keeps at rest),
    When: get_core_health is called,
    Then: Returns "healthy" — a resting feed like paper_feed_publisher no longer
        turns the container unhealthy.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="paper_feed_publisher",
        enabled=True,
        mode="thread",
        class_path="test.Paper",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    factory._terminal_no_restart_generation[config.name] = factory._config_generation(config)
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_stale_generation_tombstone_still_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a tombstone from a STALE generation does not mask a missing CORE.

    Given: An enabled long-running CORE process not in started_processes whose
        terminal marker is keyed to an OLD config generation (the config has
        since changed, so the process should be running again),
    When: get_core_health is called,
    Then: Returns "error" — terminal acceptance is generation-specific, so a
        crash or a stale marker still surfaces the missing CORE.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="paper_feed_publisher",
        enabled=True,
        mode="thread",
        class_path="test.Paper",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    factory._terminal_no_restart_generation[config.name] = "stale-generation"
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "error"


@pytest.mark.asyncio
async def test_get_core_health_never_policy_tombstone_still_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a NEVER-policy tombstone (which can follow a crash) does not mask a missing CORE.

    Given: An enabled long-running CORE with restart_policy=NEVER, missing from
        started_processes, with a matching terminal marker — NEVER tombstones on
        ANY exit including a crash, so the marker does not prove a clean exit,
    When: get_core_health is called,
    Then: Returns "error" — terminal acceptance is restricted to ON_FAILURE.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_policy=ProcessRestartPolicyEnum.NEVER,
    )
    factory._terminal_no_restart_generation[config.name] = factory._config_generation(config)
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "error"


@pytest.mark.asyncio
async def test_get_core_health_parked_beats_terminal_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a parked process reports error even with an accepting terminal marker.

    Given: An ON_FAILURE CORE with a matching terminal marker, but the launcher
        has a parked process (watchdog gave up),
    When: get_core_health is called,
    Then: Returns "error" — parking wins over the terminal-clean acceptance.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="paper_feed_publisher",
        enabled=True,
        mode="thread",
        class_path="test.Paper",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    factory._terminal_no_restart_generation[config.name] = factory._config_generation(config)
    factory._parked_processes.add(config.name)
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "error"


@pytest.mark.asyncio
async def test_get_core_health_disabled_core_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify disabled CORE does not cause error.

    Given: A disabled CORE process is not running,
    When: get_core_health is called,
    Then: Returns "healthy" because disabled is intentional.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=False,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_no_core_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify healthy when no CORE processes exist.

    Given: Only TASK processes are configured,
    When: get_core_health is called,
    Then: Returns "healthy".
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="backfill",
        enabled=True,
        mode="thread",
        class_path="test.Backfill",
        method="start",
        parameters={},
        role=ProcessRoleEnum.TASK,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_one_shot_completed_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify one-shot CORE is not treated as missing.

    Given: An enabled one-shot CORE process not in started_processes,
    When: get_core_health is called,
    Then: Returns "healthy" because one-shot is not long-running.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="init_task",
        enabled=True,
        mode="thread",
        class_path="test.Init",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_skips_executor_templates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bare executor templates do not contribute to the CORE health check.

    Given: An enabled CORE long-running ``executor_kraken`` template
        config that is NOT in ``started_processes``,
    When: ``get_core_health`` is called,
    Then: It returns "healthy" — templates are config-only and the
        per-wallet spawner expands them into runnable instances.
        Instance-level CORE startup failures already escalate via
        :class:`CoreProcessStartupError` at boot.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    template_config = ProcessConfigModel(
        name="executor_kraken",
        enabled=True,
        mode="thread",
        class_path="test.KrakenExecutor",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    monkeypatch.setattr(
        factory, "get_process_configs", mock.AsyncMock(return_value=[template_config])
    )
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_non_executor_core_still_checked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-executor CORE missing still flips health to error.

    Given: An enabled CORE long-running ``zmq_broker`` config that is
        NOT in ``started_processes``,
    When: ``get_core_health`` is called,
    Then: It returns "error" — the template-skip is scoped strictly
        to ``executor_<exchange>`` names; other CORE long-running
        processes (broker, feeds) keep their original semantic.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[config]))
    assert await factory.get_core_health() == "error"


@pytest.mark.asyncio
async def test_get_core_health_api_only_returns_healthy() -> None:
    """Verify healthy in API-only mode.

    Given: server_api_only is True and no processes started,
    When: get_core_health is called,
    Then: Returns "healthy" because processes are intentionally not started.
    """
    settings = mock.MagicMock()
    settings.server_api_only = True
    settings.db_url = "sqlite:///:memory:"
    factory = ProcessLauncherService(settings)
    assert await factory.get_core_health() == "healthy"


@pytest.mark.asyncio
async def test_get_core_health_caches_result_within_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pre-warmed cache short-circuits the DB scan.

    Given: ``_core_health_cache`` already holds a fresh healthy
        entry (timestamp == current monotonic clock),
    When: ``get_core_health`` is called,
    Then: ``get_process_configs`` is NOT invoked — the cache hit
        avoids the Postgres roundtrip that otherwise stalls under
        tick-writer pool contention.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    configs_mock = mock.AsyncMock(return_value=[])
    monkeypatch.setattr(factory, "get_process_configs", configs_mock)
    factory._core_health_cache = (time.monotonic(), "healthy")
    assert await factory.get_core_health() == "healthy"
    assert configs_mock.await_count == 0


@pytest.mark.asyncio
async def test_get_core_health_refreshes_after_ttl_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale cache entry is bypassed and refreshed.

    Given: ``_core_health_cache`` holds a healthy entry timestamped
        far enough in the past to exceed ``_CORE_HEALTH_CACHE_TTL_S``,
    When: ``get_core_health`` is called with no enabled CORE
        processes in ``started_processes``,
    Then: ``get_process_configs`` is invoked and the fresh "error"
        result replaces the cached "healthy" entry — proving the TTL
        gate works and that the result is re-cached for the next
        window.
    """
    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="zmq_broker",
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    configs_mock = mock.AsyncMock(return_value=[config])
    monkeypatch.setattr(factory, "get_process_configs", configs_mock)
    factory._core_health_cache = (time.monotonic() - 3600.0, "healthy")
    assert await factory.get_core_health() == "error"
    assert configs_mock.await_count == 1
    assert factory._core_health_cache is not None
    assert factory._core_health_cache[1] == "error"


def test_validate_parameters_with_model(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _validate_parameters applies Pydantic model when available.

    Given: A process with parameters_model in its registry entry,
    When: _validate_parameters is called,
    Then: Parameters are validated and dumped through the model.
    """

    class _TestParams(BaseModel):
        """Test parameter model."""

        endpoint: str = "default"

    settings = _create_settings()
    factory = ProcessLauncherService(settings)
    config = ProcessConfigModel(
        name="validated_proc",
        enabled=True,
        mode="thread",
        class_path="test.Proc",
        method="start",
        parameters={"endpoint": "tcp://localhost:5555"},
    )
    entry = ProcessRegistryEntry(
        class_ref=SyncProcess,
        class_path="test.Proc",
        method="start",
        description="test",
        priority=50,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=_TestParams,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes",
        lambda: {"validated_proc": entry},
    )
    result = factory._validate_parameters(config)
    assert result == {"endpoint": "tcp://localhost:5555"}


def _credential_row(public_id: str, wallet_public_id: str, exchange: str) -> WalletCredentialRow:
    """Build a minimal active wallet-credential row for spawner tests.

    Args:
        public_id: Credential public id.
        wallet_public_id: Owning wallet public id.
        exchange: Exchange slug for the credential.

    Returns:
        Row dict matching ``WalletCredentialRow``.
    """
    return {
        "public_id": public_id,
        "wallet_public_id": wallet_public_id,
        "exchange": exchange,
        "credential_type": "api_key_secret",
        "encrypted_payload": "enc",
        "label": None,
        "timestamp": datetime.now(UTC),
        "session_id": "s",
        "sequence_id": 1,
    }


class TestSpawnPerWalletExecutors:
    """Dynamic per-wallet executor spawner coverage.

    The spawner queries ``wallet_credentials`` and starts one
    ``ProcessConfigModel`` per ``(exchange, wallet)`` pair via
    :meth:`ProcessLauncherService.start_process`. The tests cover the
    happy path, the empty-credentials short-circuit, the missing
    template skip, the duplicate-instance skip, the per-instance
    failure isolation, and the pinned-mint-wallet exclusion (the wallet
    minting equities realtime tokens must never run order executors —
    nonce isolation). ``list_active_wallet_credentials`` and
    ``start_process`` are mocked so the tests stay pure unit tests.
    """

    def _make_factory(self, mint_pin: str = "") -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        settings.kraken_equities_realtime_wallet_public_id = mint_pin
        return ProcessLauncherService(settings)

    def _make_entry(self, class_path: str = "test.PaperExecutor") -> ProcessRegistryEntry:
        return ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path=class_path,
            method="start",
            description="paper executor template",
            priority=30,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("execution", "orders", "paper"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="thread",
        )

    @pytest.mark.asyncio
    async def test_spawn_returns_zero_when_no_credentials(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Empty credential list short-circuits the spawner.

        Given: A repository with zero active wallet credentials,
        When: ``spawn_per_wallet_executors`` is called,
        Then: It returns 0 and does not call ``start_process``.
        """
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(return_value=[])
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        result = await factory.spawn_per_wallet_executors()
        assert result == 0
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_spawn_returns_zero_when_repository_query_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Repository errors are logged and the spawner returns 0.

        Given: A repository whose ``list_active_wallet_credentials``
            raises (e.g. DB connection issue at boot),
        When: ``spawn_per_wallet_executors`` is called,
        Then: The exception is caught, the spawner returns 0, and
            ``start_process`` is never called.
        """
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(side_effect=RuntimeError("db down"))
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        result = await factory.spawn_per_wallet_executors()
        assert result == 0
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_spawn_starts_one_instance_per_credential(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Each active credential row produces one start_process call.

        Given: Two credential rows for two different exchanges and a
            registered template for each,
        When: ``spawn_per_wallet_executors`` is called,
        Then: ``start_process`` is invoked twice with deterministic
            instance names of the form
            ``executor_{exchange}_w{wallet_short_12hex}`` and
            ``parameters={"wallet_public_id": ...}`` carrying the
            wallet ID.
        """
        factory = self._make_factory()
        wallet_a = "00000000-0000-7000-8000-0000000000a1"
        wallet_b = "00000000-0000-7000-8000-0000000000b2"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-b",
                    "wallet_public_id": wallet_b,
                    "exchange": "paper",
                    "credential_type": "paper",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {
                "executor_kraken": self._make_entry("snapper.executors.KrakenExecutor"),
                "executor_paper": self._make_entry("snapper.executors.PaperExecutor"),
            },
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 2
        assert start_mock.await_count == 2
        names = [call.args[0].name for call in start_mock.await_args_list]
        assert names == [
            "executor_kraken_w0000000000a1",
            "executor_paper_w0000000000b2",
        ]
        params = [call.args[0].parameters for call in start_mock.await_args_list]
        assert params == [
            {"wallet_public_id": wallet_a},
            {"wallet_public_id": wallet_b},
        ]

    @pytest.mark.asyncio
    async def test_spawn_keeps_executor_after_post_commit_failure(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Boot treats a retained executor as started after tail failure.

        Given: A CORE per-wallet executor whose owner is installed.
        When: Remaining post-start work raises an ordinary exception.
        Then: Boot succeeds and retains its live config and watchdog owner.
        """
        wallet = "00000000-0000-7000-8000-0000000000a1"
        name = "executor_kraken_w0000000000a1"
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-a", wallet, "kraken")]
        )
        successor = MagicMock(spec=RegisterableProcess)

        async def _post_commit_failure(config: ProcessConfigModel) -> None:
            factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
            factory._restart_configs[name] = config
            factory.started_processes[name] = successor
            factory._record_launch_commit(name)
            raise RuntimeError("summary unavailable")

        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock(side_effect=_post_commit_failure)
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        monkeypatch.setattr(factory, "_emit_configured_snapshot", AsyncMock())

        assert await factory.spawn_per_wallet_executors() == 1
        assert factory.started_processes[name] is successor
        assert factory.instance_configs[name] is factory._restart_configs[name]
        assert factory._desired_state[name] is _DesiredState.RUNNING
        start_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_spawn_skips_pinned_mint_wallet_by_public_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A verbatim public-id mint pin excludes every executor for that wallet.

        Given: Two kraken credentials and a mint pin equal to the first
            wallet's public id,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Only the non-mint wallet gets an executor — running order
            executors on the token-mint wallet would recreate the
            mint-vs-exec nonce contention the pin eliminates.
        """
        mint_wallet = "00000000-0000-7000-8000-0000000000d1"
        trading_wallet = "00000000-0000-7000-8000-0000000000d2"
        factory = self._make_factory(mint_pin=mint_wallet)
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(return_value=0)
        repo.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                _credential_row("cred-mint", mint_wallet, "kraken"),
                _credential_row("cred-trade", trading_wallet, "kraken"),
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        names = [call.args[0].name for call in start_mock.await_args_list]
        assert names == ["executor_kraken_w0000000000d2"]

    @pytest.mark.asyncio
    async def test_spawn_skips_pinned_mint_wallet_by_label(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A label: mint pin resolves to the single live wallet and skips it.

        Given: A ``label:market-data`` pin, a wallet catalogue with
            exactly one live wallet carrying the label, and credentials
            for that wallet plus a trading wallet,
        When: ``spawn_per_wallet_executors`` is called,
        Then: The labelled wallet's executor is skipped, mirroring the
            equities publisher's pin resolution.
        """
        mint_wallet = "00000000-0000-7000-8000-0000000000e1"
        trading_wallet = "00000000-0000-7000-8000-0000000000e2"
        factory = self._make_factory(mint_pin="label:market-data")
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(return_value=0)
        repo.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                _credential_row("cred-mint", mint_wallet, "kraken"),
                _credential_row("cred-trade", trading_wallet, "kraken"),
            ]
        )
        repo.list_active_wallets = AsyncMock(
            return_value=[
                {"public_id": mint_wallet, "label": "market-data", "is_paper": False},
                {"public_id": trading_wallet, "label": "main", "is_paper": False},
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        names = [call.args[0].name for call in start_mock.await_args_list]
        assert names == ["executor_kraken_w0000000000e2"]

    @pytest.mark.asyncio
    async def test_spawn_fails_open_on_ambiguous_or_blank_mint_label(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ambiguous label pins exclude nothing — every executor spawns.

        Given: A ``label:market-data`` pin matching TWO live wallets,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Both executors spawn — silently dropping a trading
            executor is the worse failure, so the exclusion fails OPEN
            (unlike the mint itself, which fails closed).
        """
        wallet_a = "00000000-0000-7000-8000-0000000000f1"
        wallet_b = "00000000-0000-7000-8000-0000000000f2"
        factory = self._make_factory(mint_pin="label:market-data")
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                _credential_row("cred-a", wallet_a, "kraken"),
                _credential_row("cred-b", wallet_b, "kraken"),
            ]
        )
        repo.list_active_wallets = AsyncMock(
            return_value=[
                {"public_id": wallet_a, "label": "market-data", "is_paper": False},
                {"public_id": wallet_b, "label": "market-data", "is_paper": False},
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 2

    @pytest.mark.asyncio
    async def test_spawn_fails_open_when_wallet_catalogue_lookup_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A wallet-catalogue error during label resolution excludes nothing.

        Given: A ``label:market-data`` pin and a wallet catalogue query
            that raises,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Every executor spawns (fail-open) instead of the error
            silently dropping a trading executor.
        """
        wallet_a = "00000000-0000-7000-8000-0000000000a9"
        factory = self._make_factory(mint_pin="label:market-data")
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-a", wallet_a, "kraken")]
        )
        repo.list_active_wallets = AsyncMock(side_effect=RuntimeError("catalogue down"))
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1

    @pytest.mark.asyncio
    async def test_spawn_non_string_pin_payload_excludes_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A JSON-parsed non-string setting payload is ignored (fail-open).

        Given: The settings service returning ``True`` (a REST-written
            "true" string reloads as a JSON boolean) for the mint pin,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Every executor spawns — the resolver mirrors the equities
            publisher's isinstance guard instead of crashing on
            ``startswith``.
        """
        wallet_a = "00000000-0000-7000-8000-0000000000c9"
        factory = self._make_factory()
        factory.settings.kraken_equities_realtime_wallet_public_id = True
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-a", wallet_a, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1

    @pytest.mark.asyncio
    async def test_spawn_refuses_exclusion_when_pinned_wallet_has_order_history(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mis-pin at a wallet that ever traded excludes nothing.

        Given: The mint pin pointing at wallet A while wallet B also
            holds a kraken credential, and wallet A having ORDER
            HISTORY (deterministic evidence it is the trading wallet —
            a read-only mint key can never produce an order row),
        When: ``spawn_per_wallet_executors`` is called,
        Then: BOTH executors spawn with a warning — the trading
            executor must never be silently dropped even though
            another wallet could satisfy the per-exchange belt.
        """
        trading_wallet = "00000000-0000-7000-8000-0000000000e9"
        mint_wallet = "00000000-0000-7000-8000-0000000000ea"
        factory = self._make_factory(mint_pin=trading_wallet)
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(return_value=42)
        repo.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                _credential_row("cred-trade", trading_wallet, "kraken"),
                _credential_row("cred-mint", mint_wallet, "kraken"),
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 2
        repo.get_orders_total_count.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_spawn_refuses_exclusion_when_pinned_wallet_has_scope_grants(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mis-pin at a fresh trading wallet is caught by its scope grants.

        Given: The mint pin pointing at wallet A with ZERO orders so
            far but ACTIVE SCOPE GRANTS (strategy authorization exists
            before the first order), while wallet B also holds a
            kraken credential,
        When: ``spawn_per_wallet_executors`` is called,
        Then: BOTH executors spawn — closing the bootstrap hole where a
            skipped fresh trading wallet could never produce the order
            row that would flip the order-history probe.
        """
        fresh_trading_wallet = "00000000-0000-7000-8000-0000000000aa"
        mint_wallet = "00000000-0000-7000-8000-0000000000ab"
        factory = self._make_factory(mint_pin=fresh_trading_wallet)
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(return_value=0)
        repo.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"public_id": "grant-1"}]
        )
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                _credential_row("cred-trade", fresh_trading_wallet, "kraken"),
                _credential_row("cred-mint", mint_wallet, "kraken"),
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 2

    @pytest.mark.asyncio
    async def test_spawn_fails_open_when_order_history_probe_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An order-catalogue error during the probe excludes nothing."""
        wallet_a = "00000000-0000-7000-8000-0000000000f9"
        factory = self._make_factory(mint_pin=wallet_a)
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(side_effect=RuntimeError("orders down"))
        repo.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-a", wallet_a, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1

    @pytest.mark.asyncio
    async def test_spawn_never_skips_the_only_wallet_of_an_exchange(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mis-pin at the sole wallet of an exchange refuses to skip it.

        Given: The mint pin pointing at the ONLY kraken wallet (e.g. an
            operator accidentally pinned the trading wallet),
        When: ``spawn_per_wallet_executors`` is called,
        Then: The executor spawns anyway with a warning — the exclusion
            must never leave an exchange without any order executor.
        """
        only_wallet = "00000000-0000-7000-8000-0000000000d9"
        factory = self._make_factory(mint_pin=only_wallet)
        repo = MagicMock()
        repo.get_orders_total_count = AsyncMock(return_value=0)
        repo.list_active_scope_grants_for_wallet = AsyncMock(return_value=[])
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-only", only_wallet, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        names = [call.args[0].name for call in start_mock.await_args_list]
        assert names == ["executor_kraken_w0000000000d9"]

    @pytest.mark.asyncio
    async def test_spawn_blank_label_pin_excludes_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A ``label:`` pin with a blank label is ignored (fail-open)."""
        wallet_a = "00000000-0000-7000-8000-0000000000b9"
        factory = self._make_factory(mint_pin="label:   ")
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-a", wallet_a, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.KrakenExecutor")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1

    @pytest.mark.asyncio
    async def test_spawn_skips_credentials_without_template(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Credentials for unregistered exchanges are skipped with a warning.

        Given: A credential for ``exchange="bitstamp"`` but the
            registry contains no ``executor_bitstamp`` template,
        When: ``spawn_per_wallet_executors`` is called,
        Then: ``start_process`` is not called and the spawner returns 0.
        """
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-x",
                    "wallet_public_id": "00000000-0000-7000-8000-0000000000c1",
                    "exchange": "bitstamp",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        result = await factory.spawn_per_wallet_executors()
        assert result == 0
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_spawn_skips_already_started_instances(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Idempotent: instances already running are not respawned.

        Given: A credential whose computed instance name is already
            present in ``self.started_processes`` (e.g. spawner
            re-invoked after a failed boot),
        When: ``spawn_per_wallet_executors`` is called,
        Then: ``start_process`` is not invoked for that instance and
            the spawner returns 0.
        """
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000d1"
        factory.started_processes["executor_paper_w0000000000d1"] = cast(Any, MagicMock())
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-d",
                    "wallet_public_id": wallet,
                    "exchange": "paper",
                    "credential_type": "paper",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_paper": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        result = await factory.spawn_per_wallet_executors()
        assert result == 0
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_boot_rejects_persisted_synthetic_instance_collision(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Boot and manual starts share the persisted-instance collision rule."""
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000d2"
        instance_name = "executor_kraken_w0000000000d2"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[_credential_row("cred-d2", wallet, "kraken")]
        )
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(
            launcher_module,
            "get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(
            factory,
            "_load_persisted_executor_instance_names",
            AsyncMock(return_value={instance_name}),
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        with pytest.raises(CoreProcessStartupError) as exc_info:
            await factory.spawn_per_wallet_executors()

        assert instance_name in exc_info.value.failed_processes
        start_mock.assert_not_awaited()
        assert factory.instance_configs == {}

    @pytest.mark.asyncio
    async def test_persisted_executor_instance_scan_filters_exact_names(self) -> None:
        """The SQL batch scan returns only exact synthetic executor identities."""
        repository = MagicMock(spec=SQLAlchemyRepository)
        session = AsyncMock()
        result = MagicMock()
        result.scalars.return_value.all.return_value = [
            "process_executor_kraken_wabcdef123456",
            "process_executor_kraken",
            "process_unrelated",
            7,
        ]
        session.execute.return_value = result
        repository.session.return_value.__aenter__ = AsyncMock(return_value=session)
        repository.session.return_value.__aexit__ = AsyncMock()

        names = await ProcessLauncherService._load_persisted_executor_instance_names(repository)

        assert names == {"executor_kraken_wabcdef123456"}
        session.execute.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_spawn_continues_after_per_instance_failure_then_raises_for_core(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """CORE per-instance failures are isolated AND propagated.

        Given: Two credentials whose template is registered as
            ``role=CORE`` + ``lifecycle=LONG_RUNNING`` and the first
            credential fails ``start_process``,
        When: ``spawn_per_wallet_executors`` is called,
        Then: The spawner logs the failure, continues with the second
            credential (so a misconfigured wallet does not block all
            other wallets), and after the loop completes raises
            :class:`CoreProcessStartupError` listing the failed CORE
            instance — matching :meth:`start_all_processes` semantics.
        """
        factory = self._make_factory()
        wallet_a = "00000000-0000-7000-8000-0000000000e1"
        wallet_b = "00000000-0000-7000-8000-0000000000e2"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-e1",
                    "wallet_public_id": wallet_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-e2",
                    "wallet_public_id": wallet_b,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock(side_effect=[RuntimeError("client init"), None])
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        with pytest.raises(CoreProcessStartupError) as exc_info:
            await factory.spawn_per_wallet_executors()
        assert start_mock.await_count == 2
        assert "executor_kraken_w0000000000e1" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_spawn_continues_after_non_core_per_instance_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Non-CORE per-instance failures stay isolated and do NOT raise.

        Given: A non-CORE template (e.g. ``role=TASK``) where the
            first credential fails ``start_process``,
        When: ``spawn_per_wallet_executors`` is called,
        Then: The spawner logs the failure, continues with the second
            credential, and returns the count of successful spawns
            without raising — only LONG_RUNNING CORE failures escalate.
        """
        factory = self._make_factory()
        wallet_a = "00000000-0000-7000-8000-0000000000f1"
        wallet_b = "00000000-0000-7000-8000-0000000000f2"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-f1",
                    "wallet_public_id": wallet_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-f2",
                    "wallet_public_id": wallet_b,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        non_core_entry = ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path="test.NonCoreExecutor",
            method="start",
            description="non-core executor template",
            priority=30,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.TASK,
            tags=("execution", "orders", "kraken"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="thread",
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": non_core_entry},
        )
        start_mock = AsyncMock(side_effect=[RuntimeError("client init"), None])
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        assert start_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_spawn_inherits_template_parameters_from_setting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Active template Setting params propagate to per-wallet instance.

        Given: An active ``process_executor_kraken`` Setting carrying a
            ``parameters`` dict {"max_qty": 1.5},
        When: ``spawn_per_wallet_executors`` is called for a kraken wallet,
        Then: The instance config passed to ``start_process`` carries
            both the template's ``max_qty=1.5`` AND the per-instance
            ``wallet_public_id`` overlay.
        """
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000a1"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(
            factory,
            "_load_template_setting",
            AsyncMock(return_value={"parameters": {"max_qty": 1.5}}),
        )
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        instance_config = start_mock.await_args_list[0].args[0]
        assert instance_config.parameters == {
            "max_qty": 1.5,
            "wallet_public_id": wallet,
        }

    @pytest.mark.asyncio
    async def test_spawn_template_class_path_override_ignored(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Setting attempts to override registry-fixed fields are dropped.

        Given: A template Setting carrying a malicious ``class``
            override pointing at an arbitrary class path,
        When: ``spawn_per_wallet_executors`` is called,
        Then: The instance ``class_path`` is the registry value, not
            the Setting override — registry decorator wins for code
            identity.
        """
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000a2"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry("snapper.executors.RegistryClass")},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(
            factory,
            "_load_template_setting",
            AsyncMock(return_value={"class": "evil.Hacked", "parameters": {"safe": True}}),
        )
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        instance_config = start_mock.await_args_list[0].args[0]
        assert instance_config.class_path == "snapper.executors.RegistryClass"
        assert instance_config.parameters == {"safe": True, "wallet_public_id": wallet}

    @pytest.mark.asyncio
    async def test_spawn_populates_instance_configs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Successful spawn registers the live config in ``instance_configs``.

        The route layer reads ``instance_configs`` to synthesize
        per-wallet rows in ``/processes/configured`` and to count
        running executors in ``/processes/summary``. This test pins
        the contract.
        """
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000aa"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-aa",
                    "wallet_public_id": wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(factory, "start_process", AsyncMock())
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 1
        instance_name = "executor_kraken_w0000000000aa"
        assert instance_name in factory.instance_configs
        registered_config = factory.instance_configs[instance_name]
        assert registered_config.parameters["wallet_public_id"] == wallet
        assert registered_config.name == instance_name

    @pytest.mark.asyncio
    async def test_spawn_failure_does_not_populate_instance_configs(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Failed spawn leaves ``instance_configs`` clean (registered only on success)."""
        factory = self._make_factory()
        wallet = "00000000-0000-7000-8000-0000000000bb"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-bb",
                    "wallet_public_id": wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(
            factory,
            "start_process",
            AsyncMock(side_effect=RuntimeError("client init")),
        )
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        with pytest.raises(CoreProcessStartupError):
            await factory.spawn_per_wallet_executors()
        assert factory.instance_configs == {}

    @pytest.mark.asyncio
    async def test_spawn_same_millisecond_wallets_get_distinct_names(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Wallets sharing the UUID7 timestamp prefix get distinct instance names.

        Given: Two wallets whose UUID7 first-12 hex chars (timestamp +
            version + random_a) are IDENTICAL — what happens when two
            wallets are created in the same millisecond on the same
            exchange,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Both wallets spawn distinct instances. The canonical
            ``wallet_short`` derives from the LAST 12 hex chars (the
            random portion) so collisions reduce to ~1 in 2^48 rather
            than the deterministic timestamp collision the legacy
            first-12 algorithm produced.
        """
        factory = self._make_factory()
        wallet_first_ms_a = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
        wallet_first_ms_b = "01975a8b-3c7d-cccc-8000-bbbbbbbbbbbb"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet_first_ms_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-b",
                    "wallet_public_id": wallet_first_ms_b,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.spawn_per_wallet_executors()
        assert result == 2
        names = {call.args[0].name for call in start_mock.await_args_list}
        assert names == {
            "executor_kraken_waaaaaaaaaaaa",
            "executor_kraken_wbbbbbbbbbbbb",
        }

    @pytest.mark.asyncio
    async def test_spawn_two_wallets_share_template_parameters(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two wallets on the same exchange share template parameters.

        Given: Two credentials for the same kraken exchange and one
            active template Setting with ``parameters={"throttle": 5}``,
        When: ``spawn_per_wallet_executors`` is called,
        Then: Both instance configs carry the same ``throttle=5`` value
            (from the shared template), but distinct ``wallet_public_id``
            overlays — and the loader is consulted only once thanks to
            per-exchange caching.
        """
        factory = self._make_factory()
        wallet_a = "00000000-0000-7000-8000-0000000000a3"
        wallet_b = "00000000-0000-7000-8000-0000000000a4"
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-b",
                    "wallet_public_id": wallet_b,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        load_mock = AsyncMock(return_value={"parameters": {"throttle": 5}})
        monkeypatch.setattr(factory, "_load_template_setting", load_mock)
        result = await factory.spawn_per_wallet_executors()
        assert result == 2
        assert load_mock.await_count == 1
        params = [call.args[0].parameters for call in start_mock.await_args_list]
        assert params == [
            {"throttle": 5, "wallet_public_id": wallet_a},
            {"throttle": 5, "wallet_public_id": wallet_b},
        ]


class TestGetProcessConfigsExecutorTemplateNormalization:
    """``get_process_configs`` normalizes executor templates at read time.

    Templates are config-only — never directly runnable — so a
    persisted ``enabled=True`` flag from the legacy single-wallet era
    must not flow through. The launcher's ``get_process_configs``
    forces ``enabled=False`` and strips any leaked
    ``wallet_public_id`` from template ``parameters``.
    """

    @pytest.mark.asyncio
    async def test_executor_template_enabled_forced_false(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Persisted ``enabled=True`` on template is forced to False at read."""
        settings = _create_settings()
        factory = ProcessLauncherService(settings)
        template_config = ProcessConfigModel(
            name="executor_kraken",
            enabled=True,
            mode="thread",
            class_path="test.KrakenExecutor",
            method="start",
            parameters={"throttle": 5},
            note="safe template note",
            parameters_schema={"type": "object"},
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template_config]),
        )
        monkeypatch.setattr(
            launcher_module,
            "get_registered_processes",
            lambda: {},
        )
        configs = await factory.get_process_configs()
        assert len(configs) == 1
        assert configs[0].name == "executor_kraken"
        assert configs[0].enabled is False
        assert configs[0].parameters == {"throttle": 5}
        assert configs[0].note == "safe template note"
        assert configs[0].parameters_schema == {"type": "object"}

    @pytest.mark.asyncio
    async def test_executor_template_strips_wallet_leak(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Leaked ``wallet_public_id`` in template params is stripped at read."""
        settings = _create_settings()
        factory = ProcessLauncherService(settings)
        template_config = ProcessConfigModel(
            name="executor_kraken",
            enabled=False,
            mode="thread",
            class_path="test.KrakenExecutor",
            method="start",
            parameters={
                "throttle": 5,
                "wallet_public_id": "00000000-0000-7000-8000-000000000999",
            },
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template_config]),
        )
        configs = await factory.get_process_configs()
        assert configs[0].parameters == {"throttle": 5}

    @pytest.mark.asyncio
    async def test_orphan_stop_only_template_still_strips_wallet_leak(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Template sanitization precedes the generic stop-only fast path."""
        factory = ProcessLauncherService(_create_settings())
        template = ProcessConfigModel(
            name="executor_legacy",
            enabled=False,
            mode="thread",
            class_path="legacy.Executor",
            method="start",
            parameters={
                "throttle": 5,
                "wallet_public_id": "00000000-0000-7000-8000-000000000999",
            },
            stop_only=True,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template]),
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        normalized = configs[0]
        assert normalized is not template
        assert normalized.enabled is False
        assert normalized.stop_only is True
        assert normalized.parameters == {"throttle": 5}
        assert "wallet_public_id" in template.parameters

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "malformed_parameters",
        [1, ["wallet_public_id"], "not-an-object"],
    )
    async def test_executor_template_normalizes_malformed_parameters(
        self,
        monkeypatch: pytest.MonkeyPatch,
        malformed_parameters: object,
    ) -> None:
        """Malformed legacy template parameters cannot abort the catalogue."""
        factory = ProcessLauncherService(_create_settings())
        template_config = ProcessConfigModel(
            name="executor_kraken",
            enabled=True,
            mode="thread",
            class_path="test.KrakenExecutor",
            method="start",
            parameters=cast(JsonObject, malformed_parameters),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template_config]),
        )

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        assert configs[0].enabled is False
        assert configs[0].parameters == {}

    @pytest.mark.asyncio
    async def test_orphan_executor_template_drops_malformed_schema(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A template missing from registry exposes no malformed JSON schema."""
        factory = ProcessLauncherService(_create_settings())
        template = ProcessConfigModel(
            name="executor_orphan",
            enabled=True,
            mode="thread",
            class_path="test.OrphanExecutor",
            method="start",
            parameters={},
            parameters_schema=cast(JsonObject | None, 1),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template]),
        )
        monkeypatch.setattr(
            launcher_module,
            "get_registered_processes",
            lambda: {},
        )

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        assert configs[0].enabled is False
        assert configs[0].parameters_schema is None

    @pytest.mark.asyncio
    async def test_executor_template_projects_registry_fixed_metadata(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Configured reads mirror the metadata synthetic instances execute."""
        factory = ProcessLauncherService(_create_settings())
        template = ProcessConfigModel(
            name="executor_kraken",
            enabled=True,
            mode="process",
            class_path="tampered.Other",
            method="tampered",
            parameters={},
            note=cast(str | None, 123),
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.STRATEGY,
            restart_policy=ProcessRestartPolicyEnum.NEVER,
            tags=("strategy",),
            parameters_schema=cast(JsonObject | None, 1),
        )
        entry = ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path="trusted.KrakenExecutor",
            method="start",
            description="trusted executor",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
            tags=("executor", "kraken"),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=False,
            mode="thread",
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[template]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {template.name: entry},
        )

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        projected = configs[0]
        assert projected.enabled is False
        assert projected.class_path == entry.class_path
        assert projected.method == entry.method
        assert projected.lifecycle is entry.lifecycle
        assert projected.role is entry.role
        assert projected.restart_policy is entry.restart_policy
        assert projected.tags == entry.tags
        assert projected.parameters_schema == entry.parameters_schema
        assert projected.note is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("setting_value", "expected_parameters"),
        [
            (
                json.dumps(
                    {
                        "enabled": "yes",
                        "mode": "invalid",
                        "class": 7,
                        "method": [],
                        "parameters": {"throttle": 5},
                        "note": 123,
                        "parameters_schema": 1,
                    }
                ),
                {"throttle": 5},
            ),
            ("not-json", {}),
            ("[]", {}),
        ],
    )
    async def test_registered_template_repairs_invalid_raw_fixed_fields(
        self,
        monkeypatch: pytest.MonkeyPatch,
        setting_value: str,
        expected_parameters: dict[str, object],
    ) -> None:
        """Registry-fixed executor metadata survives a malformed legacy row."""
        factory = ProcessLauncherService(_create_settings())
        entry = ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path="trusted.KrakenExecutor",
            method="start",
            description="trusted executor",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
            tags=("executor", "kraken"),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=False,
            mode="process",
        )
        setting = Setting(
            key="process_executor_kraken",
            value=setting_value,
            session_id="test-session",
            sequence_id=1,
        )
        registry = {"executor_kraken": entry}
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_repository",
            lambda _url: _DummyRepository(setting),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_registered_processes",
            lambda: registry,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: registry,
        )

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        projected = configs[0]
        assert projected.enabled is False
        assert projected.mode == entry.mode
        assert projected.class_path == entry.class_path
        assert projected.method == entry.method
        assert projected.role is entry.role
        assert projected.lifecycle is entry.lifecycle
        assert projected.restart_policy is entry.restart_policy
        assert projected.tags == entry.tags
        assert projected.parameters == expected_parameters
        assert projected.note is None
        assert projected.parameters_schema == entry.parameters_schema

    @pytest.mark.asyncio
    async def test_non_template_config_passes_through_unchanged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Non-executor configs (broker, feeds) are not touched by normalization."""
        settings = _create_settings()
        factory = ProcessLauncherService(settings)
        broker_config = ProcessConfigModel(
            name="zmq_broker",
            enabled=True,
            mode="thread",
            class_path="test.Broker",
            method="start",
            parameters={"endpoint": "tcp://0.0.0.0:5555"},
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[broker_config]),
        )
        configs = await factory.get_process_configs()
        assert configs[0].enabled is True
        assert configs[0].parameters == {"endpoint": "tcp://0.0.0.0:5555"}

    @pytest.mark.asyncio
    async def test_executor_instance_name_in_db_is_omitted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Persisted per-wallet instance names cannot enter launcher ownership.

        Per-wallet instances are synthesized exclusively from active wallet
        credentials. A legacy or directly inserted Setting with the same name
        is omitted so boot/reconcile cannot start arbitrary code or stop the
        legitimate synthetic instance.
        """
        settings = _create_settings()
        factory = ProcessLauncherService(settings)
        instance_config = ProcessConfigModel(
            name="executor_kraken_w0000000000a1",
            enabled=True,
            mode="thread",
            class_path="test.KrakenExecutor",
            method="start",
            parameters={"wallet_public_id": "00000000-0000-7000-8000-0000000000a1"},
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[instance_config]),
        )
        configs = await factory.get_process_configs()
        assert configs == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "executor_source",
        ["executor_kraken", "executor_kraken_w0000000000a1"],
    )
    async def test_executor_template_clone_in_db_is_omitted(
        self,
        monkeypatch: pytest.MonkeyPatch,
        executor_source: str,
    ) -> None:
        """Legacy ordinary rows sourced from executor templates are rejected."""
        factory = ProcessLauncherService(_create_settings())
        clone = ProcessConfigModel(
            name="legacy_clone",
            enabled=True,
            mode="thread",
            class_path="test.KrakenExecutor",
            method="start",
            parameters={"wallet_public_id": "wallet-foreign"},
            template=executor_source,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[clone]),
        )

        assert await factory.get_process_configs() == []

    @pytest.mark.asyncio
    async def test_ordinary_executor_runtime_class_path_is_omitted(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An ordinary row cannot dynamically import an executor template class."""
        factory = ProcessLauncherService(_create_settings())
        executor_class = type("KrakenExecutor", (), {})
        entry = ProcessRegistryEntry(
            class_ref=executor_class,
            class_path="trusted.KrakenExecutor",
            method="start",
            description="trusted executor",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("executor",),
            parameters_model=None,
            parameters_schema=None,
            enabled=False,
            mode="thread",
        )
        clone = ProcessConfigModel(
            name="legacy_executor",
            enabled=True,
            mode="thread",
            class_path=entry.class_path,
            method="start",
            parameters={"wallet_public_id": "wallet-foreign"},
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[clone]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": entry},
        )

        assert await factory.get_process_configs() == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("boundary", ["template", "runtime"])
    async def test_disabled_executor_boundary_violation_is_stop_only(
        self,
        monkeypatch: pytest.MonkeyPatch,
        boundary: str,
    ) -> None:
        """A valid disabled ordinary row survives solely to stop a live legacy process."""
        factory = ProcessLauncherService(_create_settings())
        executor_class = type("KrakenExecutor", (), {})
        entry = ProcessRegistryEntry(
            class_ref=executor_class,
            class_path="trusted.KrakenExecutor",
            method="start",
            description="trusted executor",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("executor",),
            parameters_model=None,
            parameters_schema=None,
            enabled=False,
            mode="thread",
        )
        legacy = ProcessConfigModel(
            name=f"legacy_{boundary}",
            enabled=False,
            mode="thread",
            class_path=(entry.class_path if boundary == "runtime" else "ordinary.Runtime"),
            method="start",
            parameters={},
            template="executor_kraken" if boundary == "template" else None,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_process_configs",
            mock.AsyncMock(return_value=[legacy]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": entry},
        )

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        assert configs[0] is not legacy
        assert configs[0].stop_only is True
        assert legacy.stop_only is False

    @pytest.mark.asyncio
    async def test_stop_only_config_never_crosses_direct_start_boundary(self) -> None:
        """The lock-free primitive refuses a stop-only model before side effects."""
        factory = ProcessLauncherService(_create_settings())
        config = ProcessConfigModel(
            name="damaged_disabled",
            enabled=False,
            mode="thread",
            class_path="trusted.Runtime",
            method="start",
            parameters={},
            stop_only=True,
        )

        with pytest.raises(ValueError, match="retained only for stop convergence"):
            await factory.start_process(config)

        assert factory.started_processes == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("field", "invalid_value", "error"),
        [
            ("class_path", "", "class must be a non-blank string"),
            ("method", "", "method must be a non-blank string"),
            ("parameters", [["injected", 7]], "parameters must be an object"),
        ],
    )
    async def test_invalid_config_never_crosses_direct_start_boundary(
        self,
        field: str,
        invalid_value: object,
        error: str,
    ) -> None:
        """The lock-free primitive rejects malformed executable fields fail-closed."""
        factory = ProcessLauncherService(_create_settings())
        config = ProcessConfigModel(
            name="damaged_direct",
            enabled=False,
            mode="thread",
            class_path="trusted.Runtime",
            method="start",
            parameters={},
        )
        setattr(config, field, invalid_value)

        with pytest.raises(ValueError, match=error):
            await factory.start_process(config)

        assert factory.started_processes == {}
        assert factory._restart_configs == {}


class TestStartPerWalletInstanceByName:
    """Coverage for ``start_per_wallet_instance_by_name`` resolver.

    Manual restart of ``executor_<exchange>_w<short>`` parses the
    name, looks up the matching credential, rebuilds the config via
    ``_build_per_wallet_instance_config`` (so Setting edits since boot
    take effect), and registers the instance on success.
    """

    _WALLET = "00000000-0000-7000-8000-0000000000a1"
    _INSTANCE_NAME = "executor_kraken_w0000000000a1"

    def _make_factory(self) -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        cast(Any, factory)._load_process_setting_value_by_name = AsyncMock(return_value=None)
        return factory

    def _make_entry(self, class_path: str = "test.KrakenExecutor") -> ProcessRegistryEntry:
        return ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path=class_path,
            method="start",
            description="kraken executor template",
            priority=30,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("execution", "orders", "kraken"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="thread",
        )

    def _credential_for_wallet(self, wallet: str, exchange: str) -> dict[str, Any]:
        return {
            "public_id": "cred-1",
            "wallet_public_id": wallet,
            "exchange": exchange,
            "credential_type": "api_key_secret",
            "encrypted_payload": "enc",
            "label": None,
            "timestamp": datetime.now(UTC),
            "session_id": "s",
            "sequence_id": 1,
        }

    @pytest.mark.asyncio
    async def test_already_running_returns_already_running(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Idempotent: instance already in ``started_processes`` short-circuits."""
        factory = self._make_factory()
        factory.started_processes[self._INSTANCE_NAME] = cast(Any, MagicMock())
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "already_running"

    @pytest.mark.asyncio
    async def test_persisted_collision_blocks_public_start_boundary(self) -> None:
        """The public low-level entry point cannot bypass reserved identity reload."""
        factory = self._make_factory()
        collision_check = AsyncMock(return_value='{"enabled": false}')
        resolver = AsyncMock()
        cast(Any, factory)._load_process_setting_value_by_name = collision_check
        cast(Any, factory)._start_per_wallet_instance_by_name_unchecked = resolver

        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)

        assert result.status == "error"
        assert "synthetic executor identities are reserved" in result.message
        collision_check.assert_awaited_once_with(self._INSTANCE_NAME)
        resolver.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_collision_created_during_resolution_blocks_final_spawn(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A final in-lock reload closes the credential/template lookup window."""
        factory = self._make_factory()
        collision_check = AsyncMock(side_effect=[None, '{"class": "tampered.Runtime"}'])
        cast(Any, factory)._load_process_setting_value_by_name = collision_check
        repository = MagicMock()
        repository.list_active_wallet_credentials = AsyncMock(
            return_value=[self._credential_for_wallet(self._WALLET, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repository,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(
            factory,
            "_load_template_setting",
            AsyncMock(return_value={}),
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)

        assert result.status == "error"
        assert "synthetic executor identities are reserved" in result.message
        assert collision_check.await_count == 2
        start_mock.assert_not_awaited()
        assert self._INSTANCE_NAME not in factory.instance_configs
        assert self._INSTANCE_NAME not in factory._desired_state

    @pytest.mark.asyncio
    async def test_invalid_instance_name_returns_error(self) -> None:
        """Names that do not match the instance pattern produce ERROR."""
        factory = self._make_factory()
        collision_check = AsyncMock(side_effect=AssertionError("unexpected DB lookup"))
        cast(Any, factory)._load_process_setting_value_by_name = collision_check
        result = await factory.start_per_wallet_instance_by_name("zmq_broker")
        assert result.status == "error"
        assert "not a per-wallet executor instance" in result.message
        collision_check.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unchecked_resolver_still_rejects_invalid_instance_name(self) -> None:
        """The private post-attestation resolver retains its parse guard."""
        factory = self._make_factory()

        result = await factory._start_per_wallet_instance_by_name_unchecked("zmq_broker")

        assert result.status == "error"
        assert "not a per-wallet executor instance" in result.message

    @pytest.mark.asyncio
    async def test_template_not_registered_returns_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No registry entry → ERROR with template-name context."""
        factory = self._make_factory()
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {},
        )
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "error"
        assert "executor_kraken" in result.message

    @pytest.mark.asyncio
    async def test_credential_query_fails_returns_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """DB error during credential lookup propagates as ERROR."""
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(side_effect=RuntimeError("db down"))
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "error"
        assert "wallet credentials" in result.message

    @pytest.mark.asyncio
    async def test_no_matching_credential_returns_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Active credentials exist but none match the wallet prefix → ERROR."""
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                self._credential_for_wallet("abcdef12-3456-7890-abcd-ef0123456789", "kraken"),
            ]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "error"
        assert "No active wallet credential" in result.message

    @pytest.mark.asyncio
    async def test_happy_path_starts_and_registers_instance(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Resolver builds config, starts process, and registers in ``instance_configs``.

        Asserts both the success status AND the side effect on
        ``instance_configs`` so a subsequent ``/configured`` call sees
        the live row.
        """
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[self._credential_for_wallet(self._WALLET, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(
            factory,
            "_load_template_setting",
            AsyncMock(return_value={"parameters": {"max_qty": 2.5}}),
        )
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "success"
        assert self._INSTANCE_NAME in factory.instance_configs
        registered = factory.instance_configs[self._INSTANCE_NAME]
        assert registered.parameters == {
            "max_qty": 2.5,
            "wallet_public_id": self._WALLET,
        }
        start_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_mode_override_applied_to_instance_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Operator-selected ``mode`` overrides the merged template/registry mode.

        Given: A ``mode='process'`` argument from the execution-mode
            modal forwarded through ``start_process_by_name`` to the
            per-wallet resolver, with a registry entry whose default
            mode is ``thread``,
        When: ``start_per_wallet_instance_by_name`` is invoked,
        Then: The instance config registered in ``instance_configs``
            and handed to ``start_process`` carries the operator's
            ``process`` mode — not the registry default — so the
            operator's selection actually takes effect.
        """
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[self._credential_for_wallet(self._WALLET, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.start_per_wallet_instance_by_name(
            self._INSTANCE_NAME, mode="process"
        )
        assert result.status == "success"
        registered = factory.instance_configs[self._INSTANCE_NAME]
        assert registered.mode == "process"

    @pytest.mark.asyncio
    async def test_start_process_failure_returns_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``start_process`` raise → ERROR result and no entry in ``instance_configs``."""
        factory = self._make_factory()
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[self._credential_for_wallet(self._WALLET, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(
            factory, "start_process", AsyncMock(side_effect=RuntimeError("client init"))
        )
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)
        assert result.status == "error"
        assert "client init" in result.message
        assert self._INSTANCE_NAME not in factory.instance_configs

    @pytest.mark.asyncio
    async def test_start_process_failure_restores_prior_instance_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed manual restart preserves the previously stopped instance.

        The original register-before-start pattern unconditionally
        popped the instance on failure, dropping a stopped-but-configured
        per-wallet executor from the summary/configured snapshots on a
        transient startup hiccup. The current behaviour captures the
        prior entry and restores it on exception instead of popping.

        Given: A factory with an existing ``instance_configs[name]``
            entry (the legitimate stopped instance),
        When: ``start_per_wallet_instance_by_name`` fails inside
            ``start_process``,
        Then: ``instance_configs[name]`` still holds the PRIOR config
            (not the overwritten one) and the ERROR result carries
            the failure detail.
        """
        factory = self._make_factory()
        prior_config = ProcessConfigModel(
            name=self._INSTANCE_NAME,
            enabled=True,
            mode="thread",
            class_path="legacy.X",
            method="start",
            parameters={"wallet_public_id": self._WALLET, "note": "prior"},
            note="prior",
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        factory.instance_configs[self._INSTANCE_NAME] = prior_config

        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[self._credential_for_wallet(self._WALLET, "kraken")]
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: {"executor_kraken": self._make_entry()},
        )
        monkeypatch.setattr(
            factory, "start_process", AsyncMock(side_effect=RuntimeError("transient"))
        )
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))

        result = await factory.start_per_wallet_instance_by_name(self._INSTANCE_NAME)

        assert result.status == "error"
        assert "transient" in result.message
        assert self._INSTANCE_NAME in factory.instance_configs
        assert factory.instance_configs[self._INSTANCE_NAME] is prior_config


class TestStartProcessByNameDispatch:
    """``start_process_by_name`` dispatches by name pattern.

    - ``executor_<exchange>_w<short>`` → per-wallet resolver
    - ``executor_<exchange>`` → ERROR (template, never directly runnable)
    - everything else → existing DB-Setting flow
    """

    def _make_factory(self) -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        return ProcessLauncherService(settings)

    @pytest.mark.asyncio
    async def test_executor_instance_name_dispatches_to_resolver(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Per-wallet name routes to ``start_per_wallet_instance_by_name``."""
        factory = self._make_factory()
        resolver = AsyncMock(
            return_value=ProcessStartResult(status="success", message="ok"),
        )
        collision_check = AsyncMock(return_value=None)
        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", collision_check)
        monkeypatch.setattr(
            factory,
            "_start_per_wallet_instance_by_name_unchecked",
            resolver,
        )
        result = await factory.start_process_by_name("executor_kraken_w0000000000a1")
        assert result.status == "success"
        collision_check.assert_awaited_once_with("executor_kraken_w0000000000a1")
        resolver.assert_awaited_once_with(
            "executor_kraken_w0000000000a1",
            mode=None,
            observed_stop_generation=0,
        )

    @pytest.mark.asyncio
    async def test_executor_instance_dispatch_forwards_mode_override(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``mode`` from the modal flows through dispatch to the resolver.

        Given: ``start_process_by_name`` invoked with
            ``mode='process'`` for a per-wallet instance name,
        When: dispatch routes to ``start_per_wallet_instance_by_name``,
        Then: The resolver receives the ``mode`` keyword argument so
            the operator's selection actually applies to the rebuilt
            instance config.
        """
        factory = self._make_factory()
        resolver = AsyncMock(
            return_value=ProcessStartResult(status="success", message="ok"),
        )
        collision_check = AsyncMock(return_value=None)
        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", collision_check)
        monkeypatch.setattr(
            factory,
            "_start_per_wallet_instance_by_name_unchecked",
            resolver,
        )
        await factory.start_process_by_name("executor_kraken_w0000000000a1", mode="process")
        collision_check.assert_awaited_once_with("executor_kraken_w0000000000a1")
        resolver.assert_awaited_once_with(
            "executor_kraken_w0000000000a1",
            mode="process",
            observed_stop_generation=0,
        )

    @pytest.mark.asyncio
    async def test_executor_template_name_returns_error(self) -> None:
        """Bare ``executor_<exchange>`` returns ERROR with template-rejected message."""
        factory = self._make_factory()
        factory.started_processes["executor_kraken"] = MagicMock()
        result = await factory.start_process_by_name("executor_kraken")
        assert result.status == "error"
        assert "is an executor template" in result.message
        assert "executor_kraken_w<wallet_short>" in result.message


class TestInstanceConfigsCleanup:
    """``instance_configs`` survives individual stops; clears on full reset.

    Per-wallet instance entries are intentionally retained in
    ``instance_configs`` after individual stops so the
    ``/processes/configured`` API can render a stopped row with a
    working Start button. The dict is cleared only on full
    :meth:`stop_all_processes` (system reset) and on
    :meth:`_cleanup_failed_start` (the entry was never legitimately
    inserted).
    """

    def _make_factory(self) -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        return ProcessLauncherService(settings)

    def _seed_instance(self, factory: ProcessLauncherService, name: str) -> None:
        factory.instance_configs[name] = ProcessConfigModel(
            name=name,
            enabled=True,
            mode="thread",
            class_path="test.PaperExecutor",
            method="start",
            parameters={"wallet_public_id": "00000000-0000-7000-8000-0000000000a1"},
        )

    @pytest.mark.asyncio
    async def test_stop_process_by_name_keeps_instance_config(self) -> None:
        """``stop_process_by_name`` retains the entry so UI can offer Start.

        The stopped instance still appears in ``/processes/configured``
        with ``running=False`` and ``kind="instance"`` — the operator
        clicks Start and the resolver rebuilds the live config.
        """
        factory = self._make_factory()
        instance_name = "executor_paper_w0000000000a1"
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes[instance_name] = cast(Any, instance)
        self._seed_instance(factory, instance_name)
        result = await factory.stop_process_by_name(instance_name)
        assert result.status == "success"
        assert instance_name in factory.instance_configs
        assert instance_name not in factory.started_processes

    @pytest.mark.asyncio
    async def test_stop_all_processes_clears_instance_configs(self) -> None:
        """``stop_all_processes`` empties ``instance_configs`` entirely."""
        factory = self._make_factory()
        for short in ("a", "b"):
            instance_name = f"executor_kraken_w00000000000{short}"
            instance = MagicMock()
            instance.stop = AsyncMock()
            factory.started_processes[instance_name] = cast(Any, instance)
            self._seed_instance(factory, instance_name)
        await factory.stop_all_processes()
        assert factory.instance_configs == {}


class TestBuildPerWalletInstanceConfig:
    """Pure-merge helper coverage.

    ``_build_per_wallet_instance_config`` merges a registry entry, the
    parsed template Setting JSON, and the per-instance overlay into a
    single ``ProcessConfigModel``. The tests cover registry-only
    fallback, template inheritance for allowed fields, override
    rejection for registry-fixed fields, and the wallet-overlay
    sanitization of leaked ``wallet_public_id`` keys.
    """

    _WALLET_A = "00000000-0000-7000-8000-0000000000a1"

    def _make_factory(self) -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        return ProcessLauncherService(settings)

    def _make_entry(
        self,
        *,
        class_path: str = "test.PaperExecutor",
        method: str = "start",
        mode: str = "thread",
        parameters_schema: JsonObject | None = None,
        role: ProcessRoleEnum = ProcessRoleEnum.CORE,
        lifecycle: ProcessLifecycleEnum = ProcessLifecycleEnum.LONG_RUNNING,
        tags: tuple[str, ...] = ("execution", "orders"),
    ) -> ProcessRegistryEntry:
        return ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path=class_path,
            method=method,
            description="paper executor template",
            priority=30,
            lifecycle=lifecycle,
            role=role,
            tags=tags,
            parameters_model=None,
            parameters_schema=parameters_schema,
            enabled=True,
            mode=cast(Any, mode),
        )

    def test_no_template_uses_registry_defaults(self) -> None:
        """Empty template_config → registry defaults + wallet overlay."""
        factory = self._make_factory()
        entry = self._make_entry(parameters_schema={"type": "object"})
        config = factory._build_per_wallet_instance_config(
            exchange="paper",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={},
        )
        assert config.name == "executor_paper_w0000000000a1"
        assert config.enabled is True
        assert config.mode == "thread"
        assert config.class_path == "test.PaperExecutor"
        assert config.method == "start"
        assert config.parameters == {"wallet_public_id": self._WALLET_A}
        assert config.note == (f"Per-wallet executor for exchange=paper wallet={self._WALLET_A}")
        assert config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
        assert config.role is ProcessRoleEnum.CORE
        assert config.tags == ("execution", "orders")
        assert config.parameters_schema == {"type": "object"}

    def test_template_parameters_merged(self) -> None:
        """Template params propagate, wallet overlay wins on collision."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"parameters": {"throttle": 5, "max_qty": 1.5}},
        )
        assert config.parameters == {
            "throttle": 5,
            "max_qty": 1.5,
            "wallet_public_id": self._WALLET_A,
        }

    def test_template_leaked_wallet_id_stripped(self) -> None:
        """Template ``parameters.wallet_public_id`` is stripped before overlay."""
        factory = self._make_factory()
        entry = self._make_entry()
        leaked = "leaked-wallet-id"
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={
                "parameters": {"throttle": 5, "wallet_public_id": leaked},
            },
        )
        assert config.parameters == {"throttle": 5, "wallet_public_id": self._WALLET_A}

    def test_template_parameters_non_dict_falls_back_empty(self) -> None:
        """Malformed template parameters (list) → ignored, only wallet overlay."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"parameters": ["not", "a", "dict"]},
        )
        assert config.parameters == {"wallet_public_id": self._WALLET_A}

    def test_class_path_override_rejected(self) -> None:
        """Template ``class`` override is dropped; registry class_path wins."""
        factory = self._make_factory()
        entry = self._make_entry(class_path="snapper.executors.RegistryClass")
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"class": "evil.Hacked"},
        )
        assert config.class_path == "snapper.executors.RegistryClass"

    def test_class_path_alias_override_rejected(self) -> None:
        """Template ``class_path`` (alias key) override also dropped."""
        factory = self._make_factory()
        entry = self._make_entry(class_path="snapper.executors.RegistryClass")
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"class_path": "evil.Hacked"},
        )
        assert config.class_path == "snapper.executors.RegistryClass"

    def test_method_override_rejected(self) -> None:
        """Template ``method`` override dropped; registry method wins."""
        factory = self._make_factory()
        entry = self._make_entry(method="start")
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"method": "shutdown_now"},
        )
        assert config.method == "start"

    def test_role_override_rejected(self) -> None:
        """Template ``role`` override dropped; registry role wins."""
        factory = self._make_factory()
        entry = self._make_entry(role=ProcessRoleEnum.CORE)
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"role": "task"},
        )
        assert config.role is ProcessRoleEnum.CORE

    def test_lifecycle_override_rejected(self) -> None:
        """Template ``lifecycle`` override dropped; registry lifecycle wins."""
        factory = self._make_factory()
        entry = self._make_entry(lifecycle=ProcessLifecycleEnum.LONG_RUNNING)
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"lifecycle": "one_shot"},
        )
        assert config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING

    def test_tags_override_rejected(self) -> None:
        """Template ``tags`` override dropped; registry tags win."""
        factory = self._make_factory()
        entry = self._make_entry(tags=("execution", "orders"))
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"tags": ["evil-tag"]},
        )
        assert config.tags == ("execution", "orders")

    def test_template_note_overrides_default(self) -> None:
        """Non-empty template note replaces auto-generated description."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"note": "Bumped throttle for peak hours"},
        )
        assert config.note == "Bumped throttle for peak hours"

    def test_template_empty_note_falls_back_default(self) -> None:
        """Empty template note → default per-wallet description used."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"note": ""},
        )
        assert config.note == (f"Per-wallet executor for exchange=kraken wallet={self._WALLET_A}")

    def test_template_non_string_note_falls_back_default(self) -> None:
        """Non-string template note → default per-wallet description used."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"note": 12345},
        )
        assert config.note == (f"Per-wallet executor for exchange=kraken wallet={self._WALLET_A}")

    def test_template_mode_overrides_registry(self) -> None:
        """Template ``mode`` overrides registry default."""
        factory = self._make_factory()
        entry = self._make_entry(mode="thread")
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"mode": "process"},
        )
        assert config.mode == "process"

    def test_invalid_mode_falls_back_to_registry(self) -> None:
        """Invalid template mode → warning logged + registry mode used."""
        factory = self._make_factory()
        entry = self._make_entry(mode="thread")
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"mode": "garbage"},
        )
        assert config.mode == "thread"

    def test_template_schema_overrides_registry(self) -> None:
        """Template parameters_schema overrides registry default."""
        factory = self._make_factory()
        entry = self._make_entry(parameters_schema={"type": "object", "from": "registry"})
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"parameters_schema": {"type": "object", "from": "template"}},
        )
        assert config.parameters_schema == {"type": "object", "from": "template"}

    def test_template_non_dict_schema_falls_back_to_registry(self) -> None:
        """Malformed parameters_schema → registry value used."""
        factory = self._make_factory()
        entry = self._make_entry(parameters_schema={"type": "object", "from": "registry"})
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"parameters_schema": "not-a-dict"},
        )
        assert config.parameters_schema == {"type": "object", "from": "registry"}

    def test_enabled_always_true(self) -> None:
        """Per-wallet instances are always ``enabled=True`` regardless of template."""
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id=self._WALLET_A,
            entry=entry,
            template_config={"enabled": False},
        )
        assert config.enabled is True

    def test_instance_name_uses_lowercase_12_hex_suffix(self) -> None:
        """Instance suffix is the last 12 lowercase hex chars of the wallet UUID.

        The last 12 chars are the random portion of UUID7; using them
        avoids the deterministic same-millisecond collision that the
        first-12 (timestamp) portion has.
        """
        factory = self._make_factory()
        entry = self._make_entry()
        config = factory._build_per_wallet_instance_config(
            exchange="kraken",
            wallet_public_id="ABCDEF12-3456-7890-ABCD-EF0123456789",
            entry=entry,
            template_config={},
        )
        assert config.name == "executor_kraken_wef0123456789"


class TestLoadTemplateSetting:
    """``_load_template_setting`` async DB helper coverage."""

    def _make_factory(self) -> ProcessLauncherService:
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        return ProcessLauncherService(settings)

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_setting_row(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Missing Setting row → empty dict (caller treats as registry-only)."""
        factory = self._make_factory()
        repo = _DummyRepository(setting=None)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        result = await factory._load_template_setting("executor_kraken")
        assert result == {}

    @pytest.mark.asyncio
    async def test_returns_parsed_dict_when_setting_present(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Active Setting row → parsed JSON dict returned."""
        factory = self._make_factory()
        setting = Setting(
            key="process_executor_kraken",
            value=json.dumps({"parameters": {"throttle": 7}, "note": "tuning"}),
            session_id="test-session",
            sequence_id=1,
        )
        repo = _DummyRepository(setting=setting)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        result = await factory._load_template_setting("executor_kraken")
        assert result == {"parameters": {"throttle": 7}, "note": "tuning"}

    @pytest.mark.asyncio
    async def test_returns_empty_on_invalid_json(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Malformed JSON in Setting value → empty dict + warning."""
        factory = self._make_factory()
        setting = Setting(
            key="process_executor_kraken",
            value="not-json{",
            session_id="test-session",
            sequence_id=1,
        )
        repo = _DummyRepository(setting=setting)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        result = await factory._load_template_setting("executor_kraken")
        assert result == {}

    @pytest.mark.asyncio
    async def test_returns_empty_when_top_level_not_dict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Top-level JSON list (not object) → empty dict + warning."""
        factory = self._make_factory()
        setting = Setting(
            key="process_executor_kraken",
            value=json.dumps(["not", "a", "dict"]),
            session_id="test-session",
            sequence_id=1,
        )
        repo = _DummyRepository(setting=setting)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_repository",
            lambda _url: repo,
        )
        result = await factory._load_template_setting("executor_kraken")
        assert result == {}


def _settings_with_profile(
    profile: str, *, broker_embedded: bool = True, strategies_embedded: bool = True
) -> AppSettings:
    """Build AppSettings whose bootstrap carries the given autostart profile."""
    bootstrap = BootstrapSettingsLoader(
        PROCESS_AUTOSTART_PROFILE=profile,
        ZMQ_BROKER_EMBEDDED=broker_embedded,
        STRATEGIES_EMBEDDED=strategies_embedded,
    )
    return AppSettings(bootstrap, _DummySettingsService())


def _strategy_config(name: str = "strategy_heartbeat") -> ProcessConfigModel:
    """A role-STRATEGY config (thread-mode strategy wrapper)."""
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Strategy",
        method="start",
        parameters={},
        role=ProcessRoleEnum.STRATEGY,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        tags=("strategy", "HeartbeatConsult"),
    )


def _publisher_config(name: str = "kraken_equities_feed_publisher") -> ProcessConfigModel:
    """A market-data publisher config (CORE, long-running, dual-tagged)."""
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Publisher",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        tags=("market-data", "publisher", "kraken_equities"),
    )


def _non_publisher_config(name: str = "zmq_broker") -> ProcessConfigModel:
    """A non-publisher CORE config (broker-style tags)."""
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        tags=("zmq", "broker", "infrastructure"),
    )


class TestIsMarketDataPublisher:
    """The tag predicate that the autostart profiles split on."""

    def test_true_when_both_tags_present(self) -> None:
        """Both ``market-data`` and ``publisher`` tags → True."""
        assert is_market_data_publisher(("market-data", "publisher")) is True

    def test_true_with_extra_venue_tag(self) -> None:
        """A superset (with venue tag) still qualifies."""
        assert is_market_data_publisher(("market-data", "publisher", "walutomat")) is True

    def test_false_when_only_market_data(self) -> None:
        """The ``market-data`` tag alone is insufficient."""
        assert is_market_data_publisher(("market-data",)) is False

    def test_false_when_only_publisher(self) -> None:
        """The ``publisher`` tag alone is insufficient."""
        assert is_market_data_publisher(("publisher",)) is False

    def test_false_when_empty(self) -> None:
        """An untagged process is never a market-data publisher."""
        assert is_market_data_publisher(()) is False


class TestIsZmqBroker:
    """The tag predicate the external-broker opt-out excludes on."""

    def test_true_for_broker_tags(self) -> None:
        """The registered broker tag set (with extras) qualifies."""
        assert is_zmq_broker(("zmq", "broker", "infrastructure")) is True

    def test_false_for_partial_tags(self) -> None:
        """Either tag alone is insufficient."""
        assert is_zmq_broker(("zmq",)) is False
        assert is_zmq_broker(("broker",)) is False

    def test_false_for_publisher_tags(self) -> None:
        """A market-data publisher is not the broker."""
        assert is_zmq_broker(("market-data", "publisher")) is False


class TestAutostartIncludes:
    """Profile-driven inclusion predicate on the launcher."""

    def test_all_profile_includes_everything(self) -> None:
        """``ALL`` selects both publishers and non-publishers."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        assert factory.autostart_includes(_publisher_config()) is True
        assert factory.autostart_includes(_non_publisher_config()) is True

    def test_api_profile_excludes_publishers(self) -> None:
        """``API`` excludes market-data publishers, keeps the rest."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        assert factory.autostart_includes(_publisher_config()) is False
        assert factory.autostart_includes(_non_publisher_config()) is True

    def test_feed_profile_includes_only_publishers(self) -> None:
        """``FEED`` selects only market-data publishers."""
        factory = ProcessLauncherService(_settings_with_profile("feed"))
        assert factory.autostart_includes(_publisher_config()) is True
        assert factory.autostart_includes(_non_publisher_config()) is False
        strategy_publisher = _publisher_config("strategy_publisher")
        strategy_publisher.role = ProcessRoleEnum.STRATEGY
        assert factory.autostart_includes(strategy_publisher) is False

    def test_external_broker_excluded_on_api_profile(self) -> None:
        """``zmq_broker_embedded=False`` drops the broker from API autostart."""
        factory = ProcessLauncherService(_settings_with_profile("api", broker_embedded=False))
        assert factory.autostart_includes(_non_publisher_config()) is False
        assert factory.autostart_includes(_publisher_config()) is False

    def test_external_broker_excluded_on_all_profile(self) -> None:
        """``zmq_broker_embedded=False`` drops the broker from ALL autostart."""
        factory = ProcessLauncherService(_settings_with_profile("all", broker_embedded=False))
        assert factory.autostart_includes(_non_publisher_config()) is False
        assert factory.autostart_includes(_publisher_config()) is True

    def test_embedded_broker_default_keeps_broker(self) -> None:
        """The default embedded flag keeps the broker on API/ALL nodes."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        assert factory.autostart_includes(_non_publisher_config()) is True

    def test_strategy_profile_selects_only_strategies(self) -> None:
        """``STRATEGY`` selects role-STRATEGY configs and nothing else."""
        factory = ProcessLauncherService(_settings_with_profile("strategy"))
        assert factory.autostart_includes(_strategy_config()) is True
        assert factory.autostart_includes(_publisher_config()) is False
        assert factory.autostart_includes(_non_publisher_config()) is False

    def test_delegate_profile_excludes_effective_strategies(self) -> None:
        """Delegate tags cannot make a strategy owned by two containers."""
        factory = ProcessLauncherService(_settings_with_profile("delegate"))
        delegate = _non_publisher_config("delegate_runner")
        delegate.tags = ("delegate", "runner")
        strategy_delegate = _strategy_config("strategy_delegate")
        strategy_delegate.tags = ("delegate", "runner")

        assert factory.autostart_includes(delegate) is True
        assert factory.autostart_includes(strategy_delegate) is False

    def test_external_strategies_excluded_on_api_profile(self) -> None:
        """``strategies_embedded=False`` drops strategies from API autostart."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        assert factory.autostart_includes(_strategy_config()) is False
        assert factory.autostart_includes(_non_publisher_config()) is True

    def test_external_strategies_excluded_on_all_profile(self) -> None:
        """``strategies_embedded=False`` drops strategies from ALL autostart."""
        factory = ProcessLauncherService(_settings_with_profile("all", strategies_embedded=False))
        assert factory.autostart_includes(_strategy_config()) is False
        assert factory.autostart_includes(_publisher_config()) is True

    def test_embedded_strategies_default_keeps_strategies(self) -> None:
        """The default embedded flag keeps strategies on API/ALL nodes."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        assert factory.autostart_includes(_strategy_config()) is True

    @pytest.mark.parametrize(
        "collision_tags",
        [
            ("market-data", "publisher"),
            ("delegate", "runner"),
            ("zmq", "broker"),
        ],
    )
    def test_embedded_strategy_role_outranks_incidental_routing_tags(
        self,
        collision_tags: tuple[str, ...],
    ) -> None:
        """API owns an embedded effective strategy despite infrastructure tags."""
        config = _strategy_config("strategy_collision")
        config.tags = collision_tags

        embedded = ProcessLauncherService(_settings_with_profile("api"))
        external = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        strategy = ProcessLauncherService(_settings_with_profile("strategy"))

        assert embedded.autostart_includes(config) is True
        assert external.autostart_includes(config) is False
        assert strategy.autostart_includes(config) is True

    def test_manual_embedded_strategy_is_not_rejected_by_publisher_tags(self) -> None:
        """Manual API starts use the same effective-role ownership precedence."""
        config = _strategy_config("strategy_publisher")
        config.tags = ("market-data", "publisher")
        raw = {"role": "strategy", "tags": list(config.tags)}
        embedded = ProcessLauncherService(_settings_with_profile("api"))
        external = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))

        assert embedded._reject_external_process_start(config.name, config, raw) is None
        rejected = external._reject_external_process_start(config.name, config, raw)
        assert rejected is not None
        assert "strategies container" in rejected.message

    @pytest.mark.asyncio
    async def test_reconcile_strategy_publisher_keeps_configured_thread_mode(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Publisher tags cannot apply feed transforms to an effective strategy."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _strategy_config("strategy_publisher")
        config.tags = ("market-data", "publisher")
        scope_mock = AsyncMock(return_value=config)
        monkeypatch.setattr(factory, "_resolve_autostart_strategy_scope", scope_mock)

        prepared = await factory._prepare_owned_config_for_start(config)

        assert prepared.mode == "thread"
        scope_mock.assert_awaited_once_with(config, None, None)

    def test_strategy_publisher_mode_remains_part_of_config_generation(self) -> None:
        """Only non-strategy publisher mode is normalized out of fingerprints."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        strategy = _strategy_config("strategy_publisher")
        strategy.tags = ("market-data", "publisher")
        strategy_process = replace(strategy, mode=ProcessModeEnum.PROCESS)
        publisher = _publisher_config("core_publisher")
        publisher_process = replace(publisher, mode=ProcessModeEnum.PROCESS)

        assert factory._config_generation(strategy) != factory._config_generation(strategy_process)
        assert factory._config_generation(publisher) == factory._config_generation(
            publisher_process
        )

    def test_mocked_settings_falls_through_to_all(self) -> None:
        """A non-enum profile attribute (mocked settings) defaults to ALL."""
        factory = ProcessLauncherService(MagicMock())
        assert factory.autostart_includes(_publisher_config()) is True
        assert factory.autostart_includes(_non_publisher_config()) is True


class TestStartAllProcessesProfileFilter:
    """``start_all_processes`` honours the autostart profile."""

    @pytest.mark.asyncio
    async def test_api_profile_skips_publishers(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Under ``API`` only the non-publisher is started."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        publisher = _publisher_config()
        broker = _non_publisher_config()
        monkeypatch.setattr(
            factory, "get_process_configs", mock.AsyncMock(return_value=[publisher, broker])
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        await factory.start_all_processes()
        start_mock.assert_awaited_once_with(broker)

    @pytest.mark.asyncio
    async def test_feed_profile_skips_non_publishers(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Under ``FEED`` only the publisher is started."""
        factory = ProcessLauncherService(_settings_with_profile("feed"))
        publisher = _publisher_config()
        broker = _non_publisher_config()
        monkeypatch.setattr(
            factory, "get_process_configs", mock.AsyncMock(return_value=[publisher, broker])
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        await factory.start_all_processes()
        start_mock.assert_awaited_once_with(publisher)


class TestReconcileProfileFilter:
    """§8 driver-not-on-API: reconcile passes honour the REAL autostart profile."""

    @staticmethod
    def _conflicting_strategy_registry(
        config: ProcessConfigModel,
    ) -> dict[str, ProcessRegistryEntry]:
        """Build a strategy-primary/core-template runtime role conflict."""
        return {
            config.name: ProcessRegistryEntry(
                class_ref=type("StrategyRuntime", (), {}),
                class_path=config.class_path,
                method=config.method,
                description="strategy primary",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode=config.mode,
            ),
            "core-template": ProcessRegistryEntry(
                class_ref=type("CoreRuntime", (), {}),
                class_path=config.class_path,
                method=config.method,
                description="core fallback",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=True,
                mode=config.mode,
            ),
        }

    @pytest.mark.asyncio
    async def test_disabled_running_process_stops_before_invalid_classification(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Disable convergence remains reachable after configuration damage.

        Given: A locally running process whose persisted primary/template roles
            now conflict and whose desired state is disabled.
        When: Reconcile runs.
        Then: It stops the local process without classifying or consuming the
            start-failure budget.
        """
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _non_publisher_config("damaged_disabled")
        config.enabled = False
        config.template = "core-template"
        factory.started_processes[config.name] = MagicMock()
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: self._conflicting_strategy_registry(config),
        )
        stop_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "stop_process_by_name", stop_mock)

        await factory.reconcile_desired_state()

        stop_mock.assert_awaited_once_with(config.name)
        assert factory._reconcile_start_failures == {}

    @pytest.mark.asyncio
    async def test_invalid_disabled_row_remains_actionable_for_stop(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A damaged explicit disable stops its live process without poisoning siblings."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        _trust_supplied_reconcile_configs(factory)
        invalid = Setting(
            key="process_damaged_disabled",
            value=json.dumps(
                {
                    "enabled": False,
                    "class": [],
                    "method": [],
                }
            ),
            session_id="test-session",
            sequence_id=1,
        )
        healthy = Setting(
            key="process_healthy",
            value=json.dumps(
                {
                    "enabled": True,
                    "mode": "thread",
                    "class": "tests.application.process_manager.test_process_launcher.SyncProcess",
                    "method": "start",
                    "parameters": {"tracker": []},
                }
            ),
            session_id="test-session",
            sequence_id=2,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_repository",
            lambda _url: _DummyRepository([invalid, healthy]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_registered_processes",
            lambda: {},
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        factory.started_processes["damaged_disabled"] = MagicMock()
        stop_mock = mock.AsyncMock()
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "stop_process_by_name", stop_mock)
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory.reconcile_desired_state()

        stop_mock.assert_awaited_once_with("damaged_disabled")
        start_mock.assert_awaited_once()
        assert start_mock.await_args is not None
        assert start_mock.await_args.args[0].name == "healthy"
        assert factory._reconcile_start_failures == {}

    @pytest.mark.asyncio
    async def test_invalid_disabled_strategy_retains_scope_signals(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A damaged disable cannot be downgraded from desk scope to shared CORE."""
        setting = Setting(
            key="process_damaged_strategy",
            value=json.dumps(
                {
                    "enabled": False,
                    "mode": "invalid",
                    "class": "unregistered.Strategy",
                    "method": "start",
                    "role": "strategy",
                    "parameters": {
                        "inputs": ["market.kraken.BTC-USD.candles.1m"],
                        "outputs": ["BTC-USD"],
                        "operator_public_id": "desk-b",
                    },
                    "template": "strategy-template",
                }
            ),
            session_id="test-session",
            sequence_id=1,
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_repository",
            lambda _url: _DummyRepository(setting),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_registered_processes",
            lambda: {},
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        factory = ProcessLauncherService(_settings_with_profile("api"))

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        tombstone = configs[0]
        assert tombstone.stop_only is True
        assert tombstone.enabled is False
        assert tombstone.role is ProcessRoleEnum.STRATEGY
        assert tombstone.class_path == "unregistered.Strategy"
        assert tombstone.template == "strategy-template"
        assert tombstone.parameters["operator_public_id"] == "desk-b"
        classification = classify_strategy_process(
            raw_role=tombstone.role,
            class_path=tombstone.class_path,
            raw_parameters=tombstone.parameters,
            registry_context=StrategyProcessRegistryContext(
                registry_name=tombstone.name,
                registry_fallback_name=tombstone.template,
            ),
            conservative_read_projection=True,
        )
        assert classification.treat_as_strategy is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("explicit_metadata", [False, True])
    async def test_invalid_disabled_registered_row_uses_safe_metadata_fields(
        self,
        monkeypatch: pytest.MonkeyPatch,
        explicit_metadata: bool,
    ) -> None:
        """A registered tombstone preserves valid raw metadata and safe fallbacks."""
        entry = ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path="trusted.RegisteredRuntime",
            method="run",
            description="registered",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.STRATEGY,
            restart_policy=ProcessRestartPolicyEnum.ON_FAILURE,
            tags=("registered",),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=False,
            mode="process",
        )
        raw: dict[str, object] = {
            "enabled": False,
            "class": [],
            "method": [],
            "parameters": [],
            "note": "repair me",
            "parameters_schema": 7,
            "restart_nonce": "nonce-registered",
            "template": 9,
        }
        if explicit_metadata:
            raw.update(
                {
                    "mode": "invalid",
                    "lifecycle": ProcessLifecycleEnum.ONE_SHOT.value,
                    "role": ProcessRoleEnum.CORE.value,
                    "restart_policy": ProcessRestartPolicyEnum.ALWAYS.value,
                    "tags": ["raw"],
                }
            )
        setting = Setting(
            key="process_registered_damaged",
            value=json.dumps(raw),
            session_id="test-session",
            sequence_id=1,
        )
        registry = {"registered_damaged": entry}
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_repository",
            lambda _url: _DummyRepository(setting),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.config_resolver.get_registered_processes",
            lambda: registry,
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: registry)
        factory = ProcessLauncherService(_settings_with_profile("api"))

        configs = await factory.get_process_configs()

        assert len(configs) == 1
        tombstone = configs[0]
        assert tombstone.stop_only is True
        assert tombstone.mode == entry.mode
        assert tombstone.class_path == entry.class_path
        assert tombstone.method == entry.method
        assert tombstone.parameters == {}
        assert tombstone.note == "repair me"
        assert tombstone.parameters_schema == entry.parameters_schema
        assert tombstone.template is None
        assert tombstone.restart_nonce == "nonce-registered"
        if explicit_metadata:
            assert tombstone.lifecycle is ProcessLifecycleEnum.ONE_SHOT
            assert tombstone.role is ProcessRoleEnum.CORE
            assert tombstone.restart_policy is ProcessRestartPolicyEnum.ALWAYS
            assert tombstone.tags == ("raw",)
        else:
            assert tombstone.lifecycle is entry.lifecycle
            assert tombstone.role is entry.role
            assert tombstone.restart_policy is entry.restart_policy
            assert tombstone.tags == entry.tags

    @pytest.mark.asyncio
    async def test_running_convergence_breaks_failure_sequence(self) -> None:
        """A healthy running process clears stale consecutive-start failures."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _non_publisher_config("healthy_again")
        factory.started_processes[config.name] = MagicMock()
        factory._reconcile_start_failures[config.name] = (
            launcher_module._RECONCILE_START_FAILURE_BUDGET - 1
        )

        await factory._reconcile_one(config)

        assert config.name not in factory._reconcile_start_failures
        assert factory.is_parked(config.name) is False

    @pytest.mark.asyncio
    async def test_foreign_classification_failure_never_parks_local_node(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An externally owned malformed strategy cannot poison local health.

        Given: An API launcher with external strategies and an enabled row whose
            strict registry roles conflict.
        When: More than one full local failure budget of reconcile ticks runs.
        Then: Conservative ownership excludes the strategy before accounting,
            so no local failure or parked marker is created.
        """
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        config = _non_publisher_config("foreign_conflict")
        config.template = "core-template"
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: self._conflicting_strategy_registry(config),
        )
        error_mock = MagicMock()
        monkeypatch.setattr(launcher_module.logger, "error", error_mock)

        for _ in range(launcher_module._RECONCILE_START_FAILURE_BUDGET + 1):
            await factory.reconcile_desired_state()

        assert factory._reconcile_start_failures == {}
        assert factory.is_parked(config.name) is False
        error_mock.assert_not_called()

    @pytest.mark.asyncio
    async def test_core_only_identity_conflict_stays_on_api_coordinator(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Conservative ownership does not hand malformed CORE to strategies."""
        config = _non_publisher_config("conflicting_core")
        config.class_path = "persisted.DifferentCore"
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=type("TrustedCore", (), {}),
                class_path="trusted.Core",
                method=config.method,
                description="",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        api_factory = ProcessLauncherService(
            _settings_with_profile("api", strategies_embedded=False)
        )
        strategy_factory = ProcessLauncherService(_settings_with_profile("strategy"))
        monkeypatch.setattr(
            api_factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            strategy_factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )

        await api_factory.reconcile_desired_state()
        await strategy_factory.reconcile_desired_state()

        assert api_factory._reconcile_start_failures == {config.name: 1}
        assert strategy_factory._reconcile_start_failures == {}
        assert api_factory.is_parked(config.name) is False
        assert strategy_factory.is_parked(config.name) is False

    @pytest.mark.asyncio
    async def test_stale_classification_failure_cannot_park_repaired_successor(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A new launch generation supersedes queued accounting from an old snapshot."""
        config = _non_publisher_config("repaired_core")
        config.class_path = "persisted.DifferentCore"
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=type("TrustedCore", (), {}),
                class_path="trusted.Core",
                method=config.method,
                description="",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        factory._launch_generation[config.name] = 1
        factory._reconcile_start_failures[config.name] = (
            launcher_module._RECONCILE_START_FAILURE_BUDGET - 1
        )
        name_lock = factory._restart_lock_for(config.name)
        await name_lock.acquire()
        reconcile_task = asyncio.create_task(factory.reconcile_desired_state())
        await asyncio.sleep(0)
        assert reconcile_task.done() is False

        successor = MagicMock()
        factory._launch_generation[config.name] = 2
        factory.started_processes[config.name] = successor
        name_lock.release()
        await reconcile_task

        assert factory.started_processes[config.name] is successor
        assert config.name not in factory._reconcile_start_failures
        assert factory.is_parked(config.name) is False

    @pytest.mark.asyncio
    async def test_fresh_nonce_rearms_preclassification_failure_budget(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A new restart request gets a full budget even before classification."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _non_publisher_config("local_conflict")
        config.template = "core-template"
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: self._conflicting_strategy_registry(config),
        )

        for _ in range(launcher_module._RECONCILE_START_FAILURE_BUDGET - 1):
            await factory.reconcile_desired_state()
        assert factory._reconcile_start_failures[config.name] == (
            launcher_module._RECONCILE_START_FAILURE_BUDGET - 1
        )

        config.restart_nonce = "019e1a2b-3c4d-7e5f-8a9b-0c1d2e3f4a5b"
        await factory.reconcile_desired_state()

        assert factory._reconcile_start_failures[config.name] == 1
        assert factory.is_parked(config.name) is False

    @pytest.mark.asyncio
    async def test_api_profile_reconcile_leaves_non_owned_untouched(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An API-node reconcile pass never touches publishers or external strategies.

        Given: An API-profile launcher (real AppSettings, enum profile) with
            ``strategies_embedded=False`` and a desired-state catalogue holding
            an enabled publisher, an enabled strategy, and an enabled broker,
            none running,
        When: ``reconcile_desired_state`` runs with the REAL
            ``autostart_includes`` predicate (nothing mocked at the gate),
        Then: Only the broker — the positive control proving the pass actually
            ran — is started; the publisher and the strategy are never started
            or stopped, and the strategy's scope resolution is never reached
            (``get_repository`` is never called), because reconcile is
            fail-soft and a swallowed scope error would otherwise mask a
            broken gate.
        """
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        _trust_supplied_reconcile_configs(factory)
        publisher = _publisher_config()
        strategy = _strategy_config()
        broker = _non_publisher_config()
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[publisher, strategy, broker]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        start_mock = mock.AsyncMock()
        stop_mock = mock.AsyncMock()
        repository_gate = mock.MagicMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "stop_process_by_name", stop_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", repository_gate)
        ownership_loader = AsyncMock(return_value=False)
        monkeypatch.setattr(
            factory,
            "_current_persisted_config_is_locally_owned",
            ownership_loader,
        )
        factory._reconcile_start_failures[strategy.name] = 2

        await factory.reconcile_desired_state()

        start_mock.assert_awaited_once()
        started = {call.args[0].name for call in start_mock.await_args_list}
        assert started == {broker.name}
        assert publisher.name not in started
        assert strategy.name not in started
        stop_mock.assert_not_awaited()
        assert strategy.name not in factory._reconcile_start_failures
        assert {call.args[0] for call in ownership_loader.await_args_list} == {
            publisher.name,
            strategy.name,
        }
        repository_gate.assert_not_called()

    @pytest.mark.asyncio
    async def test_api_reconcile_stops_local_residue_after_strategy_handoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A registry role change releases a live process to its new coordinator."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        config = _non_publisher_config("handoff_strategy")
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=config.class_path,
                method=config.method,
                description="effective strategy",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes[config.name] = instance
        factory._desired_state[config.name] = _DesiredState.RUNNING
        factory._reconcile_start_failures[config.name] = 2
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        monkeypatch.setattr(factory, "_emit_summary_snapshot", AsyncMock())

        await factory.reconcile_desired_state()

        instance.stop.assert_awaited_once()
        assert config.name not in factory.started_processes
        assert config.name not in factory._desired_state
        assert config.name not in factory._reconcile_start_failures

    @pytest.mark.asyncio
    async def test_parked_process_releases_after_foreign_strategy_handoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An unchanged parked row still re-evaluates conservative ownership."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        config = _non_publisher_config("parked_handoff")
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=config.class_path,
                method=config.method,
                description="effective strategy",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        factory._parked_processes.add(config.name)
        factory._desired_state[config.name] = _DesiredState.RUNNING
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )

        await factory.reconcile_desired_state()

        assert factory.is_parked(config.name) is False
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_stale_foreign_release_cannot_stop_newer_local_successor(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A final local persisted reread supersedes a queued foreign release."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        config = _non_publisher_config("handoff_race")
        foreign_registry = {
            config.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=config.class_path,
                method=config.method,
                description="stale effective strategy",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        local_registry = {
            config.name: replace(
                foreign_registry[config.name],
                description="repaired local core",
                role=ProcessRoleEnum.CORE,
                tags=config.tags,
            )
        }
        registry_state = [foreign_registry]
        predecessor = MagicMock()
        predecessor.stop = AsyncMock()
        factory.started_processes[config.name] = predecessor
        factory._desired_state[config.name] = _DesiredState.RUNNING
        factory._launch_generation[config.name] = 1
        factory._reconcile_start_failures[config.name] = 2
        factory._terminal_no_restart_generation[config.name] = "old-terminal"
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry_state[0],
        )
        snapshot_loader = AsyncMock(
            return_value=_PersistedProcessSnapshot(
                json.dumps({"class": config.class_path, "enabled": True}),
                config,
            )
        )
        monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
        release_requested = asyncio.Event()
        original_release = factory._release_foreign_reconcile_ownership

        async def _observe_release(release_config: ProcessConfigModel) -> None:
            release_requested.set()
            await original_release(release_config)

        monkeypatch.setattr(factory, "_release_foreign_reconcile_ownership", _observe_release)
        name_lock = factory._restart_lock_for(config.name)
        await name_lock.acquire()
        reconcile_task = asyncio.create_task(factory.reconcile_desired_state())
        await release_requested.wait()
        assert reconcile_task.done() is False

        successor = MagicMock()
        successor.stop = AsyncMock()
        registry_state[0] = local_registry
        factory._launch_generation[config.name] = 2
        factory.started_processes[config.name] = successor
        factory._desired_state[config.name] = _DesiredState.RUNNING
        name_lock.release()
        await reconcile_task

        assert factory.started_processes[config.name] is successor
        assert factory._desired_state[config.name] is _DesiredState.RUNNING
        assert factory._reconcile_start_failures[config.name] == 2
        assert factory._terminal_no_restart_generation[config.name] == "old-terminal"
        snapshot_loader.assert_awaited_once_with(config.name)
        predecessor.stop.assert_not_awaited()
        successor.stop.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_newer_launch_generation_is_stopped_when_final_owner_is_foreign(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Launch generation alone cannot protect a stale foreign successor."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        name = "foreign_successor"
        successor = MagicMock()
        successor.stop = AsyncMock()
        factory.started_processes[name] = successor
        factory.process_roles[name] = ProcessRoleEnum.STRATEGY
        factory._desired_state[name] = _DesiredState.RUNNING
        factory._launch_generation[name] = 9
        owner_loader = AsyncMock(return_value=False)
        monkeypatch.setattr(
            factory,
            "_current_persisted_config_is_locally_owned",
            owner_loader,
        )
        monkeypatch.setattr(factory, "_finalize_process_run", AsyncMock())
        summary_emitter = AsyncMock()
        strategy_emitter = AsyncMock()
        monkeypatch.setattr(factory, "_emit_summary_snapshot", summary_emitter)
        monkeypatch.setattr(factory, "_emit_strategy_list_snapshot", strategy_emitter)

        await factory._release_foreign_reconcile_ownership_if_current(name)

        owner_loader.assert_awaited_once_with(name)
        successor.stop.assert_awaited_once()
        assert name not in factory.started_processes
        assert name not in factory._desired_state
        assert factory._stop_request_generation[name] == 1
        summary_emitter.assert_awaited_once()
        strategy_emitter.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_foreign_release_without_residue_still_drops_after_local_reread(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stale foreign decision cannot invalidate a queued local start."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        name = "repaired_without_residue"
        factory._reconcile_start_failures[name] = 2
        factory._terminal_no_restart_generation[name] = "terminal"
        owner_loader = AsyncMock(return_value=True)
        monkeypatch.setattr(
            factory,
            "_current_persisted_config_is_locally_owned",
            owner_loader,
        )

        await factory._release_foreign_reconcile_ownership_if_current(name)

        owner_loader.assert_awaited_once_with(name)
        assert factory._stop_request_generation.get(name, 0) == 0
        assert factory._reconcile_start_failures[name] == 2
        assert factory._terminal_no_restart_generation[name] == "terminal"

    @pytest.mark.asyncio
    async def test_foreign_release_stop_error_does_not_block_healthy_sibling(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A malformed foreign residue remains fail-soft when its stop fails."""
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        _trust_supplied_reconcile_configs(factory)
        foreign = _non_publisher_config("foreign_stop_failure")
        foreign.template = "core-template"
        healthy = _non_publisher_config("healthy_sibling")
        healthy.class_path = "healthy.Runtime"
        instance = MagicMock()
        instance.stop = AsyncMock(side_effect=RuntimeError("stop wedged"))
        factory.started_processes[foreign.name] = instance
        factory._desired_state[foreign.name] = _DesiredState.RUNNING
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[foreign, healthy]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: self._conflicting_strategy_registry(foreign),
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", MagicMock())

        await factory.reconcile_desired_state()

        instance.stop.assert_awaited_once()
        start_mock.assert_awaited_once()
        assert start_mock.await_args is not None
        assert start_mock.await_args.args[0].name == healthy.name
        assert foreign.name in factory.started_processes

    @pytest.mark.asyncio
    async def test_feed_reconcile_skips_effective_strategy_publisher(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Feed reconcile never adopts a trusted strategy with publisher tags."""
        factory = ProcessLauncherService(_settings_with_profile("feed"))
        config = _publisher_config("strategy_publisher")
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=config.class_path,
                method=config.method,
                description="strategy publisher collision",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=config.tags,
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        reconcile_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "_reconcile_one", reconcile_mock)

        await factory.reconcile_desired_state()

        reconcile_mock.assert_not_awaited()
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_delegate_reconcile_skips_effective_strategy_runner(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Delegate reconcile never adopts a trusted strategy with delegate tags."""
        factory = ProcessLauncherService(_settings_with_profile("delegate"))
        config = _non_publisher_config("strategy_delegate")
        config.tags = ("delegate", "runner")
        registry = {
            config.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=config.class_path,
                method=config.method,
                description="strategy delegate collision",
                priority=0,
                lifecycle=config.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=config.tags,
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=config.mode,
            )
        }
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[config]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        reconcile_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "_reconcile_one", reconcile_mock)

        await factory.reconcile_desired_state()

        reconcile_mock.assert_not_awaited()
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_api_profile_reconcile_includes_embedded_strategies(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The strategy exclusion comes from STRATEGIES_EMBEDDED, not the API profile.

        Given: An API-profile launcher with the embedded-strategies DEFAULT and
            a catalogue holding an enabled resolvable strategy, an enabled
            publisher, and an enabled broker, none running,
        When: ``reconcile_desired_state`` runs with the REAL predicate,
        Then: The strategy AND the broker are started while the publisher stays
            excluded by the API profile — pinning that the strategy negative in
            the sibling test is driven specifically by
            ``strategies_embedded=False``, not by the profile itself.
        """
        factory = ProcessLauncherService(_settings_with_profile("api"))
        _trust_supplied_reconcile_configs(factory)
        publisher = _publisher_config()
        strategy = _strategy_autostart_config()
        broker = _non_publisher_config()
        repository = MagicMock(spec=SQLAlchemyRepository)
        repository.list_accessible_wallets_for_operators = AsyncMock(
            return_value=[_wallet_row("wallet-live")]
        )
        repository.list_active_scope_grants_for_wallet = AsyncMock(
            return_value=[{"operator_public_id": "op-1"}]
        )
        repository.list_grant_covered_instrument_public_ids = AsyncMock(
            return_value={"instrument-btc"}
        )
        repository.get_instrument_public_ids_by_symbols = AsyncMock(
            return_value={"orders.BTC-USD": "instrument-btc"}
        )
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[publisher, strategy, broker]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        start_mock = mock.AsyncMock()
        stop_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "stop_process_by_name", stop_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        ownership_loader = AsyncMock(return_value=False)
        monkeypatch.setattr(
            factory,
            "_current_persisted_config_is_locally_owned",
            ownership_loader,
        )

        await factory.reconcile_desired_state()

        assert start_mock.await_count == 2
        started = {call.args[0].name for call in start_mock.await_args_list}
        assert started == {strategy.name, broker.name}
        assert publisher.name not in started
        stop_mock.assert_not_awaited()
        ownership_loader.assert_awaited_once_with(publisher.name)


@pytest.mark.asyncio
async def test_get_core_health_profile_filtered_publisher_ignored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publisher deliberately not started under ``API`` is not an error.

    Given: ``API`` profile with an enabled CORE long-running publisher
        that is filtered out of autostart and absent from
        ``started_processes``,
    When: get_core_health is called,
    Then: Returns "healthy" — the publisher belongs to the feed
        container, so the backend not running it is intentional.
    """
    factory = ProcessLauncherService(_settings_with_profile("api"))
    publisher = _publisher_config()
    monkeypatch.setattr(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        lambda: {},
    )
    monkeypatch.setattr(factory, "get_process_configs", mock.AsyncMock(return_value=[publisher]))
    assert await factory.get_core_health() == "healthy"


def _make_proc_info(name: str, returncode: int) -> ProcessInstanceInfo:
    """Build a ProcessInstanceInfo whose subprocess reports a fixed returncode.

    Args:
        name: Process name for the instance.
        returncode: The subprocess return code to expose.

    Returns:
        A ProcessInstanceInfo wired with a stub Popen exposing returncode.
    """
    return ProcessInstanceInfo(
        name=name,
        pid=4242,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=returncode)),
    )


def _watchdog_config(
    name: str = "kraken_equities_feed_publisher",
    *,
    role: ProcessRoleEnum = ProcessRoleEnum.CORE,
    lifecycle: ProcessLifecycleEnum = ProcessLifecycleEnum.LONG_RUNNING,
    restart_policy: ProcessRestartPolicyEnum = ProcessRestartPolicyEnum.ALWAYS,
    tags: tuple[str, ...] = ("market-data", "publisher", "kraken_equities"),
    enabled: bool = True,
) -> ProcessConfigModel:
    """Build a process config for watchdog tests with sensible defaults.

    Args:
        name: Process name.
        role: Process role (CORE for escalation paths).
        lifecycle: Lifecycle (LONG_RUNNING by default).
        restart_policy: Restart policy under test.
        tags: Tags (market-data publisher tags by default).
        enabled: Whether the config is enabled.

    Returns:
        A ProcessConfigModel for the watchdog under test.
    """
    return ProcessConfigModel(
        name=name,
        enabled=enabled,
        mode="process",
        class_path="test.Publisher",
        method="start",
        parameters={},
        role=role,
        lifecycle=lifecycle,
        restart_policy=restart_policy,
        tags=tags,
    )


def _arm_watchdog(
    factory: ProcessLauncherService,
    config: ProcessConfigModel,
    *,
    uptime_start: float = 0.0,
) -> None:
    """Register a process with the watchdog as if it had been started.

    Sets desired-state RUNNING and the respawn config + uptime origin so a
    subsequent death is reconciled, without going through start_process.

    Args:
        factory: The launcher under test.
        config: The config to arm.
        uptime_start: The monotonic uptime origin to record.
    """
    factory._desired_state[config.name] = _DesiredState.RUNNING
    factory._restart_configs[config.name] = config
    factory._restart_uptime_start[config.name] = uptime_start


@pytest.fixture(autouse=False)
def _no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch asyncio.sleep in the launcher to return immediately.

    Keeps _delayed_restart deterministic with no wall-clock waits.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """

    async def _instant(_delay: float) -> None:
        return None

    monkeypatch.setattr(launcher_module.asyncio, "sleep", _instant)


class TestStartFeedPublishers:
    """The dedicated feed-container entrypoint on the launcher."""

    @pytest.mark.asyncio
    async def test_starts_only_publishers_forced_to_process_mode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only enabled market-data publishers start, each forced PROCESS.

        Given: a config list with a (THREAD-registered) publisher, a
            non-publisher broker, and a disabled publisher,
        When: start_feed_publishers runs,
        Then: only the enabled publisher is started, with mode coerced
            to PROCESS regardless of its registered THREAD mode.
        """
        factory = ProcessLauncherService(MagicMock())
        publisher = _publisher_config()
        broker = _non_publisher_config()
        disabled = ProcessConfigModel(
            name="walutomat_feed_publisher",
            enabled=False,
            mode="thread",
            class_path="test.Publisher",
            method="start",
            parameters={},
            role=ProcessRoleEnum.CORE,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            tags=("market-data", "publisher", "walutomat"),
        )
        started: list[ProcessConfigModel] = []

        async def _capture(config: ProcessConfigModel) -> None:
            started.append(config)

        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[publisher, broker, disabled]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        monkeypatch.setattr(factory, "start_process", _capture)
        monitor = mock.MagicMock()
        monkeypatch.setattr(factory, "_start_native_process_monitoring", monitor)
        await factory.start_feed_publishers()
        assert [c.name for c in started] == [publisher.name]
        assert started[0].mode == ProcessModeEnum.PROCESS
        monitor.assert_called_once()

    @pytest.mark.asyncio
    async def test_core_publisher_failure_escalates(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A failing CORE long-running publisher raises CoreProcessStartupError.

        Given: a single CORE long-running publisher whose start_process raises,
        When: start_feed_publishers runs,
        Then: CoreProcessStartupError is raised.
        """
        factory = ProcessLauncherService(MagicMock())
        publisher = _publisher_config()
        monkeypatch.setattr(
            factory, "get_process_configs", mock.AsyncMock(return_value=[publisher])
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        start_mock = mock.AsyncMock(side_effect=RuntimeError("boom"))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        with pytest.raises(CoreProcessStartupError):
            await factory.start_feed_publishers()
        start_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_non_core_publisher_failure_does_not_escalate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing non-CORE publisher is logged but does not raise.

        Given: a single TASK publisher whose start_process raises,
        When: start_feed_publishers runs,
        Then: no exception is raised (only CORE failures escalate).
        """
        factory = ProcessLauncherService(MagicMock())
        task_publisher = ProcessConfigModel(
            name="paper_feed_publisher",
            enabled=True,
            mode="thread",
            class_path="test.Publisher",
            method="start",
            parameters={},
            role=ProcessRoleEnum.TASK,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            tags=("market-data", "publisher", "paper"),
        )
        monkeypatch.setattr(
            factory, "get_process_configs", mock.AsyncMock(return_value=[task_publisher])
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        start_mock = mock.AsyncMock(side_effect=RuntimeError("boom"))
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())
        await factory.start_feed_publishers()
        start_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_non_core_registry_identity_conflict_is_fail_soft(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A TASK publisher identity conflict is skipped without escalation.

        Given: A TASK publisher whose persisted class conflicts with its registry entry,
        When: Feed bootstrap classifies the configured publishers,
        Then: It skips the invalid publisher and still starts native monitoring.
        """
        factory = ProcessLauncherService(MagicMock())
        publisher = replace(
            _publisher_config("invalid_task_publisher"),
            role=ProcessRoleEnum.TASK,
        )
        registry = {
            publisher.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path="test.OtherPublisher",
                method=publisher.method,
                description="conflicting task publisher",
                priority=0,
                lifecycle=publisher.lifecycle,
                role=publisher.role,
                tags=publisher.tags,
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=publisher.mode,
            )
        }
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            AsyncMock(return_value=[publisher]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        start_mock = AsyncMock()
        monitor_mock = MagicMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", monitor_mock)

        await factory.start_feed_publishers()

        start_mock.assert_not_awaited()
        monitor_mock.assert_called_once()

    @pytest.mark.asyncio
    async def test_effective_strategy_publisher_is_not_started(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Feed bootstrap skips a registry-strengthened strategy publisher."""
        factory = ProcessLauncherService(MagicMock())
        publisher = _publisher_config("strategy_publisher")
        registry = {
            publisher.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=publisher.class_path,
                method=publisher.method,
                description="strategy publisher",
                priority=0,
                lifecycle=publisher.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=publisher.tags,
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=publisher.mode,
            )
        }
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[publisher]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        start_mock = mock.AsyncMock()
        arm_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_arm_desired_running", arm_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())

        await factory.start_feed_publishers()

        start_mock.assert_not_awaited()
        arm_mock.assert_not_called()
        assert publisher.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_registry_identity_conflict_is_fatal_before_feed_arm(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A conflicting long-running CORE publisher fails feed bootstrap cleanly."""
        factory = ProcessLauncherService(MagicMock())
        publisher = _publisher_config("conflicting_publisher")
        registry = {
            publisher.name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path="test.OtherPublisher",
                method=publisher.method,
                description="conflicting publisher",
                priority=0,
                lifecycle=publisher.lifecycle,
                role=ProcessRoleEnum.CORE,
                tags=publisher.tags,
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=publisher.mode,
            )
        }
        monkeypatch.setattr(
            factory,
            "get_process_configs",
            mock.AsyncMock(return_value=[publisher]),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        start_mock = mock.AsyncMock()
        arm_mock = mock.MagicMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_arm_desired_running", arm_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())

        with pytest.raises(CoreProcessStartupError) as exc_info:
            await factory.start_feed_publishers()

        assert exc_info.value.failed_processes == [publisher.name]
        start_mock.assert_not_awaited()
        arm_mock.assert_not_called()
        assert publisher.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_wait_for_feed_publisher_failure_returns_recorded_name(self) -> None:
        """wait_for_feed_publisher_failure resolves with the escalated name.

        Given: the failure event is set with a recorded publisher name,
        When: wait_for_feed_publisher_failure is awaited,
        Then: it returns that name without blocking.
        """
        factory = ProcessLauncherService(MagicMock())
        factory._feed_failed_publisher = "kraken_equities_feed_publisher"
        factory._feed_failure_event.set()
        result = await asyncio.wait_for(factory.wait_for_feed_publisher_failure(), timeout=1.0)
        assert result == "kraken_equities_feed_publisher"


class TestRestartHelpers:
    """Module-level deterministic helpers used by the watchdog."""

    def test_monotonic_returns_float(self) -> None:
        """_monotonic returns a float clock reading.

        Given: the module-level clock indirection,
        When: _monotonic is called,
        Then: a float is returned.
        """
        assert isinstance(launcher_module._monotonic(), float)

    def test_jitter_is_additive_and_bounded(self) -> None:
        """_jitter is non-negative and below the jitter fraction of base.

        Given: a process name and a base delay,
        When: _jitter is computed,
        Then: it lies in [0, base * fraction) and is deterministic per name.
        """
        base = 8.0
        jitter = launcher_module._jitter("kraken", base)
        assert 0.0 <= jitter < base * launcher_module._RESTART_JITTER_FRACTION
        assert launcher_module._jitter("kraken", base) == jitter

    def test_jitter_is_de_correlated_across_names(self) -> None:
        """_jitter differs across names so a fleet does not stampede.

        Given: two distinct names with the same base,
        When: _jitter is computed for each,
        Then: the jitters differ (de-correlated by crc32).
        """
        base = 16.0
        assert launcher_module._jitter("kraken", base) != launcher_module._jitter("walutomat", base)

    def test_backoff_grows_exponentially(self) -> None:
        """_compute_backoff_delay grows by the factor per attempt.

        Given: increasing attempt counts below the cap,
        When: the backoff is computed,
        Then: each delay is at least the exponential term for that attempt.
        """
        d0 = launcher_module._compute_backoff_delay("kraken", 0)
        d1 = launcher_module._compute_backoff_delay("kraken", 1)
        assert d0 >= launcher_module._RESTART_BASE_DELAY_S
        assert d1 >= launcher_module._RESTART_BASE_DELAY_S * launcher_module._RESTART_FACTOR

    def test_backoff_is_capped_plus_jitter(self) -> None:
        """_compute_backoff_delay caps the exponential term, then adds jitter.

        Given: a large attempt count that overflows the cap,
        When: the backoff is computed,
        Then: the delay equals the cap plus the additive jitter and never
            exceeds cap * (1 + jitter fraction).
        """
        attempts = 50
        delay = launcher_module._compute_backoff_delay("kraken", attempts)
        cap = launcher_module._RESTART_MAX_DELAY_S
        expected = cap + launcher_module._jitter("kraken", cap)
        assert delay == expected
        assert cap <= delay < cap * (1 + launcher_module._RESTART_JITTER_FRACTION)


class TestMaybeScheduleRestart:
    """Policy + escalation accounting in _maybe_schedule_restart."""

    @pytest.mark.asyncio
    async def test_desired_stopped_suppresses_restart(self) -> None:
        """A death while desired=STOPPED schedules no restart and clears nothing.

        Given: a process whose desired state is STOPPED (a deliberate stop
            owns cleanup),
        When: _maybe_schedule_restart runs for a FAILED death,
        Then: no restart task is scheduled.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config()
        _arm_watchdog(factory, config)
        factory._desired_state[config.name] = _DesiredState.STOPPED
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        assert config.name not in factory._restart_tasks

    @pytest.mark.asyncio
    async def test_expected_termination_suppresses_restart(self) -> None:
        """A death in expected_terminations schedules no restart.

        Given: a RUNNING process listed in expected_terminations,
        When: _maybe_schedule_restart runs,
        Then: no restart task is scheduled (a deliberate stop owns cleanup).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config()
        _arm_watchdog(factory, config)
        factory.expected_terminations.add(config.name)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        assert config.name not in factory._restart_tasks

    @pytest.mark.asyncio
    async def test_missing_config_returns_without_scheduling(self) -> None:
        """A death with no recorded config schedules no restart.

        Given: a RUNNING desired-state but no snapshot config,
        When: _maybe_schedule_restart runs,
        Then: it returns without scheduling.
        """
        factory = ProcessLauncherService(MagicMock())
        factory._desired_state["ghost"] = _DesiredState.RUNNING
        await factory._maybe_schedule_restart("ghost", ProcessRunStatusEnum.FAILED)
        assert "ghost" not in factory._restart_tasks

    @pytest.mark.asyncio
    async def test_one_shot_never_restarts(self) -> None:
        """A ONE_SHOT process is never restarted and its state is cleared.

        Given: a ONE_SHOT process that completed,
        When: _maybe_schedule_restart runs,
        Then: no restart is scheduled and the watchdog state is cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="oneshot_job", lifecycle=ProcessLifecycleEnum.ONE_SHOT)
        _arm_watchdog(factory, config)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.SUCCEEDED)
        assert config.name not in factory._restart_tasks
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_never_policy_does_not_restart(self) -> None:
        """A NEVER-policy process is never restarted and its state is cleared.

        Given: a process registered restart_policy=NEVER that died FAILED,
        When: _maybe_schedule_restart runs,
        Then: no restart is scheduled and the watchdog state is cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.NEVER)
        _arm_watchdog(factory, config)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        assert config.name not in factory._restart_tasks
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_on_failure_clean_exit_does_not_restart(self) -> None:
        """ON_FAILURE + a non-FAILED death does not restart and clears state.

        Given: an ON_FAILURE process that exited cleanly (SUCCEEDED),
        When: _maybe_schedule_restart runs,
        Then: no restart is scheduled and the watchdog state is cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ON_FAILURE)
        _arm_watchdog(factory, config)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.SUCCEEDED)
        assert config.name not in factory._restart_tasks
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_on_failure_failed_death_restarts(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """ON_FAILURE + a FAILED death schedules a restart and counts it.

        Given: an ON_FAILURE process that died FAILED with short uptime,
        When: _maybe_schedule_restart runs,
        Then: a restart task is scheduled and both counters increment.
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 10.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ON_FAILURE)
        _arm_watchdog(factory, config, uptime_start=0.0)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        task = factory._restart_tasks[config.name]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert factory._restart_attempts[config.name] == 1
        assert factory._total_failed_restarts[config.name] == 1

    @pytest.mark.asyncio
    async def test_always_clean_exit_restarts_without_counting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ALWAYS + a clean exit-0 restarts but touches NEITHER counter.

        Given: an ALWAYS process that exited cleanly (SUCCEEDED) with short
            uptime,
        When: _maybe_schedule_restart runs,
        Then: a restart is scheduled but no escalation counter is set (the
            paper false-escalation hole stays closed).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 10.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.SUCCEEDED)
        task = factory._restart_tasks[config.name]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert config.name not in factory._restart_attempts
        assert config.name not in factory._total_failed_restarts

    @pytest.mark.asyncio
    async def test_always_clean_exit_long_healthy_resets_counters(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A clean ALWAYS exit after a long healthy run zeroes both counters.

        Given: an ALWAYS process with prior accumulated counters that exited
            cleanly after a > 20 min healthy uptime,
        When: _maybe_schedule_restart runs,
        Then: both counters are reset to 0 (recovery is demonstrated).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 1300.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        factory._restart_attempts[config.name] = 3
        factory._total_failed_restarts[config.name] = 5
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.SUCCEEDED)
        task = factory._restart_tasks[config.name]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert factory._restart_attempts[config.name] == 0
        assert factory._total_failed_restarts[config.name] == 0

    @pytest.mark.asyncio
    async def test_healthy_uptime_resets_consecutive_attempts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A FAILED death after a healthy uptime zeroes consecutive attempts.

        Given: a FAILED death after uptime > _RESTART_HEALTHY_UPTIME_S with
            prior accumulated consecutive attempts,
        When: _maybe_schedule_restart runs,
        Then: _restart_attempts resets to 0 (fresh backoff budget) while
            _total_failed_restarts still increments.
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 200.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        factory._restart_attempts[config.name] = 4
        factory._total_failed_restarts[config.name] = 4
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        task = factory._restart_tasks[config.name]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert factory._restart_attempts[config.name] == 0
        assert factory._total_failed_restarts[config.name] == 5

    @pytest.mark.asyncio
    async def test_double_schedule_suppressed_by_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A live pending restart task suppresses a second schedule.

        Given: a FAILED death that scheduled a restart task still asleep in
            its backoff (not done),
        When: a second FAILED death for the same name reaches
            _maybe_schedule_restart before the first task finished,
        Then: the live-task guard returns without replacing the task — the
            same single _delayed_restart stays armed (no two sleeping tasks,
            no double-spawn).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 5.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        first = factory._restart_tasks[config.name]
        assert not first.done()
        await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
        second = factory._restart_tasks[config.name]
        assert second is first
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first


class TestRestartEscalation:
    """The two-counter escalation model (consecutive + lifetime backstop)."""

    @pytest.mark.asyncio
    async def test_fast_crash_loop_escalates_to_feed_event(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Six consecutive instant FAILED deaths escalate to the feed event.

        Given: a CORE market-data publisher that crashes instantly (uptime 0)
            repeatedly,
        When: _maybe_schedule_restart processes six consecutive FAILED deaths,
        Then: the sixth trips the feed failure event with the publisher name.
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        for _ in range(launcher_module._MAX_RESTART_ATTEMPTS):
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert factory._feed_failure_event.is_set()
        assert factory._feed_failed_publisher == config.name

    @pytest.mark.asyncio
    async def test_slow_crash_loop_below_healthy_escalates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A steady ~95s crasher (below healthy) still escalates at 6 (livelock fix).

        Given: a CORE publisher whose uptime is always 95s (< 120s healthy),
        When: _maybe_schedule_restart processes six consecutive FAILED deaths,
        Then: the feed failure event trips — the slow-crash livelock case is closed.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        for _ in range(launcher_module._MAX_RESTART_ATTEMPTS):
            monkeypatch.setattr(launcher_module, "_monotonic", lambda: 95.0)
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert factory._feed_failure_event.is_set()
        assert factory._feed_failed_publisher == config.name

    @pytest.mark.asyncio
    async def test_just_above_healthy_escalates_via_ceiling(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A 121s crasher resets attempts each time but escalates via the ceiling.

        Given: a CORE publisher whose uptime is always 121s (just above the
            120s healthy threshold but below the 1200s long-healthy reset),
        When: _maybe_schedule_restart processes 20 FAILED deaths,
        Then: _restart_attempts resets each cycle yet _total_failed_restarts
            climbs to the ceiling and escalates (residual escape closed).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        for _ in range(launcher_module._MAX_TOTAL_FAILED_RESTARTS):
            monkeypatch.setattr(launcher_module, "_monotonic", lambda: 121.0)
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert factory._feed_failure_event.is_set()
        assert factory._feed_failed_publisher == config.name

    @pytest.mark.asyncio
    async def test_blipping_healthy_venue_never_escalates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A venue that fails once then runs 1300s clean, x30, never escalates.

        Given: a CORE publisher that fails once then recovers for > 1200s
            healthy uptime, repeated 30 times,
        When: _maybe_schedule_restart processes each FAILED death,
        Then: the long healthy run resets the backstop every cycle and the
            feed failure event never trips (the false-escalation guard holds).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        for _ in range(30):
            monkeypatch.setattr(launcher_module, "_monotonic", lambda: 1300.0)
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert not factory._feed_failure_event.is_set()
        assert factory._total_failed_restarts[config.name] == 1

    @pytest.mark.asyncio
    async def test_clean_exit_always_never_escalates(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Repeated clean exit-0 under ALWAYS restarts but never escalates.

        Given: a CORE publisher that exits cleanly (SUCCEEDED) instantly,
            repeated well beyond the escalation budget,
        When: _maybe_schedule_restart processes each death,
        Then: neither escalation counter is touched and the feed event stays
            clear (a healthy cleanly-exiting publisher cannot trip the exit).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        for _ in range(launcher_module._MAX_TOTAL_FAILED_RESTARTS + 5):
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.SUCCEEDED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert not factory._feed_failure_event.is_set()
        assert config.name not in factory._total_failed_restarts

    @pytest.mark.asyncio
    async def test_core_non_publisher_gives_up_without_feed_event(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A CORE non-publisher exhausting its budget gives up, no feed event.

        Given: a CORE process WITHOUT market-data publisher tags crashing
            instantly six times,
        When: the budget is exhausted,
        Then: it gives up (logged) without tripping the feed failure event.
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
        config = _watchdog_config(
            name="backend_core",
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
            tags=("infrastructure",),
        )
        for _ in range(launcher_module._MAX_RESTART_ATTEMPTS):
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert not factory._feed_failure_event.is_set()
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_non_core_publisher_gives_up_without_feed_event(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A non-CORE publisher exhausting its budget gives up, no feed event.

        Given: a TASK-role market-data publisher crashing instantly six times,
        When: the budget is exhausted,
        Then: it gives up without tripping the feed failure event (only CORE
            publishers escalate to the container exit).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
        config = _watchdog_config(role=ProcessRoleEnum.TASK)
        for _ in range(launcher_module._MAX_RESTART_ATTEMPTS):
            _arm_watchdog(factory, config, uptime_start=0.0)
            await factory._maybe_schedule_restart(config.name, ProcessRunStatusEnum.FAILED)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert not factory._feed_failure_event.is_set()
        assert config.name not in factory._desired_state


class TestDelayedRestart:
    """The locked respawn task: stop-during-start, failed-respawn, teardown."""

    @pytest.mark.asyncio
    async def test_respawn_calls_start_process(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A delayed restart respawns via start_process while desired=RUNNING.

        Given: a RUNNING process with a recorded enabled config,
        When: _delayed_restart fires (sleep patched instant),
        Then: start_process is awaited with the recorded config.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        await factory._delayed_restart(config.name, 1.0)
        start_mock.assert_awaited_once_with(config)

    @pytest.mark.asyncio
    async def test_persisted_respawn_drops_newly_foreign_owner(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A local cached process cannot respawn after ownership handoff."""
        name = "watchdog_foreign_handoff"
        factory = ProcessLauncherService(_settings_with_profile("api", strategies_embedded=False))
        cached = _watchdog_config(name=name, tags=())
        _arm_watchdog(factory, cached)
        serialized = json.dumps(
            {
                "class": cached.class_path,
                "method": cached.method,
                "parameters": {},
                "enabled": True,
                "role": "core",
            }
        )
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(serialized),
            effective_generation=factory._config_generation(cached),
        )
        snapshot_loader = AsyncMock(return_value=_PersistedProcessSnapshot(serialized, cached))
        monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
        registry = {
            name: ProcessRegistryEntry(
                class_ref=SyncProcess,
                class_path=cached.class_path,
                method=cached.method,
                description="foreign strategy",
                priority=0,
                lifecycle=cached.lifecycle,
                role=ProcessRoleEnum.STRATEGY,
                tags=("strategy",),
                parameters_model=None,
                parameters_schema=None,
                enabled=True,
                mode=cached.mode,
            )
        }
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: registry,
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(name, 0.0)

        snapshot_loader.assert_awaited_once_with(name)
        start_mock.assert_not_awaited()
        assert name not in factory._desired_state
        assert name not in factory._restart_configs
        assert name not in factory._persisted_restart_sources

    @pytest.mark.asyncio
    async def test_persisted_respawn_rebuilds_changed_local_config(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A changed local Setting replaces the cached watchdog config."""
        name = "watchdog_config_refresh"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(name=name, tags=())
        cached.parameters = {"revision": 1}
        current = _watchdog_config(name=name, tags=())
        current.parameters = {"revision": 2}
        current.restart_nonce = "nonce-2"
        _arm_watchdog(factory, cached)
        previous_serialized = json.dumps({"revision": 1})
        current_serialized = json.dumps({"revision": 2})
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(previous_serialized),
            effective_generation=factory._config_generation(cached),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(current_serialized, current)),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        started: list[ProcessConfigModel] = []

        async def _start(config: ProcessConfigModel) -> None:
            started.append(config)
            factory._restart_configs[name] = config

        monkeypatch.setattr(factory, "start_process", _start)

        await factory._delayed_restart(name, 0.0)

        assert started == [current]
        assert factory._restart_configs[name] is current
        assert factory._persisted_restart_sources[name].configuration_digest == (
            process_configuration_digest(current_serialized)
        )
        assert factory._last_applied_restart_nonce[name] == "nonce-2"

    @pytest.mark.asyncio
    async def test_persisted_respawn_completed_one_shot_stays_terminal(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A lifecycle edit to ONE_SHOT runs once and remains terminal."""
        name = "watchdog_lifecycle_refresh"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(name=name, tags=())
        current = _watchdog_config(
            name=name,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            tags=(),
        )
        current.mode = ProcessModeEnum.THREAD
        current.restart_nonce = "nonce-once"
        _arm_watchdog(factory, cached)
        previous_serialized = json.dumps({"lifecycle": "long_running"})
        current_serialized = json.dumps({"lifecycle": "one_shot"})
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(previous_serialized),
            effective_generation=factory._config_generation(cached),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(current_serialized, current)),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        started: list[ProcessConfigModel] = []

        async def _complete_one_shot(config: ProcessConfigModel) -> None:
            started.append(config)
            factory._restart_configs[name] = config
            factory._record_terminal_no_restart(config)
            factory._clear_watchdog_state(name)

        monkeypatch.setattr(factory, "start_process", _complete_one_shot)

        await factory._delayed_restart(name, 0.0)

        assert started == [current]
        assert name not in factory._desired_state
        assert name not in factory._persisted_restart_sources
        assert factory._terminal_no_restart_generation[name] == factory._config_generation(current)
        assert factory._last_applied_restart_nonce[name] == "nonce-once"
        started.clear()

        await factory._reconcile_one(current)

        assert started == []

    @pytest.mark.asyncio
    async def test_failed_refreshed_respawn_retries_current_config_not_cached_old(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A failed refreshed spawn rolls source back so retry rebuilds current."""
        name = "watchdog_refresh_failure"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(name=name, tags=())
        cached.parameters = {"revision": 1}
        current = _watchdog_config(name=name, tags=())
        current.parameters = {"revision": 2}
        _arm_watchdog(factory, cached)
        previous_serialized = json.dumps({"revision": 1})
        current_serialized = json.dumps({"revision": 2})
        previous_source = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(previous_serialized),
            effective_generation=factory._config_generation(cached),
        )
        factory._persisted_restart_sources[name] = previous_source
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(current_serialized, current)),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        start_mock = AsyncMock(side_effect=ValueError("current config rejected"))
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(name, 0.0)
        first_pending = factory._restart_tasks[name]
        first_pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first_pending

        assert factory._persisted_restart_sources[name] == previous_source
        start_mock.assert_awaited_once_with(current)
        start_mock.reset_mock()

        await factory._delayed_restart(name, 0.0)
        second_pending = factory._restart_tasks[name]
        second_pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second_pending

        start_mock.assert_awaited_once_with(current)

    @pytest.mark.asyncio
    async def test_failed_refreshed_respawn_keeps_cache_source_pair_aba_safe(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A post-cache B failure followed by Setting A retries A, never stale B."""
        name = "watchdog_refresh_aba"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config_a = _watchdog_config(name=name, tags=())
        config_a.parameters = {"revision": "A"}
        config_b = _watchdog_config(name=name, tags=())
        config_b.parameters = {"revision": "B"}
        _arm_watchdog(factory, config_a)
        serialized_a = json.dumps({"revision": "A"})
        serialized_b = json.dumps({"revision": "B"})
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(serialized_a),
            effective_generation=factory._config_generation(config_a),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(
                side_effect=[
                    _PersistedProcessSnapshot(serialized_b, config_b),
                    _PersistedProcessSnapshot(serialized_a, config_a),
                ]
            ),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        seen_revisions: list[object] = []

        async def _fail_after_cache(config: ProcessConfigModel) -> None:
            seen_revisions.append(config.parameters["revision"])
            factory._launch_generation[name] = factory._launch_generation.get(name, 0) + 1
            factory._restart_configs[name] = config
            raise ValueError("spawn failed after cache publication")

        monkeypatch.setattr(factory, "start_process", _fail_after_cache)

        await factory._delayed_restart(name, 0.0)
        first_pending = factory._restart_tasks[name]
        first_pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first_pending

        assert factory._restart_configs[name] is config_b
        assert factory._persisted_restart_sources[name].configuration_digest == (
            process_configuration_digest(serialized_b)
        )

        await factory._delayed_restart(name, 0.0)
        second_pending = factory._restart_tasks[name]
        second_pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second_pending

        assert seen_revisions == ["B", "A"]

    @pytest.mark.asyncio
    async def test_persisted_strategy_respawn_rechecks_revoked_grant(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """An unchanged strategy row still revalidates grants before respawn."""
        name = "watchdog_strategy_grant"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(
            name=name,
            role=ProcessRoleEnum.STRATEGY,
            tags=("strategy",),
        )
        cached.parameters = {
            "operator_public_id": "operator-a",
            "wallet_public_id": "wallet-a",
        }
        _arm_watchdog(factory, cached)
        serialized = json.dumps({"unchanged": True})
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(serialized),
            effective_generation=factory._config_generation(cached),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(serialized, cached)),
        )
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=serialized),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        prepare_mock = AsyncMock(side_effect=StrategyGrantScopeError("wallet grant was revoked"))
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare_mock)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(name, 0.0)

        prepare_mock.assert_awaited_once()
        start_mock.assert_not_awaited()
        assert factory._restart_attempts[name] == 1
        pending = factory._restart_tasks[name]
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending

    @pytest.mark.asyncio
    async def test_persisted_strategy_respawn_rechecks_setting_after_scope_await(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A strategy Setting edit during grant validation blocks respawn."""
        name = "watchdog_strategy_setting_race"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(
            name=name,
            role=ProcessRoleEnum.STRATEGY,
            tags=("strategy",),
        )
        cached.parameters = {
            "operator_public_id": "operator-a",
            "wallet_public_id": "wallet-a",
        }
        _arm_watchdog(factory, cached)
        serialized = json.dumps({"operator": "operator-a"})
        changed = json.dumps({"operator": "operator-b"})
        factory._persisted_restart_sources[name] = _PersistedRestartSource(
            configuration_digest=process_configuration_digest(serialized),
            effective_generation=factory._config_generation(cached),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(serialized, cached)),
        )
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=changed),
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            lambda: {},
        )
        prepare_mock = AsyncMock(return_value=cached)
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare_mock)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(name, 0.0)

        prepare_mock.assert_awaited_once()
        start_mock.assert_not_awaited()
        assert factory._restart_attempts[name] == 1
        pending = factory._restart_tasks[name]
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending

    @pytest.mark.asyncio
    async def test_executor_collision_blocks_respawn_and_retries(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A raced persisted synthetic identity fails closed under watchdog."""
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(
            name="executor_kraken_w0000000000a1",
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
        )
        _arm_watchdog(factory, config)
        collision_check = AsyncMock(return_value='{"enabled": false}')
        start_mock = AsyncMock()
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            collision_check,
        )
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(config.name, 1.0)

        collision_check.assert_awaited_once_with(config.name)
        start_mock.assert_not_awaited()
        assert factory._restart_attempts[config.name] == 1
        pending = factory._restart_tasks[config.name]
        assert pending.done() is False
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending

    @pytest.mark.asyncio
    async def test_executor_respawn_proceeds_after_collision_is_absent(
        self,
        monkeypatch: pytest.MonkeyPatch,
        _no_real_sleep: None,
    ) -> None:
        """A clean reserved-identity reload still permits watchdog recovery."""
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(
            name="executor_kraken_w0000000000a1",
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
        )
        _arm_watchdog(factory, config)
        collision_check = AsyncMock(return_value=None)
        start_mock = AsyncMock()
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            collision_check,
        )
        monkeypatch.setattr(factory, "start_process", start_mock)

        await factory._delayed_restart(config.name, 1.0)

        collision_check.assert_awaited_once_with(config.name)
        start_mock.assert_awaited_once_with(config)

    @pytest.mark.asyncio
    async def test_cancelled_during_backoff_cancels_task(self) -> None:
        """A cancel during the backoff sleep propagates task cancellation.

        Given: a _delayed_restart task suspended in its backoff sleep,
        When: the task is cancelled,
        Then: it unwinds as cancelled and does not respawn.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config()
        _arm_watchdog(factory, config)
        start_mock = mock.AsyncMock()
        factory.start_process = start_mock
        task = asyncio.create_task(factory._delayed_restart(config.name, 100.0))
        await asyncio.sleep(0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert task.cancelled()
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_desired_stopped_skips_respawn(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A restart that wakes to desired=STOPPED does not respawn.

        Given: desired state flipped to STOPPED before the locked region,
        When: _delayed_restart fires,
        Then: start_process is not called.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config()
        _arm_watchdog(factory, config)
        factory._desired_state[config.name] = _DesiredState.STOPPED
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        await factory._delayed_restart(config.name, 1.0)
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_disabled_config_clears_state(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A restart whose config became disabled clears state and skips respawn.

        Given: the recorded config is now disabled,
        When: _delayed_restart fires,
        Then: state is cleared and start_process is not called.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(enabled=False)
        _arm_watchdog(factory, config)
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        await factory._delayed_restart(config.name, 1.0)
        start_mock.assert_not_awaited()
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_missing_config_clears_state(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A restart with no recorded config clears state and skips respawn.

        Given: desired=RUNNING but the snapshot config was dropped,
        When: _delayed_restart fires,
        Then: state is cleared and start_process is not called.
        """
        factory = ProcessLauncherService(MagicMock())
        factory._desired_state["ghost"] = _DesiredState.RUNNING
        start_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        await factory._delayed_restart("ghost", 1.0)
        start_mock.assert_not_awaited()
        assert "ghost" not in factory._desired_state

    @pytest.mark.asyncio
    async def test_stop_during_start_tears_down_just_spawned(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A stop that lands during the spawn tears down the just-spawned process.

        Given: start_process registers a live ProcessInstanceInfo and the
            desired state flips to STOPPED before the post-spawn re-check,
        When: _delayed_restart fires,
        Then: the just-spawned process is stopped and cleaned (spawner.cleanup
            called via instance.stop) and not left in started_processes.
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config()
        _arm_watchdog(factory, config)

        async def _fake_start(cfg: ProcessConfigModel) -> None:
            factory.started_processes[cfg.name] = ProcessInstanceInfo(
                name=cfg.name,
                pid=999,
                started_at=datetime.now(UTC),
                config={},
                process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=None)),
                spawner=factory.spawner,
            )
            factory._desired_state[cfg.name] = _DesiredState.STOPPED

        monkeypatch.setattr(factory, "start_process", _fake_start)
        await factory._delayed_restart(config.name, 1.0)
        spawner_mock.terminate.assert_called_once_with(config.name)
        spawner_mock.cleanup.assert_called_once_with(config.name)
        assert config.name not in factory.started_processes
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_failed_respawn_reschedules_then_escalates(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """A respawn that keeps raising re-schedules then eventually escalates.

        Given: a CORE publisher whose start_process always raises,
        When: _delayed_restart is driven repeatedly,
        Then: the first failures re-schedule the next backoff (never abandon)
            and the budget exhaustion trips the feed failure event.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)
        monkeypatch.setattr(
            factory, "start_process", mock.AsyncMock(side_effect=RuntimeError("nope"))
        )
        await factory._delayed_restart(config.name, 1.0)
        assert factory._restart_attempts[config.name] == 1
        assert config.name in factory._restart_tasks
        pending = factory._restart_tasks[config.name]
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending
        for _ in range(launcher_module._MAX_RESTART_ATTEMPTS):
            _arm_watchdog(factory, config)
            await factory._delayed_restart(config.name, 1.0)
            task = factory._restart_tasks.get(config.name)
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        assert factory._feed_failure_event.is_set()
        assert factory._feed_failed_publisher == config.name

    @pytest.mark.asyncio
    async def test_delayed_restart_pops_only_own_task(
        self, monkeypatch: pytest.MonkeyPatch, _no_real_sleep: None
    ) -> None:
        """The finally clause pops the tasks entry only when it is the own task.

        Given: a successful respawn whose _restart_tasks entry was replaced by
            an unrelated sentinel before the finally clause runs,
        When: _delayed_restart finishes,
        Then: the sentinel is preserved (only the current task pops itself).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)
        sentinel = asyncio.create_task(asyncio.sleep(100))

        async def _fake_start(_cfg: ProcessConfigModel) -> None:
            factory._restart_tasks[config.name] = sentinel

        monkeypatch.setattr(factory, "start_process", _fake_start)
        await factory._delayed_restart(config.name, 1.0)
        assert factory._restart_tasks.get(config.name) is sentinel
        sentinel.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await sentinel


class TestTeardownStartedProcess:
    """The lock-free internal stop primitive."""

    @pytest.mark.asyncio
    async def test_teardown_stops_and_drops_instance(self) -> None:
        """Teardown stops the instance and drops it from tracking dicts.

        Given: a tracked ProcessInstanceInfo with a spawner reference,
        When: _teardown_started_process runs,
        Then: the instance is stopped and removed from started_processes.
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        info = ProcessInstanceInfo(
            name="pub",
            pid=1,
            started_at=datetime.now(UTC),
            config={},
            process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=None)),
            spawner=factory.spawner,
        )
        factory.started_processes["pub"] = info
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        await factory._teardown_started_process("pub")
        spawner_mock.terminate.assert_called_once_with("pub")
        assert "pub" not in factory.started_processes
        assert "pub" not in factory.process_lifecycles

    @pytest.mark.asyncio
    async def test_teardown_absent_instance_is_noop(self) -> None:
        """Teardown of an absent process is a clean no-op.

        Given: no tracked instance for the name,
        When: _teardown_started_process runs,
        Then: it returns without error and tracking stays empty.
        """
        factory = ProcessLauncherService(MagicMock())
        await factory._teardown_started_process("missing")
        assert "missing" not in factory.started_processes

    @pytest.mark.asyncio
    async def test_teardown_suppresses_stop_error(self) -> None:
        """A stop that raises is suppressed and the instance is still dropped.

        Given: a tracked instance whose stop raises,
        When: _teardown_started_process runs,
        Then: the error is suppressed and the instance is removed.
        """
        factory = ProcessLauncherService(MagicMock())
        instance = MagicMock()
        instance.stop = AsyncMock(side_effect=RuntimeError("stop boom"))
        factory.started_processes["pub"] = instance
        await factory._teardown_started_process("pub")
        assert "pub" not in factory.started_processes


class TestWatchdogStop:
    """Deliberate stops own cleanup and cancel pending restarts."""

    @pytest.mark.asyncio
    async def test_stop_cancels_pending_restart(self) -> None:
        """stop_process_by_name cancels a pending restart task and clears state.

        Given: a running process with a pending (suspended) restart task,
        When: stop_process_by_name runs,
        Then: the pending restart is cancelled and watchdog state is cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes["pub"] = instance
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        pending = asyncio.create_task(asyncio.sleep(100))
        factory._restart_tasks["pub"] = pending
        factory._finalize_process_run = AsyncMock()
        factory._emit_summary_snapshot = AsyncMock()
        result = await asyncio.wait_for(factory.stop_process_by_name("pub"), timeout=2.0)
        assert result.status == "success"
        assert pending.cancelled()
        assert "pub" not in factory._desired_state
        assert "pub" not in factory._restart_tasks

    @pytest.mark.asyncio
    async def test_stop_sets_desired_stopped_before_await(self) -> None:
        """stop_process_by_name marks desired=STOPPED synchronously.

        Given: a running process,
        When: stop_process_by_name completes,
        Then: the desired-state marker is cleared (STOPPED owned the stop and
            the terminal cleanup removed the entry).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes["pub"] = instance
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        factory._finalize_process_run = AsyncMock()
        factory._emit_summary_snapshot = AsyncMock()
        await factory.stop_process_by_name("pub")
        assert "pub" not in factory._desired_state

    @pytest.mark.asyncio
    async def test_stop_while_respawn_in_flight_no_deadlock(self) -> None:
        """Stopping while a respawn holds the lock does not deadlock.

        Given: a _delayed_restart task suspended inside its locked region
            (mid-respawn, awaiting a blocked start_process),
        When: stop_process_by_name is invoked,
        Then: the stop sets desired=STOPPED, cancels the pending task, and
            completes within the timeout (no self-deadlock on the name lock).
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(name="pub", restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes["pub"] = instance
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        factory._finalize_process_run = AsyncMock()
        factory._emit_summary_snapshot = AsyncMock()
        pending = asyncio.create_task(asyncio.sleep(100))
        factory._restart_tasks["pub"] = pending
        result = await asyncio.wait_for(factory.stop_process_by_name("pub"), timeout=2.0)
        assert result.status == "success"
        assert pending.cancelled()

    @pytest.mark.asyncio
    async def test_stop_not_running_returns_not_running(self) -> None:
        """Stopping an absent process returns NOT_RUNNING.

        Given: a name absent from started_processes,
        When: stop_process_by_name runs,
        Then: it returns NOT_RUNNING.
        """
        factory = ProcessLauncherService(MagicMock())
        result = await factory.stop_process_by_name("absent")
        assert result.status == "not_running"

    @pytest.mark.asyncio
    async def test_stop_error_returns_error_status(self) -> None:
        """A stop whose instance.stop raises returns ERROR.

        Given: a running process whose instance.stop raises,
        When: stop_process_by_name runs,
        Then: it returns ERROR and still discards expected_terminations.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        instance = MagicMock()
        instance.stop = AsyncMock(side_effect=RuntimeError("boom"))
        factory.started_processes["pub"] = instance
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        factory._finalize_process_run = AsyncMock()
        result = await factory.stop_process_by_name("pub")
        assert result.status == "error"
        assert "pub" not in factory.expected_terminations


class TestStartProcessWatchdogMarkers:
    """start_process records watchdog markers and retains them on failure."""

    @pytest.mark.asyncio
    async def test_records_config_and_uptime_but_not_desired(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A successful start records config + uptime, NOT desired.

        Given: a config started via start_process (subprocess spawn stubbed),
        When: start_process completes,
        Then: the respawn config snapshot and uptime origin are recorded, but
            start_process does NOT own the desired=RUNNING transition — that
            belongs to the lock-holding callers / boot spawners via
            ``_arm_desired_running``, so a start can never clobber a concurrent
            stop's STOPPED during the stop's pre-lock window.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        monkeypatch.setattr(factory, "_try_create_run_record", mock.AsyncMock(return_value=None))
        monkeypatch.setattr(factory, "_start_as_subprocess", mock.MagicMock())
        monkeypatch.setattr(factory, "_finalize_one_shot", mock.AsyncMock())
        monkeypatch.setattr(factory, "_emit_summary_snapshot", mock.AsyncMock())
        await factory.start_process(config)
        assert factory._desired_state.get("pub") is None
        assert factory._restart_configs["pub"] is config
        assert "pub" in factory._restart_uptime_start

    @pytest.mark.asyncio
    async def test_arm_desired_running_sets_running(self) -> None:
        """``_arm_desired_running`` is the lock-owned desired=RUNNING write.

        Given: a launcher with no desired state for a name,
        When: ``_arm_desired_running`` is called,
        Then: the name's desired state becomes RUNNING (the only entry point
            that declares RUNNING, so the transition is lock-ownable).
        """
        factory = ProcessLauncherService(MagicMock())
        factory._arm_desired_running("pub")
        assert factory._desired_state["pub"] is _DesiredState.RUNNING

    @pytest.mark.asyncio
    async def test_start_failure_retains_watchdog_markers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A startup failure leaves the watchdog markers in place.

        Given: a name already armed desired=RUNNING (a respawn / manual caller
            arms it before calling start_process) whose subprocess spawn raises,
        When: start_process raises,
        Then: the desired/config/uptime markers are RETAINED — the primitive
            never clears watchdog desired-state ownership on failure, so a
            respawn failure cannot clobber a concurrent stop's STOPPED marker.
            The lock-taking manual callers own the first-start-leak cleanup for
            names they armed.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        factory._arm_desired_running("pub")
        monkeypatch.setattr(factory, "_try_create_run_record", mock.AsyncMock(return_value=None))
        monkeypatch.setattr(
            factory, "_start_as_subprocess", mock.MagicMock(side_effect=RuntimeError("spawn boom"))
        )
        monkeypatch.setattr(factory, "_handle_start_failure", mock.AsyncMock())
        with pytest.raises(RuntimeError, match="spawn boom"):
            await factory.start_process(config)
        assert factory._desired_state["pub"] is _DesiredState.RUNNING
        assert factory._restart_configs["pub"] is config
        assert "pub" in factory._restart_uptime_start


class TestStartByNameLock:
    """start_process_by_name serializes with the watchdog under the lock."""

    @pytest.mark.asyncio
    async def test_start_by_name_acquires_lock(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """start_process_by_name starts under the per-name lock.

        Given: a configured process resolvable from a Setting,
        When: start_process_by_name runs,
        Then: start_process is awaited (the manual start serializes with a
            watchdog respawn of the same name).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        captured: list[ProcessConfigModel] = []

        async def _capture(cfg: ProcessConfigModel) -> None:
            captured.append(cfg)

        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "start_process", _capture)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", mock.MagicMock())

        setting = SimpleNamespace(
            value=json.dumps(
                {
                    "class": "test.Publisher",
                    "method": "start",
                    "parameters": {},
                    "enabled": True,
                }
            )
        )

        @asynccontextmanager
        async def _session() -> AsyncIterator[Any]:
            session = MagicMock()
            session.execute = AsyncMock(
                return_value=SimpleNamespace(scalar_one_or_none=lambda: setting)
            )
            yield session

        repo = MagicMock()
        repo.session = _session
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        result = await factory.start_process_by_name("pub")
        assert result.status == "success"
        assert captured == [config]

    @pytest.mark.asyncio
    async def test_stop_completed_during_prelock_read_prevents_stale_manual_start(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stop completed during the final Setting read still wins."""
        name = "manual_prelock_race"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        serialized = json.dumps(
            {
                "class": "test.ManualProcess",
                "method": "start",
                "parameters": {},
                "enabled": True,
            }
        )
        final_read_entered = asyncio.Event()
        release_final_read = asyncio.Event()
        read_count = 0

        async def _load(_name: str) -> str:
            nonlocal read_count
            read_count += 1
            if read_count == 2:
                final_read_entered.set()
                await release_final_read.wait()
            return serialized

        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", _load)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", MagicMock())

        start_task = asyncio.create_task(factory.start_process_by_name(name))
        await final_read_entered.wait()
        stop_task = asyncio.create_task(factory.stop_process_by_name(name))
        await asyncio.sleep(0)
        release_final_read.set()

        start_result = await asyncio.wait_for(start_task, timeout=2.0)
        stop_result = await asyncio.wait_for(stop_task, timeout=2.0)

        assert start_result.status == "error"
        assert "stopped during start" in start_result.message
        assert stop_result.status == "not_running"
        start_mock.assert_not_awaited()
        assert name not in factory._desired_state
        assert name not in factory._restart_configs
        assert name not in factory._persisted_restart_sources

    @pytest.mark.asyncio
    async def test_manual_strategy_start_rechecks_grant_under_name_lock(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A revoked grant after preflight blocks the final manual spawn."""
        name = "manual_strategy_grant"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        serialized = json.dumps(
            {
                "class": "test.Strategy",
                "method": "start",
                "parameters": {
                    "operator_public_id": "operator-a",
                    "wallet_public_id": "wallet-a",
                },
                "enabled": True,
                "role": "strategy",
            }
        )
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=serialized),
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        prepare_mock = AsyncMock(side_effect=StrategyGrantScopeError("wallet grant was revoked"))
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare_mock)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        result = await factory.start_process_by_name(name)

        assert result.status == "error"
        assert "wallet grant was revoked" in result.message
        prepare_mock.assert_awaited_once()
        start_mock.assert_not_awaited()
        assert name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_manual_strategy_start_rechecks_setting_after_scope_await(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A Setting edit during grant validation invalidates the launch."""
        name = "manual_strategy_setting_race"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        serialized = json.dumps(
            {
                "class": "test.Strategy",
                "method": "start",
                "parameters": {
                    "operator_public_id": "operator-a",
                    "wallet_public_id": "wallet-a",
                },
                "enabled": True,
                "role": "strategy",
            }
        )
        changed = json.dumps(
            {
                "class": "test.Strategy",
                "method": "start",
                "parameters": {
                    "operator_public_id": "operator-b",
                    "wallet_public_id": "wallet-b",
                },
                "enabled": True,
                "role": "strategy",
            }
        )
        setting_loader = AsyncMock(side_effect=[serialized, serialized, changed])
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            setting_loader,
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})

        async def _validated(config: ProcessConfigModel, *_args: Any) -> ProcessConfigModel:
            await asyncio.sleep(0)
            return config

        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", _validated)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        result = await factory.start_process_by_name(name)

        assert result.status == "error"
        assert "configuration changed" in result.message
        assert setting_loader.await_count == 3
        start_mock.assert_not_awaited()
        assert name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_stop_completed_during_executor_resolution_prevents_stale_start(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The public per-wallet path carries its pre-await stop generation."""
        name = "executor_kraken_w0123456789ab"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        final_read_entered = asyncio.Event()
        release_final_read = asyncio.Event()
        read_count = 0

        async def _load(_name: str) -> str | None:
            nonlocal read_count
            read_count += 1
            if read_count == 2:
                final_read_entered.set()
                await release_final_read.wait()
            return None

        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", _load)
        entry = ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path="test.Executor",
            method="start",
            description="executor template",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("orders",),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode=ProcessModeEnum.THREAD,
        )
        monkeypatch.setattr(
            launcher_module,
            "get_registered_processes",
            lambda: {"executor_kraken": entry},
        )
        repository = MagicMock()
        repository.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "exchange": "kraken",
                    "wallet_public_id": "wallet-0123456789ab",
                }
            ]
        )
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repository)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        monkeypatch.setattr(
            factory,
            "_build_per_wallet_instance_config",
            lambda **_kwargs: _watchdog_config(name=name, tags=()),
        )
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)

        start_task = asyncio.create_task(factory.start_per_wallet_instance_by_name(name))
        await final_read_entered.wait()
        stop_task = asyncio.create_task(factory.stop_process_by_name(name))
        await asyncio.sleep(0)
        release_final_read.set()

        start_result = await asyncio.wait_for(start_task, timeout=2.0)
        stop_result = await asyncio.wait_for(stop_task, timeout=2.0)

        assert start_result.status == "error"
        assert "stopped during start" in start_result.message
        assert stop_result.status == "not_running"
        start_mock.assert_not_awaited()
        assert name not in factory.instance_configs
        assert name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_foreign_release_completed_before_lock_prevents_stale_manual_start(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A queued manual start cannot resurrect a just-released foreign row."""
        name = "manual_foreign_release_race"
        factory = ProcessLauncherService(_settings_with_profile("all"))
        serialized = json.dumps(
            {
                "class": "test.ManualProcess",
                "method": "start",
                "parameters": {},
                "enabled": True,
            }
        )
        initial_read_entered = asyncio.Event()
        allow_initial_read = asyncio.Event()
        release_has_lock = asyncio.Event()
        allow_release = asyncio.Event()
        read_count = 0

        async def _load(_name: str) -> str:
            nonlocal read_count
            read_count += 1
            if read_count == 1:
                initial_read_entered.set()
                await allow_initial_read.wait()
            return serialized

        async def _foreign_owner(_name: str) -> bool:
            release_has_lock.set()
            await allow_release.wait()
            return False

        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", _load)
        monkeypatch.setattr(
            factory,
            "_current_persisted_config_is_locally_owned",
            _foreign_owner,
        )
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "start_process", start_mock)
        factory._desired_state[name] = _DesiredState.RUNNING

        start_task = asyncio.create_task(factory.start_process_by_name(name))
        await initial_read_entered.wait()
        release_task = asyncio.create_task(
            factory._release_foreign_reconcile_ownership_if_current(name)
        )
        await release_has_lock.wait()
        allow_initial_read.set()
        await asyncio.sleep(0)
        allow_release.set()

        await asyncio.wait_for(release_task, timeout=2.0)
        start_result = await asyncio.wait_for(start_task, timeout=2.0)

        assert start_result.status == "error"
        assert "stopped during start" in start_result.message
        start_mock.assert_not_awaited()
        assert factory._stop_request_generation[name] == 1
        assert name not in factory._desired_state


class TestStopAllSweepsWatchdog:
    """stop_all_processes sweeps live subprocesses and watchdog state."""

    @pytest.mark.asyncio
    async def test_stop_all_cleans_live_process_instance(self) -> None:
        """stop_all_processes stops + cleans a live ProcessInstanceInfo.

        Given: a tracked live ProcessInstanceInfo plus watchdog state,
        When: stop_all_processes runs,
        Then: the instance is stopped, spawner.cleanup is invoked, and all
            watchdog dicts are emptied (no orphan subprocess).
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        info = ProcessInstanceInfo(
            name="pub",
            pid=7,
            started_at=datetime.now(UTC),
            config={},
            process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=None)),
            spawner=factory.spawner,
        )
        factory.started_processes["pub"] = info
        factory._restart_attempts["pub"] = 2
        factory._emit_summary_snapshot = AsyncMock()
        await factory.stop_all_processes()
        spawner_mock.cleanup.assert_any_call("pub")
        assert factory.started_processes == {}
        assert factory._desired_state == {}
        assert factory._restart_attempts == {}
        assert factory._restart_tasks == {}

    @pytest.mark.asyncio
    async def test_stop_all_cancels_pending_restart_task(self) -> None:
        """stop_all_processes cancels a pending restart task.

        Given: a pending (suspended) restart task and no live instances,
        When: stop_all_processes runs,
        Then: the pending restart is cancelled and the dicts are cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        pending = asyncio.create_task(asyncio.sleep(100))
        factory._restart_tasks["pub"] = pending
        factory._emit_summary_snapshot = AsyncMock()
        await factory.stop_all_processes()
        assert pending.cancelled()
        assert factory._restart_tasks == {}
        assert factory._desired_state == {}


class TestCompletionHookSchedulesRestart:
    """_handle_process_completion drives the watchdog after finalize."""

    @pytest.mark.asyncio
    async def test_completion_schedules_restart_for_failed_always(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A FAILED native death under ALWAYS schedules a restart.

        Given: a RUNNING ALWAYS publisher whose subprocess exited non-zero,
        When: _handle_process_completion runs,
        Then: a restart task is scheduled (the completion hook fires the
            watchdog AFTER finalize).
        """
        factory = ProcessLauncherService(MagicMock())
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(name="pub", restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        proc_info = _make_proc_info("pub", 3)
        factory.started_processes["pub"] = proc_info
        monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
        monkeypatch.setattr(factory, "_emit_summary_snapshot", mock.AsyncMock())
        await factory._handle_process_completion("pub", proc_info)
        task = factory._restart_tasks.get("pub")
        assert task is not None
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_completion_spares_paper_clean_idle_exit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """REGRESSION: a CORE ON_FAILURE publisher exiting 0 never restarts.

        The paper publisher is CORE long-running and idle-exits 0 in live
        mode WITHOUT being in expected_terminations. Under ON_FAILURE its
        clean exit resolves to SUCCEEDED and must not restart — the exact
        crash-loop the live feed container hit.

        Given: a CORE ON_FAILURE paper publisher, exit code 0, not expected,
        When: _handle_process_completion runs,
        Then: no restart is scheduled and the feed event stays clear.
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(
            name="paper_feed_publisher",
            restart_policy=ProcessRestartPolicyEnum.ON_FAILURE,
            tags=("market-data", "publisher", "paper"),
        )
        _arm_watchdog(factory, config, uptime_start=0.0)
        factory.process_lifecycles["paper_feed_publisher"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["paper_feed_publisher"] = ProcessRoleEnum.CORE
        proc_info = _make_proc_info("paper_feed_publisher", 0)
        factory.started_processes["paper_feed_publisher"] = proc_info
        monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
        monkeypatch.setattr(factory, "_emit_summary_snapshot", mock.AsyncMock())
        await factory._handle_process_completion("paper_feed_publisher", proc_info)
        assert "paper_feed_publisher" not in factory._restart_tasks
        assert not factory._feed_failure_event.is_set()

    @pytest.mark.asyncio
    async def test_completion_expected_stop_does_not_restart(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A graceful (expected) stop does not schedule a restart.

        Given: a RUNNING publisher in expected_terminations exiting cleanly,
        When: _handle_process_completion runs,
        Then: no restart is scheduled (a deliberate stop owns the lifecycle).
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(name="pub", restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config, uptime_start=0.0)
        factory.process_lifecycles["pub"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["pub"] = ProcessRoleEnum.CORE
        factory.expected_terminations.add("pub")
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        monkeypatch.setattr(factory, "_finalize_process_run", mock.AsyncMock())
        monkeypatch.setattr(factory, "_emit_summary_snapshot", mock.AsyncMock())
        await factory._handle_process_completion("pub", proc_info)
        assert "pub" not in factory._restart_tasks


class TestClearWatchdogState:
    """The single terminal-cleanup helper."""

    def test_clear_removes_all_entries(self) -> None:
        """_clear_watchdog_state drops every watchdog entry except the lock.

        Given: a name populated across all watchdog dicts (lock included),
        When: _clear_watchdog_state runs,
        Then: every per-name dict drops the name EXCEPT _restart_locks — the
            lock is deliberately retained so a caller queued on it can never
            be split onto a second freshly-minted lock. The lock is
            garbage collected only in the fully-drained stop_all_processes
            context.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        factory._restart_attempts["pub"] = 1
        factory._total_failed_restarts["pub"] = 2
        factory._restart_tasks["pub"] = cast("asyncio.Task[None]", SimpleNamespace())
        factory._restart_locks["pub"] = asyncio.Lock()
        factory._clear_watchdog_state("pub")
        assert "pub" not in factory._desired_state
        assert "pub" not in factory._restart_attempts
        assert "pub" not in factory._restart_uptime_start
        assert "pub" not in factory._restart_tasks
        assert "pub" not in factory._restart_configs
        assert "pub" in factory._restart_locks
        assert "pub" not in factory._total_failed_restarts

    def test_clear_drops_metrics_and_psutil_handle(self) -> None:
        """_clear_watchdog_state drops per-child metrics + the psutil handle.

        Given: a name carrying sampled metrics and a live psutil handle,
        When: _clear_watchdog_state runs,
        Then: both the _process_metrics entry and the _psutil_handles entry
            are dropped so a dead process never carries stale RSS/CPU and a
            respawn under the same name mints a fresh handle.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        factory._process_metrics["pub"] = (1024, 7.5)
        factory._psutil_handles["pub"] = cast("psutil.Process", MagicMock())
        factory._clear_watchdog_state("pub")
        assert "pub" not in factory._process_metrics
        assert "pub" not in factory._psutil_handles


class TestSampleProcessMetrics:
    """_sample_process_metrics samples RSS + CPU for native children."""

    def test_sample_populates_rss_and_cpu(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A native child sample populates _process_metrics with rss + cpu.

        Given: one native ProcessInstanceInfo and a patched psutil.Process
            whose handle reports a cpu_percent and memory_info().rss,
        When: _sample_process_metrics runs,
        Then: _process_metrics carries (rss, cpu) and the handle is cached
            keyed by process name.
        """
        factory = ProcessLauncherService(MagicMock())
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        handle = MagicMock()
        handle.pid = proc_info.pid
        handle.cpu_percent.return_value = 33.0
        handle.memory_info.return_value = SimpleNamespace(rss=2048)
        process_factory = MagicMock(return_value=handle)
        monkeypatch.setattr(launcher_module.psutil, "Process", process_factory)
        factory._sample_process_metrics()
        assert factory._process_metrics["pub"] == (2048, 33.0)
        assert factory._psutil_handles["pub"] is handle
        process_factory.assert_called_once_with(proc_info.pid)
        handle.cpu_percent.assert_called_once_with(interval=None)

    def test_first_sample_cpu_is_zero(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The first cpu_percent reading is 0.0 (psutil delta contract).

        Given: a freshly created psutil handle whose first cpu_percent
            call returns 0.0 (no prior reading to delta against),
        When: _sample_process_metrics runs once,
        Then: _process_metrics records cpu_percent == 0.0 with a real rss.
        """
        factory = ProcessLauncherService(MagicMock())
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        handle = MagicMock()
        handle.pid = proc_info.pid
        handle.cpu_percent.return_value = 0.0
        handle.memory_info.return_value = SimpleNamespace(rss=4096)
        monkeypatch.setattr(launcher_module.psutil, "Process", MagicMock(return_value=handle))
        factory._sample_process_metrics()
        assert factory._process_metrics["pub"] == (4096, 0.0)

    def test_pid_change_recreates_handle(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A new pid for the same name recreates the psutil handle.

        Given: a cached handle whose pid differs from the live child's pid
            (a watchdog respawn gave the name a new pid),
        When: _sample_process_metrics runs,
        Then: a fresh handle is constructed for the new pid and cached.
        """
        factory = ProcessLauncherService(MagicMock())
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        stale_handle = MagicMock()
        stale_handle.pid = proc_info.pid + 1
        factory._psutil_handles["pub"] = cast("psutil.Process", stale_handle)
        fresh_handle = MagicMock()
        fresh_handle.pid = proc_info.pid
        fresh_handle.cpu_percent.return_value = 5.0
        fresh_handle.memory_info.return_value = SimpleNamespace(rss=512)
        process_factory = MagicMock(return_value=fresh_handle)
        monkeypatch.setattr(launcher_module.psutil, "Process", process_factory)
        factory._sample_process_metrics()
        process_factory.assert_called_once_with(proc_info.pid)
        assert factory._psutil_handles["pub"] is fresh_handle
        assert factory._process_metrics["pub"] == (512, 5.0)

    def test_reuses_cached_handle_when_pid_matches(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A cached handle with a matching pid is reused, not recreated.

        Given: a cached handle whose pid equals the live child's pid,
        When: _sample_process_metrics runs,
        Then: psutil.Process is not called again and the cached handle is
            sampled in place (preserving the cpu delta baseline).
        """
        factory = ProcessLauncherService(MagicMock())
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        cached_handle = MagicMock()
        cached_handle.pid = proc_info.pid
        cached_handle.cpu_percent.return_value = 21.0
        cached_handle.memory_info.return_value = SimpleNamespace(rss=8192)
        factory._psutil_handles["pub"] = cast("psutil.Process", cached_handle)
        process_factory = MagicMock()
        monkeypatch.setattr(launcher_module.psutil, "Process", process_factory)
        factory._sample_process_metrics()
        process_factory.assert_not_called()
        assert factory._process_metrics["pub"] == (8192, 21.0)

    @pytest.mark.parametrize(
        "error_cls",
        [psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess],
    )
    def test_psutil_error_records_none_and_prunes_handle(
        self,
        error_cls: type[Exception],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A vanished/inaccessible child records (None, None) + prunes handle.

        Given: a native child whose handle raises NoSuchProcess /
            AccessDenied / ZombieProcess on cpu_percent,
        When: _sample_process_metrics runs,
        Then: _process_metrics records (None, None) and the dead handle is
            pruned so a later respawn mints a fresh one.
        """
        factory = ProcessLauncherService(MagicMock())
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        handle = MagicMock()
        handle.pid = proc_info.pid
        handle.cpu_percent.side_effect = error_cls(proc_info.pid)
        monkeypatch.setattr(launcher_module.psutil, "Process", MagicMock(return_value=handle))
        factory._sample_process_metrics()
        assert factory._process_metrics["pub"] == (None, None)
        assert "pub" not in factory._psutil_handles

    def test_thread_mode_process_is_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A non-ProcessInstanceInfo (thread-mode) process gets no metrics.

        Given: a started process that is NOT a ProcessInstanceInfo,
        When: _sample_process_metrics runs,
        Then: no _process_metrics entry is created (its summary row stays
            None) and psutil.Process is never constructed.
        """
        factory = ProcessLauncherService(MagicMock())
        factory.started_processes["worker"] = cast(RegisterableProcess, SimpleNamespace(pid=123))
        process_factory = MagicMock()
        monkeypatch.setattr(launcher_module.psutil, "Process", process_factory)
        factory._sample_process_metrics()
        assert "worker" not in factory._process_metrics
        process_factory.assert_not_called()


class TestMonitorTickSamplesAndEmits:
    """The monitor loop samples metrics + emits a summary each tick."""

    @pytest.mark.asyncio
    async def test_tick_calls_sampler_then_emits_summary(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Each monitor tick samples metrics then emits a summary snapshot.

        Given: one live native process whose status stays running for one
            tick before clearing on the next,
        When: _monitor_native_processes runs,
        Then: _sample_process_metrics is invoked and _emit_summary_snapshot
            is awaited on the tick that detected the live child (the ~5s
            RAM/CPU heartbeat the frontend slice consumes).
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        proc_info = _make_proc_info("pub", 0)
        factory.started_processes["pub"] = proc_info
        tick = {"count": 0}

        def status(_name: str) -> SpawnerStatusSnapshot:
            tick["count"] += 1
            if tick["count"] >= 2:
                factory.started_processes.clear()
            return SpawnerStatusSnapshot(name=_name, running=True)

        spawner_mock.get_status.side_effect = status

        async def sleep_fake(_delay: float) -> None:
            return None

        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.asyncio.sleep", sleep_fake
        )
        sample_mock = MagicMock()
        emit_mock = mock.AsyncMock()
        monkeypatch.setattr(factory, "_sample_process_metrics", sample_mock)
        monkeypatch.setattr(factory, "_emit_summary_snapshot", emit_mock)
        await factory._monitor_native_processes()
        sample_mock.assert_called()
        emit_mock.assert_awaited()


class TestRestartLockFor:
    """The synchronous per-name lock accessor."""

    def test_lock_is_created_and_memoized(self) -> None:
        """_restart_lock_for creates a lock once and returns the same instance.

        Given: a fresh launcher,
        When: _restart_lock_for is called twice for one name,
        Then: the same Lock is returned both times.
        """
        factory = ProcessLauncherService(MagicMock())
        first = factory._restart_lock_for("pub")
        second = factory._restart_lock_for("pub")
        assert isinstance(first, asyncio.Lock)
        assert first is second


class TestMarketDataPublishersRestartPolicyGuard:
    """Registry guard: no market-data publisher is registered NEVER."""

    def test_no_market_data_publisher_is_registered_never(self) -> None:
        """No registered market-data publisher carries restart_policy=NEVER.

        A CORE market-data publisher registered NEVER would neither restart
        nor escalate, silently blocking wait_for_feed_publisher_failure
        forever. This makes that misconfiguration impossible by construction.

        Given: the full process registry after discovery,
        When: every market-data publisher entry is inspected,
        Then: none is registered restart_policy=NEVER.
        """
        discover_processes()
        registry = get_registered_processes()
        offenders = [
            name
            for name, entry in registry.items()
            if is_market_data_publisher(entry.tags)
            and entry.restart_policy is ProcessRestartPolicyEnum.NEVER
        ]
        assert offenders == []


class TestWatchdogStopDuringStartSyncCoverage:
    """Sync-driven anchors for the stop-during-start await-lines.

    The post-spawn teardown await inside _delayed_restart's locked region
    is attributed reliably by coverage's thread tracer when the coroutine
    is driven from a synchronous frame via ``asyncio.run`` rather than an
    already-running loop, so this sync test keeps those lines covered
    under parallel (xdist) runs.
    """

    def test_stop_during_start_teardown_via_asyncio_run(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Driving the stop-during-start path via asyncio.run covers the teardown.

        Given: a respawn that registers a live instance then flips desired
            to STOPPED before the post-spawn re-check,
        When: _delayed_restart is driven through asyncio.run,
        Then: the just-spawned process is torn down and its state cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
        factory.spawner = cast(ProcessSpawnerService, spawner_mock)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)

        async def _instant(_delay: float) -> None:
            return None

        monkeypatch.setattr(launcher_module.asyncio, "sleep", _instant)

        async def _fake_start(cfg: ProcessConfigModel) -> None:
            factory.started_processes[cfg.name] = ProcessInstanceInfo(
                name=cfg.name,
                pid=999,
                started_at=datetime.now(UTC),
                config={},
                process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=None)),
                spawner=factory.spawner,
            )
            factory._desired_state[cfg.name] = _DesiredState.STOPPED

        monkeypatch.setattr(factory, "start_process", _fake_start)
        asyncio.run(factory._delayed_restart(config.name, 1.0))
        spawner_mock.terminate.assert_called_once_with(config.name)
        assert config.name not in factory.started_processes
        assert config.name not in factory._desired_state


class TestStopAllDoneRestartTask:
    """stop_all_processes skips an already-completed restart task."""

    @pytest.mark.asyncio
    async def test_stop_all_skips_done_restart_task(self) -> None:
        """A done restart task in _restart_tasks is not cancelled by stop_all.

        Given: a restart task that has already completed,
        When: stop_all_processes runs,
        Then: it skips the done task (no cancel needed) and clears the dicts.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        done_restart = asyncio.create_task(asyncio.sleep(0))
        await done_restart
        factory._restart_tasks["pub"] = done_restart
        factory._emit_summary_snapshot = AsyncMock()
        await factory.stop_all_processes()
        assert factory._restart_tasks == {}
        assert factory._desired_state == {}


class TestDelayedRestartFinallyPop:
    """The finally-clause pops the own task entry on a successful respawn."""

    @pytest.mark.asyncio
    async def test_own_task_entry_is_popped_on_success(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A respawn whose own task is the registered entry pops it in finally.

        Given: _delayed_restart launched as a real task and registered as
            _restart_tasks[name] (so asyncio.current_task() matches),
        When: the respawn succeeds,
        Then: the finally clause pops the own entry (line guarded by the
            current-task identity check executes).
        """
        factory = ProcessLauncherService(MagicMock())

        async def _instant(_delay: float) -> None:
            return None

        monkeypatch.setattr(launcher_module.asyncio, "sleep", _instant)
        config = _watchdog_config(restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        _arm_watchdog(factory, config)
        monkeypatch.setattr(factory, "start_process", mock.AsyncMock())
        task = asyncio.create_task(factory._delayed_restart(config.name, 1.0))
        factory._restart_tasks[config.name] = task
        await task
        assert config.name not in factory._restart_tasks


class _RaceLock:
    """A per-name lock that simulates a watchdog respawn winning a race.

    On ``__aenter__`` it deterministically inserts ``name`` into the
    shared ``started_processes`` mapping, modelling a watchdog respawn
    that started the process while a manual caller was waiting to acquire
    the lock. This drives the in-lock re-check branch without
    spawning helper tasks, so the test leaks no pending coroutine.
    """

    def __init__(self, started: dict[str, Any], name: str) -> None:
        """Store the shared registry and the name to mark as running.

        Args:
            started: The launcher's ``started_processes`` mapping.
            name: The process name the simulated respawn starts.
        """
        self._started = started
        self._name = name
        self._inner = asyncio.Lock()

    async def __aenter__(self) -> _RaceLock:
        """Acquire the lock and mark the process as already running.

        Returns:
            The lock instance, after simulating the respawn win.
        """
        await self._inner.acquire()
        self._started[self._name] = MagicMock()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        """Release the inner lock and propagate any exception.

        Args:
            exc_type: Exception type raised in the context, if any.
            exc: Exception instance raised in the context, if any.
            tb: Traceback for the exception, if any.

        Returns:
            ``False`` so any exception propagates unchanged.
        """
        self._inner.release()
        return False


class TestWatchdogConcurrencyRegressions:
    """Focused regressions for the six watchdog concurrency fixes.

    Each test drives one of the exact races identified on the
    production feed-container watchdog: double-schedule, abandoned
    failed-respawn, lock-pop split, manual-start TOCTOU,
    stop-during-backoff, and terminal-state leak on non-native paths.
    """

    @pytest.mark.asyncio
    async def test_fix1_pending_restart_blocks_second_schedule(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A live pending restart task suppresses a second schedule.

        Given: a FAILED death scheduled a restart task still asleep in its
            backoff (not done), with create_task tracked,
        When: a second FAILED death reaches _maybe_schedule_restart before
            the first task finishes,
        Then: the live-task guard returns without creating a second
            _delayed_restart and the stored task ref is unchanged — exactly
            one spawn path stays armed (no double-spawn).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        created: list[asyncio.Task[None]] = []
        real_create_task = launcher_module.asyncio.create_task

        def _track(coro: Any) -> asyncio.Task[None]:
            task: asyncio.Task[None] = real_create_task(coro)
            created.append(task)
            return task

        async def _never(_delay: float) -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(launcher_module.asyncio, "create_task", _track)
        monkeypatch.setattr(launcher_module.asyncio, "sleep", _never)
        await factory._maybe_schedule_restart("pub", ProcessRunStatusEnum.FAILED)
        first = factory._restart_tasks["pub"]
        assert not first.done()
        await factory._maybe_schedule_restart("pub", ProcessRunStatusEnum.FAILED)
        assert factory._restart_tasks["pub"] is first
        assert len(created) == 1
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first

    @pytest.mark.asyncio
    async def test_fix2_failed_respawn_rearms_so_next_attempt_proceeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed respawn reschedules so the next attempt spawns.

        Given: start_process RETAINS desired/config/uptime on a failing
            call (as the production primitive now does — it no longer
            clears watchdog ownership on failure) then succeeds,
        When: _delayed_restart runs and the first respawn raises below the
            escalation ceiling with desired still RUNNING,
        Then: the failed-respawn branch confirms desired is still RUNNING,
            bumps the counters, refreshes the uptime origin, and schedules
            the next attempt, and that next _delayed_restart proceeds past
            the desired/config guard and actually respawns rather than
            silently exiting (the CORE publisher is not abandoned).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        calls: list[str] = []

        async def _flaky_start(cfg: ProcessConfigModel) -> None:
            calls.append(cfg.name)
            if len(calls) == 1:
                raise RuntimeError("first respawn boom")
            factory.started_processes[cfg.name] = MagicMock()

        monkeypatch.setattr(factory, "start_process", _flaky_start)
        monkeypatch.setattr(launcher_module.asyncio, "sleep", AsyncMock())
        await factory._delayed_restart("pub", 0.0)
        next_task = factory._restart_tasks.get("pub")
        assert next_task is not None
        await next_task
        assert calls == ["pub", "pub"]
        assert "pub" in factory.started_processes
        assert not factory._feed_failure_event.is_set()

    @pytest.mark.asyncio
    async def test_fix3_clear_preserves_lock_identity_for_waiter(self) -> None:
        """clear_watchdog_state keeps the lock so a waiter is not split.

        Given: a per-name lock that a caller currently holds, with another
            coroutine queued to acquire it,
        When: _clear_watchdog_state runs while the lock is held,
        Then: the lock object is NOT popped, so _restart_lock_for returns
            the SAME live lock — the queued waiter and any later caller share
            one lock and mutual exclusion is preserved (no double-spawn).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        lock = factory._restart_lock_for("pub")
        order: list[str] = []

        async with lock:
            order.append("holder-in")

            async def _waiter() -> None:
                async with factory._restart_lock_for("pub"):
                    order.append("waiter-in")

            waiter_task = asyncio.create_task(_waiter())
            await asyncio.sleep(0)
            factory._clear_watchdog_state("pub")
            assert factory._restart_lock_for("pub") is lock
            order.append("holder-out")
        await waiter_task
        assert order == ["holder-in", "holder-out", "waiter-in"]
        assert factory._restart_lock_for("pub") is lock

    @pytest.mark.asyncio
    async def test_fix4_manual_start_rechecks_running_inside_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Manual start re-checks started_processes inside the lock.

        Given: a manual start_process_by_name that passes the pre-lock
            not-running check, then blocks on the per-name lock held by a
            simulated watchdog respawn which inserts the process into
            started_processes before releasing,
        When: the manual start finally acquires the lock,
        Then: the in-lock re-check sees the name now running and returns
            ALREADY_RUNNING without a second start_process call — no
            double-spawn — while preserving the watchdog task that won.
        """
        factory = ProcessLauncherService(MagicMock())
        name = "manual_watchdog_process"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE)
        started: list[str] = []

        async def _fake_start(cfg: ProcessConfigModel) -> None:
            started.append(cfg.name)

        cancelled = asyncio.Event()

        async def _pending() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        pending = asyncio.create_task(_pending())
        await asyncio.sleep(0)
        factory._restart_tasks[name] = pending
        race_lock = _RaceLock(factory.started_processes, name)
        monkeypatch.setattr(factory, "start_process", _fake_start)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        monkeypatch.setattr(factory, "_restart_lock_for", lambda _name: race_lock)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await factory.start_process_by_name(name)
        assert result.status == "already_running"
        assert started == []
        assert cancelled.is_set() is False
        assert factory._restart_tasks[name] is pending
        pending.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await pending

    @pytest.mark.asyncio
    async def test_fix4_per_wallet_start_rechecks_running_inside_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Per-wallet manual start re-checks running inside the lock.

        Given: a per-wallet start that passes the pre-lock not-running check,
            then blocks on the per-name lock held by a simulated watchdog
            respawn which inserts the instance into started_processes before
            releasing,
        When: the per-wallet start finally acquires the lock,
        Then: the in-lock re-check sees the instance now running and returns
            ALREADY_RUNNING without calling start_process (no double-spawn),
            restoring the prior instance config rather than overwriting it.
        """
        name = "executor_kraken_w0123456789ab"
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=None),
        )
        prior = _watchdog_config(name=name)
        factory.instance_configs[name] = prior
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path="test.KrakenExecutor",
            method="run",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("market-data", "publisher"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="process",
        )
        monkeypatch.setattr(
            launcher_module, "get_registered_processes", lambda: {"executor_kraken": entry}
        )
        credential = {"exchange": "kraken", "wallet_public_id": "wallet-0123456789ab"}
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(return_value=[credential])
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        monkeypatch.setattr(
            factory,
            "_build_per_wallet_instance_config",
            lambda **kwargs: _watchdog_config(name=name),
        )
        started: list[str] = []

        async def _fake_start(cfg: ProcessConfigModel) -> None:
            started.append(cfg.name)

        monkeypatch.setattr(factory, "start_process", _fake_start)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        race_lock = _RaceLock(factory.started_processes, name)
        monkeypatch.setattr(factory, "_restart_lock_for", lambda _name: race_lock)
        result = await factory.start_per_wallet_instance_by_name(name)
        assert result.status == "already_running"
        assert started == []
        assert factory.instance_configs[name] is prior

    @pytest.mark.asyncio
    async def test_fix4_per_wallet_in_lock_recheck_without_prior_config(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """In-lock recheck with no prior instance config still short-circuits.

        Given: a per-wallet start for an instance NOT previously registered
            in instance_configs (so prior_instance_config is None); the
            per-name lock is replaced by a _RaceLock that marks the instance
            running on acquire,
        When: the per-wallet start acquires the lock,
        Then: the in-lock re-check returns ALREADY_RUNNING without calling
            start_process and without a prior-config restore (the no-prior
            branch).
        """
        name = "executor_kraken_w0123456789ab"
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=None),
        )
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path="test.KrakenExecutor",
            method="run",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("market-data", "publisher"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="process",
        )
        monkeypatch.setattr(
            launcher_module, "get_registered_processes", lambda: {"executor_kraken": entry}
        )
        credential = {"exchange": "kraken", "wallet_public_id": "wallet-0123456789ab"}
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(return_value=[credential])
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        instance_config = _watchdog_config(name=name)
        monkeypatch.setattr(
            factory,
            "_build_per_wallet_instance_config",
            lambda **kwargs: instance_config,
        )
        started: list[str] = []

        async def _fake_start(cfg: ProcessConfigModel) -> None:
            started.append(cfg.name)

        monkeypatch.setattr(factory, "start_process", _fake_start)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        race_lock = _RaceLock(factory.started_processes, name)
        monkeypatch.setattr(factory, "_restart_lock_for", lambda _name: race_lock)
        result = await factory.start_per_wallet_instance_by_name(name)
        assert result.status == "already_running"
        assert started == []
        assert factory.instance_configs[name] is instance_config

    @pytest.mark.asyncio
    async def test_fix5_stop_wins_when_process_already_gone(self) -> None:
        """A stop cancels a pending respawn even with no live process.

        Given: a process already gone from started_processes but with
            desired=RUNNING and a pending restart task still queued (a
            respawn scheduled while the old process died),
        When: stop_process_by_name runs,
        Then: desired flips STOPPED and the pending restart is cancelled
            BEFORE the not_running early-return, so the respawn never fires;
            the result is NOT_RUNNING and the watchdog state is cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)

        async def _never(_d: float) -> None:
            await asyncio.Event().wait()

        pending = asyncio.create_task(_never(0.0))
        factory._restart_tasks["pub"] = pending
        result = await factory.stop_process_by_name("pub")
        assert result.status == "not_running"
        assert pending.cancelled()
        assert "pub" not in factory._restart_tasks
        assert "pub" not in factory._desired_state
        assert "pub" not in factory._restart_configs

    @pytest.mark.asyncio
    async def test_fix6_one_shot_completion_clears_watchdog_state(self) -> None:
        """A completed non-native ONE_SHOT clears its watchdog state.

        Given: a ONE_SHOT thread-mode process whose markers start_process
            armed before spawning,
        When: _finalize_one_shot runs after the one-shot completed,
        Then: the watchdog state is cleared so a ONE_SHOT never leaks
            desired/config/uptime entries and can never be respawned.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(
            name="updater",
            role=ProcessRoleEnum.CORE,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            tags=(),
        )
        config.mode = "thread"
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        await factory._finalize_one_shot(config)
        assert "updater" not in factory._desired_state
        assert "updater" not in factory._restart_configs
        assert "updater" not in factory._restart_uptime_start

    @pytest.mark.asyncio
    async def test_fix6_task_completion_drives_watchdog_restart(self) -> None:
        """A died asyncio-task process is respawned by the watchdog.

        Given: a thread/async-task process with watchdog markers armed
            whose LONG_RUNNING task completed unexpectedly,
        When: _handle_task_completion runs on its finished task,
        Then: a restart is scheduled through the same machinery as native
            subprocesses — previously task processes were finalized and
            silently never respawned (a died executor meant a permanent
            invisible order-execution outage).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="job", role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        schedule_spy = MagicMock()
        cast(Any, factory)._schedule_delayed_restart = schedule_spy

        async def _done() -> None:
            return None

        task = asyncio.create_task(_done())
        await task
        factory.process_tasks["job"] = task
        factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
        await factory._handle_task_completion("job", task)
        schedule_spy.assert_called_once()
        assert factory._desired_state.get("job") is _DesiredState.RUNNING

    @pytest.mark.asyncio
    async def test_fix6_task_restart_runs_before_tracking_cleanup(self) -> None:
        """The restart decision consumes expected_terminations pre-cleanup.

        Given: a watchdog-armed task process whose name sits in
            expected_terminations (a deliberate stop in flight) while its
            task FAILED,
        When: _handle_task_completion runs,
        Then: no restart is scheduled — which can only hold when
            _maybe_schedule_restart reads expected_terminations BEFORE
            _cleanup_task_tracking discards it.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="job", role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        schedule_spy = MagicMock()
        cast(Any, factory)._schedule_delayed_restart = schedule_spy

        async def _boom() -> None:
            raise RuntimeError("died during stop")

        task = asyncio.create_task(_boom())
        with contextlib.suppress(RuntimeError):
            await task
        factory.process_tasks["job"] = task
        factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.expected_terminations.add("job")
        await factory._handle_task_completion("job", task)
        schedule_spy.assert_not_called()
        assert "job" not in factory.expected_terminations

    @pytest.mark.asyncio
    async def test_fix6_failed_task_restarts_via_start_process(self) -> None:
        """A FAILED task death flows through to a fresh start_process.

        Given: an armed watchdog, zero backoff, and a task that raised,
        When: completion handling schedules and the delayed restart runs,
        Then: start_process is awaited once with the stored config.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="job", role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        cast(Any, factory)._compute_backoff_delay = MagicMock(return_value=0.0)
        start_spy = mock.AsyncMock(return_value=True)
        cast(Any, factory).start_process = start_spy

        async def _boom() -> None:
            raise RuntimeError("task died")

        task = asyncio.create_task(_boom())
        with contextlib.suppress(RuntimeError):
            await task
        factory.process_tasks["job"] = task
        factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
        await factory._handle_task_completion("job", task)
        restart_task = factory._restart_tasks.get("job")
        assert restart_task is not None
        await restart_task
        start_spy.assert_awaited_once()
        assert start_spy.await_args is not None
        assert start_spy.await_args.args[0] is config

    @pytest.mark.asyncio
    async def test_fix6_cancelled_deliberate_stop_never_restarts(self) -> None:
        """A deliberate stop's cancellation schedules no restart.

        Given: desired=STOPPED with the name in expected_terminations and
            a cancelled task (the deliberate-stop shape),
        When: _handle_task_completion runs,
        Then: nothing is scheduled and desired stays STOPPED — ownership
            clearing belongs to the stop call itself, exactly like the
            native-subprocess path.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="job", role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        factory._desired_state["job"] = _DesiredState.STOPPED
        factory.expected_terminations.add("job")
        schedule_spy = MagicMock()
        cast(Any, factory)._schedule_delayed_restart = schedule_spy

        async def _forever() -> None:
            await asyncio.Event().wait()

        task = asyncio.create_task(_forever())
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        factory.process_tasks["job"] = task
        factory.process_lifecycles["job"] = ProcessLifecycleEnum.LONG_RUNNING
        await factory._handle_task_completion("job", task)
        schedule_spy.assert_not_called()
        assert factory._desired_state.get("job") is _DesiredState.STOPPED

    @pytest.mark.asyncio
    async def test_r2_1_failed_respawn_does_not_resurrect_a_stopped_process(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing respawn that races a stop neither resurrects nor orphans.

        Given: a watchdog-managed publisher whose respawn is in flight; the
            respawning start_process RAISES, and while it runs a concurrent
            stop flips desired=STOPPED (modelling the interleaving where the
            stop set STOPPED before the respawn's failure path resumes),
        When: _delayed_restart's failed-respawn branch resumes,
        Then: it re-checks desired, sees it is no longer RUNNING, clears the
            watchdog state and returns WITHOUT re-arming desired=RUNNING and
            WITHOUT scheduling a successor task — so the stopped process is
            never resurrected and no orphan retry task is left behind.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        monkeypatch.setattr(launcher_module.asyncio, "sleep", AsyncMock())

        async def _stop_wins_then_fail(cfg: ProcessConfigModel) -> None:
            factory._desired_state[cfg.name] = _DesiredState.STOPPED
            raise RuntimeError("respawn boom")

        monkeypatch.setattr(factory, "start_process", _stop_wins_then_fail)
        await factory._delayed_restart("pub", 0.0)
        assert "pub" not in factory._restart_tasks
        assert "pub" not in factory._desired_state
        assert "pub" not in factory._restart_configs
        assert "pub" not in factory.started_processes
        assert not factory._feed_failure_event.is_set()

    @pytest.mark.asyncio
    async def test_r2_1_cancel_pending_restart_cancels_successor_task(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stop's cancel loops until the successor task is also gone.

        Given: a pending restart task T1 that, when cancelled+awaited,
            installs a fresh successor task T2 into _restart_tasks[name]
            (modelling a failed-respawn re-schedule that lands during the
            stop's cancel/await window), AND a third already-completed task
            T3 that the loop must pop-and-skip without cancelling,
        When: _cancel_pending_restart runs,
        Then: it loops — cancelling T1, observing the live successor T2 and
            cancelling it too, then popping the already-done T3 via the
            not-done False branch — so no live task remains for the name
            (no orphan retry survives the stop).
        """
        factory = ProcessLauncherService(MagicMock())
        successor_cancelled = asyncio.Event()

        async def _done_task() -> None:
            return None

        async def _successor() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                done_task = asyncio.create_task(_done_task())
                await done_task
                factory._restart_tasks["pub"] = done_task
                successor_cancelled.set()
                raise

        async def _first() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                factory._restart_tasks["pub"] = asyncio.create_task(_successor())
                raise

        first = asyncio.create_task(_first())
        await asyncio.sleep(0)
        factory._restart_tasks["pub"] = first
        await factory._cancel_pending_restart("pub")
        assert "pub" not in factory._restart_tasks
        assert first.cancelled()
        assert successor_cancelled.is_set()

    @pytest.mark.asyncio
    async def test_r2_2_duplicate_completion_while_pending_is_noop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A duplicate FAILED completion while a restart sleeps is a no-op.

        Given: a watchdog-managed publisher with a live pending restart task
            (still asleep in its backoff) and the escalation counters parked
            one tick below the ceiling,
        When: a second FAILED completion reaches _maybe_schedule_restart,
        Then: the live-task guard at the TOP returns before any counter or
            escalation mutation — the counters are unchanged, no escalation
            fires, and the stored task ref is the same (no budget burn, no
            spurious container trip).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        factory._restart_attempts["pub"] = launcher_module._MAX_RESTART_ATTEMPTS - 1
        factory._total_failed_restarts["pub"] = 1

        async def _never(_delay: float) -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(launcher_module.asyncio, "sleep", _never)
        await factory._maybe_schedule_restart("pub", ProcessRunStatusEnum.FAILED)
        first = factory._restart_tasks["pub"]
        assert not first.done()
        attempts_after_first = factory._restart_attempts["pub"]
        total_after_first = factory._total_failed_restarts["pub"]
        await factory._maybe_schedule_restart("pub", ProcessRunStatusEnum.FAILED)
        assert factory._restart_tasks["pub"] is first
        assert factory._restart_attempts["pub"] == attempts_after_first
        assert factory._total_failed_restarts["pub"] == total_after_first
        assert not factory._feed_failure_event.is_set()
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first

    @pytest.mark.asyncio
    async def test_r2_3_cancel_mid_start_finalizes_run_record(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A cancel landing mid-start_process finalizes the run record.

        Given: start_process that has created the active run record and is
            suspended in the spawn region (before the process is live) when
            its task is cancelled — CancelledError is a BaseException that
            bypasses the except Exception cleanup,
        When: the task is cancelled and awaited,
        Then: the finally clause finalizes the dangling active run (drops it
            from active_runs and records a terminal status) so no RUNNING run
            record leaks.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _stub_run_tracking(factory)
        finalized: list[ProcessRunStatusEnum] = []
        real_finalize = factory._finalize_process_run

        async def _spy_finalize(name: str, status: ProcessRunStatusEnum, **kwargs: Any) -> None:
            finalized.append(status)
            await real_finalize(name, status, **kwargs)

        monkeypatch.setattr(factory, "_finalize_process_run", _spy_finalize)
        spawn_started = asyncio.Event()

        async def _slow_create(_cfg: ProcessConfigModel) -> str:
            factory.active_runs["pub"] = "run-id"
            factory.active_run_started_at["pub"] = datetime.now(UTC)
            return "run-id"

        async def _block_in_spawn(_cfg: ProcessConfigModel) -> None:
            spawn_started.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(factory, "_try_create_run_record", _slow_create)
        monkeypatch.setattr(factory, "_start_in_process", _block_in_spawn)
        config.mode = "thread"
        task = asyncio.create_task(factory.start_process(config))
        await spawn_started.wait()
        assert "pub" in factory.active_runs
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert "pub" not in factory.active_runs
        assert finalized == [ProcessRunStatusEnum.FAILED]

    @pytest.mark.asyncio
    async def test_r2_4_failed_manual_start_keeps_managed_name_recoverable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed manual start of a managed name stays recoverable.

        Given: a watchdog-managed publisher (desired=RUNNING + config armed)
            with a pending restart during backoff; an operator triggers a
            manual start_process_by_name and start_process RAISES,
        When: start_process_by_name returns ERROR,
        Then: because the name was already watchdog-managed before the manual
            start, the watchdog markers are NOT cleared — desired stays
            RUNNING and the config is retained — and the original pending
            restart remains armed so the publisher is not
            left permanently disarmed (it can still be recovered) rather than
            left dead with no desired/config.
        """
        factory = ProcessLauncherService(MagicMock())
        name = "manual_watchdog_process"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)

        async def _failing_start(_cfg: ProcessConfigModel) -> None:
            raise RuntimeError("manual start boom")

        async def _never() -> None:
            await asyncio.Event().wait()

        pending = asyncio.create_task(_never())
        await asyncio.sleep(0)
        factory._restart_tasks[name] = pending
        monkeypatch.setattr(factory, "start_process", _failing_start)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await factory.start_process_by_name(name)
        assert result.status == "error"
        assert factory._desired_state[name] is _DesiredState.RUNNING
        assert factory._restart_configs[name] is config
        rearmed = factory._restart_tasks[name]
        assert rearmed is pending
        assert not rearmed.done()
        rearmed.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await rearmed

    @pytest.mark.asyncio
    async def test_r2_4_failed_manual_start_of_new_name_clears_markers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed manual start of a brand-new name leaks no markers.

        Given: a name that is NOT watchdog-managed before the manual start;
            the manual start_process_by_name calls start_process which arms
            fresh markers then RAISES (start_process no longer clears them),
        When: start_process_by_name returns ERROR,
        Then: because the name was not managed before, the manual caller owns
            the first-start-leak cleanup and clears the watchdog markers — no
            desired/config leak for a never-managed name.
        """
        factory = ProcessLauncherService(MagicMock())
        name = "manual_watchdog_process"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE)

        async def _arm_then_fail(cfg: ProcessConfigModel) -> None:
            factory._desired_state[cfg.name] = _DesiredState.RUNNING
            factory._restart_configs[cfg.name] = cfg
            factory._restart_uptime_start[cfg.name] = 0.0
            raise RuntimeError("manual start boom")

        monkeypatch.setattr(factory, "start_process", _arm_then_fail)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await factory.start_process_by_name(name)
        assert result.status == "error"
        assert name not in factory._desired_state
        assert name not in factory._restart_configs
        assert name not in factory._restart_uptime_start

    @pytest.mark.asyncio
    async def test_r2_4_failed_per_wallet_start_keeps_managed_instance_recoverable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed per-wallet start of a managed instance stays recoverable.

        Given: a watchdog-managed per-wallet executor instance (desired=RUNNING
            + config armed) whose manual start_per_wallet_instance_by_name then
            has start_process RAISE,
        When: the per-wallet start returns ERROR,
        Then: because the instance was already watchdog-managed before the
            manual start, the markers are NOT cleared — desired stays RUNNING
            and the config is retained — and the original pending restart
            remains armed, so the instance is not
            permanently disarmed (it can still be recovered), exercising the
            managed (re-arm) branch of the per-wallet failure path.
        """
        name = "executor_kraken_w0123456789ab"
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=None),
        )
        managed_config = _watchdog_config(name=name)
        _arm_watchdog(factory, managed_config)
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path="test.KrakenExecutor",
            method="run",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("market-data", "publisher"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="process",
        )
        monkeypatch.setattr(
            launcher_module, "get_registered_processes", lambda: {"executor_kraken": entry}
        )
        credential = {"exchange": "kraken", "wallet_public_id": "wallet-0123456789ab"}
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(return_value=[credential])
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        monkeypatch.setattr(
            factory,
            "_build_per_wallet_instance_config",
            lambda **kwargs: _watchdog_config(name=name),
        )

        async def _failing_start(_cfg: ProcessConfigModel) -> None:
            raise RuntimeError("per-wallet start boom")

        async def _never() -> None:
            await asyncio.Event().wait()

        pending = asyncio.create_task(_never())
        await asyncio.sleep(0)
        factory._restart_tasks[name] = pending
        monkeypatch.setattr(factory, "start_process", _failing_start)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        result = await factory.start_per_wallet_instance_by_name(name)
        assert result.status == "error"
        assert factory._desired_state[name] is _DesiredState.RUNNING
        assert factory._restart_configs[name] is managed_config
        assert "job" not in factory._restart_uptime_start
        rearmed = factory._restart_tasks[name]
        assert rearmed is pending
        assert not rearmed.done()
        rearmed.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await rearmed

    @pytest.mark.asyncio
    async def test_r3_1_failed_manual_start_rearms_recovery_for_managed_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed manual start of a managed name re-arms recovery.

        Given: a watchdog-managed publisher with a pending restart task armed
            during backoff; an operator's manual start_process_by_name then
            raises from start_process,
        When: start_process_by_name returns ERROR,
        Then: recovery remains armed through the SAME live _restart_tasks
            entry, and the watchdog markers are retained
            (desired=RUNNING, config kept), closing the INERT-state hole where
            the watchdog would otherwise never re-fire.
        """
        factory = ProcessLauncherService(MagicMock())
        name = "manual_watchdog_process"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE)
        _arm_watchdog(factory, config)
        factory._restart_attempts[name] = 2

        async def _failing_start(_cfg: ProcessConfigModel) -> None:
            raise RuntimeError("manual start boom")

        async def _never() -> None:
            await asyncio.Event().wait()

        pending = asyncio.create_task(_never())
        await asyncio.sleep(0)
        factory._restart_tasks[name] = pending
        monkeypatch.setattr(factory, "start_process", _failing_start)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await factory.start_process_by_name(name)
        assert result.status == "error"
        assert factory._desired_state[name] is _DesiredState.RUNNING
        assert factory._restart_configs[name] is config
        assert pending.cancelled() is False
        rearmed = factory._restart_tasks[name]
        assert rearmed is pending
        assert not rearmed.done()
        rearmed.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await rearmed

    @pytest.mark.asyncio
    async def test_r3_1_failed_manual_start_of_new_name_does_not_rearm(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed manual start of an unmanaged name re-arms nothing.

        Given: a name that is NOT watchdog-managed before the manual start;
            start_process arms fresh markers then RAISES,
        When: start_process_by_name returns ERROR,
        Then: because the name was not managed before, the manual caller clears
            the watchdog markers and schedules NO replacement restart task —
            the re-arm is reserved for already-managed names only.
        """
        factory = ProcessLauncherService(MagicMock())
        name = "manual_watchdog_process"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE)

        async def _arm_then_fail(cfg: ProcessConfigModel) -> None:
            factory._desired_state[cfg.name] = _DesiredState.RUNNING
            factory._restart_configs[cfg.name] = cfg
            factory._restart_uptime_start[cfg.name] = 0.0
            raise RuntimeError("manual start boom")

        monkeypatch.setattr(factory, "start_process", _arm_then_fail)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await factory.start_process_by_name(name)
        assert result.status == "error"
        assert name not in factory._desired_state
        assert name not in factory._restart_configs
        assert name not in factory._restart_tasks

    @pytest.mark.asyncio
    async def test_r3_1_rearm_does_not_stack_when_task_already_live(self) -> None:
        """Re-arm is a no-op when a live restart task is already pending.

        Given: a managed name whose _restart_tasks entry is still a live (not
            done) task when _rearm_recovery_after_manual_start_failure is
            invoked directly,
        When: the re-arm runs,
        Then: the live-task guard returns without scheduling a second task —
            the existing task ref is preserved (no stacking of two sleeping
            restart tasks).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)

        async def _never() -> None:
            await asyncio.Event().wait()

        live = asyncio.create_task(_never())
        await asyncio.sleep(0)
        factory._restart_tasks["pub"] = live
        factory._rearm_recovery_after_manual_start_failure("pub")
        assert factory._restart_tasks["pub"] is live
        live.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await live

    @pytest.mark.asyncio
    async def test_r3_2_cancel_during_create_run_record_finalizes_run(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A cancel inside _try_create_run_record finalizes the run.

        Given: start_process whose _try_create_run_record has stamped
            active_runs and is suspended awaiting the run-event emit when a
            CancelledError lands — a BaseException that the inner
            except-Exception of _try_create_run_record does not catch and that
            bypasses start_process's except-Exception cleanup,
        When: the task is cancelled and awaited,
        Then: the try/finally that now opens BEFORE the run-record creation
            finalizes the dangling active run FAILED and drops it from
            active_runs, so a cancel landing during run-record creation never
            leaks a RUNNING run record.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _stub_run_tracking(factory)
        finalized: list[ProcessRunStatusEnum] = []
        real_finalize = factory._finalize_process_run

        async def _spy_finalize(name: str, status: ProcessRunStatusEnum, **kwargs: Any) -> None:
            finalized.append(status)
            await real_finalize(name, status, **kwargs)

        monkeypatch.setattr(factory, "_finalize_process_run", _spy_finalize)
        create_blocking = asyncio.Event()

        async def _block_in_create(_cfg: ProcessConfigModel) -> str:
            factory.active_runs["pub"] = "run-id"
            factory.active_run_started_at["pub"] = datetime.now(UTC)
            create_blocking.set()
            await asyncio.Event().wait()
            return "run-id"

        monkeypatch.setattr(factory, "_try_create_run_record", _block_in_create)
        config.mode = "thread"
        task = asyncio.create_task(factory.start_process(config))
        await create_blocking.wait()
        assert "pub" in factory.active_runs
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert "pub" not in factory.active_runs
        assert finalized == [ProcessRunStatusEnum.FAILED]

    @pytest.mark.asyncio
    async def test_r3_2_normal_exception_failure_does_not_double_finalize(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A normal start_process failure does not double-finalize.

        Given: start_process whose spawn raises an ordinary Exception after the
            run record was created — the normal except-Exception path runs
            _handle_start_failure, which records the run FAILED and pops
            active_runs,
        When: start_process raises,
        Then: the widened finally is a no-op because active_runs was already
            popped by _handle_start_failure, so _finalize_process_run is never
            called by the cancel-guard — the run is finalized FAILED exactly
            once (via _handle_start_failure / _update_process_run_record) with
            no double-finalize from the broadened guard.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _stub_run_tracking(factory)
        finalize_calls: list[ProcessRunStatusEnum] = []
        update_calls: list[ProcessRunStatusEnum] = []

        async def _spy_finalize(name: str, status: ProcessRunStatusEnum, **kwargs: Any) -> None:
            finalize_calls.append(status)

        async def _spy_update(public_id: str, status: ProcessRunStatusEnum, **kwargs: Any) -> None:
            update_calls.append(status)

        async def _create(_cfg: ProcessConfigModel) -> str:
            factory.active_runs["pub"] = "run-id"
            factory.active_run_started_at["pub"] = datetime.now(UTC)
            return "run-id"

        monkeypatch.setattr(factory, "_try_create_run_record", _create)
        monkeypatch.setattr(factory, "_finalize_process_run", _spy_finalize)
        monkeypatch.setattr(factory, "_update_process_run_record", _spy_update)

        async def _failing_spawn(_cfg: ProcessConfigModel) -> None:
            raise RuntimeError("spawn boom")

        monkeypatch.setattr(factory, "_start_in_process", _failing_spawn)
        config.mode = "thread"
        with pytest.raises(RuntimeError, match="spawn boom"):
            await factory.start_process(config)
        assert "pub" not in factory.active_runs
        assert finalize_calls == []
        assert update_calls == [ProcessRunStatusEnum.FAILED]

    @pytest.mark.asyncio
    async def test_r4_1_handle_manual_start_stop_race_returns_none_when_running(self) -> None:
        """The post-spawn re-check is a no-op when desired stays RUNNING.

        Given: a watchdog-managed name whose desired state is still RUNNING
            after the in-flight manual start spawned it (no racing stop),
        When: ``_handle_manual_start_stop_race`` runs its post-spawn re-check,
        Then: it returns ``None`` (the start won) and the just-started process
            is left running.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        factory.started_processes["pub"] = MagicMock()
        result = await factory._handle_manual_start_stop_race("pub")
        assert result is None
        assert "pub" in factory.started_processes
        assert factory._desired_state.get("pub") is _DesiredState.RUNNING

    @pytest.mark.asyncio
    async def test_r4_1_manual_start_post_spawn_recheck_tears_down(self) -> None:
        """A manual start whose post-spawn re-check sees STOPPED tears down.

        Given: the in-flight manual start spawned a live process, but a
            concurrent stop flipped desired to STOPPED before the post-spawn
            re-check,
        When: ``_handle_manual_start_stop_race`` runs,
        Then: the just-started process is torn down (its ``stop`` awaited, no
            ``started_processes`` entry, watchdog state cleared) and an ERROR
            result is returned so the stop wins.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        stop_calls: list[str] = []
        instance = MagicMock()
        instance.stop = AsyncMock(side_effect=lambda: stop_calls.append("pub"))
        factory.started_processes["pub"] = instance
        factory._desired_state["pub"] = _DesiredState.STOPPED
        result = await factory._handle_manual_start_stop_race("pub")
        assert result is not None
        assert result.status == "error"
        assert stop_calls == ["pub"]
        assert "pub" not in factory.started_processes
        assert factory._desired_state.get("pub") is None

    @pytest.mark.asyncio
    async def test_r4_1_bare_start_post_spawn_stopped_tears_down(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A bare manual start whose stop won post-spawn returns the stop.

        Given: a manual ``start_process_by_name`` where ``start_process``
            registers the live process but a concurrent stop set desired to
            STOPPED by the time the post-spawn re-check runs,
        When: the in-lock re-check fires,
        Then: ``start_process_by_name`` returns the not-running ERROR result
            from the teardown (the stop wins), exercising the bare-start
            post-spawn return path.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        instance = MagicMock()
        instance.stop = AsyncMock()

        async def _stop_wins_start(cfg: ProcessConfigModel) -> None:
            factory._desired_state["pub"] = _DesiredState.STOPPED
            factory.started_processes["pub"] = instance

        monkeypatch.setattr(factory, "start_process", _stop_wins_start)
        monkeypatch.setattr(factory, "_build_config_for_start_by_name", lambda *a, **k: config)
        monkeypatch.setattr(factory, "_apply_overrides_to_config_dict", lambda *a, **k: True)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        repo = MagicMock()
        session = MagicMock()
        setting = MagicMock()
        setting.value = json.dumps({"class": "test.Publisher", "method": "run"})
        session.execute = AsyncMock(return_value=MagicMock())
        session.execute.return_value.scalar_one_or_none.return_value = setting
        repo.session.return_value.__aenter__.return_value = session
        repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        result = await asyncio.wait_for(factory.start_process_by_name("pub"), timeout=2.0)
        assert result.status == "error"
        assert "pub" not in factory.started_processes
        assert factory._desired_state.get("pub") is None

    @pytest.mark.asyncio
    async def test_r4_1_per_wallet_start_post_spawn_stopped_tears_down(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A per-wallet manual start whose stop won post-spawn tears down.

        Given: a per-wallet executor manual start where ``start_process``
            registers the live instance but a concurrent stop set desired to
            STOPPED by the time the post-spawn re-check runs,
        When: ``start_per_wallet_instance_by_name`` runs its in-lock re-check,
        Then: the just-started instance is torn down, ``instance_configs`` is
            dropped, and an ERROR result is returned so the stop wins.
        """
        name = "executor_kraken_w0123456789ab"
        settings = MagicMock()
        settings.db_url = "sqlite+aiosqlite:///:memory:"
        factory = ProcessLauncherService(settings)
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=None),
        )
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, MagicMock()),
            class_path="test.KrakenExecutor",
            method="run",
            description="",
            priority=0,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("market-data", "publisher"),
            parameters_model=None,
            parameters_schema=None,
            enabled=True,
            mode="process",
        )
        monkeypatch.setattr(
            launcher_module, "get_registered_processes", lambda: {"executor_kraken": entry}
        )
        credential = {"exchange": "kraken", "wallet_public_id": "wallet-0123456789ab"}
        repo = MagicMock()
        repo.list_active_wallet_credentials = AsyncMock(return_value=[credential])
        monkeypatch.setattr(launcher_module, "get_repository", lambda _url: repo)
        monkeypatch.setattr(factory, "_load_template_setting", AsyncMock(return_value={}))
        monkeypatch.setattr(
            factory,
            "_build_per_wallet_instance_config",
            lambda **kwargs: _watchdog_config(name=name),
        )
        monkeypatch.setattr(factory, "_start_native_process_monitoring", lambda: None)
        stop_calls: list[str] = []
        instance = MagicMock()
        instance.stop = AsyncMock(side_effect=lambda: stop_calls.append(name))

        async def _stop_wins_start(cfg: ProcessConfigModel) -> None:
            factory._desired_state[name] = _DesiredState.STOPPED
            factory.started_processes[name] = instance

        monkeypatch.setattr(factory, "start_process", _stop_wins_start)
        result = await asyncio.wait_for(
            factory.start_per_wallet_instance_by_name(name), timeout=2.0
        )
        assert result.status == "error"
        assert stop_calls == [name]
        assert name not in factory.started_processes
        assert name not in factory.instance_configs
        assert factory._desired_state.get(name) is None

    @pytest.mark.asyncio
    async def test_r4_1_rearm_gated_when_stop_set_desired_stopped(self) -> None:
        """The recovery re-arm is suppressed when a stop set desired=STOPPED.

        Given: a watchdog-managed name whose desired state was flipped to
            STOPPED by a concurrent stop, with no pending restart task,
        When: ``_rearm_recovery_after_manual_start_failure`` runs (the failed
            manual-start re-arm path),
        Then: no restart task is created — the stop owns the lifecycle and the
            re-arm must not resurrect it.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        factory._desired_state["pub"] = _DesiredState.STOPPED
        factory._rearm_recovery_after_manual_start_failure("pub")
        assert factory._restart_tasks.get("pub") is None

    @pytest.mark.asyncio
    async def test_r4_1_stop_racing_inflight_manual_start_wins_via_lock(self) -> None:
        """Stop racing an in-flight manual start wins and leaves no orphan.

        Given: a watchdog-managed publisher; an in-flight manual start holds the
            per-name lock and is suspended inside ``start_process`` after it set
            desired=RUNNING and registered a live process,
        When: a concurrent ``stop_process_by_name`` runs (sets desired=STOPPED,
            then blocks on the same per-name lock) and the start then finishes,
        Then: the manual start's post-spawn re-check sees STOPPED and tears the
            process down; the stop then acquires the lock, finds nothing
            running, and clears state — end state is STOPPED, not running,
            watchdog state cleared, and NO orphan restart task remains.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        config_for_start = _watchdog_config(name="pub")
        gate = asyncio.Event()
        released = asyncio.Event()

        async def _suspending_start(_cfg: ProcessConfigModel) -> None:
            factory._desired_state["pub"] = _DesiredState.RUNNING
            instance = MagicMock()
            instance.stop = AsyncMock()
            factory.started_processes["pub"] = instance
            released.set()
            await gate.wait()

        async def _manual_start_under_lock() -> str:
            await factory._cancel_pending_restart("pub")
            async with factory._restart_lock_for("pub"):
                await _suspending_start(config_for_start)
                stopped = await factory._handle_manual_start_stop_race("pub")
                if stopped is not None:
                    assert isinstance(stopped.status, str)
                    return stopped.status
            return "success"

        start_task = asyncio.create_task(_manual_start_under_lock())
        await released.wait()
        stop_task = asyncio.create_task(factory.stop_process_by_name("pub"))
        await asyncio.sleep(0)
        gate.set()
        start_status = await asyncio.wait_for(start_task, timeout=2.0)
        stop_result = await asyncio.wait_for(stop_task, timeout=2.0)
        assert start_status == "error"
        assert stop_result.status == "not_running"
        assert factory._desired_state.get("pub") is None
        assert "pub" not in factory.started_processes
        assert "pub" not in factory._restart_configs
        assert factory._restart_tasks.get("pub") is None

    @pytest.mark.asyncio
    async def test_r4_1_stop_takes_lock_no_self_deadlock(self) -> None:
        """Stop takes the lock for its decision without self-deadlock.

        Given: a watchdog-managed publisher with a live process and a pending
            delayed-restart task,
        When: ``stop_process_by_name`` runs — it cancels the pending restart
            outside the lock, then acquires the per-name lock for the real stop
            and ``_clear_watchdog_state``,
        Then: the call completes within a timeout (proving the lock acquisition
            does not deadlock against the cancelled task) and the process is
            stopped with watchdog state cleared.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        instance = MagicMock()
        instance.stop = AsyncMock()
        factory.started_processes["pub"] = instance
        factory._restart_tasks["pub"] = asyncio.create_task(factory._delayed_restart("pub", 999.0))
        await asyncio.sleep(0)
        result = await asyncio.wait_for(factory.stop_process_by_name("pub"), timeout=2.0)
        assert result.status == "success"
        assert "pub" not in factory.started_processes
        assert factory._desired_state.get("pub") is None
        assert factory._restart_tasks.get("pub") is None

    @pytest.mark.asyncio
    async def test_r5_1_stop_recancels_task_created_in_prelock_window(self) -> None:
        """Stop kills a restart task armed during its pre-lock window.

        Given: a watchdog-managed, not-running publisher with a pending sleeping
            ``_restart_tasks[name]``; a manual start fails and re-arms recovery
            DURING the stop's pre-lock ``_cancel_pending_restart`` window, and
            the failing manual start clobbered desired back to RUNNING (the
            re-arm race),
        When: the stop acquires the per-name lock,
        Then: the in-lock re-cancel (:meth:`_cancel_restart_tasks_locked`) kills
            the window-created task; after both settle there is NO surviving
            ``_restart_tasks[name]``, desired is cleared, and advancing time
            triggers NO respawn (the orphan sleeper can never wake and spawn
            against an already-running name).
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        respawns: list[str] = []

        async def _fake_respawn(name: str, delay: float) -> None:
            await asyncio.sleep(delay)
            async with factory._restart_lock_for(name):
                respawns.append(name)

        gate = asyncio.Event()
        entered = asyncio.Event()
        original_cancel = factory._cancel_pending_restart

        async def _slow_cancel(name: str) -> None:
            await original_cancel(name)
            entered.set()
            await gate.wait()

        pending_task = asyncio.create_task(_fake_respawn("pub", 999.0))
        factory._restart_tasks["pub"] = pending_task
        await asyncio.sleep(0)
        factory._cancel_pending_restart = _slow_cancel
        stop_task = asyncio.create_task(factory.stop_process_by_name("pub"))
        await entered.wait()
        factory._desired_state["pub"] = _DesiredState.RUNNING
        window_task = asyncio.create_task(_fake_respawn("pub", 999.0))
        factory._restart_tasks["pub"] = window_task
        gate.set()
        result = await asyncio.wait_for(stop_task, timeout=2.0)
        assert result.status == "not_running"
        assert pending_task.cancelled()
        assert window_task.cancelled()
        assert factory._desired_state.get("pub") is None
        assert factory._restart_tasks.get("pub") is None
        await asyncio.sleep(0)
        assert respawns == []

    @pytest.mark.asyncio
    async def test_r5_1_start_process_does_not_arm_desired(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """start_process never sets desired=RUNNING by itself.

        Given: a stop has declared desired=STOPPED for a name,
        When: ``start_process`` runs the LOCK-FREE primitive for that name,
        Then: it records the respawn config/uptime but leaves desired=STOPPED
            untouched — only the lock-holding callers / boot spawners own the
            ``desired=RUNNING`` transition (via ``_arm_desired_running``), so a
            start can never clobber a concurrent stop's STOPPED marker.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        factory._desired_state["pub"] = _DesiredState.STOPPED
        monkeypatch.setattr(factory, "_try_create_run_record", mock.AsyncMock(return_value=None))
        monkeypatch.setattr(factory, "_start_as_subprocess", mock.MagicMock())
        monkeypatch.setattr(factory, "_finalize_one_shot", mock.AsyncMock())
        monkeypatch.setattr(factory, "_emit_summary_snapshot", mock.AsyncMock())
        await factory.start_process(config)
        assert factory._desired_state.get("pub") is _DesiredState.STOPPED
        assert factory._restart_configs["pub"] is config

    @pytest.mark.asyncio
    async def test_r5_1_in_lock_recancel_terminates_no_deadlock(self) -> None:
        """In-lock re-cancel of a window task terminates without deadlock.

        Given: a not-running name whose ``_restart_tasks`` entry is a live
            delayed-restart task sleeping its backoff OUTSIDE the per-name lock,
        When: ``stop_process_by_name`` acquires the lock and re-cancels it via
            :meth:`_cancel_restart_tasks_locked`,
        Then: the stop completes within a timeout (the cancelled task unwinds at
            its sleep/acquire suspension point and never contends for the held
            lock) and no restart task survives.
        """
        factory = ProcessLauncherService(MagicMock())
        config = _watchdog_config(name="pub")
        _arm_watchdog(factory, config)
        _stub_run_tracking(factory)
        factory._restart_tasks["pub"] = asyncio.create_task(factory._delayed_restart("pub", 999.0))
        await asyncio.sleep(0)
        result = await asyncio.wait_for(factory.stop_process_by_name("pub"), timeout=2.0)
        assert result.status == "not_running"
        assert factory._restart_tasks.get("pub") is None
        assert factory._desired_state.get("pub") is None


class TestParkedExecutorDetection:
    """Give-up branch: synthetic park heartbeats + /health flip."""

    def _factory(self) -> ProcessLauncherService:
        """Launcher with a stubbed publisher capturing sends."""
        factory = ProcessLauncherService(MagicMock())
        publisher = MagicMock()
        publisher.tracker = MagicMock()
        publisher.tracker.session_id = "s1"
        publisher.tracker.next_sequence = MagicMock(return_value=7)
        publisher.send = mock.AsyncMock()
        factory.set_msg_publisher(publisher)
        return factory

    @pytest.mark.asyncio
    async def test_executor_park_publishes_three_error_frames(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A parked per-wallet executor bursts 3 ERROR frames on its topic.

        Given: _escalate_restart's give-up branch for an executor
            instance name,
        When: The park burst task runs,
        Then: Exactly 3 ERROR heartbeats go out on the instance's own
            5-segment topic with forensic meta — the existing
            critical-system-error pipeline alerts with NO new AlertType.
        """
        factory = self._factory()
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S",
            0.0,
        )
        factory._restart_attempts["executor_kraken_wabc123def456"] = 6
        factory._total_failed_restarts["executor_kraken_wabc123def456"] = 9
        config = _watchdog_config(
            name="executor_kraken_wabc123def456", role=ProcessRoleEnum.CORE, tags=("orders",)
        )
        publisher = cast(Any, factory)._msg_publisher
        sent = asyncio.Event()

        async def count_sends(topic: str, frame: Any) -> None:
            if publisher.send.await_count >= 3:
                sent.set()

        publisher.send = mock.AsyncMock(side_effect=count_sends)
        factory._escalate_restart("executor_kraken_wabc123def456", config)
        assert "executor_kraken_wabc123def456" in factory._parked_processes
        assert "executor_kraken_wabc123def456" in factory._park_heartbeat_tasks
        await asyncio.wait_for(sent.wait(), timeout=5.0)
        burst = factory._park_heartbeat_tasks["executor_kraken_wabc123def456"]
        factory._unpark("executor_kraken_wabc123def456")
        with contextlib.suppress(asyncio.CancelledError):
            await burst
        assert publisher.send.await_count == 3
        topics = {c.args[0] for c in publisher.send.await_args_list}
        assert topics == {"system.heartbeats.executor.kraken.abc123def456"}
        frames = [c.args[1] for c in publisher.send.await_args_list]
        assert [f.sequence for f in frames] == [1, 2, 3]
        assert all(f.status == "error" for f in frames)
        assert frames[0].meta["synthetic"] is True
        assert frames[0].meta["reason"] == "restart_budget_exhausted"
        assert frames[0].meta["consecutive_failures"] == 6

    def test_non_executor_park_flips_health_without_frames(self) -> None:
        """Non-executor give-ups join the /health flip but emit nothing."""
        factory = self._factory()
        config = _watchdog_config(name="some_strategy_job", role=ProcessRoleEnum.STRATEGY)
        factory._escalate_restart("some_strategy_job", config)
        assert "some_strategy_job" in factory._parked_processes
        assert not factory._park_heartbeat_tasks

    @pytest.mark.asyncio
    async def test_parked_name_rebursts_until_unparked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A still-parked name re-bursts after the reburst pause.

        Given: A parked executor whose first 3-frame burst the sidecar
            may have missed entirely,
        When: The reburst period elapses while still parked,
        Then: Another burst goes out — parked alerting is level-triggered
            and survives notify restarts; unparking ends the loop.
        """
        factory = self._factory()
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S", 0.0
        )
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_REBURST_PERIOD_S", 0.0
        )
        factory._parked_processes.add("executor_kraken_wabc")
        publisher = cast(Any, factory)._msg_publisher
        calls = 0

        async def count_and_stop(topic: str, frame: Any) -> None:
            nonlocal calls
            calls += 1
            if calls >= 6:
                factory._parked_processes.discard("executor_kraken_wabc")

        publisher.send = mock.AsyncMock(side_effect=count_and_stop)
        await factory._publish_park_heartbeats("executor_kraken_wabc", "kraken", "abc", 6, 9)
        assert calls == 6

    @pytest.mark.asyncio
    async def test_unpark_mid_burst_aborts_remaining_frames(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An operator stop between frames silences the rest of the burst.

        Given: A park burst whose first frame went out,
        When: The name is unparked before the next frame,
        Then: Frames 2-3 are never sent — an accepted parking can never
            complete the rule's 3-consecutive gate and page anyway.
        """
        factory = self._factory()
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S",
            0.0,
        )
        factory._parked_processes.add("executor_kraken_wabc")
        publisher = cast(Any, factory)._msg_publisher

        async def send_then_unpark(topic: str, frame: Any) -> None:
            factory._unpark("executor_kraken_wabc")

        publisher.send = mock.AsyncMock(side_effect=send_then_unpark)
        await factory._publish_park_heartbeats("executor_kraken_wabc", "kraken", "abc", 6, 9)
        assert publisher.send.await_count == 1

    @pytest.mark.asyncio
    async def test_unpark_cancels_suspended_send(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A frame suspended in its socket send dies with the unpark.

        Given: A burst frame whose send is blocked on backpressure,
        When: The operator unparks the name while the send is in flight,
        Then: The burst task is CANCELLED — the blocked frame can never
            resume and complete the rule's 3-consecutive gate after the
            parking was accepted.
        """
        factory = self._factory()
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S",
            0.0,
        )
        factory._parked_processes.add("executor_kraken_wabc")
        publisher = cast(Any, factory)._msg_publisher
        entered = asyncio.Event()

        async def blocked_send(topic: str, frame: Any) -> None:
            entered.set()
            await asyncio.Event().wait()

        publisher.send = mock.AsyncMock(side_effect=blocked_send)
        burst = asyncio.create_task(
            factory._publish_park_heartbeats("executor_kraken_wabc", "kraken", "abc", 6, 9)
        )
        factory._park_heartbeat_tasks["executor_kraken_wabc"] = burst
        await entered.wait()
        factory._unpark("executor_kraken_wabc")
        with contextlib.suppress(asyncio.CancelledError):
            await burst
        assert burst.cancelled()
        assert publisher.send.await_count == 1
        assert "executor_kraken_wabc" not in factory._park_heartbeat_tasks

    @pytest.mark.asyncio
    async def test_send_failure_is_swallowed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The give-up path never raises through a failing publisher."""
        factory = self._factory()
        calls = 0

        async def failing_send(topic: str, frame: Any) -> None:
            nonlocal calls
            calls += 1
            if calls >= 3:
                factory._parked_processes.discard("executor_kraken_wabc")
            raise RuntimeError("bus down")

        cast(Any, factory)._msg_publisher.send = mock.AsyncMock(side_effect=failing_send)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S",
            0.0,
        )
        factory._parked_processes.add("executor_kraken_wabc")
        await factory._publish_park_heartbeats("executor_kraken_wabc", "kraken", "abc", 6, 9)
        assert calls == 3

    @pytest.mark.asyncio
    async def test_publisher_none_is_noop(self) -> None:
        """No publisher wired (boot edge) — burst degrades to nothing."""
        factory = ProcessLauncherService(MagicMock())
        factory._parked_processes.add("executor_kraken_wabc")
        await factory._publish_park_heartbeats("executor_kraken_wabc", "kraken", "abc", 6, 9)

    @pytest.mark.asyncio
    async def test_parked_set_flips_core_health_until_restart(self) -> None:
        """/health reports ERROR while parked and recovers on start.

        Given: A parked process in the set,
        When: get_core_health runs,
        Then: ERROR without any config scan; start_process for the name
            clears the set and health recovers.
        """
        factory = self._factory()
        factory.settings.server_api_only = False
        factory._parked_processes.add("executor_kraken_wabc")
        status = await factory.get_core_health()
        assert status == HealthStatusEnum.ERROR
        factory._core_health_cache = None
        factory._parked_processes.discard("executor_kraken_wabc")
        factory.get_process_configs = mock.AsyncMock(return_value=[])
        status = await factory.get_core_health()
        assert status == HealthStatusEnum.HEALTHY

    @pytest.mark.asyncio
    async def test_failed_restart_keeps_parked_marker(self) -> None:
        """A failed start of a parked name never clears the marker.

        Given: A parked executor whose manual restart raises,
        When: start_process fails,
        Then: The name stays parked (and /health stays ERROR) — the old
            up-front discard reported HEALTHY while nothing ran.
        """
        factory = self._factory()
        _stub_run_tracking(factory)
        factory._parked_processes.add("parked_process")
        config = _watchdog_config(name="parked_process", role=ProcessRoleEnum.CORE)
        with (
            mock.patch.object(
                factory, "_start_as_subprocess", side_effect=RuntimeError("boot poison")
            ),
            mock.patch.object(factory, "_finalize_process_run", new=mock.AsyncMock()),
            pytest.raises(RuntimeError, match="boot poison"),
        ):
            await factory.start_process(config)
        assert "parked_process" in factory._parked_processes

    @pytest.mark.asyncio
    async def test_failed_real_restart_keeps_reburst_task_alive(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """§8 parked-stays-parked: a FAILED real restart never cancels the reburst.

        Given: An executor instance parked by the watchdog give-up branch
            (``_escalate_restart``) with its live hourly reburst task registered
            in ``_park_heartbeat_tasks``,
        When: The REAL ``start_process`` for that name fails (spawn poisoned) —
            not an AsyncMock, which could never call ``_unpark`` and would pin
            nothing,
        Then: The parked marker survives AND the reburst task is still the SAME
            live, uncancelled task with NO cancellation pending
            (``cancelling() == 0`` catches an in-flight cancel that
            ``cancelled()`` alone would miss before the task runs) — only
            ``_unpark`` (start success or a deliberate stop) may cancel it, so
            a failed restart can never silence the level-triggered parked
            alerting. Cleanup runs in ``finally`` so a failed assertion cannot
            strand the burst task and leak a pending-task warning.
        """
        factory = self._factory()
        _stub_run_tracking(factory)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher._PARK_HEARTBEAT_SPACING_S",
            0.0,
        )
        name = "executor_kraken_wabc123def456"
        config = _watchdog_config(name=name, role=ProcessRoleEnum.CORE, tags=("orders",))
        executor_entry = ProcessRegistryEntry(
            class_ref=SyncProcess,
            class_path=config.class_path,
            method=config.method,
            description="watchdog executor",
            priority=0,
            lifecycle=config.lifecycle,
            role=config.role,
            restart_policy=config.restart_policy,
            tags=config.tags,
            parameters_model=None,
            parameters_schema=None,
            enabled=False,
            mode=config.mode,
        )
        monkeypatch.setattr(
            launcher_module,
            "get_registered_processes",
            lambda: {"executor_kraken": executor_entry},
        )
        factory._escalate_restart(name, config)
        assert name in factory._parked_processes
        burst = factory._park_heartbeat_tasks[name]
        try:
            with (
                mock.patch.object(
                    factory, "_start_as_subprocess", side_effect=RuntimeError("boot poison")
                ),
                mock.patch.object(factory, "_finalize_process_run", new=mock.AsyncMock()),
                pytest.raises(RuntimeError, match="boot poison"),
            ):
                await factory.start_process(config)
            assert name in factory._parked_processes
            assert factory._park_heartbeat_tasks[name] is burst
            assert not burst.cancelled()
            assert burst.cancelling() == 0
        finally:
            factory._unpark(name)
            with contextlib.suppress(asyncio.CancelledError):
                await burst

    @pytest.mark.asyncio
    async def test_deliberate_stop_unparks_and_invalidates_cache(self) -> None:
        """Stopping a parked name drops the marker and the health cache.

        Given: A parked name pinning /health to ERROR via the cache,
        When: stop_process_by_name runs for it,
        Then: The marker and cache are dropped — a lingering marker would
            pin ERROR forever after the operator accepted the state.
        """
        factory = self._factory()
        factory._parked_processes.add("executor_kraken_wabc")
        factory._core_health_cache = (0.0, HealthStatusEnum.ERROR)
        await factory.stop_process_by_name("executor_kraken_wabc")
        assert "executor_kraken_wabc" not in factory._parked_processes
        assert factory._core_health_cache is None

    @pytest.mark.asyncio
    async def test_stop_all_unparks_everything(self) -> None:
        """A full shutdown drops every parked marker."""
        factory = self._factory()
        factory._parked_processes.update({"executor_kraken_wa", "executor_kraken_wb"})
        await factory.stop_all_processes()
        assert factory._parked_processes == set()

    @pytest.mark.asyncio
    async def test_stale_burst_callback_never_evicts_newer_task(self) -> None:
        """A finished old burst cannot evict a re-parked name's new burst."""
        factory = self._factory()

        async def noop() -> None:
            return None

        old_task = asyncio.create_task(noop())
        new_task = asyncio.create_task(noop())
        await asyncio.gather(old_task, new_task)
        factory._park_heartbeat_tasks["executor_kraken_wabc"] = new_task
        factory._discard_park_task("executor_kraken_wabc", old_task)
        assert factory._park_heartbeat_tasks["executor_kraken_wabc"] is new_task
        factory._discard_park_task("executor_kraken_wabc", new_task)
        assert "executor_kraken_wabc" not in factory._park_heartbeat_tasks

    @pytest.mark.asyncio
    async def test_parked_flips_health_even_in_api_only_mode(self) -> None:
        """API-only deployments still surface a parked process.

        Given: server_api_only=True (manual REST-started processes can
            still park) and a parked name,
        When: get_core_health runs,
        Then: ERROR — the api-only early-return must not bypass the
            parked backstop, or the publisher-None/no-burst residual
            loses its only signal.
        """
        factory = self._factory()
        factory.settings.server_api_only = True
        factory._parked_processes.add("executor_kraken_wabc")
        assert await factory.get_core_health() == HealthStatusEnum.ERROR
        factory._unpark("executor_kraken_wabc")
        assert await factory.get_core_health() == HealthStatusEnum.HEALTHY

    def test_park_invalidates_health_cache(self) -> None:
        """Parking drops a cached HEALTHY so /health flips promptly."""
        factory = self._factory()
        factory._core_health_cache = (0.0, HealthStatusEnum.HEALTHY)
        factory._park("executor_kraken_wabc")
        assert factory._core_health_cache is None

    @pytest.mark.asyncio
    async def test_publisher_branch_unchanged(self) -> None:
        """A CORE market-data publisher still trips the feed-exit path."""
        factory = self._factory()
        config = _watchdog_config(
            name="kraken_feed_publisher",
            role=ProcessRoleEnum.CORE,
            tags=("market-data", "publisher", "kraken"),
        )
        factory._escalate_restart("kraken_feed_publisher", config)
        assert factory._feed_failed_publisher == "kraken_feed_publisher"
        assert factory._feed_failure_event.is_set()
        assert not factory._park_heartbeat_tasks


class TestEmitSnapshotSurvivesShutdownRace:
    """Emit helpers must not re-read the publisher across their await."""

    def _factory(self) -> ProcessLauncherService:
        """Launcher wired with a stubbed publisher."""
        factory = ProcessLauncherService(MagicMock())
        publisher = MagicMock()
        publisher.tracker = MagicMock()
        publisher.tracker.session_id = "s1"
        publisher.tracker.next_sequence = MagicMock(return_value=1)
        publisher.send = mock.AsyncMock()
        factory.set_msg_publisher(publisher)
        factory.coordinator_topic_slug = MagicMock(return_value="coord-0")
        factory.coordinator_label = MagicMock(return_value="coord-0")
        return factory

    @pytest.mark.asyncio
    async def test_summary_snapshot_survives_publisher_cleared_mid_await(self) -> None:
        """Clearing the publisher during the await must not raise.

        Given: A wired publisher and a summary emit already past its
            None-guard,
        When: ``set_msg_publisher(None)`` lands while the coroutine is
            suspended inside ``build_process_summary_items`` — which is
            exactly what shutdown does,
        Then: The emit completes and still sends through the publisher it
            validated.

        This reproduces a production failure of 2026-07-28:
        ``'NoneType' object has no attribute 'tracker'`` at
        ``_emit_summary_snapshot``. The None-guard was present and had
        PASSED; the field was cleared while the coroutine was suspended,
        and the line after the await re-read the attribute. A guard does
        not survive an await — the publisher must be captured into a
        local and used from there.

        The stub clears the field FROM INSIDE the awaited call, because a
        test that clears it before or after the await cannot observe this
        defect at all.
        """
        factory = self._factory()
        publisher = factory.message_publisher

        async def _clear_then_return() -> list[object]:
            factory.set_msg_publisher(None)
            return []

        factory.build_process_summary_items = _clear_then_return
        await factory._emit_summary_snapshot()
        assert publisher is not None
        publisher.send.assert_awaited_once()


class TestPhase3RReconcileBranchContracts:
    """Cover fail-closed reconcile branches introduced by Phase 3R."""

    @pytest.mark.asyncio
    async def test_restart_adopts_matching_terminal_generation_before_io(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A completed exact generation adopts its nonce without durable reload.

        Given: A terminal marker matching the requested persisted generation,
        When: Reconcile evaluates an operator restart nonce,
        Then: It records the nonce and performs no configuration I/O or spawn.
        """
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = replace(
            _watchdog_config(name="terminal_restart", tags=()),
            restart_nonce="nonce-2",
        )
        factory._terminal_no_restart_generation[config.name] = factory._config_generation(config)
        factory._last_applied_restart_nonce[config.name] = "nonce-1"
        factory._reconcile_attempted_nonce[config.name] = "nonce-1"
        factory._reconcile_start_failures[config.name] = 2
        resolver = AsyncMock()
        monkeypatch.setattr(factory, "_resolve_reconcile_start_input", resolver)

        applied = await factory._reconcile_restart(
            config,
            registry_catalog=build_strategy_process_registry_catalog({}),
        )

        assert applied is True
        resolver.assert_not_awaited()
        assert factory._last_applied_restart_nonce[config.name] == "nonce-2"
        assert factory._reconcile_attempted_nonce[config.name] == "nonce-2"
        assert config.name not in factory._reconcile_start_failures

    @pytest.mark.asyncio
    async def test_reconcile_start_refuses_deleted_current_setting(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A deleted Setting invalidates a queued locally owned start.

        Given: A queued config whose exact active Setting disappeared,
        When: Reconcile reloads it under the per-name lock,
        Then: No desired state or process owner is created.
        """
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="deleted_before_start", tags=())
        snapshot_loader = AsyncMock(return_value=None)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "_load_current_persisted_snapshot", snapshot_loader)
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", start_mock)

        started = await factory._reconcile_start_owned(
            config,
            registry_catalog=build_strategy_process_registry_catalog({}),
        )

        assert started is False
        snapshot_loader.assert_awaited_once_with(config.name)
        start_mock.assert_not_awaited()
        assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_resolved_start_refuses_stale_stop_fence(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A newer stop fence wins before a resolved reconcile spawn is armed."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="stale_resolved_start", tags=())
        resolved = _PersistedRestartRefresh(
            launch_config=config,
            persisted_config=config,
            source=factory._persisted_restart_source(config),
        )
        factory._stop_request_generation[config.name] = 1
        arm_mock = MagicMock()
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "_arm_desired_running", arm_mock)
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", start_mock)

        started = await factory._start_resolved_reconcile_locked(config, resolved, 0)

        assert started is False
        arm_mock.assert_not_called()
        start_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_resolved_start_adopts_terminal_generation(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A terminal completion that lands before spawn prevents resurrection."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = replace(
            _watchdog_config(name="terminal_before_resolved_start", tags=()),
            restart_nonce="nonce-terminal",
        )
        resolved = _PersistedRestartRefresh(
            launch_config=config,
            persisted_config=config,
            source=factory._persisted_restart_source(config),
        )
        factory._terminal_no_restart_generation[config.name] = factory._config_generation(config)
        arm_mock = MagicMock()
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "_arm_desired_running", arm_mock)
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", start_mock)

        started = await factory._start_resolved_reconcile_locked(config, resolved, 0)

        assert started is False
        arm_mock.assert_not_called()
        start_mock.assert_not_awaited()
        assert factory._last_applied_restart_nonce[config.name] == "nonce-terminal"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("interleaving", ["stop", "terminal"])
    async def test_reconcile_start_rechecks_state_after_preparation(
        self,
        monkeypatch: pytest.MonkeyPatch,
        interleaving: str,
    ) -> None:
        """Preparation cannot outlive a concurrent stop or terminal completion."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = replace(
            _watchdog_config(name=f"prepared_{interleaving}", tags=()),
            restart_nonce="nonce-2",
        )

        async def _prepare(
            current: ProcessConfigModel,
            _classification: StrategyProcessClassification | None,
            _catalog: StrategyProcessRegistryCatalog | None,
        ) -> ProcessConfigModel:
            if interleaving == "stop":
                factory._stop_request_generation[current.name] = 1
            else:
                factory._terminal_no_restart_generation[current.name] = factory._config_generation(
                    current
                )
            return current

        resolved_start = AsyncMock()
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", _prepare)
        monkeypatch.setattr(factory, "_start_resolved_reconcile_locked", resolved_start)

        started = await factory._reconcile_start_owned(
            config,
            observed_stop_generation=0,
        )

        assert started is False
        resolved_start.assert_not_awaited()
        if interleaving == "terminal":
            assert factory._last_applied_restart_nonce[config.name] == "nonce-2"

    @pytest.mark.asyncio
    async def test_restart_with_vanished_predecessor_keeps_successor_unmonitored(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A vanished predecessor plus rejected successor remains a clean no-op.

        Given: A tracked predecessor disappears during the locked stop,
        When: The re-attested successor is then rejected by its stop fence,
        Then: No success snapshot or native monitor is emitted.
        """
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = replace(
            _watchdog_config(name="vanished_predecessor", tags=()),
            restart_nonce="nonce-2",
        )
        factory.started_processes[config.name] = MagicMock()
        factory._desired_state[config.name] = _DesiredState.RUNNING
        resolved = _PersistedRestartRefresh(
            launch_config=config,
            persisted_config=config,
            source=factory._persisted_restart_source(config),
        )

        async def _vanish(name: str) -> tuple[ProcessStopResult, bool]:
            factory.started_processes.pop(name, None)
            return (
                ProcessStopResult(
                    status=StopProcessStatusEnum.NOT_RUNNING,
                    message="already gone",
                ),
                False,
            )

        attest = AsyncMock(return_value=resolved)
        resolved_start = AsyncMock(return_value=False)
        summary_emitter = AsyncMock()
        strategy_emitter = AsyncMock()
        monitor_mock = MagicMock()
        monkeypatch.setattr(factory, "_attest_reconcile_restart_locked", attest)
        monkeypatch.setattr(factory, "_stop_process_by_name_locked", _vanish)
        monkeypatch.setattr(factory, "_start_resolved_reconcile_locked", resolved_start)
        monkeypatch.setattr(factory, "_emit_summary_snapshot", summary_emitter)
        monkeypatch.setattr(factory, "_emit_strategy_list_snapshot", strategy_emitter)
        monkeypatch.setattr(factory, "_start_native_process_monitoring", monitor_mock)
        monkeypatch.setattr(factory, "_cancel_restart_tasks_locked", AsyncMock())

        started = await factory._reconcile_restart(config)

        assert started is False
        assert attest.await_count == 3
        resolved_start.assert_awaited_once()
        summary_emitter.assert_not_awaited()
        strategy_emitter.assert_not_awaited()
        monitor_mock.assert_not_called()

    @pytest.mark.asyncio
    async def test_foreign_release_timeout_is_fail_soft(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A timed-out foreign ownership release is logged and isolated."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _non_publisher_config("foreign_timeout")
        release = AsyncMock(side_effect=TimeoutError)
        error_log = MagicMock()
        monkeypatch.setattr(factory, "_release_foreign_reconcile_ownership_if_current", release)
        monkeypatch.setattr(launcher_module.logger, "error", error_log)

        await factory._release_foreign_reconcile_ownership(config)

        release.assert_awaited_once_with(config.name)
        assert "timed out" in error_log.call_args.args[0]

    @pytest.mark.asyncio
    async def test_real_snapshot_loader_preserves_malformed_config_marker(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A serialized row that cannot resolve still returns an exact snapshot."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        name = "malformed_snapshot"
        serialized = '{"enabled": true}'
        value_loader = AsyncMock(return_value=serialized)
        resolver = MagicMock(return_value=None)
        normalizer = MagicMock()
        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", value_loader)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        monkeypatch.setattr(launcher_module, "resolve_process_config_setting", resolver)
        monkeypatch.setattr(launcher_module, "_normalize_persisted_executor_boundary", normalizer)

        snapshot = await factory._load_current_persisted_snapshot(name)

        assert snapshot == _PersistedProcessSnapshot(serialized, None)
        resolver.assert_called_once_with(name, serialized, None)
        normalizer.assert_not_called()

    @pytest.mark.asyncio
    async def test_current_owner_uses_conservative_role_after_conflict(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A strict classification conflict falls back to conservative ownership."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _non_publisher_config("conflicting_owner")
        serialized = json.dumps({"class": config.class_path, "enabled": True})
        value_loader = AsyncMock(return_value=serialized)
        resolver = MagicMock(return_value=config)
        normalizer = MagicMock(return_value=config)
        classifier = MagicMock(side_effect=StrategyScopeError("identity conflict"))
        conservative = MagicMock(return_value=config)
        ownership = MagicMock(return_value=False)
        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", value_loader)
        monkeypatch.setattr(factory, "autostart_includes", ownership)
        monkeypatch.setattr(launcher_module, "get_registered_processes", lambda: {})
        monkeypatch.setattr(launcher_module, "resolve_process_config_setting", resolver)
        monkeypatch.setattr(launcher_module, "_normalize_persisted_executor_boundary", normalizer)
        monkeypatch.setattr(launcher_module, "_classify_effective_process_config", classifier)
        monkeypatch.setattr(launcher_module, "_with_effective_process_role_for_read", conservative)

        is_local = await factory._current_persisted_config_is_locally_owned(config.name)

        assert is_local is False
        normalizer.assert_called_once_with(config, {})
        conservative.assert_called_once()
        ownership.assert_called_once_with(config)


class TestPhase3RPersistedRestartBranchContracts:
    """Cover persisted launch transactions and watchdog refresh races."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stop_wins", [True, False])
    async def test_interrupted_persisted_launch_is_settled_exactly(
        self,
        monkeypatch: pytest.MonkeyPatch,
        stop_wins: bool,
    ) -> None:
        """An interrupted launch distinguishes a newer stop from an exact commit."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = replace(
            _watchdog_config(name=f"interrupted_{stop_wins}", tags=()),
            restart_nonce="nonce-2",
        )
        source = factory._persisted_restart_source(config)
        resolved = _PersistedRestartRefresh(config, config, source)
        successor = MagicMock(spec=RegisterableProcess)

        async def _interrupt(
            name: str,
            launch_config: ProcessConfigModel,
            persisted_source: _PersistedRestartSource,
        ) -> None:
            assert launch_config is config
            assert persisted_source == source
            factory.started_processes[name] = successor
            if stop_wins:
                factory._stop_request_generation[name] = 1
                factory._desired_state[name] = _DesiredState.STOPPED
            else:
                factory._desired_state[name] = _DesiredState.RUNNING
                factory._restart_configs[name] = config
                factory._launch_generation[name] = 1
                factory._record_launch_commit(name)
            raise RuntimeError("post-start failure")

        teardown = AsyncMock()
        clear = MagicMock()
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", _interrupt)
        monkeypatch.setattr(factory, "_teardown_started_process", teardown)
        monkeypatch.setattr(factory, "_clear_watchdog_state", clear)

        applied = await factory._apply_persisted_launch_transaction(resolved, 0)

        assert applied is (not stop_wins)
        if stop_wins:
            teardown.assert_awaited_once_with(config.name)
            clear.assert_called_once_with(config.name)
            assert config.name not in factory._last_applied_restart_nonce
        else:
            teardown.assert_not_awaited()
            clear.assert_not_called()
            assert factory._persisted_restart_sources[config.name] == source
            assert factory._last_applied_restart_nonce[config.name] == "nonce-2"

    @pytest.mark.asyncio
    async def test_persisted_delayed_restart_stop_during_spawn_returns_false(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stop during persisted respawn tears down and burns no retry budget."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="stop_during_persisted_spawn", tags=())
        _arm_watchdog(factory, config)
        source = factory._persisted_restart_source(config)
        resolved = _PersistedRestartRefresh(config, config, source)
        successor = MagicMock(spec=RegisterableProcess)

        async def _spawn_then_stop(
            name: str,
            _launch_config: ProcessConfigModel,
            _source: _PersistedRestartSource,
        ) -> None:
            factory.started_processes[name] = successor
            factory._stop_request_generation[name] = 1
            factory._desired_state[name] = _DesiredState.STOPPED

        resolver = AsyncMock(return_value=(config, resolved))
        teardown = AsyncMock()
        monkeypatch.setattr(factory, "_resolve_delayed_restart_input", resolver)
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", _spawn_then_stop)
        monkeypatch.setattr(factory, "_teardown_started_process", teardown)

        await factory._delayed_restart(config.name, 0.0)

        teardown.assert_awaited_once_with(config.name)
        assert config.name not in factory._desired_state
        assert config.name not in factory._restart_configs
        assert factory._restart_attempts.get(config.name, 0) == 0
        assert factory._total_failed_restarts.get(config.name, 0) == 0

    def test_persisted_lifecycle_outcome_invents_no_resting_state(self) -> None:
        """A resting unmanaged process receives neither live source nor terminal marker."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="unmanaged_outcome", tags=())
        source = factory._persisted_restart_source(config)

        factory._record_persisted_lifecycle_outcome(config, source)

        assert config.name not in factory._persisted_restart_sources
        assert config.name not in factory._terminal_no_restart_generation

    @pytest.mark.parametrize("same_generation", [True, False])
    def test_digestless_persisted_source_matches_by_generation(
        self,
        same_generation: bool,
    ) -> None:
        """Legacy digestless sources compare their effective config generation."""
        previous = _PersistedRestartSource(None, "generation-a")
        current = _PersistedRestartSource(
            None,
            "generation-a" if same_generation else "generation-b",
        )

        assert ProcessLauncherService._persisted_restart_source_matches(previous, current) is (
            same_generation
        )

    @pytest.mark.asyncio
    async def test_refresh_without_persisted_source_fails_closed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A watchdog config without its source fingerprint cannot be refreshed."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="missing_restart_source", tags=())
        loader = AsyncMock()
        monkeypatch.setattr(factory, "_load_current_persisted_snapshot", loader)

        with pytest.raises(RuntimeError, match="has no persisted restart source"):
            await factory._refresh_persisted_restart_config(config.name, config)

        loader.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("snapshot_kind", ["missing", "malformed", "disabled"])
    async def test_refresh_drops_unlaunchable_latest_setting(
        self,
        monkeypatch: pytest.MonkeyPatch,
        snapshot_kind: str,
    ) -> None:
        """Missing, malformed, and disabled rows release watchdog ownership."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name=f"refresh_{snapshot_kind}", tags=())
        _arm_watchdog(factory, config)
        factory._persisted_restart_sources[config.name] = factory._persisted_restart_source(config)
        if snapshot_kind == "missing":
            snapshot: _PersistedProcessSnapshot | None = None
        elif snapshot_kind == "malformed":
            snapshot = _PersistedProcessSnapshot("malformed", None)
        else:
            disabled = replace(config, enabled=False)
            snapshot = _PersistedProcessSnapshot('{"enabled": false}', disabled)
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=snapshot),
        )

        refreshed = await factory._refresh_persisted_restart_config(config.name, config)

        assert refreshed is None
        assert config.name not in factory._desired_state
        assert config.name not in factory._restart_configs
        assert config.name not in factory._persisted_restart_sources

    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_local", [False, True])
    async def test_refresh_classification_conflict_uses_conservative_ownership(
        self,
        monkeypatch: pytest.MonkeyPatch,
        is_local: bool,
    ) -> None:
        """A refresh conflict releases foreign state but preserves local failure."""
        factory = ProcessLauncherService(_settings_with_profile("api"))
        config = _watchdog_config(name=f"refresh_conflict_{is_local}", tags=())
        _arm_watchdog(factory, config)
        serialized = json.dumps({"enabled": True, "class": config.class_path})
        factory._persisted_restart_sources[config.name] = _PersistedRestartSource(
            process_configuration_digest(serialized),
            factory._config_generation(config),
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(serialized, config)),
        )
        monkeypatch.setattr(
            launcher_module,
            "_classify_effective_process_config",
            MagicMock(side_effect=StrategyScopeError("identity conflict")),
        )
        monkeypatch.setattr(
            launcher_module,
            "_with_effective_process_role_for_read",
            MagicMock(return_value=config),
        )
        monkeypatch.setattr(factory, "autostart_includes", MagicMock(return_value=is_local))

        if is_local:
            with pytest.raises(StrategyScopeError, match="identity conflict"):
                await factory._refresh_persisted_restart_config(config.name, config)
            assert factory._desired_state[config.name] is _DesiredState.RUNNING
        else:
            refreshed = await factory._refresh_persisted_restart_config(config.name, config)
            assert refreshed is None
            assert config.name not in factory._desired_state

    @pytest.mark.asyncio
    async def test_unchanged_non_strategy_refresh_retains_cached_launch_config(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An unchanged ordinary row avoids unnecessary launch preparation."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(name="unchanged_core_refresh", tags=())
        current = replace(cached)
        serialized = json.dumps({"revision": 1})
        source = _PersistedRestartSource(
            process_configuration_digest(serialized),
            factory._config_generation(cached),
        )
        factory._persisted_restart_sources[cached.name] = source
        classification = _core_process_classification()
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(serialized, current)),
        )
        monkeypatch.setattr(
            launcher_module,
            "_classify_effective_process_config",
            MagicMock(return_value=(current, classification)),
        )
        monkeypatch.setattr(factory, "autostart_includes", MagicMock(return_value=True))
        prepare = AsyncMock()
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare)

        refreshed = await factory._refresh_persisted_restart_config(cached.name, cached)

        assert refreshed is not None
        assert refreshed.launch_config is cached
        prepare.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unchanged_strategy_refresh_revalidates_scope_and_row(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An unchanged strategy revalidates grants and exact bytes before respawn."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        cached = _watchdog_config(
            name="unchanged_strategy_refresh",
            role=ProcessRoleEnum.STRATEGY,
            tags=("strategy",),
        )
        cached.parameters = {
            "operator_public_id": "operator-a",
            "wallet_public_id": "wallet-a",
        }
        current = replace(cached)
        prepared = replace(cached, mode=ProcessModeEnum.THREAD)
        serialized = json.dumps({"revision": 1})
        source = _PersistedRestartSource(
            process_configuration_digest(serialized),
            factory._config_generation(cached),
        )
        factory._persisted_restart_sources[cached.name] = source
        classification = StrategyProcessClassification(
            treat_as_strategy=True,
            parameters=cached.parameters,
            row_role=ProcessRoleEnum.STRATEGY,
            registry_role=None,
        )
        monkeypatch.setattr(
            factory,
            "_load_current_persisted_snapshot",
            AsyncMock(return_value=_PersistedProcessSnapshot(serialized, current)),
        )
        monkeypatch.setattr(
            factory,
            "_load_process_setting_value_by_name",
            AsyncMock(return_value=serialized),
        )
        monkeypatch.setattr(
            launcher_module,
            "_classify_effective_process_config",
            MagicMock(return_value=(current, classification)),
        )
        monkeypatch.setattr(factory, "autostart_includes", MagicMock(return_value=True))
        prepare = AsyncMock(return_value=prepared)
        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", prepare)

        refreshed = await factory._refresh_persisted_restart_config(cached.name, cached)

        assert refreshed is not None
        assert refreshed.launch_config is prepared
        prepare.assert_awaited_once()


class TestPhase3RManualStartBranchContracts:
    """Cover watchdog re-arm and exact manual-start attestation branches."""

    @pytest.mark.asyncio
    async def test_failed_manual_start_rearms_backoff_from_current_attempt(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A managed failed start schedules one delayed retry at the current budget."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="manual_rearm", tags=())
        _arm_watchdog(factory, config)
        factory._restart_attempts[config.name] = 3
        entered = asyncio.Event()

        async def _blocked_restart(name: str, delay: float) -> None:
            assert name == config.name
            assert delay == 12.5
            entered.set()
            await asyncio.Event().wait()

        delay = MagicMock(return_value=12.5)
        monkeypatch.setattr(launcher_module, "_compute_backoff_delay", delay)
        monkeypatch.setattr(factory, "_delayed_restart", _blocked_restart)

        factory._rearm_recovery_after_manual_start_failure(config.name)
        task = factory._restart_tasks[config.name]
        await asyncio.wait_for(entered.wait(), timeout=1.0)

        delay.assert_called_once_with(config.name, 3)
        assert task.done() is False
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_delayed_restart_stop_after_refresh_skips_spawn(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stop landing during refresh prevents the delayed spawn entirely."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="stop_after_refresh", tags=())
        _arm_watchdog(factory, config)

        async def _resolve(
            name: str,
            cached: ProcessConfigModel,
        ) -> tuple[ProcessConfigModel, None]:
            assert name == config.name
            assert cached is config
            factory._stop_request_generation[name] = 1
            return cached, None

        spawn = AsyncMock()
        monkeypatch.setattr(factory, "_resolve_delayed_restart_input", _resolve)
        monkeypatch.setattr(factory, "_spawn_delayed_restart", spawn)

        await factory._delayed_restart(config.name, 0.0)

        spawn.assert_not_awaited()
        assert factory._restart_attempts.get(config.name, 0) == 0
        assert factory._total_failed_restarts.get(config.name, 0) == 0

    @pytest.mark.asyncio
    async def test_manual_start_missing_matching_row_returns_changed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A missing exact row under the name lock aborts manual dispatch."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(name="manual_row_vanished", tags=())
        serialized = json.dumps({"class": config.class_path, "method": config.method})
        value_loader = AsyncMock(return_value=None)
        start_mock = AsyncMock()
        monkeypatch.setattr(factory, "_load_process_setting_value_by_name", value_loader)
        monkeypatch.setattr(factory, "_start_process_with_persisted_source", start_mock)

        result = await factory._start_loaded_process_by_name(
            config,
            _core_process_classification(),
            expected_configuration_digest=process_configuration_digest(serialized),
            persisted_source_config=config,
            observed_stop_generation=0,
        )

        assert result.status is StartProcessStatusEnum.ERROR
        assert "configuration changed after authorization" in result.message
        value_loader.assert_awaited_once_with(config.name)
        start_mock.assert_not_awaited()
        assert factory._restart_lock_for(config.name).locked() is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stop_during_prepare", [False, True])
    async def test_strategy_manual_revalidation_checks_post_scope_stop_fence(
        self,
        monkeypatch: pytest.MonkeyPatch,
        stop_during_prepare: bool,
    ) -> None:
        """Strategy scope revalidation returns exact bytes unless a stop wins."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        config = _watchdog_config(
            name=f"strategy_revalidate_{stop_during_prepare}",
            role=ProcessRoleEnum.STRATEGY,
            tags=("strategy",),
        )
        prepared = replace(config, mode=ProcessModeEnum.THREAD)
        serialized = json.dumps({"revision": 1})
        classification = StrategyProcessClassification(
            treat_as_strategy=True,
            parameters=config.parameters,
            row_role=ProcessRoleEnum.STRATEGY,
            registry_role=None,
        )

        async def _prepare(
            _config: ProcessConfigModel,
            _classification: StrategyProcessClassification,
        ) -> ProcessConfigModel:
            if stop_during_prepare:
                factory._stop_request_generation[config.name] = 1
            return prepared

        monkeypatch.setattr(factory, "_prepare_owned_config_for_start", _prepare)
        matcher = AsyncMock(return_value=serialized)
        monkeypatch.setattr(factory, "_load_matching_process_setting_value", matcher)

        async with factory._restart_lock_for(config.name):
            result = await factory._revalidate_manual_strategy_start_under_lock(
                config,
                classification,
                process_configuration_digest(serialized),
                0,
                serialized,
            )

        matcher.assert_awaited_once_with(
            config.name,
            process_configuration_digest(serialized),
        )
        if stop_during_prepare:
            assert isinstance(result, ProcessStartResult)
            assert "was stopped during start" in result.message
        else:
            assert result == (prepared, serialized)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "message_fragment"),
        [
            (StrategyScopeError("identity conflict"), "invalid runtime identity"),
            (ValueError("bad config"), "invalid persisted configuration"),
        ],
    )
    async def test_configured_start_controls_preparation_errors(
        self,
        monkeypatch: pytest.MonkeyPatch,
        error: Exception,
        message_fragment: str,
    ) -> None:
        """Preparation failures become controlled start results before dispatch."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        name = f"controlled_{error.__class__.__name__}"
        serialized = json.dumps(
            {
                "class": "test.Process",
                "method": "start",
                "mode": "thread",
                "enabled": True,
                "role": "core",
                "parameters": {},
            }
        )
        dispatch = AsyncMock()
        monkeypatch.setattr(
            factory, "_load_config_for_start_by_name", AsyncMock(return_value=serialized)
        )
        monkeypatch.setattr(
            factory,
            "_prepare_configured_process_for_attested_start",
            MagicMock(side_effect=error),
        )
        monkeypatch.setattr(factory, "_start_loaded_process_by_name", dispatch)

        result = await factory._start_configured_process_with_attestation(
            name,
            None,
            None,
            None,
            0,
        )

        assert result.status is StartProcessStatusEnum.ERROR
        assert message_fragment in result.message
        dispatch.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_final_start_attestation_rejects_classification_drift(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A final strategy-classification mismatch blocks an otherwise exact row."""
        factory = ProcessLauncherService(_settings_with_profile("all"))
        name = "classification_drift"
        serialized = json.dumps(
            {
                "class": "test.Process",
                "method": "start",
                "mode": "thread",
                "enabled": True,
                "role": "core",
                "parameters": {},
            }
        )
        config = ProcessConfigModel(
            name=name,
            enabled=True,
            mode=ProcessModeEnum.THREAD,
            class_path="test.Process",
            method="start",
            parameters={},
            role=ProcessRoleEnum.CORE,
        )
        classification = _core_process_classification()
        expected = ProcessStartAttestation(
            exists=True,
            configuration_digest=process_configuration_digest(serialized),
            treat_as_strategy=True,
            class_path=config.class_path,
            method=config.method,
            template=config.template,
        )
        dispatch = AsyncMock()
        monkeypatch.setattr(
            factory, "_load_config_for_start_by_name", AsyncMock(return_value=serialized)
        )
        monkeypatch.setattr(
            factory,
            "_prepare_configured_process_for_attested_start",
            MagicMock(return_value=(config, classification)),
        )
        monkeypatch.setattr(factory, "_start_loaded_process_by_name", dispatch)

        result = await factory._start_configured_process_with_attestation(
            name,
            None,
            None,
            expected,
            0,
        )

        assert result.status is StartProcessStatusEnum.ERROR
        assert "configuration changed after authorization" in result.message
        dispatch.assert_not_awaited()
