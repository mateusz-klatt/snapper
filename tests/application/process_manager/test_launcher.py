"""Tests for ProcessLauncherService core functionality."""

import asyncio
import contextlib
import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.config_resolver import resolve_mode
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import ProcessStopResult
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.launcher import _PersistedRestartRefresh
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.models import SpawnerStatusSnapshot
from snapper.application.process_manager.strategy_scope import StrategyProcessClassification
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryCatalog
from snapper.config.app import AppSettings
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.core.types import StopProcessStatusEnum
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ProcessConfiguredEventData
from snapper.messaging.schemas.data import ProcessRunEventData
from snapper.messaging.schemas.data import ProcessSummaryEventData
from snapper.messaging.schemas.data import StrategyListEventData
from snapper.messaging.topics.validation import validate_topic


class DummySettings(SimpleNamespace):
    """Simple namespace settings stub for testing."""

    db_url: str = "sqlite:///:memory:"


class DummyProcess:
    """Async process stub that returns immediately."""

    async def start(self) -> str:
        """Async start method that completes quickly."""
        await asyncio.sleep(0)
        return "done"


@pytest.mark.asyncio
async def test_import_class_prefers_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify import_class prefers registry over dynamic import.

    Given: Process registered in process registry,
    When: import_class is called with process name,
    Then: Class from registry is returned.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    monkeypatch.setattr(
        "snapper.application.process_manager.config_resolver.get_registered_processes",
        lambda: {
            "foo": ProcessRegistryEntry(
                class_ref=DummyProcess,
                class_path="test.DummyProcess",
                method="start",
                description="Test process",
                priority=10,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=False,
                mode="thread",
            )
        },
    )
    cls = launcher.import_class("ignored.path.DummyProcess", process_name="foo")
    assert cls is DummyProcess


def test_import_class_raises_on_missing() -> None:
    """Verify import_class raises ImportError for missing module.

    Given: Non-existent module path,
    When: import_class is called,
    Then: ImportError is raised.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    with pytest.raises(ImportError):
        launcher.import_class("not_a_module.Class")


@pytest.mark.asyncio
async def test_start_process_handles_run_record_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify start_process continues when run record creation fails.

    Given: _create_process_run_record raises ValueError,
    When: start_process is called,
    Then: Process starts successfully despite DB error.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    launcher._create_process_run_record = AsyncMock(side_effect=ValueError("fail"))
    launcher._update_process_run_record = AsyncMock()
    launcher._finalize_process_run = AsyncMock()
    launcher.import_class = lambda path, name=None, template=None: DummyProcess
    launcher._register_task_completion = (
        lambda name, task, run_public_id=None, launch_generation=None: None
    )
    config = ProcessConfigModel(
        name="dummy",
        enabled=True,
        mode="thread",
        class_path="dummy.path.DummyProcess",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_schema=None,
    )
    await launcher.start_process(config)
    assert "dummy" in launcher.process_tasks
    assert "dummy" in launcher.started_processes
    assert launcher.process_lifecycles["dummy"] == ProcessLifecycleEnum.LONG_RUNNING


class AsyncDummyProcess:
    """Async process stub that returns None."""

    async def start(self) -> None:
        """Async start method that returns None."""
        return None


@pytest.mark.asyncio
async def test_start_process_rejects_invalid_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify start_process raises ValueError for invalid mode.

    Given: Process config with mode='worker' (not a valid ProcessMode),
    When: start_process is called,
    Then: ValueError is raised with descriptive message.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    launcher._create_process_run_record = AsyncMock()
    launcher._update_process_run_record = AsyncMock()
    launcher._finalize_process_run = AsyncMock()
    launcher._register_task_completion = (
        lambda name, task, run_public_id=None, launch_generation=None: None
    )
    launcher.import_class = lambda path, name=None, template=None: AsyncDummyProcess
    config = ProcessConfigModel(
        name="async_proc",
        enabled=True,
        mode="worker",
        class_path="dummy.path.AsyncDummyProcess",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_schema=None,
    )
    with pytest.raises(ValueError, match="Invalid mode 'worker'"):
        await launcher.start_process(config)


class StopRaises:
    """Process stub whose stop method raises RuntimeError."""

    def stop(self) -> None:
        """Raise RuntimeError when called."""
        raise RuntimeError("stop failed")


@pytest.mark.asyncio
async def test_stop_all_processes_handles_stop_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify stop_all_processes continues when stop() raises error.

    Given: Process with stop method that raises RuntimeError,
    When: stop_all_processes is called,
    Then: Process is cleaned up despite error.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    launcher.started_processes["proc"] = StopRaises()
    launcher.process_roles["proc"] = ProcessRoleEnum.CORE
    launcher.process_lifecycles["proc"] = ProcessLifecycleEnum.LONG_RUNNING
    launcher.process_tasks["task"] = asyncio.create_task(asyncio.sleep(0.1))
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
    )
    await launcher.stop_all_processes()
    assert launcher.started_processes == {}
    assert launcher.process_tasks == {}
    assert launcher.expected_terminations == set()


@pytest.mark.asyncio
async def test_register_task_completion_handles_closed_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _register_task_completion handles closed event loop.

    Given: Event loop that raises RuntimeError on access,
    When: _register_task_completion is called,
    Then: No exception propagates.
    """
    launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
    task = asyncio.create_task(asyncio.sleep(0))
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.asyncio.get_running_loop",
        lambda: (_ for _ in ()).throw(RuntimeError("loop closed")),
    )
    launcher._register_task_completion("dummy", task)
    await task


class TestStartProcessByNameNoSetting:
    """Tests for start_process_by_name when setting is missing."""

    @pytest.mark.asyncio
    async def test_start_process_by_name_one_shot_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Test one-shot process starts without persisting config.

        Given: Process config exists with one_shot lifecycle.
        When: start_process_by_name is called.
        Then: Process starts successfully without DB config writes.
        """
        launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
        launcher.start_process = AsyncMock()
        launcher._start_native_process_monitoring = MagicMock()
        initial_config = {
            "class": "dummy.path.DummyProcess",
            "method": "start",
            "enabled": True,
            "mode": "thread",
            "parameters": {},
            "lifecycle": "one_shot",
            "role": "core",
        }
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(initial_config)
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_context = AsyncMock()
        mock_context.__aenter__ = AsyncMock(return_value=mock_session)
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_context
        registry = {
            "test_proc": ProcessRegistryEntry(
                class_ref=DummyProcess,
                class_path="dummy.path.DummyProcess",
                method="start",
                description="Test process",
                priority=10,
                lifecycle=ProcessLifecycleEnum.ONE_SHOT,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=False,
                mode="thread",
            )
        }
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes",
            lambda: registry,
        )
        with patch(
            "snapper.application.process_manager.launcher.get_repository",
            return_value=mock_repo,
        ):
            result = await launcher.start_process_by_name("test_proc")
        assert result.status == "success"
        assert "executed successfully" in result.message


class TestSyncRegistryTagsNotIterable:
    """Tests for sync_registry with non-iterable tags."""

    @pytest.mark.asyncio
    async def test_sync_registry_tags_as_string_skips_tags_block(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Test sync handles tags as string gracefully.

        Given: Registry entry with tags as a single string (not iterable).
        When: sync_registry_to_database is called.
        Then: Tags block is skipped, no error raised.
        """
        launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
        existing_config = {
            "name": "test_proc",
            "lifecycle": "long_running",
            "role": "core",
            "parameters": {"key": "value"},
        }
        mock_class = MagicMock()
        mock_class.get_default_parameters.return_value = {}
        registry = {
            "test_proc": ProcessRegistryEntry(
                class_ref=mock_class,
                class_path="test.TestProc",
                method="start",
                description="Test process",
                priority=10,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=("not_a_list",),
                parameters_model=None,
                parameters_schema=None,
                enabled=False,
                mode="thread",
            )
        }
        monkeypatch.setattr(
            "snapper.application.process_manager.registry_syncer.get_registered_processes",
            lambda: registry,
        )
        mock_setting = MagicMock()
        mock_setting.value = json.dumps(existing_config)
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_setting
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_context = AsyncMock()
        mock_context.__aenter__ = AsyncMock(return_value=mock_session)
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_context
        with patch(
            "snapper.application.process_manager.registry_syncer.get_repository",
            return_value=mock_repo,
        ):
            await launcher.sync_registry_to_database()

    async def test_sync_registry_skips_process_that_fails_to_serialize(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A non-serializable default is logged and skipped, sync continues.

        Given: Two new processes, the first returning a datetime default
            (not JSON-serializable, since the syncer json.dumps the config).
        When: sync_registry_to_database runs.
        Then: The failing process does not abort the sync and the second
            valid process is still reached (fault isolation per process).
        """
        launcher: Any = ProcessLauncherService(settings=cast(Any, DummySettings()))
        bad_class = MagicMock()
        bad_class.get_default_parameters.return_value = {"start": datetime(2024, 1, 1, tzinfo=UTC)}
        good_class = MagicMock()
        good_class.get_default_parameters.return_value = {"symbols": ["BTC-USD"]}

        def _entry(class_ref: MagicMock) -> ProcessRegistryEntry:
            return ProcessRegistryEntry(
                class_ref=class_ref,
                class_path="test.Proc",
                method="start",
                description="Test process",
                priority=10,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=False,
                mode="thread",
            )

        registry = {"bad_proc": _entry(bad_class), "good_proc": _entry(good_class)}
        monkeypatch.setattr(
            "snapper.application.process_manager.registry_syncer.get_registered_processes",
            lambda: registry,
        )
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session = AsyncMock(add=MagicMock())
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_context = AsyncMock()
        mock_context.__aenter__ = AsyncMock(return_value=mock_session)
        mock_context.__aexit__ = AsyncMock(return_value=None)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_context
        with patch(
            "snapper.application.process_manager.registry_syncer.get_repository",
            return_value=mock_repo,
        ):
            await launcher.sync_registry_to_database()
        assert good_class.get_default_parameters.called


@dataclass
class _DummySettingsService:
    """Stub settings service that returns defaults."""

    def get_setting(self, key: str, default: Any) -> Any:
        """Return default value for any key."""
        return default


def _create_settings() -> AppSettings:
    """Create AppSettings instance with stub dependencies."""
    bootstrap = BootstrapSettingsLoader()
    return AppSettings(bootstrap, _DummySettingsService())


def _stub_run_tracking(launcher: ProcessLauncherService) -> None:
    """Replace run tracking methods with async mocks."""
    cast(Any, launcher)._create_process_run_record = AsyncMock(return_value="test-run-id")
    cast(Any, launcher)._update_process_run_record = AsyncMock(return_value=None)
    cast(Any, launcher)._finalize_process_run = AsyncMock(return_value=None)


@pytest.fixture
def settings() -> AppSettings:
    """Provide AppSettings instance for process launcher tests."""
    return _create_settings()


@pytest.fixture
def launcher(settings: AppSettings) -> ProcessLauncherService:
    """Provide ProcessLauncherService instance for tests."""
    return ProcessLauncherService(settings)


class TestProcessLauncherServiceInit:
    """Tests for ProcessLauncherService initialization."""

    def test_init_creates_empty_tracking_dicts(self, settings: AppSettings) -> None:
        """Verify init creates empty tracking dictionaries.

        Given: Valid AppSettings,
        When: ProcessLauncherService is instantiated,
        Then: All tracking dicts are empty.
        """
        service = ProcessLauncherService(settings)
        assert service.started_processes == {}
        assert service.process_tasks == {}
        assert service.process_lifecycles == {}
        assert service.process_roles == {}
        assert service.active_runs == {}
        assert service.active_run_started_at == {}
        assert service.expected_terminations == set()
        assert service._msg_publisher is None

    def test_init_creates_spawner(self, settings: AppSettings) -> None:
        """Verify init creates ProcessSpawnerService instance.

        Given: Valid AppSettings,
        When: ProcessLauncherService is instantiated,
        Then: Spawner attribute is initialized.
        """
        service = ProcessLauncherService(settings)
        assert service.spawner is not None


class TestImportClass:
    """Tests for import_class method."""

    def test_import_class_from_registry(self, launcher: ProcessLauncherService) -> None:
        """Test class import from process registry.

        Given: Process registered with class reference.
        When: import_class is called with process name.
        Then: Class from registry is returned.
        """

        class MockProcessClass:
            pass

        with patch(
            "snapper.application.process_manager.config_resolver.get_registered_processes"
        ) as mock_registry:
            mock_registry.return_value = {
                "test_process": ProcessRegistryEntry(
                    class_ref=MockProcessClass,
                    class_path="some.module.MockProcessClass",
                    method="start",
                    description="Mock process",
                    priority=10,
                    lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                    role=ProcessRoleEnum.CORE,
                    tags=(),
                    parameters_model=None,
                    parameters_schema=None,
                    enabled=False,
                    mode="thread",
                )
            }
            result = launcher.import_class("some.module.MockProcessClass", "test_process")
            assert result is MockProcessClass

    def test_import_class_not_a_class_raises_type_error(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test TypeError raised for non-class registry entry.

        Given: Registry entry with string instead of class.
        When: import_class is called.
        Then: TypeError is raised.
        """
        with patch(
            "snapper.application.process_manager.config_resolver.get_registered_processes"
        ) as mock_registry:
            mock_registry.return_value = {
                "test_process": ProcessRegistryEntry(
                    class_ref=cast(Any, "not_a_class"),
                    class_path="some.path",
                    method="start",
                    description="Invalid process",
                    priority=10,
                    lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                    role=ProcessRoleEnum.CORE,
                    tags=(),
                    parameters_model=None,
                    parameters_schema=None,
                    enabled=False,
                    mode="thread",
                )
            }
            with pytest.raises(TypeError, match="is not a class"):
                launcher.import_class("some.path", "test_process")

    def test_import_class_fallback_to_importlib(self, launcher: ProcessLauncherService) -> None:
        """Test fallback to importlib when not in registry.

        Given: Empty process registry.
        When: import_class is called with valid module path.
        Then: Class is imported via importlib.
        """
        with patch(
            "snapper.application.process_manager.launcher.get_registered_processes"
        ) as mock_registry:
            mock_registry.return_value = {}
            result = launcher.import_class(
                "snapper.application.process_manager.launcher.ProcessLauncherService"
            )
            assert result is ProcessLauncherService

    def test_import_class_invalid_path_raises_import_error(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test ImportError for nonexistent module.

        Given: Invalid module path.
        When: import_class is called.
        Then: ImportError is raised.
        """
        with patch(
            "snapper.application.process_manager.launcher.get_registered_processes"
        ) as mock_registry:
            mock_registry.return_value = {}
            with pytest.raises(ImportError, match="Failed to import class"):
                launcher.import_class("nonexistent.module.Class", "test")

    def test_import_class_non_class_attribute_raises_type_error(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test TypeError for non-class module attribute.

        Given: Module path pointing to non-class attribute.
        When: import_class is called.
        Then: TypeError is raised.
        """
        with patch(
            "snapper.application.process_manager.launcher.get_registered_processes"
        ) as mock_registry:
            mock_registry.return_value = {}
            with pytest.raises(TypeError, match="is not a class"):
                launcher.import_class("snapper.application.process_manager.launcher.logger")


class TestStartProcess:
    """Tests for start_process method."""

    @pytest.mark.asyncio
    async def test_start_process_mode_process_spawns_subprocess(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test process mode spawns subprocess.

        Given: Config with mode='process'.
        When: start_process is called.
        Then: Spawner creates subprocess and process is tracked.
        """
        config = ProcessConfigModel(
            name="test_subprocess",
            enabled=True,
            mode="process",
            class_path="some.module.TestClass",
            method="run",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
        )
        mock_process_info = MagicMock(spec=ProcessInstanceInfo)
        mock_process_info.pid = 12345
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher.spawner, "spawn") as mock_spawn,
        ):
            mock_create_run.return_value = str(uuid4())
            mock_spawn.return_value = mock_process_info
            await launcher.start_process(config)
            mock_spawn.assert_called_once_with(
                name="test_subprocess",
                class_path="some.module.TestClass",
                method="run",
                parameters={},
                template_name=None,
                role=ProcessRoleEnum.CORE,
            )
            assert launcher.started_processes["test_subprocess"] is mock_process_info

    @pytest.mark.asyncio
    async def test_start_process_async_method_creates_task(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test async method creates asyncio task.

        Given: Config with async method in thread mode.
        When: start_process is called.
        Then: Asyncio task is created and process tracked.
        """

        class AsyncProcess:
            async def start(self) -> None:
                await asyncio.sleep(10)

        config = ProcessConfigModel(
            name="async_process",
            enabled=True,
            mode="thread",
            class_path="test.AsyncProcess",
            method="start",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
        )
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher, "import_class") as mock_import,
            patch.object(launcher, "_finalize_process_run", new_callable=AsyncMock),
        ):
            mock_create_run.return_value = str(uuid4())
            mock_import.return_value = AsyncProcess
            await launcher.start_process(config)
            assert "async_process" in launcher.process_tasks
            assert "async_process" in launcher.started_processes
            task = launcher.process_tasks["async_process"]
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await asyncio.sleep(0)

    @pytest.mark.asyncio
    async def test_start_process_sync_method_runs_in_executor(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test sync method runs in thread executor.

        Given: Config with synchronous method.
        When: start_process is called.
        Then: Method executes in executor and completes.
        """
        executed: list[bool] = []

        async def run_in_executor(_executor: object, method: object) -> None:
            if callable(method):
                method()

        class SyncProcess:
            def start(self) -> None:
                executed.append(True)

        config = ProcessConfigModel(
            name="sync_process",
            enabled=True,
            mode="thread",
            class_path="test.SyncProcess",
            method="start",
            parameters={},
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.CORE,
        )
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher, "import_class") as mock_import,
            patch.object(launcher, "_finalize_process_run", new_callable=AsyncMock),
            patch(
                "snapper.application.process_manager.launcher.asyncio.get_event_loop"
            ) as mock_loop,
        ):
            mock_create_run.return_value = str(uuid4())
            mock_import.return_value = SyncProcess
            mock_loop.return_value.run_in_executor = AsyncMock(side_effect=run_in_executor)
            await launcher.start_process(config)
            assert executed == [True]

    @pytest.mark.asyncio
    async def test_start_process_exception_cleans_up_tracking(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test exception during start cleans up tracking.

        Given: Config with module that fails to import.
        When: start_process is called.
        Then: ImportError raised and tracking dicts cleaned up.
        """
        config = ProcessConfigModel(
            name="failing_process",
            enabled=True,
            mode="thread",
            class_path="test.FailingProcess",
            method="start",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
        )
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher, "import_class") as mock_import,
            patch.object(launcher, "_update_process_run_record", new_callable=AsyncMock),
        ):
            mock_create_run.return_value = str(uuid4())
            mock_import.side_effect = ImportError("Module not found")
            with pytest.raises(ImportError):
                await launcher.start_process(config)
            assert "failing_process" not in launcher.started_processes
            assert "failing_process" not in launcher.process_tasks
            assert "failing_process" not in launcher.process_lifecycles

    @pytest.mark.asyncio
    async def test_start_process_one_shot_cleans_up_after_completion(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test one-shot process cleans up after completion.

        Given: Config with one-shot lifecycle.
        When: start_process is called and completes.
        Then: Process run is finalized.
        """

        async def run_in_executor(_executor: object, method: object) -> None:
            if callable(method):
                method()

        class OneShotProcess:
            def run(self) -> None:
                """No-op run for OneShotProcess test stub."""
                pass

        config = ProcessConfigModel(
            name="oneshot",
            enabled=True,
            mode="thread",
            class_path="test.OneShotProcess",
            method="run",
            parameters={},
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.CORE,
        )
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher, "import_class") as mock_import,
            patch.object(
                launcher, "_finalize_process_run", new_callable=AsyncMock
            ) as mock_finalize,
            patch(
                "snapper.application.process_manager.launcher.asyncio.get_event_loop"
            ) as mock_loop,
        ):
            mock_create_run.return_value = str(uuid4())
            mock_import.return_value = OneShotProcess
            mock_loop.return_value.run_in_executor = AsyncMock(side_effect=run_in_executor)
            await launcher.start_process(config)
            mock_finalize.assert_called()

    @pytest.mark.asyncio
    async def test_start_process_run_record_creation_failure_continues(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test process starts even if run record creation fails.

        Given: Run record creation raises exception.
        When: start_process is called.
        Then: Process starts despite DB error.
        """

        async def run_in_executor(_executor: object, method: object) -> None:
            if callable(method):
                method()

        class SimpleProcess:
            def start(self) -> None:
                """No-op start for SimpleProcess test stub."""
                pass

        config = ProcessConfigModel(
            name="simple_process",
            enabled=True,
            mode="thread",
            class_path="test.SimpleProcess",
            method="start",
            parameters={},
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.CORE,
        )
        with (
            patch.object(
                launcher, "_create_process_run_record", new_callable=AsyncMock
            ) as mock_create_run,
            patch.object(launcher, "import_class") as mock_import,
            patch.object(launcher, "_finalize_process_run", new_callable=AsyncMock),
            patch(
                "snapper.application.process_manager.launcher.asyncio.get_event_loop"
            ) as mock_loop,
        ):
            mock_create_run.side_effect = Exception("DB error")
            mock_import.return_value = SimpleProcess
            mock_loop.return_value.run_in_executor = AsyncMock(side_effect=run_in_executor)
            await launcher.start_process(config)


class TestStopAllProcesses:
    """Tests for stop_all_processes method."""

    @pytest.mark.asyncio
    async def test_stop_all_processes_stops_native_processes(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test native processes are stopped.

        Given: Native process in started_processes.
        When: stop_all_processes is called.
        Then: Process stop method is called.
        """
        mock_proc_info = MagicMock(spec=ProcessInstanceInfo)
        mock_proc_info.pid = 1234
        mock_proc_info.stop = AsyncMock()
        launcher.started_processes["native_proc"] = mock_proc_info
        launcher.process_lifecycles["native_proc"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.process_roles["native_proc"] = ProcessRoleEnum.CORE
        await launcher.stop_all_processes()
        mock_proc_info.stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_stop_all_processes_calls_stop_method(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test stop method is called on stoppable processes.

        Given: Process with sync stop method.
        When: stop_all_processes is called.
        Then: Stop method called and process removed.
        """

        class StoppableProcess:
            def __init__(self) -> None:
                self.stopped = False

            def stop(self) -> None:
                self.stopped = True

        process = StoppableProcess()
        launcher.started_processes["stoppable"] = process
        launcher.process_lifecycles["stoppable"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.process_roles["stoppable"] = ProcessRoleEnum.CORE
        await launcher.stop_all_processes()
        assert process.stopped is True
        assert launcher.started_processes == {}

    @pytest.mark.asyncio
    async def test_stop_all_processes_async_stop_method(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test async stop method is awaited.

        Given: Process with async stop method.
        When: stop_all_processes is called.
        Then: Stop method awaited and process stopped.
        """

        class AsyncStoppableProcess:
            def __init__(self) -> None:
                self.stopped = False

            async def stop(self) -> None:
                self.stopped = True

        process = AsyncStoppableProcess()
        launcher.started_processes["async_stoppable"] = process
        launcher.process_lifecycles["async_stoppable"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.process_roles["async_stoppable"] = ProcessRoleEnum.CORE
        await launcher.stop_all_processes()
        assert process.stopped is True

    @pytest.mark.asyncio
    async def test_stop_all_processes_error_handling(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test error during stop is handled gracefully.

        Given: Process whose stop raises RuntimeError.
        When: stop_all_processes is called.
        Then: Error suppressed and process cleaned up.
        """

        class FailingStopProcess:
            def stop(self) -> None:
                raise RuntimeError("Stop failed")

        process = FailingStopProcess()
        launcher.started_processes["failing"] = process
        launcher.process_lifecycles["failing"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.process_roles["failing"] = ProcessRoleEnum.CORE
        await launcher.stop_all_processes()
        assert launcher.started_processes == {}


class TestGetProcessConfigs:
    """Tests for get_process_configs method."""

    @pytest.mark.asyncio
    async def test_get_process_configs_parses_json(self, launcher: ProcessLauncherService) -> None:
        """Test JSON settings are parsed to config models.

        Given: Database with process setting as JSON.
        When: get_process_configs is called.
        Then: ProcessConfigModel created from JSON.
        """
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.TestClass",
                "method": "start",
                "parameters": {},
                "lifecycle": "long-running",
                "role": "core",
            }
        )
        with patch(
            "snapper.application.process_manager.config_resolver.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_setting]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch(
                "snapper.application.process_manager.config_resolver.get_registered_processes"
            ) as mock_registry:
                mock_registry.return_value = {}
                configs = await launcher.get_process_configs()
                assert len(configs) == 1
                assert configs[0].name == "test"
                assert configs[0].enabled is True

    @pytest.mark.asyncio
    async def test_get_process_configs_invalid_json_logged(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test invalid JSON settings are skipped.

        Given: Database with invalid JSON setting.
        When: get_process_configs is called.
        Then: Invalid config skipped, empty list returned.
        """
        mock_setting = MagicMock()
        mock_setting.key = "process_invalid"
        mock_setting.value = "not valid json {"
        with patch(
            "snapper.application.process_manager.config_resolver.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_setting]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch(
                "snapper.application.process_manager.config_resolver.get_registered_processes"
            ) as mock_registry:
                mock_registry.return_value = {}
                configs = await launcher.get_process_configs()
                assert len(configs) == 0

    @pytest.mark.asyncio
    async def test_get_process_configs_unknown_lifecycle_defaults(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test unknown lifecycle defaults to LONG_RUNNING.

        Given: Config with unrecognized lifecycle value.
        When: get_process_configs is called.
        Then: Lifecycle defaults to LONG_RUNNING.
        """
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.TestClass",
                "method": "start",
                "lifecycle": "unknown_lifecycle",
                "role": "core",
            }
        )
        with patch(
            "snapper.application.process_manager.config_resolver.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_setting]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch(
                "snapper.application.process_manager.config_resolver.get_registered_processes"
            ) as mock_registry:
                mock_registry.return_value = {}
                configs = await launcher.get_process_configs()
                assert len(configs) == 1
                assert configs[0].lifecycle == ProcessLifecycleEnum.LONG_RUNNING

    @pytest.mark.asyncio
    async def test_get_process_configs_unknown_role_defaults(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test unknown role defaults to CORE.

        Given: Config with unrecognized role value.
        When: get_process_configs is called.
        Then: Role defaults to CORE.
        """
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.TestClass",
                "method": "start",
                "lifecycle": "long-running",
                "role": "unknown_role",
            }
        )
        with patch(
            "snapper.application.process_manager.config_resolver.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_setting]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch(
                "snapper.application.process_manager.config_resolver.get_registered_processes"
            ) as mock_registry:
                mock_registry.return_value = {}
                configs = await launcher.get_process_configs()
                assert len(configs) == 1
                assert configs[0].role == ProcessRoleEnum.CORE

    @pytest.mark.asyncio
    async def test_get_process_configs_uses_metadata_parameters_schema(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test parameters_schema from registry metadata is used.

        Given: Config with non-iterable tags and registry metadata.
        When: get_process_configs is called.
        Then: Schema from metadata used, invalid tags ignored.
        """
        mock_setting = MagicMock()
        mock_setting.key = "process_test"
        mock_setting.value = json.dumps(
            {
                "enabled": True,
                "mode": "thread",
                "class": "test.TestClass",
                "method": "start",
                "lifecycle": "long-running",
                "role": "core",
                "tags": "oops-not-iterable",
                "parameters_schema": None,
            }
        )
        metadata = {
            "test": ProcessRegistryEntry(
                class_ref=cast(Any, type),
                class_path="test.TestClass",
                method="start",
                description="Test",
                priority=1,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=("meta_tag",),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=False,
                mode="thread",
            )
        }
        with patch(
            "snapper.application.process_manager.config_resolver.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_setting]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch(
                "snapper.application.process_manager.config_resolver.get_registered_processes"
            ) as mock_registry:
                mock_registry.return_value = metadata
                configs = await launcher.get_process_configs()
                assert len(configs) == 1
                assert configs[0].tags == ()
                assert configs[0].parameters_schema == {"type": "object"}


class TestProcessRunRecords:
    """Tests for process run record management."""

    @pytest.mark.asyncio
    async def test_create_process_run_record(self, launcher: ProcessLauncherService) -> None:
        """Test process run record is created in database.

        Given: Valid process configuration.
        When: _create_process_run_record is called.
        Then: Record added to database and run_id returned.
        """
        config = ProcessConfigModel(
            name="test_process",
            enabled=True,
            mode="thread",
            class_path="test.TestClass",
            method="start",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=("tag1", "tag2"),
        )
        with patch(
            "snapper.application.process_manager.run_recorder.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = MagicMock()
            mock_session.commit = AsyncMock()
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            run_id = await launcher._create_process_run_record(config, {"mode": "thread"})
            assert run_id is not None
            mock_session.add.assert_called_once()
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_process_run_record_not_found(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test update handles missing run record gracefully.

        Given: Non-existent run_id.
        When: _update_process_run_record is called.
        Then: No exception raised, operation completes.
        """
        with patch(
            "snapper.application.process_manager.run_recorder.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalar_one_or_none.return_value = None
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            await launcher._update_process_run_record(
                "nonexistent-run-id",
                ProcessRunStatusEnum.FAILED,
                error="Test error",
            )

    @pytest.mark.asyncio
    async def test_update_process_run_record_with_result(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test run record close+insert with result.

        Given: Existing run record in database.
        When: _update_process_run_record is called with result.
        Then: Old row closed via UPDATE, new row added via session.add.
        """
        mock_run = MagicMock()
        mock_run.public_id = "test-run-id"
        mock_run.process_name = "test-proc"
        mock_run.role = "worker"
        mock_run.lifecycle = "transient"
        mock_run.parameters = None
        mock_run.result = None
        mock_run.error = None
        mock_run.tags = []
        mock_run.started_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_run.id = 10
        with patch(
            "snapper.application.process_manager.run_recorder.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_session.add = MagicMock()
            mock_result = MagicMock()
            mock_result.scalar_one_or_none.return_value = mock_run
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            await launcher._update_process_run_record(
                "test-run-id",
                ProcessRunStatusEnum.SUCCEEDED,
                result={"output": "success"},
            )
            assert mock_session.execute.call_count == 2
            mock_session.add.assert_called_once()
            mock_session.commit.assert_called_once()


class TestStartProcessByName:
    """Tests for start_process_by_name method."""

    @pytest.mark.asyncio
    async def test_start_process_by_name_already_running(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test starting already running process returns status.

        Given: Process already in started_processes.
        When: start_process_by_name is called.
        Then: Returns already_running status.
        """
        launcher.started_processes["running_process"] = MagicMock()
        result = await launcher.start_process_by_name("running_process")
        assert result.status == "already_running"

    @pytest.mark.asyncio
    async def test_start_process_by_name_not_found(self, launcher: ProcessLauncherService) -> None:
        """Test starting nonexistent process returns error.

        Given: No process config in database.
        When: start_process_by_name is called.
        Then: Returns error status with not found message.
        """
        with patch("snapper.application.process_manager.launcher.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalar_one_or_none.return_value = None
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            result = await launcher.start_process_by_name("nonexistent")
            assert result.status == "error"
            assert "not found" in result.message


class TestStopProcessByName:
    """Tests for stop_process_by_name method."""

    @pytest.mark.asyncio
    async def test_stop_process_by_name_not_running(self, launcher: ProcessLauncherService) -> None:
        """Test stopping non-running process returns status.

        Given: Process not in started_processes.
        When: stop_process_by_name is called.
        Then: Returns not_running status.
        """
        result = await launcher.stop_process_by_name("not_running")
        assert result.status == "not_running"

    @pytest.mark.asyncio
    async def test_stop_process_by_name_cancels_task(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test stopping process cancels its asyncio task.

        Given: Running process with associated task.
        When: stop_process_by_name is called.
        Then: Task cancelled, success status returned.
        """

        async def long_running() -> None:
            await asyncio.sleep(100)

        task = asyncio.create_task(long_running())
        mock_instance = MagicMock()
        mock_instance.stop = AsyncMock()
        launcher.started_processes["task_process"] = mock_instance
        launcher.process_tasks["task_process"] = task
        launcher.process_lifecycles["task_process"] = ProcessLifecycleEnum.LONG_RUNNING
        with patch("snapper.application.process_manager.launcher.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_session.add = MagicMock()
            mock_result = MagicMock()
            mock_setting = MagicMock()
            mock_setting.value = json.dumps({"enabled": True})
            mock_result.scalar_one_or_none.return_value = mock_setting
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            with patch.object(launcher, "_finalize_process_run", new_callable=AsyncMock):
                result = await launcher.stop_process_by_name("task_process")
            assert result.status == "success"
            assert task.cancelled()

    @pytest.mark.asyncio
    async def test_stop_process_by_name_native_process(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test stopping native subprocess.

        Given: Native process with ProcessInstanceInfo.
        When: stop_process_by_name is called.
        Then: Process stop method called, success returned.
        """
        mock_proc_info = MagicMock(spec=ProcessInstanceInfo)
        mock_proc_info.pid = 1234
        mock_proc_info.stop = AsyncMock()
        launcher.started_processes["native"] = mock_proc_info
        launcher.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
        with (
            patch("snapper.application.process_manager.launcher.get_repository") as mock_get_repo,
            patch.object(launcher, "_finalize_process_run", new_callable=AsyncMock),
        ):
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_session.add = MagicMock()
            mock_result = MagicMock()
            mock_setting = MagicMock()
            mock_setting.value = json.dumps({"enabled": True})
            mock_result.scalar_one_or_none.return_value = mock_setting
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            result = await launcher.stop_process_by_name("native")
            assert result.status == "success"
            mock_proc_info.stop.assert_called_once()


class TestGetProcessStatus:
    """Tests for get_process_status method."""

    @pytest.mark.asyncio
    async def test_get_process_status_running(self, launcher: ProcessLauncherService) -> None:
        """Test status for running process.

        Given: Process in started_processes dict.
        When: get_process_status is called.
        Then: Returns status with running=True and run_id.
        """
        launcher.started_processes["running"] = MagicMock()
        launcher.process_roles["running"] = ProcessRoleEnum.CORE
        launcher.process_lifecycles["running"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.active_runs["running"] = "test-run-id"
        status = await launcher.get_process_status("running")
        assert status.name == "running"
        assert status.running is True
        assert status.active_public_id == "test-run-id"

    @pytest.mark.asyncio
    async def test_get_process_status_not_running(self, launcher: ProcessLauncherService) -> None:
        """Test status for non-running process.

        Given: Process not in started_processes.
        When: get_process_status is called.
        Then: Returns status with running=False.
        """
        status = await launcher.get_process_status("not_running")
        assert status.name == "not_running"
        assert status.running is False

    @pytest.mark.asyncio
    async def test_get_process_status_with_details(self, launcher: ProcessLauncherService) -> None:
        """Test status includes process details.

        Given: Process with get_status method.
        When: get_process_status is called.
        Then: Returns status with details from process.
        """

        class ProcessWithStatus:
            def get_status(self) -> dict[str, Any]:
                return {"connections": 5, "messages": 100}

        process = ProcessWithStatus()
        launcher.started_processes["with_status"] = process
        launcher.process_roles["with_status"] = ProcessRoleEnum.CORE
        launcher.process_lifecycles["with_status"] = ProcessLifecycleEnum.LONG_RUNNING
        status = await launcher.get_process_status("with_status")
        assert status.details == {"connections": 5, "messages": 100}

    @pytest.mark.asyncio
    async def test_get_process_status_details_error_handled(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test error in get_status is handled.

        Given: Process with broken get_status method.
        When: get_process_status is called.
        Then: Returns status without details, no exception.
        """

        class ProcessWithBrokenStatus:
            def get_status(self) -> dict[str, Any]:
                raise RuntimeError("Status unavailable")

        process = ProcessWithBrokenStatus()
        launcher.started_processes["broken_status"] = process
        launcher.process_roles["broken_status"] = ProcessRoleEnum.CORE
        launcher.process_lifecycles["broken_status"] = ProcessLifecycleEnum.LONG_RUNNING
        status = await launcher.get_process_status("broken_status")
        assert status.running is True
        assert status.details is None


class TestGetRecentRuns:
    """Tests for get_recent_runs method."""

    @pytest.mark.asyncio
    async def test_get_recent_runs_returns_formatted_data(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test recent runs are returned with formatted data.

        Given: Database with process run records.
        When: get_recent_runs is called.
        Then: Returns list of formatted run dictionaries.
        """
        mock_run = MagicMock()
        mock_run.public_id = "run-123"
        mock_run.session_id = "test-sid"
        mock_run.sequence_id = 1
        mock_run.timestamp = datetime(2024, 1, 1, tzinfo=UTC)
        mock_run.process_name = "test_process"
        mock_run.status = "succeeded"
        mock_run.role = "core"
        mock_run.lifecycle = "long-running"
        mock_run.parameters = {"key": "value"}
        mock_run.result = None
        mock_run.error = None
        mock_run.tags = ["tag1"]
        mock_run.started_at = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
        mock_run.completed_at = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)
        with patch(
            "snapper.application.process_manager.run_recorder.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalars.return_value.all.return_value = [mock_run]
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            runs = await launcher.get_recent_runs(limit=10)
            assert len(runs) == 1
            assert runs[0]["public_id"] == "run-123"
            assert runs[0]["process_name"] == "test_process"
            assert runs[0]["tags"] == ["tag1"]


class TestTaskCompletion:
    """Tests for task completion handling."""

    @pytest.mark.asyncio
    async def test_handle_task_completion_success(self, launcher: ProcessLauncherService) -> None:
        """Test successful task completion updates status.

        Given: Task that completes successfully.
        When: _handle_task_completion is called.
        Then: Run finalized with SUCCEEDED status.
        """

        async def completing_task() -> str:
            return "done"

        task = asyncio.create_task(completing_task())
        await task
        launcher.process_tasks["completed_task"] = task
        launcher.started_processes["completed_task"] = MagicMock()
        launcher.process_lifecycles["completed_task"] = ProcessLifecycleEnum.ONE_SHOT
        with patch.object(
            launcher, "_finalize_process_run", new_callable=AsyncMock
        ) as mock_finalize:
            await launcher._handle_task_completion("completed_task", task)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.SUCCEEDED
        assert "completed_task" not in launcher.started_processes

    @pytest.mark.asyncio
    async def test_handle_task_completion_with_exception(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test task with exception sets failed status.

        Given: Task that raises ValueError.
        When: _handle_task_completion is called.
        Then: Run finalized with FAILED status.
        """

        async def failing_task() -> None:
            raise ValueError("Task failed")

        task = asyncio.create_task(failing_task())
        with contextlib.suppress(ValueError):
            await task
        launcher.process_tasks["failed_task"] = task
        launcher.started_processes["failed_task"] = MagicMock()
        launcher.process_lifecycles["failed_task"] = ProcessLifecycleEnum.LONG_RUNNING
        with patch.object(
            launcher, "_finalize_process_run", new_callable=AsyncMock
        ) as mock_finalize:
            await launcher._handle_task_completion("failed_task", task)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.FAILED

    @pytest.mark.asyncio
    async def test_handle_task_completion_expected_termination(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test expected termination sets cancelled status.

        Given: Task in expected_terminations set.
        When: _handle_task_completion is called.
        Then: Run finalized with CANCELLED status.
        """

        async def completing_task() -> None:
            """Intentionally empty async stub for testing."""
            pass

        task = asyncio.create_task(completing_task())
        await task
        launcher.process_tasks["expected_stop"] = task
        launcher.started_processes["expected_stop"] = MagicMock()
        launcher.process_lifecycles["expected_stop"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.expected_terminations.add("expected_stop")
        with patch.object(
            launcher, "_finalize_process_run", new_callable=AsyncMock
        ) as mock_finalize:
            await launcher._handle_task_completion("expected_stop", task)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.CANCELLED


class TestNativeProcessMonitoring:
    """Tests for native process monitoring."""

    @pytest.mark.asyncio
    async def test_start_native_process_monitoring_no_native_processes(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test monitoring not started without native processes.

        Given: No native processes in started_processes.
        When: _start_native_process_monitoring is called.
        Then: No monitor task created.
        """
        launcher._start_native_process_monitoring()
        assert "_native_monitor" not in launcher.process_tasks

    @pytest.mark.asyncio
    async def test_start_native_process_monitoring_with_native_processes(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test monitoring started for native processes.

        Given: ProcessInstanceInfo in started_processes.
        When: _start_native_process_monitoring is called.
        Then: Monitor task created.
        """
        proc_info = ProcessInstanceInfo(
            name="native_proc",
            pid=1234,
            started_at=datetime.now(UTC),
            config={},
            process=MagicMock(),
            spawner=launcher.spawner,
        )
        launcher.started_processes["native_proc"] = proc_info
        launcher._start_native_process_monitoring()
        assert "_native_monitor" in launcher.process_tasks
        launcher.process_tasks["_native_monitor"].cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await launcher.process_tasks["_native_monitor"]

    @pytest.mark.asyncio
    async def test_start_native_process_monitoring_already_running(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test monitoring not duplicated if already running.

        Given: Monitor task already exists.
        When: _start_native_process_monitoring is called again.
        Then: Same monitor task retained.
        """
        proc_info = ProcessInstanceInfo(
            name="native_proc",
            pid=1234,
            started_at=datetime.now(UTC),
            config={},
            process=MagicMock(),
            spawner=launcher.spawner,
        )
        launcher.started_processes["native_proc"] = proc_info
        launcher._start_native_process_monitoring()
        first_monitor = launcher.process_tasks["_native_monitor"]
        launcher._start_native_process_monitoring()
        assert launcher.process_tasks["_native_monitor"] is first_monitor
        first_monitor.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first_monitor


class TestSyncRegistryToDatabase:
    """Tests for sync_registry_to_database method."""

    @pytest.mark.asyncio
    async def test_sync_registry_creates_new_config(self, launcher: ProcessLauncherService) -> None:
        """Test sync creates config for new registry entry.

        Given: Registry with process not in database.
        When: sync_registry_to_database is called.
        Then: New config created in database.
        """

        class TestProcess(RegisterableProcess):
            async def start(self) -> None:
                """No-op start for TestProcess test stub."""
                pass

        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_registered_processes"
            ) as mock_registry,
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository"
            ) as mock_get_repo,
            patch.object(
                launcher._registry_syncer, "_create_process_config_in_db", new_callable=AsyncMock
            ) as mock_create,
        ):
            mock_registry.return_value = {
                "new_process": ProcessRegistryEntry(
                    class_ref=TestProcess,
                    class_path="test.TestProcess",
                    method="start",
                    description="Test process",
                    priority=10,
                    lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                    role=ProcessRoleEnum.CORE,
                    tags=(),
                    parameters_model=None,
                    parameters_schema=None,
                    enabled=False,
                    mode="thread",
                )
            }
            mock_repo = MagicMock()
            mock_session = AsyncMock()
            mock_result = MagicMock()
            mock_result.scalar_one_or_none.return_value = None
            mock_session.execute.return_value = mock_result
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            await launcher.sync_registry_to_database()
            mock_create.assert_called_once()

    @pytest.mark.asyncio
    async def test_sync_registry_skips_ordinary_executor_runtime_alias(
        self,
        launcher: ProcessLauncherService,
    ) -> None:
        """Private registry sync cannot persist an executor class under an alias."""

        class ExecutorRuntime(RegisterableProcess):
            """Executor runtime fixture."""

            async def start(self) -> None:
                """Satisfy the concrete executor runtime contract."""
                await asyncio.sleep(0)

        class ExecutorAlias(ExecutorRuntime):
            """Ordinary-name executor subclass fixture."""

        def entry(
            class_ref: type[RegisterableProcess],
            class_path: str,
        ) -> ProcessRegistryEntry:
            """Build registry metadata for one sync candidate."""
            return ProcessRegistryEntry(
                class_ref=class_ref,
                class_path=class_path,
                method="start",
                description="test runtime",
                priority=10,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema=None,
                enabled=False,
                mode="thread",
            )

        template = entry(ExecutorRuntime, "test.ExecutorRuntime")
        alias = entry(ExecutorAlias, "test.ExecutorAlias")
        mock_repo = MagicMock()
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
        mock_repo.session.return_value.__aexit__ = AsyncMock()

        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_registered_processes",
                return_value={
                    "executor_kraken": template,
                    "kraken_runtime_alias": alias,
                },
            ),
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            patch.object(
                launcher._registry_syncer,
                "_sync_new_process",
                new_callable=AsyncMock,
            ) as sync_new,
        ):
            await launcher.sync_registry_to_database()

        sync_new.assert_awaited_once_with("executor_kraken", template)
        mock_session.execute.assert_awaited_once()


class TestCreateProcessConfig:
    """Tests for create_process_config method."""

    @pytest.mark.asyncio
    async def test_create_process_config_success(self, launcher: ProcessLauncherService) -> None:
        """Test process config is created in database.

        Given: Valid process configuration parameters.
        When: create_process_config is called.
        Then: Setting added to database and committed.
        """
        with patch(
            "snapper.application.process_manager.registry_syncer.get_repository"
        ) as mock_get_repo:
            mock_repo = MagicMock()
            mock_session = MagicMock()
            mock_result = MagicMock()
            mock_result.scalar_one_or_none.return_value = None
            mock_session.execute = AsyncMock(return_value=mock_result)
            mock_session.commit = AsyncMock()
            mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
            mock_repo.session.return_value.__aexit__ = AsyncMock()
            mock_get_repo.return_value = mock_repo
            await launcher.create_process_config(
                name="new_process",
                class_path="test.NewProcess",
                method="start",
                enabled=True,
                mode="thread",
                parameters={},
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=["tag1"],
                parameters_schema={"type": "object"},
                note="Test note",
            )
            mock_session.add.assert_called_once()
            mock_session.commit.assert_called_once()


class TestUpdateProcessConfig:
    """Tests for update_process_config (desired-state PATCH DAL)."""

    @staticmethod
    def _mock_repo_with_existing(existing: object) -> tuple[MagicMock, MagicMock]:
        """Build a mocked repository whose active-row query returns ``existing``.

        Args:
            existing: The Setting the active-now query resolves to (or None).

        Returns:
            A ``(mock_get_repo_value, mock_session)`` pair.
        """
        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = existing
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
        mock_repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        return mock_repo, mock_session

    @staticmethod
    def _existing_setting(value: JsonObject) -> MagicMock:
        """Return a mock Setting whose JSON value is ``value``.

        Args:
            value: The config dict serialised into the Setting value.

        Returns:
            A mock Setting with category/description/is_encrypted set.
        """
        existing = MagicMock()
        existing.value = json.dumps(value)
        existing.category = "process"
        existing.description = None
        existing.is_encrypted = False
        return existing

    @pytest.mark.asyncio
    async def test_update_flips_enabled_preserving_other_keys(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Flipping enabled rewrites only that key; other JSON keys round-trip.

        Given: an active config with enabled=True and extra parameters,
        When: update_process_config(enabled=False) is called,
        Then: close_and_insert persists enabled=False with parameters intact,
            no restart_nonce added, and the operator principal stamped.
        """
        existing = self._existing_setting(
            {"class": "a.B", "enabled": True, "mode": "thread", "parameters": {"k": "v"}}
        )
        mock_repo, mock_session = self._mock_repo_with_existing(existing)
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            patch(
                "snapper.application.process_manager.registry_syncer.close_and_insert",
                new_callable=AsyncMock,
            ) as mock_cai,
        ):
            await launcher._registry_syncer.update_process_config(
                name="p", enabled=False, updated_by="alice"
            )
        await_args = mock_cai.await_args
        assert await_args is not None
        written = json.loads(await_args.kwargs["new_values"]["value"])
        assert written["enabled"] is False
        assert written["parameters"] == {"k": "v"}
        assert "restart_nonce" not in written
        assert await_args.kwargs["new_values"]["updated_by"] == "alice"
        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_update_sets_restart_nonce_leaving_enabled_untouched(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Setting only the restart nonce leaves enabled at its stored value.

        Given: an active config with enabled=True,
        When: update_process_config(restart_nonce='n1') is called (enabled=None),
        Then: restart_nonce is written and enabled stays True (unchanged).
        """
        existing = self._existing_setting({"class": "a.B", "enabled": True, "parameters": {}})
        mock_repo, _ = self._mock_repo_with_existing(existing)
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            patch(
                "snapper.application.process_manager.registry_syncer.close_and_insert",
                new_callable=AsyncMock,
            ) as mock_cai,
        ):
            await launcher._registry_syncer.update_process_config(
                name="p", restart_nonce="n1", updated_by="bob"
            )
        await_args = mock_cai.await_args
        assert await_args is not None
        written = json.loads(await_args.kwargs["new_values"]["value"])
        assert written["restart_nonce"] == "n1"
        assert written["enabled"] is True

    @pytest.mark.asyncio
    async def test_retried_nonce_update_writes_identical_harmless_versions(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 PATCH retry idempotency (syncer leg): a re-sent nonce write is harmless.

        Given: an active config with enabled=True and extra parameters behind
            a STATEFUL close_and_insert stub — every write becomes the Setting
            the NEXT active-row read returns, mirroring the real SCD2 table,
        When: update_process_config(restart_nonce='n1') is called TWICE (the
            client retried the same PATCH after a lost response), so the
            second call reads a Setting whose value ALREADY carries
            restart_nonce='n1' (asserted between the calls),
        Then: the second write still succeeds against the first written
            version and both SCD2 versions carry EQUAL JSON — same
            restart_nonce and every other key round-tripped — so the
            reconcile loop's equal-nonce no-op is the only dedup needed
            downstream.
        """
        existing = self._existing_setting(
            {"class": "a.B", "enabled": True, "mode": "thread", "parameters": {"k": "v"}}
        )
        current: dict[str, MagicMock] = {"setting": existing}

        async def _read_active(*args: object, **kwargs: object) -> MagicMock:
            result = MagicMock()
            result.scalar_one_or_none.return_value = current["setting"]
            return result

        def _persist_version(
            *,
            session: object,
            model: object,
            match_filters: object,
            new_values: dict[str, object],
            bus_time: object,
        ) -> None:
            successor = MagicMock()
            successor.value = new_values["value"]
            successor.category = new_values["category"]
            successor.description = new_values["description"]
            successor.is_encrypted = new_values["is_encrypted"]
            current["setting"] = successor

        mock_repo = MagicMock()
        mock_session = MagicMock()
        mock_session.execute = AsyncMock(side_effect=_read_active)
        mock_session.commit = AsyncMock()
        mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
        mock_repo.session.return_value.__aexit__ = AsyncMock(return_value=False)
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            patch(
                "snapper.application.process_manager.registry_syncer.close_and_insert",
                new_callable=AsyncMock,
                side_effect=_persist_version,
            ) as mock_cai,
        ):
            await launcher._registry_syncer.update_process_config(
                name="p", restart_nonce="n1", updated_by="alice"
            )
            assert json.loads(current["setting"].value)["restart_nonce"] == "n1"
            await launcher._registry_syncer.update_process_config(
                name="p", restart_nonce="n1", updated_by="alice"
            )
        assert mock_cai.await_count == 2
        first = json.loads(mock_cai.await_args_list[0].kwargs["new_values"]["value"])
        second = json.loads(mock_cai.await_args_list[1].kwargs["new_values"]["value"])
        assert first == second
        assert second["restart_nonce"] == "n1"
        assert second["enabled"] is True
        assert second["parameters"] == {"k": "v"}
        assert second["class"] == "a.B"

    @pytest.mark.asyncio
    async def test_update_raises_keyerror_when_config_absent(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A missing active config raises KeyError (the REST layer maps to 404)."""
        mock_repo, _ = self._mock_repo_with_existing(None)
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            pytest.raises(KeyError),
        ):
            await launcher._registry_syncer.update_process_config(
                name="ghost", enabled=True, updated_by="alice"
            )

    @pytest.mark.asyncio
    async def test_update_parameters_replaces_subtree_preserving_other_keys(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Replacing parameters rewrites only that subtree; other keys round-trip.

        Given: an active strategy config with class/enabled/role/template and
            old parameters,
        When: update_process_config_parameters(parameters={new}) is called,
        Then: close_and_insert persists the new parameters, every other config
            key survives, NO restart_nonce is added, and the persisted
            parameters dict is returned.
        """
        existing = self._existing_setting(
            {
                "class": "a.B",
                "enabled": True,
                "mode": "thread",
                "role": "strategy",
                "template": "strategy_heartbeat_consult_btc_1h",
                "parameters": {"operator_public_id": "label:old", "params": {}},
            }
        )
        mock_repo, mock_session = self._mock_repo_with_existing(existing)
        new_params = {
            "operator_public_id": "label:default",
            "wallet_public_id": "label:paper",
            "params": {"ai_review_user_public_id": "label:bob"},
        }
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            patch(
                "snapper.application.process_manager.registry_syncer.close_and_insert",
                new_callable=AsyncMock,
            ) as mock_cai,
        ):
            returned = await launcher._registry_syncer.update_process_config_parameters(
                name="p", parameters=new_params, updated_by="alice"
            )
        await_args = mock_cai.await_args
        assert await_args is not None
        written = json.loads(await_args.kwargs["new_values"]["value"])
        assert written["parameters"] == new_params
        assert written["class"] == "a.B"
        assert written["enabled"] is True
        assert written["role"] == "strategy"
        assert "restart_nonce" not in written
        assert await_args.kwargs["new_values"]["updated_by"] == "alice"
        assert returned == new_params
        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_update_parameters_raises_keyerror_when_config_absent(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A missing active config raises KeyError (the REST layer maps to 404)."""
        mock_repo, _ = self._mock_repo_with_existing(None)
        with (
            patch(
                "snapper.application.process_manager.registry_syncer.get_repository",
                return_value=mock_repo,
            ),
            pytest.raises(KeyError),
        ):
            await launcher._registry_syncer.update_process_config_parameters(
                name="ghost", parameters={}, updated_by="alice"
            )


class TestHandleProcessCompletion:
    """Tests for _handle_process_completion method."""

    @pytest.mark.asyncio
    async def test_handle_process_completion_success_exit_code(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test successful completion with exit code 0.

        Given: Native process with returncode 0.
        When: _handle_process_completion is called.
        Then: Run finalized with SUCCEEDED status.
        """
        mock_process = MagicMock()
        mock_process.returncode = 0
        mock_proc_info = MagicMock(spec=ProcessInstanceInfo)
        mock_proc_info.process = mock_process
        launcher.process_lifecycles["native"] = ProcessLifecycleEnum.ONE_SHOT
        launcher.started_processes["native"] = mock_proc_info
        with (
            patch.object(launcher.spawner, "cleanup"),
            patch.object(
                launcher, "_finalize_process_run", new_callable=AsyncMock
            ) as mock_finalize,
        ):
            await launcher._handle_process_completion("native", mock_proc_info)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.SUCCEEDED

    @pytest.mark.asyncio
    async def test_handle_process_completion_failure_exit_code(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test completion with non-zero exit sets failed status.

        Given: Native process with returncode 1.
        When: _handle_process_completion is called.
        Then: Run finalized with FAILED status.
        """
        mock_process = MagicMock()
        mock_process.returncode = 1
        mock_proc_info = MagicMock(spec=ProcessInstanceInfo)
        mock_proc_info.process = mock_process
        launcher.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.started_processes["native"] = mock_proc_info
        with (
            patch.object(launcher.spawner, "cleanup"),
            patch.object(
                launcher, "_finalize_process_run", new_callable=AsyncMock
            ) as mock_finalize,
        ):
            await launcher._handle_process_completion("native", mock_proc_info)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.FAILED

    @pytest.mark.asyncio
    async def test_handle_process_completion_expected_termination(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Test expected termination sets cancelled status.

        Given: Process in expected_terminations set.
        When: _handle_process_completion is called.
        Then: Run finalized with CANCELLED status.
        """
        mock_process = MagicMock()
        mock_process.returncode = 0
        mock_proc_info = MagicMock(spec=ProcessInstanceInfo)
        mock_proc_info.process = mock_process
        launcher.process_lifecycles["native"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.started_processes["native"] = mock_proc_info
        launcher.expected_terminations.add("native")
        with (
            patch.object(launcher.spawner, "cleanup"),
            patch.object(
                launcher, "_finalize_process_run", new_callable=AsyncMock
            ) as mock_finalize,
        ):
            await launcher._handle_process_completion("native", mock_proc_info)
            mock_finalize.assert_called_once()
            call_args = mock_finalize.call_args
            assert call_args[0][1] == ProcessRunStatusEnum.CANCELLED


class TestGetDefaultsFromMetadata:
    """Tests for _get_defaults_from_entry method."""

    def test_get_defaults_from_metadata_with_values(self, launcher: ProcessLauncherService) -> None:
        """Test metadata values are extracted correctly.

        Given: ProcessRegistryEntry with all fields.
        When: _get_defaults_from_entry is called.
        Then: All values extracted to defaults dict.
        """
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, type),
            class_path="test.TestClass",
            method="start",
            description="Test",
            priority=10,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.TASK,
            tags=("tag1", "tag2"),
            parameters_model=None,
            parameters_schema={"type": "object"},
            enabled=True,
            mode="process",
        )
        defaults = launcher._registry_syncer._get_defaults_from_entry(entry)
        assert defaults["enabled"] is True
        assert defaults["mode"] == "process"
        assert defaults["lifecycle"] == ProcessLifecycleEnum.ONE_SHOT
        assert defaults["role"] == ProcessRoleEnum.TASK
        assert defaults["tags"] == ["tag1", "tag2"]
        assert defaults["parameters_schema"] == {"type": "object"}

    def test_get_defaults_from_metadata_empty(self, launcher: ProcessLauncherService) -> None:
        """Test entry with default values.

        Given: ProcessRegistryEntry with minimal/default values.
        When: _get_defaults_from_entry is called.
        Then: Default values extracted from entry.
        """
        entry = ProcessRegistryEntry(
            class_ref=cast(Any, type),
            class_path="test.TestClass",
            method="start",
            description="Test",
            priority=10,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_model=None,
            parameters_schema=None,
            enabled=False,
            mode="thread",
        )
        defaults = launcher._registry_syncer._get_defaults_from_entry(entry)
        assert defaults["enabled"] is False
        assert defaults["mode"] == "thread"
        assert defaults["parameters"] == {}
        assert defaults["lifecycle"] == ProcessLifecycleEnum.LONG_RUNNING
        assert defaults["role"] == ProcessRoleEnum.CORE
        assert defaults["tags"] == []
        assert defaults["parameters_schema"] is None


class _DummySettingsServiceV2:
    """Alternative stub settings service."""

    def get_setting(self, key: str, default: Any) -> Any:
        """Return default value for any key."""
        return default


def _settings() -> AppSettings:
    """Create AppSettings with stub dependencies."""
    return AppSettings(BootstrapSettingsLoader(), _DummySettingsService())


@pytest.mark.asyncio
async def test_start_native_process_monitoring_skips_when_monitor_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify native process monitoring skips task creation when monitor exists.

    Given a ProcessLauncherService with an active _native_monitor task,
    When _start_native_process_monitoring is called,
    Then the existing monitor task is preserved and no new task is created.
    """
    launcher = ProcessLauncherService(_settings())
    existing_task = MagicMock()
    existing_task.done.return_value = False
    launcher.process_tasks["_native_monitor"] = existing_task
    launcher._start_native_process_monitoring()
    assert launcher.process_tasks["_native_monitor"] is existing_task


@pytest.mark.asyncio
async def test_start_native_process_monitoring_creates_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify native process monitoring creates task for active processes.

    Given a ProcessLauncherService with native processes in started_processes,
    When _start_native_process_monitoring is called,
    Then a new monitor task is created and registered in process_tasks.
    """
    launcher = ProcessLauncherService(_settings())
    proc = ProcessInstanceInfo(
        name="native",
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=MagicMock(),
    )
    launcher.started_processes["native"] = proc
    monkeypatch.setattr(launcher, "_monitor_native_processes", AsyncMock(return_value=None))
    created: list[asyncio.Task[None]] = []
    original_create_task = asyncio.create_task

    def fake_create_task(coro: Any) -> asyncio.Task[None]:
        task = original_create_task(coro)
        created.append(task)
        return task

    monkeypatch.setattr(asyncio, "create_task", fake_create_task)
    launcher._start_native_process_monitoring()
    await asyncio.sleep(0)
    assert created, "monitor task should be scheduled"
    assert launcher.process_tasks.get("_native_monitor") in created


@pytest.mark.asyncio
async def test_monitor_native_processes_triggers_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify native process monitor triggers completion handler on exit.

    Given a ProcessLauncherService with a running native process,
    When the process exits and _monitor_native_processes detects it,
    Then the completion handler is called and the process is removed.
    """
    launcher = ProcessLauncherService(_settings())
    proc = ProcessInstanceInfo(
        name="native",
        pid=2,
        started_at=datetime.now(UTC),
        config={},
        process=MagicMock(returncode=0),
        spawner=launcher.spawner,
    )
    launcher.started_processes["native"] = proc

    def mock_get_status(name: str) -> SpawnerStatusSnapshot:
        return SpawnerStatusSnapshot(name=name, running=False)

    launcher.spawner.get_status = mock_get_status
    called: list[str] = []

    async def fake_handle(name: str, info: ProcessInstanceInfo) -> None:
        called.append(name)
        launcher.started_processes.pop(name, None)

    monkeypatch.setattr(launcher, "_handle_process_completion", fake_handle)
    monkeypatch.setattr(asyncio, "sleep", AsyncMock(return_value=None))
    await launcher._monitor_native_processes()
    assert called == ["native"]
    assert "native" not in launcher.started_processes


@pytest.mark.asyncio
async def test_handle_process_completion_long_running_unexpected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify unexpected termination of long-running process triggers finalization.

    Given a ProcessLauncherService with a long-running process,
    When the process terminates unexpectedly with a non-zero return code,
    Then the process is finalized and removed from active processes.
    """
    launcher = ProcessLauncherService(_settings())
    process = MagicMock()
    process.returncode = 5
    proc_info = ProcessInstanceInfo(
        name="worker",
        pid=10,
        started_at=datetime.now(UTC),
        config={},
        process=process,
        spawner=launcher.spawner,
    )
    launcher.process_lifecycles["worker"] = ProcessLifecycleEnum.LONG_RUNNING
    launcher.started_processes["worker"] = proc_info
    finalize_calls: list[tuple[str, ProcessLifecycleEnum]] = []

    async def fake_finalize(
        name: str,
        status: Any,
        error: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        del error, exit_code
        finalize_calls.append((name, status))

    monkeypatch.setattr(launcher.spawner, "cleanup", lambda name: None)
    monkeypatch.setattr(launcher, "_finalize_process_run", fake_finalize)
    await launcher._handle_process_completion("worker", proc_info)
    assert finalize_calls
    assert finalize_calls[0][0] == "worker"


def test_resolve_lifecycle_returns_default_for_none() -> None:
    """Verify _resolve_lifecycle returns LONG_RUNNING when raw is None.

    Given a None lifecycle value,
    When _resolve_lifecycle is called,
    Then it returns ProcessLifecycleEnum.LONG_RUNNING.
    """
    result = ProcessLauncherService._resolve_lifecycle(None, "test_process")
    assert result == ProcessLifecycleEnum.LONG_RUNNING


def test_resolve_role_returns_default_for_none() -> None:
    """Verify _resolve_role returns CORE when raw is None.

    Given a None role value,
    When _resolve_role is called,
    Then it returns ProcessRoleEnum.CORE.
    """
    result = ProcessLauncherService._resolve_role(None, "test_process")
    assert result == ProcessRoleEnum.CORE


def test_resolve_mode_returns_thread_for_none() -> None:
    """Verify resolve_mode returns 'thread' when raw is None.

    Given a None mode value,
    When resolve_mode is called,
    Then it returns 'thread' as the default.
    """
    result = resolve_mode(None, "test_process")
    assert result == "thread"


def test_resolve_mode_raises_on_invalid_value() -> None:
    """Verify resolve_mode raises ValueError for unknown mode.

    Given an invalid mode value 'worker',
    When resolve_mode is called,
    Then it raises ValueError with a descriptive message.
    """
    with pytest.raises(ValueError, match="Invalid mode 'worker'"):
        resolve_mode("worker", "test_process")


def test_resolve_mode_accepts_valid_modes() -> None:
    """Verify resolve_mode accepts 'thread' and 'process'.

    Given valid ProcessMode values,
    When resolve_mode is called,
    Then it returns the value unchanged.
    """
    assert resolve_mode("thread", "test_process") == "thread"
    assert resolve_mode("process", "test_process") == "process"


def test_build_config_for_start_by_name_honors_restart_policy(
    launcher: ProcessLauncherService,
) -> None:
    """A restart_policy in the config dict is applied by the start-by-name builder.

    Given: A config dict carrying restart_policy for an unregistered process,
    When: _build_config_for_start_by_name resolves it,
    Then: The resulting ProcessConfigModel carries the requested policy.
    """
    config = launcher._build_config_for_start_by_name(
        "unregistered_proc",
        {"class": "a.B", "restart_policy": "always"},
        True,
    )
    assert config.restart_policy == ProcessRestartPolicyEnum.ALWAYS


def test_build_config_for_start_by_name_inherits_restart_policy_from_entry(
    launcher: ProcessLauncherService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the config omits restart_policy, the builder inherits it from the registry entry.

    Given: A registered entry with restart_policy ALWAYS and a config dict without it,
    When: _build_config_for_start_by_name resolves the config,
    Then: The resulting ProcessConfigModel inherits ALWAYS from the entry.
    """
    entry = ProcessRegistryEntry(
        class_ref=MagicMock(),
        class_path="a.B",
        method="start",
        description="",
        priority=0,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
        restart_policy=ProcessRestartPolicyEnum.ALWAYS,
    )
    monkeypatch.setattr(
        "snapper.application.process_manager.launcher.get_registered_processes",
        lambda: {"regd": entry},
    )
    config = launcher._build_config_for_start_by_name("regd", {"class": "a.B"}, True)
    assert config.restart_policy == ProcessRestartPolicyEnum.ALWAYS


def test_set_market_persist_policy_round_trip(launcher: ProcessLauncherService) -> None:
    """``set_market_persist_policy`` installs + clears the policy reference.

    Given: A launcher with no policy bound,
    When: ``set_market_persist_policy(policy)`` then ``set_market_persist_policy(None)``,
    Then: ``self._market_persist_policy`` mirrors each assignment.
    """
    policy = MagicMock()
    launcher.set_market_persist_policy(policy)
    assert launcher._market_persist_policy is policy
    launcher.set_market_persist_policy(None)
    assert launcher._market_persist_policy is None


def test_inject_market_persist_policy_calls_setter(launcher: ProcessLauncherService) -> None:
    """Process instance with ``set_persist_policy`` receives the policy.

    Given: A launcher with a configured policy + a process mock that
        exposes ``set_persist_policy``,
    When: ``_inject_market_persist_policy`` runs,
    Then: ``process.set_persist_policy`` is called once with the
        configured policy.
    """
    policy = MagicMock()
    launcher.set_market_persist_policy(policy)
    process = MagicMock()
    launcher._inject_market_persist_policy(process, "pub:test")
    process.set_persist_policy.assert_called_once_with(policy)


def test_inject_market_persist_policy_skips_without_policy(
    launcher: ProcessLauncherService,
) -> None:
    """No policy on the launcher leaves the process untouched.

    Given: A launcher cleared via ``set_market_persist_policy(None)``,
    When: ``_inject_market_persist_policy`` runs against a publisher mock,
    Then: ``process.set_persist_policy`` is never called.
    """
    launcher.set_market_persist_policy(None)
    process = MagicMock()
    launcher._inject_market_persist_policy(process, "pub:test")
    process.set_persist_policy.assert_not_called()


def test_inject_market_persist_policy_skips_non_publisher(
    launcher: ProcessLauncherService,
) -> None:
    """Process instances without ``set_persist_policy`` silently no-op.

    Given: A launcher with a configured policy + a process mock with
        no ``set_persist_policy`` attribute,
    When: ``_inject_market_persist_policy`` runs,
    Then: No exception is raised (duck-type guard via getattr).
    """
    launcher.set_market_persist_policy(MagicMock())
    process = MagicMock(spec=[])
    launcher._inject_market_persist_policy(process, "pub:test")


class _RecordingPublisher:
    """Stub MessagePublisher capturing every (topic, payload) pair.

    Mirrors :class:`snapper.messaging.infrastructure.publisher.MessagePublisher`
    well enough for the launcher emit paths — exposes ``tracker``
    (with ``session_id`` + ``next_sequence``) plus an ``async`` ``send``.

    Payload typing matches the production publisher's ``data:
    StrictDataSchema[Any]`` signature so test assertions can introspect
    the same schema base every emit site builds against. ``Any`` here
    is the generic type-literal slot inherited from the production
    contract, not an opaque ``Any`` escape hatch.
    """

    def __init__(self) -> None:
        """Initialize the capture buffer + a deterministic tracker."""
        self.sent: list[tuple[str, StrictDataSchema[Any]]] = []
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Expose the SequenceTracker for launcher emit helpers."""
        return self._tracker

    async def send(self, stream_key: str, data: StrictDataSchema[Any]) -> None:
        """Record the (topic, payload) pair for assertion."""
        self.sent.append((stream_key, data))


class _RaisingPublisher(_RecordingPublisher):
    """Publisher whose ``send`` raises after recording the call.

    Lets the emit-failure tests exercise the launcher's best-effort
    contract — a broker hiccup must NOT propagate into start / stop
    control flow.
    """

    async def send(self, stream_key: str, data: StrictDataSchema[Any]) -> None:
        """Record the call then raise to simulate a broker hiccup."""
        await super().send(stream_key, data)
        raise RuntimeError("broker unreachable")


class TestEmitHelpersNoPublisher:
    """All emit helpers no-op cleanly when no publisher is wired."""

    @pytest.mark.asyncio
    async def test_summary_emit_without_publisher_is_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Summary emit silently returns when no publisher is wired.

        Given: A launcher with ``self._msg_publisher is None``,
        When: ``_emit_summary_snapshot`` is awaited,
        Then: No exception is raised.
        """
        await launcher._emit_summary_snapshot()

    @pytest.mark.asyncio
    async def test_configured_emit_without_publisher_is_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Configured emit silently returns when no publisher is wired."""
        await launcher._emit_configured_snapshot()

    @pytest.mark.asyncio
    async def test_strategy_list_emit_without_publisher_is_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Strategy-list emit silently returns when no publisher is wired."""
        await launcher._emit_strategy_list_snapshot()

    @pytest.mark.asyncio
    async def test_run_event_emit_without_publisher_is_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Run-event emit silently returns when no publisher is wired."""
        await launcher._emit_run_event(
            process_name="proc",
            run_id="run-1",
            status=ProcessRunStatusEnum.RUNNING,
            started_at=datetime.now(UTC),
            completed_at=None,
            error=None,
        )


class TestEmitHelpersWithPublisher:
    """Each emit helper sends one (topic, payload) pair with the right shape."""

    @pytest.mark.asyncio
    async def test_set_msg_publisher_round_trip(self, launcher: ProcessLauncherService) -> None:
        """``set_msg_publisher`` installs + clears the publisher reference.

        Given: A launcher with no publisher bound,
        When: ``set_msg_publisher(publisher)`` then ``set_msg_publisher(None)``,
        Then: ``self._msg_publisher`` mirrors each assignment.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        assert launcher._msg_publisher is publisher
        assert launcher.message_publisher is publisher
        launcher.set_msg_publisher(None)
        assert launcher._msg_publisher is None
        assert launcher.message_publisher is None

    def test_coordinator_topic_slug_default(self, launcher: ProcessLauncherService) -> None:
        """Default ``coordinator_instance_id`` of ``0`` slugifies to ``coord-0``.

        Given: A launcher built from default ``BootstrapSettingsLoader``,
        When: ``coordinator_topic_slug()`` is called,
        Then: It returns ``"coord-0"`` and the result satisfies the
            registry validator pattern.
        """
        slug = launcher.coordinator_topic_slug()
        assert slug == "coord-0"
        valid, err = validate_topic(f"processes.events.summary.{slug}")
        assert valid, err

    def test_coordinator_topic_slug_with_nonzero_instance_id(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Non-zero ``coordinator_instance_id`` slugifies to ``coord-{n}``.

        Given: A launcher whose ``settings.coordinator_instance_id`` is ``7``,
        When: ``coordinator_topic_slug()`` is called,
        Then: It returns ``"coord-7"`` and the result satisfies the
            registry validator pattern (leading-letter constraint preserved
            even for numeric ids).
        """
        launcher.settings = SimpleNamespace(coordinator_instance_id=7)
        slug = launcher.coordinator_topic_slug()
        assert slug == "coord-7"
        valid, err = validate_topic(f"strategies.events.list.{slug}")
        assert valid, err

    def test_coordinator_label_surfaces_settings_label(
        self, launcher: ProcessLauncherService
    ) -> None:
        """``coordinator_label()`` returns the settings-derived container label.

        Given: A launcher whose ``settings.coordinator_label`` is ``"Feed"``,
        When: ``coordinator_label()`` is called,
        Then: It returns ``"Feed"`` (emitted alongside the slug on the snapshot).
        """
        launcher.settings = SimpleNamespace(coordinator_label="Feed")
        assert launcher.coordinator_label() == "Feed"

    def test_coordinator_label_none_for_all_profile(self, launcher: ProcessLauncherService) -> None:
        """``coordinator_label()`` is ``None`` when the settings label is ``None``.

        Given: A launcher whose ``settings.coordinator_label`` is ``None`` (the
            single-container ``ALL`` profile),
        When: ``coordinator_label()`` is called,
        Then: It returns ``None`` so consumers fall back to the raw slug.
        """
        launcher.settings = SimpleNamespace(coordinator_label=None)
        assert launcher.coordinator_label() is None

    @pytest.mark.asyncio
    async def test_summary_emit_publishes_snapshot(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Summary emit sends a snapshot on ``processes.events.summary.{id}``.

        Given: Two persisted process configs (one running, one stopped),
        When: ``_emit_summary_snapshot`` runs,
        Then: Publisher captures one ``ProcessSummaryEventData`` on the
            instance-id-suffixed topic, with both items present and
            ``running`` set correctly.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        running_cfg = ProcessConfigModel(
            name="trader_coordinator",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        stopped_cfg = ProcessConfigModel(
            name="paper_backfill",
            enabled=False,
            mode="thread",
            class_path="x.Z",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.STRATEGY,
            tags=(),
            parameters_schema=None,
        )
        launcher.get_process_configs = AsyncMock(return_value=[running_cfg, stopped_cfg])
        launcher.started_processes["trader_coordinator"] = MagicMock()

        await launcher._emit_summary_snapshot()

        assert len(publisher.sent) == 1
        topic, payload = publisher.sent[0]
        assert topic.startswith("processes.events.summary.")
        valid, err = validate_topic(topic)
        assert valid, f"emitted topic {topic!r} must satisfy registry validator: {err}"
        assert isinstance(payload, ProcessSummaryEventData)
        names = {item.name: item for item in payload.processes}
        assert names["trader_coordinator"].running is True
        assert names["paper_backfill"].running is False
        assert names["paper_backfill"].role == "strategy"

    @pytest.mark.asyncio
    async def test_summary_emit_send_failure_is_logged_not_raised(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Best-effort: a broker hiccup must not propagate.

        Given: A publisher whose ``send`` raises,
        When: ``_emit_summary_snapshot`` is awaited,
        Then: No exception escapes; the failure was logged.
        """
        publisher = _RaisingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        await launcher._emit_summary_snapshot()
        assert len(publisher.sent) == 1

    @pytest.mark.asyncio
    async def test_configured_emit_publishes_names(self, launcher: ProcessLauncherService) -> None:
        """Configured emit sends the sorted union of config + instance names."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        cfg_a = ProcessConfigModel(
            name="executor_kraken",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        instance_cfg = ProcessConfigModel(
            name="executor_kraken_w019dbb34f439",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={"wallet_public_id": "wal-1"},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.get_process_configs = AsyncMock(return_value=[cfg_a])
        launcher.instance_configs["executor_kraken_w019dbb34f439"] = instance_cfg
        await launcher._emit_configured_snapshot()
        assert len(publisher.sent) == 1
        topic, payload = publisher.sent[0]
        assert topic.startswith("processes.events.configured.")
        valid, err = validate_topic(topic)
        assert valid, f"emitted topic {topic!r} must satisfy registry validator: {err}"
        assert isinstance(payload, ProcessConfiguredEventData)
        assert payload.process_names == [
            "executor_kraken",
            "executor_kraken_w019dbb34f439",
        ]

    @pytest.mark.asyncio
    async def test_strategy_list_emit_filters_to_strategy_role(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Strategy emit carries class_path of STRATEGY-role configs only."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        strategy_cfg = ProcessConfigModel(
            name="momentum",
            enabled=True,
            mode="thread",
            class_path="snapper.strategies.momentum.Momentum",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.STRATEGY,
            tags=(),
            parameters_schema=None,
        )
        non_strategy_cfg = ProcessConfigModel(
            name="trader_coordinator",
            enabled=True,
            mode="thread",
            class_path="snapper.coordinators.trader.Trader",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.get_process_configs = AsyncMock(return_value=[strategy_cfg, non_strategy_cfg])
        await launcher._emit_strategy_list_snapshot()
        assert len(publisher.sent) == 1
        topic, payload = publisher.sent[0]
        assert topic.startswith("strategies.events.list.")
        valid, err = validate_topic(topic)
        assert valid, f"emitted topic {topic!r} must satisfy registry validator: {err}"
        assert isinstance(payload, StrategyListEventData)
        assert payload.strategy_classes == [
            "snapper.strategies.momentum.Momentum",
        ]

    @pytest.mark.asyncio
    async def test_run_event_emit_publishes_lifecycle_frame(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Run event carries the per-run lifecycle transition."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        started_at = datetime(2026, 5, 14, 12, tzinfo=UTC)
        completed_at = datetime(2026, 5, 14, 12, 5, tzinfo=UTC)
        await launcher._emit_run_event(
            process_name="trader_coordinator",
            run_id="run-42",
            status=ProcessRunStatusEnum.SUCCEEDED,
            started_at=started_at,
            completed_at=completed_at,
            error=None,
        )
        assert len(publisher.sent) == 1
        topic, payload = publisher.sent[0]
        assert topic == "processes.events.runs.trader_coordinator"
        assert isinstance(payload, ProcessRunEventData)
        assert payload.process_name == "trader_coordinator"
        assert payload.run_id == "run-42"
        assert payload.status == "succeeded"
        assert payload.started_at == started_at
        assert payload.completed_at == completed_at

    @pytest.mark.asyncio
    async def test_run_event_emit_logs_error_message(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Run event includes the error string when terminal status is failure.

        Exercises the debug-log branch in ``_emit_run_event`` so coverage
        sees both the error-present and error-absent paths.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        started_at = datetime(2026, 5, 14, 12, tzinfo=UTC)
        completed_at = datetime(2026, 5, 14, 12, 5, tzinfo=UTC)
        await launcher._emit_run_event(
            process_name="trader_coordinator",
            run_id="run-42",
            status=ProcessRunStatusEnum.FAILED,
            started_at=started_at,
            completed_at=completed_at,
            error="boom",
        )
        assert len(publisher.sent) == 1


class TestEmitFailurePaths:
    """`send` failures on configured/strategy/run emit helpers must not propagate.

    Mirrors the :class:`ScopeGrantService` resilience contract for the
    three non-summary emit helpers.
    """

    @pytest.mark.asyncio
    async def test_configured_emit_send_failure_is_logged_not_raised(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Broker hiccup on configured emit logs + suppresses."""
        publisher = _RaisingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        await launcher._emit_configured_snapshot()
        assert len(publisher.sent) == 1

    @pytest.mark.asyncio
    async def test_strategy_list_emit_send_failure_is_logged_not_raised(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Broker hiccup on strategy-list emit logs + suppresses."""
        publisher = _RaisingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        await launcher._emit_strategy_list_snapshot()
        assert len(publisher.sent) == 1

    @pytest.mark.asyncio
    async def test_run_event_emit_send_failure_is_logged_not_raised(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Broker hiccup on run-event emit logs + suppresses."""
        publisher = _RaisingPublisher()
        launcher.set_msg_publisher(publisher)
        await launcher._emit_run_event(
            process_name="proc",
            run_id="run-1",
            status=ProcessRunStatusEnum.SUCCEEDED,
            started_at=datetime.now(UTC),
            completed_at=datetime.now(UTC),
            error=None,
        )
        assert len(publisher.sent) == 1


class TestSummarySnapshotInstanceConfigs:
    """`build_process_summary_items` joins persisted + instance configs cleanly."""

    @pytest.mark.asyncio
    async def test_instance_config_only_appears_in_snapshot(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An instance_config absent from persisted configs is appended.

        Given: ``instance_configs`` carries a per-wallet executor but
            ``get_process_configs`` is empty,
        When: the snapshot is built,
        Then: the instance entry is present.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        instance_cfg = ProcessConfigModel(
            name="executor_kraken_w019dbb34f439",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={"wallet_public_id": "wal-1"},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.instance_configs["executor_kraken_w019dbb34f439"] = instance_cfg

        await launcher._emit_summary_snapshot()

        assert len(publisher.sent) == 1
        _, payload = publisher.sent[0]
        assert payload.coordinator == "coord-0"
        names = {item.name: item for item in payload.processes}
        assert "executor_kraken_w019dbb34f439" in names
        assert names["executor_kraken_w019dbb34f439"].running is False

    @pytest.mark.asyncio
    async def test_instance_config_duplicate_is_skipped(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An instance_config name also in persisted configs is NOT duplicated."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        instance_cfg = ProcessConfigModel(
            name="executor_kraken_w019dbb34f439",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={"wallet_public_id": "wal-1"},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.instance_configs["executor_kraken_w019dbb34f439"] = instance_cfg
        launcher.get_process_configs = AsyncMock(return_value=[instance_cfg])
        await launcher._emit_summary_snapshot()
        _, payload = publisher.sent[0]
        names = [item.name for item in payload.processes]
        assert names.count("executor_kraken_w019dbb34f439") == 1

    @pytest.mark.asyncio
    async def test_snapshot_carries_sampled_metrics_and_none_fallback(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`build_process_summary_items` surfaces sampled RSS/CPU per process.

        Given: a persisted config WITH sampled metrics and an
            ``instance_configs`` entry WITHOUT sampled metrics,
        When: the snapshot is built,
        Then: the persisted row carries its (rss_bytes, cpu_percent) and the
            unsampled instance row falls back to (None, None).
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        persisted = ProcessConfigModel(
            name="kraken_feed_publisher",
            enabled=True,
            mode="process",
            class_path="x.Y",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.get_process_configs = AsyncMock(return_value=[persisted])
        instance_cfg = ProcessConfigModel(
            name="executor_kraken_w019dbb34f439",
            enabled=True,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={"wallet_public_id": "wal-1"},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        launcher.instance_configs["executor_kraken_w019dbb34f439"] = instance_cfg
        launcher._process_metrics["kraken_feed_publisher"] = (98_304, 12.5)
        items = await launcher.build_process_summary_items()
        by_name = {item.name: item for item in items}
        assert by_name["kraken_feed_publisher"].rss_bytes == 98_304
        assert by_name["kraken_feed_publisher"].cpu_percent == pytest.approx(12.5)
        assert by_name["executor_kraken_w019dbb34f439"].rss_bytes is None
        assert by_name["executor_kraken_w019dbb34f439"].cpu_percent is None


class TestCompletionEmitBranches:
    """Strategy-role completion fires both summary + strategy-list emits."""

    @pytest.mark.asyncio
    async def test_handle_task_completion_strategy_emits_strategy_list(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Async strategy task completion fires the strategy-list event.

        Given: A strategy-role task that finished normally,
        When: ``_handle_task_completion`` runs,
        Then: Publisher captures BOTH a summary + strategy-list frame.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        launcher._finalize_process_run = AsyncMock()
        launcher.process_roles["momentum"] = ProcessRoleEnum.STRATEGY
        launcher.process_lifecycles["momentum"] = ProcessLifecycleEnum.LONG_RUNNING

        async def _noop() -> None:
            return None

        task: asyncio.Task[None] = asyncio.create_task(_noop())
        await task
        launcher.process_tasks["momentum"] = task

        await launcher._handle_task_completion("momentum", task)

        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_handle_process_completion_strategy_emits_strategy_list_only(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Native strategy subprocess completion fires only the strategy event.

        Given: A strategy subprocess that exited cleanly,
        When: ``_handle_process_completion`` runs,
        Then: Publisher captures the strategy-list frame but NOT a summary
            frame — the per-tick summary emit now belongs to the monitor
            loop, so completion no longer double-emits the summary.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        launcher._finalize_process_run = AsyncMock()
        launcher.spawner = MagicMock()
        launcher.spawner.cleanup = MagicMock()
        launcher.process_roles["momentum"] = ProcessRoleEnum.STRATEGY
        launcher.process_lifecycles["momentum"] = ProcessLifecycleEnum.LONG_RUNNING
        launcher.expected_terminations.add("momentum")
        proc_info = MagicMock()
        proc_info.process = MagicMock()
        proc_info.process.returncode = 0
        launcher.started_processes["momentum"] = proc_info

        await launcher._handle_process_completion("momentum", proc_info)

        topics = [topic for topic, _ in publisher.sent]
        assert not any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)


class TestEmitSitesIntegration:
    """Emit sites fire from the lifecycle methods that mutate launcher state."""

    @pytest.mark.asyncio
    async def test_start_process_emits_summary_and_run_event(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`start_process` emits one ``run`` (RUNNING) + one ``summary``.

        Given: A wired publisher + a STRATEGY-role config,
        When: ``start_process`` succeeds,
        Then: Publisher captures the RUNNING run frame, the summary
            snapshot, AND the strategy-list snapshot (because role is
            STRATEGY).
        """

        def _import_dummy_process(
            _path: str, name: str | None = None, template: str | None = None
        ) -> type[DummyProcess]:
            del name
            return DummyProcess

        def _no_op_register(
            _name: str,
            _task: asyncio.Task[Any],
            _run_public_id: str | None = None,
            _launch_generation: int | None = None,
        ) -> None:
            return None

        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._create_process_run_record = AsyncMock(return_value="run-1")
        launcher.import_class = _import_dummy_process
        launcher._register_task_completion = _no_op_register
        launcher.get_process_configs = AsyncMock(return_value=[])
        config = ProcessConfigModel(
            name="momentum",
            enabled=True,
            mode="thread",
            class_path="snapper.strategies.momentum.Momentum",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.STRATEGY,
            tags=(),
            parameters_schema=None,
        )

        await launcher.start_process(config)

        topics = [topic for topic, _ in publisher.sent]
        assert "processes.events.runs.momentum" in topics
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)
        assert launcher.active_run_started_at["momentum"] is not None

    @pytest.mark.asyncio
    async def test_start_process_failure_emits_failed_run_event(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`_handle_start_failure` emits a FAILED run-event frame.

        Given: A wired publisher + a config whose mode is invalid,
        When: ``start_process`` is awaited (which raises ValueError),
        Then: Publisher captured both a STARTED and a FAILED run-event
            frame.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._create_process_run_record = AsyncMock(return_value="run-1")
        launcher._update_process_run_record = AsyncMock()
        launcher.get_process_configs = AsyncMock(return_value=[])
        config = ProcessConfigModel(
            name="oops",
            enabled=True,
            mode="worker",
            class_path="x.Y",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
            parameters_schema=None,
        )
        with pytest.raises(ValueError):
            await launcher.start_process(config)

        run_frames = [
            payload for topic, payload in publisher.sent if topic == "processes.events.runs.oops"
        ]
        assert len(run_frames) == 2
        statuses = {frame.status for frame in run_frames}
        assert statuses == {"running", "failed"}
        assert "oops" not in launcher.active_run_started_at

    @pytest.mark.asyncio
    async def test_stop_process_by_name_emits_summary(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`stop_process_by_name` emits one summary + strategy frame on success."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        launcher._finalize_process_run = AsyncMock()
        instance = MagicMock()
        instance.stop = AsyncMock()
        launcher.started_processes["momentum"] = instance
        launcher.process_roles["momentum"] = ProcessRoleEnum.STRATEGY
        launcher.process_lifecycles["momentum"] = ProcessLifecycleEnum.LONG_RUNNING

        result = await launcher.stop_process_by_name("momentum")

        assert result.status.value == "success"
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_stop_process_by_name_not_running_skips_emit(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Stop for an unknown process skips emit (NOT_RUNNING branch)."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        result = await launcher.stop_process_by_name("nonexistent")
        assert result.status.value == "not_running"
        assert publisher.sent == []

    @pytest.mark.asyncio
    async def test_create_process_config_emits_configured_summary_and_strategy(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`create_process_config` emits configured + summary + strategy-list events.

        The summary emit is required: without it, REST
        `useProcessSummary` totals stay stale after a create until the
        next reconnect because the hook now uses `staleTime: Infinity`.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._registry_syncer.create_process_config = AsyncMock()
        launcher.get_process_configs = AsyncMock(return_value=[])

        await launcher.create_process_config(
            name="momentum",
            class_path="x.Y",
            method="start",
            enabled=True,
            mode="thread",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.STRATEGY,
            tags=(),
        )
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.configured.") for t in topics)
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_create_process_config_non_strategy_skips_strategy_emit(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Non-strategy create still emits configured + summary but not strategy-list."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._registry_syncer.create_process_config = AsyncMock()
        launcher.get_process_configs = AsyncMock(return_value=[])

        await launcher.create_process_config(
            name="trader_coordinator",
            class_path="x.Y",
            method="start",
            enabled=True,
            mode="thread",
            parameters={},
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.CORE,
            tags=(),
        )
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.configured.") for t in topics)
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert not any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_update_process_config_emits_configured_summary_and_strategy(
        self, launcher: ProcessLauncherService
    ) -> None:
        """`update_process_config(is_strategy=True)` emits configured + summary + strategy-list.

        The desired-state PATCH must refresh the same snapshots as create so
        the UI reflects an enable/disable/restart without polling.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._registry_syncer.update_process_config = AsyncMock()
        launcher.get_process_configs = AsyncMock(return_value=[])

        await launcher.update_process_config(
            name="momentum", enabled=False, updated_by="op", is_strategy=True
        )
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.configured.") for t in topics)
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_update_process_config_non_strategy_skips_strategy_emit(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A non-strategy update emits configured + summary but not the strategy list."""
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher._registry_syncer.update_process_config = AsyncMock()
        launcher.get_process_configs = AsyncMock(return_value=[])

        await launcher.update_process_config(
            name="kraken_feed_publisher", restart_nonce="n1", updated_by="op"
        )
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.configured.") for t in topics)
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert not any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_update_process_config_parameters_emits_snapshots_and_echoes(
        self, launcher: ProcessLauncherService
    ) -> None:
        """The scope-editor wrapper emits configured + summary + strategy-list, echoes params.

        A scope edit always targets a strategy, so all three snapshots refresh;
        the DAL's persisted parameters pass through so the REST layer can echo
        the saved scope.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        persisted = {"operator_public_id": "label:default"}
        launcher._registry_syncer.update_process_config_parameters = AsyncMock(
            return_value=persisted
        )
        launcher.get_process_configs = AsyncMock(return_value=[])

        returned = await launcher.update_process_config_parameters(
            name="momentum",
            parameters={"operator_public_id": "label:default"},
            updated_by="op",
        )
        assert returned == persisted
        topics = [topic for topic, _ in publisher.sent]
        assert any(t.startswith("processes.events.configured.") for t in topics)
        assert any(t.startswith("processes.events.summary.") for t in topics)
        assert any(t.startswith("strategies.events.list.") for t in topics)

    @pytest.mark.asyncio
    async def test_stop_all_processes_clears_active_runs(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`stop_all_processes` clears both active_runs + active_run_started_at.

        Without the explicit `active_runs.clear()`, a task that never
        completes via its done-callback leaves a stale
        `(name, run_public_id)` entry and the next emit would re-attach
        the dead run_public_id to a new launch.
        """
        publisher = _RecordingPublisher()
        launcher.set_msg_publisher(publisher)
        launcher.get_process_configs = AsyncMock(return_value=[])
        launcher.active_runs["ghost"] = "run-orphan"
        launcher.active_run_started_at["ghost"] = datetime(2026, 5, 14, tzinfo=UTC)
        monkeypatch.setattr(
            "snapper.application.process_manager.launcher.get_registered_processes", lambda: {}
        )
        await launcher.stop_all_processes()
        assert launcher.active_runs == {}
        assert launcher.active_run_started_at == {}


class FakeManagedProcess(RegisterableProcess):
    """Real managed process with a genuine awaitable stop for reconcile tests.

    Unlike an ``AsyncMock`` stop, driving this through the real
    :meth:`ProcessLauncherService.stop_process_by_name` exercises the
    per-name lock acquired around ``await instance.stop()``: a ``hang``
    stop blocks until ``release`` is set, so a cancelled/timed-out
    convergence proves the per-name lock is RELEASED on unwind — the
    lock-structural regression an AsyncMock stop can never surface.
    """

    def __init__(self, *, hang: bool = False, lock: asyncio.Lock | None = None) -> None:
        """Build a fake process; ``hang`` blocks ``stop`` until ``release`` is set.

        Args:
            hang: When True, ``stop`` awaits ``release`` before completing.
            lock: When given, ``stop`` records whether that lock was held while
                the stop ran, so a test can prove the reconcile stop path holds
                the per-name lock around ``await instance.stop()`` (not just that
                it is released afterwards).
        """
        self.started = False
        self.stop_entered = False
        self.stop_completed = False
        self.lock_held_during_stop: bool | None = None
        self._hang = hang
        self._lock = lock
        self.release = asyncio.Event()

    async def start(self) -> None:
        """Mark the process started (no real work)."""
        self.started = True

    async def stop(self) -> None:
        """Stop, optionally blocking on ``release`` to simulate a wedged stop."""
        self.stop_entered = True
        if self._lock is not None:
            self.lock_held_during_stop = self._lock.locked()
        if self._hang:
            await self.release.wait()
        self.stop_completed = True


@pytest.mark.asyncio
async def test_fake_managed_process_contract() -> None:
    """The reconcile real-stop harness starts, stops, and can hang until released.

    Given: a FakeManagedProcess plus a hang-mode variant,
    When: start and stop are awaited and the hung stop's release is set,
    Then: the lifecycle flags track start/stop and the hung stop completes only
        after release, matching what the reconcile stop path relies on.
    """
    proc = FakeManagedProcess()
    await proc.start()
    assert proc.started is True
    await proc.stop()
    assert proc.stop_entered is True
    assert proc.stop_completed is True
    hung = FakeManagedProcess(hang=True)
    task = asyncio.create_task(hung.stop())
    await asyncio.sleep(0)
    assert hung.stop_entered is True
    assert hung.stop_completed is False
    hung.release.set()
    await task
    assert hung.stop_completed is True


def _trust_supplied_reconcile_configs(launcher: ProcessLauncherService) -> None:
    """Make catalogue-only unit tests bypass the independent Setting reload."""
    original = launcher._resolve_reconcile_start_input

    async def _resolve(
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None,
        _registry_catalog: StrategyProcessRegistryCatalog | None,
    ) -> _PersistedRestartRefresh | None:
        return await original(config, classification, None)

    launcher._resolve_reconcile_start_input = AsyncMock(side_effect=_resolve)


class TestReconcileDesiredState:
    """Tests for the desired-state reconcile loop (control plane P0.3)."""

    @staticmethod
    def _cfg(
        name: str,
        *,
        enabled: bool,
        role: ProcessRoleEnum = ProcessRoleEnum.CORE,
        tags: tuple[str, ...] = (),
        restart_nonce: str | None = None,
    ) -> ProcessConfigModel:
        """Build a minimal owned config for reconcile tests.

        Args:
            name: Process name.
            enabled: Desired-state enabled flag.
            role: Process role (STRATEGY drives the scope path).
            tags: Tags (market-data+publisher drives the PROCESS-mode path).
            restart_nonce: Persisted operator restart nonce.

        Returns:
            A populated ProcessConfigModel.
        """
        return ProcessConfigModel(
            name=name,
            enabled=enabled,
            mode="thread",
            class_path="x.Y",
            method="start",
            parameters={},
            role=role,
            tags=tags,
            restart_nonce=restart_nonce,
        )

    @staticmethod
    def _policy_cfg(
        name: str,
        *,
        enabled: bool = True,
        restart_policy: ProcessRestartPolicyEnum = ProcessRestartPolicyEnum.ON_FAILURE,
        lifecycle: ProcessLifecycleEnum = ProcessLifecycleEnum.LONG_RUNNING,
        parameters: dict[str, Any] | None = None,
        restart_nonce: str | None = None,
        mode: ProcessModeEnum = ProcessModeEnum.THREAD,
        tags: tuple[str, ...] = (),
    ) -> ProcessConfigModel:
        """Build a config with an explicit restart policy / lifecycle / params / mode.

        Used by the terminal-no-restart marker tests to drive each policy
        branch, vary the config generation via ``parameters``, and exercise the
        prepared-vs-DB mode mismatch via ``mode``.

        Args:
            name: Process name.
            enabled: Desired-state enabled flag.
            restart_policy: Watchdog restart policy.
            lifecycle: LONG_RUNNING or ONE_SHOT.
            parameters: Constructor parameters (part of the config generation).
            restart_nonce: Persisted operator restart nonce.
            mode: Execution mode (thread persisted; process forced at start).
            tags: Config tags.

        Returns:
            A populated ProcessConfigModel.
        """
        return ProcessConfigModel(
            name=name,
            enabled=enabled,
            mode=mode,
            class_path="x.Y",
            method="start",
            parameters=parameters or {},
            restart_policy=restart_policy,
            lifecycle=lifecycle,
            tags=tags,
            restart_nonce=restart_nonce,
        )

    @staticmethod
    def _instrument(launcher: ProcessLauncherService) -> None:
        """Replace the spawn/stop/scope primitives so decisions are observable.

        The stop mock also removes the name from ``started_processes`` (as the
        real stop would) so a restart's subsequent start is not short-circuited
        by the in-lock already-running re-check.

        Args:
            launcher: The launcher under test.
        """
        _trust_supplied_reconcile_configs(launcher)

        async def _stop(name: str) -> None:
            launcher._stop_request_generation[name] = (
                launcher._stop_request_generation.get(name, 0) + 1
            )
            launcher.started_processes.pop(name, None)

        async def _stop_locked(name: str) -> tuple[ProcessStopResult, bool]:
            was_strategy = launcher.process_roles.get(name) is ProcessRoleEnum.STRATEGY
            launcher.started_processes.pop(name, None)
            launcher._clear_watchdog_state(name)
            launcher._unpark(name)
            return (
                ProcessStopResult(
                    status=StopProcessStatusEnum.SUCCESS,
                    message=f"Process '{name}' stopped successfully",
                ),
                was_strategy,
            )

        launcher.start_process = AsyncMock()
        launcher.stop_process_by_name = AsyncMock(side_effect=_stop)
        launcher._stop_process_by_name_locked = AsyncMock(side_effect=_stop_locked)
        launcher._resolve_autostart_strategy_scope = AsyncMock(
            side_effect=lambda config, *_args: config
        )
        launcher._cancel_pending_restart = AsyncMock()
        launcher._cancel_restart_tasks_locked = AsyncMock()
        launcher._start_native_process_monitoring = MagicMock()

    @staticmethod
    def _pending_task() -> MagicMock:
        """Return a mock delayed-restart task that is not done.

        Returns:
            A MagicMock whose ``done()`` returns False.
        """
        task = MagicMock()
        task.done.return_value = False
        return task

    def test_is_parked_reflects_parked_set(self, launcher: ProcessLauncherService) -> None:
        """is_parked mirrors the parked set."""
        launcher._parked_processes.add("p")
        assert launcher.is_parked("p") is True
        assert launcher.is_parked("q") is False

    def test_has_pending_restart(self, launcher: ProcessLauncherService) -> None:
        """_has_pending_restart is True only for a live restart task."""
        assert launcher._has_pending_restart("p") is False
        launcher._restart_tasks["p"] = self._pending_task()
        assert launcher._has_pending_restart("p") is True
        done = MagicMock()
        done.done.return_value = True
        launcher._restart_tasks["q"] = done
        assert launcher._has_pending_restart("q") is False

    @pytest.mark.asyncio
    async def test_prepare_publisher_forces_process_mode(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A market-data publisher is forced to PROCESS mode before start."""
        self._instrument(launcher)
        cfg = self._cfg("kraken_feed_publisher", enabled=True, tags=("market-data", "publisher"))
        prepared = await launcher._prepare_owned_config_for_start(cfg)
        assert prepared.mode == ProcessModeEnum.PROCESS

    @pytest.mark.asyncio
    async def test_prepare_strategy_scope_resolved_mode_unchanged(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A strategy goes through scope resolution and keeps its (thread) mode."""
        self._instrument(launcher)
        cfg = self._cfg("strategy_x", enabled=True, role=ProcessRoleEnum.STRATEGY)
        prepared = await launcher._prepare_owned_config_for_start(cfg)
        launcher._resolve_autostart_strategy_scope.assert_awaited_once()
        assert prepared.mode == "thread"

    @pytest.mark.asyncio
    async def test_start_owned_spawns_when_stopped(self, launcher: ProcessLauncherService) -> None:
        """_reconcile_start_owned spawns, re-arms the monitor, re-cancels stale restarts."""
        self._instrument(launcher)
        cfg = self._cfg("p", enabled=True, restart_nonce="n1")
        started = await launcher._reconcile_start_owned(cfg)
        assert started is True
        launcher.start_process.assert_awaited_once()
        launcher._start_native_process_monitoring.assert_called_once()
        launcher._cancel_restart_tasks_locked.assert_awaited_once_with("p")
        assert launcher._last_applied_restart_nonce["p"] == "n1"

    @pytest.mark.asyncio
    async def test_start_owned_one_shot_does_not_restore_persisted_source(
        self,
        launcher: ProcessLauncherService,
    ) -> None:
        """Completed thread ONE_SHOT cleanup is not undone by reconcile."""
        self._instrument(launcher)
        cfg = self._policy_cfg(
            "p",
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            restart_nonce="nonce-once",
        )

        async def _complete_one_shot(config: ProcessConfigModel) -> None:
            launcher._record_terminal_no_restart(config)
            launcher._clear_watchdog_state(config.name)

        launcher.start_process.side_effect = _complete_one_shot

        started = await launcher._reconcile_start_owned(cfg)

        assert started is True
        assert "p" not in launcher._desired_state
        assert "p" not in launcher._persisted_restart_sources
        assert launcher._terminal_no_restart_generation["p"] == launcher._config_generation(cfg)
        assert launcher._last_applied_restart_nonce["p"] == "nonce-once"

    @pytest.mark.asyncio
    async def test_start_owned_spawns_publisher_in_process_mode(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A reconcile start of a market-data publisher spawns it in PROCESS mode.

        Guards the wiring between _reconcile_start_owned and
        _prepare_owned_config_for_start end-to-end: the config actually handed
        to start_process must be force-PROCESSed, not the Setting's persisted
        THREAD default. A regression that spawned the raw DB config would leave
        a market-data publisher running in-thread.
        """
        self._instrument(launcher)
        cfg = self._cfg("kraken_feed_publisher", enabled=True, tags=("market-data", "publisher"))
        started = await launcher._reconcile_start_owned(cfg)
        assert started is True
        launcher.start_process.assert_awaited_once()
        assert launcher.start_process.await_args.args[0].mode == ProcessModeEnum.PROCESS

    @pytest.mark.asyncio
    async def test_reconcile_one_starts_publisher_in_process_mode(
        self, launcher: ProcessLauncherService
    ) -> None:
        """The full _reconcile_one start path also force-PROCESSes a publisher."""
        self._instrument(launcher)
        cfg = self._cfg("kraken_feed_publisher", enabled=True, tags=("market-data", "publisher"))
        await launcher._reconcile_one(cfg)
        launcher.start_process.assert_awaited_once()
        assert launcher.start_process.await_args.args[0].mode == ProcessModeEnum.PROCESS

    @pytest.mark.asyncio
    async def test_start_owned_noop_when_already_running(
        self, launcher: ProcessLauncherService
    ) -> None:
        """_reconcile_start_owned returns False and no-ops if already running."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        started = await launcher._reconcile_start_owned(self._cfg("p", enabled=True))
        assert started is False
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_restart_running_stops_then_starts_and_records_nonce(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A running restart resets budget, stops, starts, and records the nonce."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher.process_roles["p"] = ProcessRoleEnum.STRATEGY
        launcher._emit_summary_snapshot = AsyncMock()
        launcher._emit_strategy_list_snapshot = AsyncMock()
        launcher._restart_attempts["p"] = 3
        launcher._total_failed_restarts["p"] = 9
        await launcher._reconcile_restart(self._cfg("p", enabled=True, restart_nonce="n2"))
        launcher._cancel_pending_restart.assert_not_awaited()
        launcher.stop_process_by_name.assert_not_awaited()
        launcher._stop_process_by_name_locked.assert_awaited_once_with("p")
        launcher.start_process.assert_awaited_once()
        assert "p" not in launcher._restart_attempts
        assert "p" not in launcher._total_failed_restarts
        assert launcher._last_applied_restart_nonce["p"] == "n2"
        launcher._emit_summary_snapshot.assert_awaited_once()
        launcher._emit_strategy_list_snapshot.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_restart_not_recorded_when_stop_leaves_process_running(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A failed stop (process still running) leaves the nonce unapplied for retry.

        A lock-owned stop failure propagates out of the restart transaction.
        The predecessor remains tracked, no successor starts, and the nonce
        stays unapplied so the operator request can be retried.
        """
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher._stop_process_by_name_locked = AsyncMock(side_effect=RuntimeError("stop failed"))
        with pytest.raises(RuntimeError, match="stop failed"):
            await launcher._reconcile_restart(self._cfg("p", enabled=True, restart_nonce="n2"))
        launcher.start_process.assert_not_awaited()
        assert "p" not in launcher._last_applied_restart_nonce

    @pytest.mark.asyncio
    async def test_restart_parked_does_not_stop_before_start(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A parked (not-running) restart skips the stop so the marker survives a failed start."""
        self._instrument(launcher)
        launcher._parked_processes.add("p")
        await launcher._reconcile_restart(self._cfg("p", enabled=True, restart_nonce="n2"))
        launcher.stop_process_by_name.assert_not_awaited()
        launcher._stop_process_by_name_locked.assert_not_awaited()
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_enabled_running_unchanged_nonce_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An enabled, running process with an unchanged nonce is a no-op."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher._last_applied_restart_nonce["p"] = "n1"
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n1"))
        launcher.start_process.assert_not_awaited()
        launcher.stop_process_by_name.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_enabled_stopped_parked_does_not_auto_unpark(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An enabled but parked process is left parked (watchdog gave up)."""
        self._instrument(launcher)
        launcher._parked_processes.add("p")
        await launcher._reconcile_one(self._cfg("p", enabled=True))
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_enabled_stopped_pending_restart_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An enabled process mid-backoff is left to the watchdog."""
        self._instrument(launcher)
        launcher._restart_tasks["p"] = self._pending_task()
        await launcher._reconcile_one(self._cfg("p", enabled=True))
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_enabled_stopped_clean_starts(self, launcher: ProcessLauncherService) -> None:
        """An enabled, stopped, unparked, no-pending process is started."""
        self._instrument(launcher)
        await launcher._reconcile_one(self._cfg("p", enabled=True))
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_on_failure_clean_exit_tombstones_and_reconcile_skips(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A clean exit under ON_FAILURE tombstones so reconcile stops re-starting it.

        This is the churn bug: without the marker, an enabled process that
        idle-exits cleanly under ON_FAILURE is restarted every reconcile tick.
        """
        self._instrument(launcher)
        cfg = self._policy_cfg("p")
        launcher._restart_configs["p"] = cfg
        launcher._desired_state["p"] = _DesiredState.RUNNING
        result = launcher._restart_config_for_status("p", ProcessRunStatusEnum.SUCCEEDED)
        assert result is None
        assert launcher._terminal_no_restart_generation["p"] == launcher._config_generation(cfg)
        await launcher._reconcile_one(cfg)
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_mode_forced_publisher_tombstone_survives_prepared_vs_db_mismatch(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A publisher tombstoned from the PROCESS-forced config is still skipped by the THREAD reconcile.

        Regression (Codex review): the marker is recorded from ``_restart_configs``
        (mode=PROCESS — a market-data publisher is forced to PROCESS at start),
        while the reconcile loop compares the raw DB config (mode=THREAD).
        Excluding ``mode`` from the generation keeps the two equal so the paper /
        equities feed churn stays suppressed instead of restarting every tick.
        """
        self._instrument(launcher)
        prepared = self._policy_cfg(
            "kf", mode=ProcessModeEnum.PROCESS, tags=("market-data", "publisher")
        )
        launcher._restart_configs["kf"] = prepared
        launcher._desired_state["kf"] = _DesiredState.RUNNING
        launcher._restart_config_for_status("kf", ProcessRunStatusEnum.SUCCEEDED)
        db_cfg = self._policy_cfg(
            "kf", mode=ProcessModeEnum.THREAD, tags=("market-data", "publisher")
        )
        await launcher._reconcile_one(db_cfg)
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_non_publisher_mode_edit_rearms_start(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A non-publisher thread->process mode edit re-arms the reconcile start.

        Regression (Codex review): ``mode`` is excluded from the generation ONLY
        for market-data publishers (force-PROCESSed at start). For a normal
        process a mode edit is a genuine desired-state change and must re-run it,
        so the tombstone recorded under the old mode must not suppress it.
        """
        self._instrument(launcher)
        old = self._policy_cfg("p", mode=ProcessModeEnum.THREAD)
        launcher._terminal_no_restart_generation["p"] = launcher._config_generation(old)
        new = self._policy_cfg("p", mode=ProcessModeEnum.PROCESS)
        await launcher._reconcile_one(new)
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_never_policy_death_tombstones(self, launcher: ProcessLauncherService) -> None:
        """A NEVER-policy death (even FAILED) tombstones so reconcile does not restart it."""
        self._instrument(launcher)
        cfg = self._policy_cfg("p", restart_policy=ProcessRestartPolicyEnum.NEVER)
        launcher._restart_configs["p"] = cfg
        launcher._desired_state["p"] = _DesiredState.RUNNING
        assert launcher._restart_config_for_status("p", ProcessRunStatusEnum.FAILED) is None
        assert "p" in launcher._terminal_no_restart_generation
        await launcher._reconcile_one(cfg)
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_one_shot_completion_tombstones(self, launcher: ProcessLauncherService) -> None:
        """A completed one-shot tombstones so reconcile does not re-run it."""
        self._instrument(launcher)
        cfg = self._policy_cfg("p", lifecycle=ProcessLifecycleEnum.ONE_SHOT)
        launcher._restart_configs["p"] = cfg
        launcher._desired_state["p"] = _DesiredState.RUNNING
        assert launcher._restart_config_for_status("p", ProcessRunStatusEnum.SUCCEEDED) is None
        assert "p" in launcher._terminal_no_restart_generation

    @pytest.mark.asyncio
    async def test_always_clean_exit_does_not_tombstone_and_restarts(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A clean exit under ALWAYS returns the restart config and never tombstones."""
        self._instrument(launcher)
        cfg = self._policy_cfg("p", restart_policy=ProcessRestartPolicyEnum.ALWAYS)
        launcher._restart_configs["p"] = cfg
        launcher._desired_state["p"] = _DesiredState.RUNNING
        assert launcher._restart_config_for_status("p", ProcessRunStatusEnum.SUCCEEDED) is cfg
        assert "p" not in launcher._terminal_no_restart_generation
        await launcher._reconcile_one(cfg)
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_config_generation_change_rearms_start(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A tombstone from an earlier generation does not suppress a start after a config edit."""
        self._instrument(launcher)
        old = self._policy_cfg("p", parameters={"a": 1})
        launcher._terminal_no_restart_generation["p"] = launcher._config_generation(old)
        new = self._policy_cfg("p", parameters={"a": 2})
        await launcher._reconcile_one(new)
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_disable_rearms_tombstone_even_without_a_stop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Disabling a tombstoned, already-stopped process clears the marker for a later re-enable."""
        self._instrument(launcher)
        cfg = self._policy_cfg("p")
        launcher._terminal_no_restart_generation["p"] = launcher._config_generation(cfg)
        await launcher._reconcile_one(self._policy_cfg("p", enabled=False))
        assert "p" not in launcher._terminal_no_restart_generation
        launcher.stop_process_by_name.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_nonce_advance_clears_tombstone_and_bounces(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An advanced nonce clears the tombstone and bounces despite it."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher._last_applied_restart_nonce["p"] = "n1"
        launcher._terminal_no_restart_generation["p"] = "stale-generation"
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n2"))
        assert "p" not in launcher._terminal_no_restart_generation
        launcher.start_process.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_reconcile_start_owned_toctou_rechecks_tombstone(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A tombstone landing between the outer guard and the spawn lock no-ops the spawn."""
        self._instrument(launcher)
        cfg = self._policy_cfg("p")
        launcher._terminal_no_restart_generation["p"] = launcher._config_generation(cfg)
        started = await launcher._reconcile_start_owned(cfg)
        assert started is False
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_successful_reconcile_start_rearms_tombstone(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A successful start clears any stale tombstone via _record_applied_nonce."""
        self._instrument(launcher)
        launcher._terminal_no_restart_generation["p"] = "stale-generation"
        await launcher._reconcile_start_owned(self._cfg("p", enabled=True, restart_nonce="n1"))
        assert "p" not in launcher._terminal_no_restart_generation

    @pytest.mark.asyncio
    async def test_manual_already_running_preserves_tombstone(
        self, launcher: ProcessLauncherService
    ) -> None:
        """An ALREADY_RUNNING response preserves committed terminal intent."""
        self._instrument(launcher)
        launcher._terminal_no_restart_generation["p"] = "stale-generation"
        launcher.started_processes["p"] = MagicMock()
        await launcher.start_process_by_name("p")
        assert launcher._terminal_no_restart_generation["p"] == "stale-generation"

    @pytest.mark.asyncio
    async def test_enabled_nonce_advanced_bounces(self, launcher: ProcessLauncherService) -> None:
        """An advanced restart nonce bounces the process."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher._last_applied_restart_nonce["p"] = "n1"
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n2"))
        launcher.stop_process_by_name.assert_not_awaited()
        launcher._stop_process_by_name_locked.assert_awaited_once_with("p")
        launcher.start_process.assert_awaited_once()
        assert launcher._last_applied_restart_nonce["p"] == "n2"

    @pytest.mark.asyncio
    async def test_enabled_seeded_nonce_unchanged_noop(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A running process whose nonce equals the boot-seeded baseline is a no-op."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        launcher._last_applied_restart_nonce["p"] = "n1"
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n1"))
        launcher.stop_process_by_name.assert_not_awaited()
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retried_patch_same_nonce_bounces_once_then_noops(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 PATCH retry idempotency (reconcile leg): a re-sent nonce never double-bounces.

        Given: a running process with NO pre-seeded nonce baseline, so the
            first reconcile pass records 'n1' through the real
            _reconcile_restart/_reconcile_start_owned path,
        When: a second pass re-reads a FRESH identical config carrying the
            same nonce (a retried PATCH wrote a harmless identical version),
        Then: the first pass stops once, starts once, and records the nonce;
            the second pass takes the running no-op branch leaving both stop
            and start counts unchanged.
        """
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n1"))
        launcher.stop_process_by_name.assert_not_awaited()
        launcher._stop_process_by_name_locked.assert_awaited_once_with("p")
        launcher.start_process.assert_awaited_once()
        assert launcher._last_applied_restart_nonce["p"] == "n1"
        launcher.started_processes["p"] = MagicMock()
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n1"))
        assert launcher._stop_process_by_name_locked.await_count == 1
        assert launcher.start_process.await_count == 1

    @pytest.mark.asyncio
    async def test_parked_first_operator_nonce_recovers(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A parked process with an unapplied restart nonce is recovered (bounced).

        Regression (review): the first operator restart of a parked process
        must NOT be swallowed as an adopted baseline — it is the recovery
        signal. With the baseline seeded at boot, an unrecorded nonce here is a
        genuine restart request.
        """
        self._instrument(launcher)
        launcher._parked_processes.add("p")
        await launcher._reconcile_one(self._cfg("p", enabled=True, restart_nonce="n1"))
        launcher.start_process.assert_awaited_once()
        assert launcher._last_applied_restart_nonce["p"] == "n1"

    @pytest.mark.asyncio
    async def test_disabled_running_stops(self, launcher: ProcessLauncherService) -> None:
        """A disabled, running process is stopped."""
        self._instrument(launcher)
        launcher.started_processes["p"] = MagicMock()
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        launcher.stop_process_by_name.assert_awaited_once_with("p")

    @pytest.mark.asyncio
    async def test_disabled_parked_stops(self, launcher: ProcessLauncherService) -> None:
        """A disabled, parked process is stopped (clears the parked marker)."""
        self._instrument(launcher)
        launcher._parked_processes.add("p")
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        launcher.stop_process_by_name.assert_awaited_once_with("p")

    @pytest.mark.asyncio
    async def test_disabled_pending_restart_stops(self, launcher: ProcessLauncherService) -> None:
        """A disabled process mid-backoff is stopped (cancels the pending restart)."""
        self._instrument(launcher)
        launcher._restart_tasks["p"] = self._pending_task()
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        launcher.stop_process_by_name.assert_awaited_once_with("p")

    @pytest.mark.asyncio
    async def test_disabled_desired_running_stops(self, launcher: ProcessLauncherService) -> None:
        """A disabled process still marked desired-RUNNING is stopped."""
        self._instrument(launcher)
        launcher._desired_state["p"] = _DesiredState.RUNNING
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        launcher.stop_process_by_name.assert_awaited_once_with("p")

    @pytest.mark.asyncio
    async def test_disabled_stopped_clean_noop(self, launcher: ProcessLauncherService) -> None:
        """A disabled, stopped, clean process is a no-op."""
        self._instrument(launcher)
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        launcher.stop_process_by_name.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reconcile_skips_non_owned_and_is_fail_soft(
        self, launcher: ProcessLauncherService
    ) -> None:
        """reconcile_desired_state skips non-owned configs and survives a per-config failure."""
        self._instrument(launcher)
        owned = self._cfg("owned", enabled=True)
        not_owned = self._cfg("not_owned", enabled=True)
        boom = self._cfg("boom", enabled=True)
        launcher.get_process_configs = AsyncMock(return_value=[owned, not_owned, boom])
        launcher.autostart_includes = MagicMock(
            side_effect=lambda config: config.name != "not_owned"
        )
        original_start = launcher.start_process

        async def _start(config: ProcessConfigModel) -> None:
            if config.name == "boom":
                raise RuntimeError("spawn failed")
            await original_start(config)

        launcher.start_process = AsyncMock(side_effect=_start)
        await launcher.reconcile_desired_state()
        started = {call.args[0].name for call in launcher.start_process.await_args_list}
        assert "owned" in started
        assert "not_owned" not in started


class TestReconcileHardening:
    """Failure damping, pass timeout, and §8 concurrency guarantees."""

    @staticmethod
    def _cfg(
        name: str,
        *,
        enabled: bool = True,
        role: ProcessRoleEnum = ProcessRoleEnum.CORE,
        restart_nonce: str | None = None,
    ) -> ProcessConfigModel:
        """Build a minimal owned config (delegates to the P0.3 helper).

        Args:
            name: Process name.
            enabled: Desired-state enabled flag.
            role: Process role.
            restart_nonce: Persisted operator restart nonce.

        Returns:
            A populated ProcessConfigModel.
        """
        return TestReconcileDesiredState._cfg(
            name, enabled=enabled, role=role, restart_nonce=restart_nonce
        )

    @staticmethod
    def _instrument(launcher: ProcessLauncherService) -> None:
        """Replace spawn/stop/scope primitives (delegates to the P0.3 helper).

        Args:
            launcher: The launcher under test.
        """
        TestReconcileDesiredState._instrument(launcher)

    @pytest.mark.asyncio
    async def test_parks_after_consecutive_start_failures(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A permanently failing enabled config parks after the budget.

        Without damping every ~10s tick would fail-start forever
        (run-record churn); after the budget the parked no-op row takes
        over and no further spawn is attempted.
        """
        self._instrument(launcher)
        launcher.start_process = AsyncMock(side_effect=RuntimeError("boom"))
        cfg = self._cfg("p")
        budget = launcher_module._RECONCILE_START_FAILURE_BUDGET
        for _ in range(budget):
            with pytest.raises(RuntimeError):
                await launcher._reconcile_one(cfg)
        assert launcher.is_parked("p") is True
        assert "p" not in launcher._desired_state
        assert "p" not in launcher._restart_configs
        await launcher._reconcile_one(cfg)
        assert launcher.start_process.await_count == budget

    @pytest.mark.asyncio
    async def test_wedged_start_counts_toward_budget_and_parks(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A start that HANGS (timeout-cancelled) burns budget like a raise.

        wait_for injects CancelledError, which _reconcile_one's except
        Exception never sees — without counting in the TimeoutError
        branch a perpetually hanging start would be cancelled and
        retried every tick forever, orphaning executor work each time.
        """
        self._instrument(launcher)
        monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 0.02)

        async def _hang(config: ProcessConfigModel) -> None:
            await asyncio.sleep(5)

        launcher.start_process = AsyncMock(side_effect=_hang)
        cfg = self._cfg("p")
        launcher.get_process_configs = AsyncMock(return_value=[cfg])
        launcher.autostart_includes = MagicMock(return_value=True)
        budget = launcher_module._RECONCILE_START_FAILURE_BUDGET
        for _ in range(budget):
            await launcher.reconcile_desired_state()
        assert launcher.is_parked("p") is True
        assert "p" not in launcher._desired_state
        await launcher.reconcile_desired_state()
        assert launcher.start_process.await_count == budget

    @pytest.mark.asyncio
    async def test_failure_counter_resets_on_success(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A successful start wipes the consecutive-failure counter."""
        self._instrument(launcher)
        launcher.start_process = AsyncMock(side_effect=RuntimeError("boom"))
        cfg = self._cfg("p")
        for _ in range(2):
            with pytest.raises(RuntimeError):
                await launcher._reconcile_one(cfg)
        assert launcher._reconcile_start_failures["p"] == 2
        launcher.start_process = AsyncMock()
        await launcher._reconcile_one(cfg)
        assert "p" not in launcher._reconcile_start_failures

    @pytest.mark.asyncio
    async def test_superseded_failure_does_not_park_live_successor(
        self,
        launcher: ProcessLauncherService,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A queued successor wins the handoff before the old failure is counted."""
        self._instrument(launcher)
        cfg = self._cfg("p")
        launcher._reconcile_start_failures["p"] = (
            launcher_module._RECONCILE_START_FAILURE_BUDGET - 1
        )
        prepare_entered = asyncio.Event()
        release_failure = asyncio.Event()

        async def fail_after_handoff(
            _config: ProcessConfigModel,
            _classification: object = None,
            _registry_catalog: object = None,
        ) -> ProcessConfigModel:
            prepare_entered.set()
            await release_failure.wait()
            raise RuntimeError("old start failed")

        monkeypatch.setattr(
            launcher,
            "_prepare_owned_config_for_start",
            fail_after_handoff,
        )
        reconcile_task = asyncio.create_task(launcher._reconcile_one(cfg))
        await prepare_entered.wait()

        successor = MagicMock()

        async def install_successor() -> None:
            async with launcher._restart_lock_for("p"):
                launcher.started_processes["p"] = successor

        successor_task = asyncio.create_task(install_successor())
        await asyncio.sleep(0)
        assert successor_task.done() is False
        release_failure.set()

        with pytest.raises(RuntimeError, match="old start failed"):
            await reconcile_task
        await successor_task

        assert launcher.started_processes["p"] is successor
        assert "p" not in launcher._reconcile_start_failures
        assert launcher.is_parked("p") is False

    @pytest.mark.asyncio
    async def test_failed_restart_stays_parked_and_abandons_nonce_after_budget(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A failing operator restart of a parked process ends in a bounded park.

        The parked marker survives every failed attempt (§8: parked stays
        parked on a FAILED explicit restart), and after the budget the
        nonce is recorded as applied so the bounce loop ends; a further
        tick is a parked no-op.
        """
        self._instrument(launcher)
        launcher.start_process = AsyncMock(side_effect=RuntimeError("boom"))
        launcher._park("p")
        cfg = self._cfg("p", restart_nonce="n1")
        budget = launcher_module._RECONCILE_START_FAILURE_BUDGET
        for _ in range(budget):
            with pytest.raises(RuntimeError):
                await launcher._reconcile_one(cfg)
            assert launcher.is_parked("p") is True
        assert launcher._last_applied_restart_nonce["p"] == "n1"
        await launcher._reconcile_one(cfg)
        assert launcher.start_process.await_count == budget

    @pytest.mark.asyncio
    async def test_budget_park_then_failed_fresh_nonce_never_reenters_carousel(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 parked-stays-parked: a REAL budget park survives a failing fresh-nonce episode.

        Given: a name parked through the REAL failure budget driven through
            the REAL start_process — only the thread-spawn seam
            _start_in_process is poisoned to raise, so the success-side
            _unpark inside start_process stays live and a mutation moving it
            into the failed-start path flips the parked assertions below,
        When: a FRESH restart nonce arrives with the spawn still poisoned (a
            full second budget of raising _reconcile_one calls, each a
            genuine bounce attempt on the re-armed budget),
        Then: the parked marker survives EVERY failed attempt, the exhausted
            budget records the nonce as applied by design (recovery is a
            fresh nonce), and one further tick is a parked no-op — the
            poisoned-spawn count stays flat and no delayed restart is
            pending — never the start carousel.
        """
        _stub_run_tracking(launcher)
        budget = launcher_module._RECONCILE_START_FAILURE_BUDGET
        plain = self._cfg("p")
        bounced = self._cfg("p", restart_nonce="n2")
        with patch.object(
            launcher, "_start_in_process", side_effect=RuntimeError("boot poison")
        ) as poisoned:
            for _ in range(budget):
                with pytest.raises(RuntimeError, match="boot poison"):
                    await launcher._reconcile_one(plain)
            assert launcher.is_parked("p") is True
            assert "p" not in launcher._desired_state
            assert poisoned.await_count == budget
            for attempt in range(1, budget + 1):
                with pytest.raises(RuntimeError, match="boot poison"):
                    await launcher._reconcile_one(bounced)
                assert launcher.is_parked("p") is True
                assert poisoned.await_count == budget + attempt
            assert launcher._last_applied_restart_nonce["p"] == "n2"
            await launcher._reconcile_one(bounced)
            assert poisoned.await_count == 2 * budget
        assert launcher._has_pending_restart("p") is False

    @pytest.mark.asyncio
    async def test_new_nonce_rearms_the_failure_budget(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A changed restart nonce resets the consecutive-failure counter."""
        self._instrument(launcher)
        launcher.start_process = AsyncMock(side_effect=RuntimeError("boom"))
        budget = launcher_module._RECONCILE_START_FAILURE_BUDGET
        cfg_n1 = self._cfg("p", restart_nonce="n1")
        for _ in range(budget - 1):
            with pytest.raises(RuntimeError):
                await launcher._reconcile_one(cfg_n1)
        assert launcher._reconcile_start_failures["p"] == budget - 1
        cfg_n2 = self._cfg("p", restart_nonce="n2")
        with pytest.raises(RuntimeError):
            await launcher._reconcile_one(cfg_n2)
        assert launcher._reconcile_start_failures["p"] == 1
        assert launcher.is_parked("p") is False

    @pytest.mark.asyncio
    async def test_disable_clears_the_failure_counter(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Disabling a failing config wipes its counter for a fresh re-enable."""
        self._instrument(launcher)
        launcher._reconcile_start_failures["p"] = 3
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        assert "p" not in launcher._reconcile_start_failures

    @pytest.mark.asyncio
    async def test_strategy_scope_failure_fails_closed_without_spawn(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8: a scope failure at reconcile-start never spawns the strategy."""
        self._instrument(launcher)
        launcher._resolve_autostart_strategy_scope = AsyncMock(
            side_effect=RuntimeError("grant revoked")
        )
        cfg = self._cfg("strategy_x", role=ProcessRoleEnum.STRATEGY)
        with pytest.raises(RuntimeError):
            await launcher._reconcile_one(cfg)
        launcher.start_process.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_wedged_convergence_times_out_and_pass_continues(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung stop is cancelled by the per-process ceiling; the pass moves on.

        Without the ceiling a wedged ``instance.stop()`` would hold
        ``_reconcile_lock`` forever, stalling every future tick and nudge.
        """
        self._instrument(launcher)
        monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 0.05)

        async def _hang(name: str) -> None:
            await asyncio.sleep(5)

        launcher.stop_process_by_name = AsyncMock(side_effect=_hang)
        launcher.started_processes["wedged"] = MagicMock()
        wedged = self._cfg("wedged", enabled=False)
        healthy = self._cfg("healthy")
        launcher.get_process_configs = AsyncMock(return_value=[wedged, healthy])
        launcher.autostart_includes = MagicMock(return_value=True)
        await launcher.reconcile_desired_state()
        started = {call.args[0].name for call in launcher.start_process.await_args_list}
        assert "healthy" in started

    @pytest.mark.asyncio
    async def test_concurrent_passes_spawn_exactly_once(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 tick-vs-nudge: two concurrent passes produce a single spawn.

        The passes serialize on ``_reconcile_lock``; the second pass sees
        the name running (the first pass's spawn registered it) and no-ops.
        """
        self._instrument(launcher)
        cfg = self._cfg("p")

        async def _spawn(config: ProcessConfigModel) -> None:
            await asyncio.sleep(0.02)
            launcher.started_processes[config.name] = MagicMock()

        launcher.start_process = AsyncMock(side_effect=_spawn)
        launcher.get_process_configs = AsyncMock(return_value=[cfg])
        launcher.autostart_includes = MagicMock(return_value=True)
        await asyncio.gather(launcher.reconcile_desired_state(), launcher.reconcile_desired_state())
        assert launcher.start_process.await_count == 1

    @pytest.mark.asyncio
    async def test_same_nonce_bounces_exactly_once(self, launcher: ProcessLauncherService) -> None:
        """§8 retry idempotency: re-seeing an applied nonce never re-bounces."""
        self._instrument(launcher)
        cfg = self._cfg("p", restart_nonce="n1")

        async def _spawn(config: ProcessConfigModel) -> None:
            launcher.started_processes[config.name] = MagicMock()

        launcher.start_process = AsyncMock(side_effect=_spawn)
        launcher.started_processes["p"] = MagicMock()
        await launcher._reconcile_one(cfg)
        await launcher._reconcile_one(cfg)
        assert launcher.start_process.await_count == 1
        assert launcher._stop_process_by_name_locked.await_count == 1

    @pytest.mark.asyncio
    async def test_start_owned_no_self_deadlock_with_real_in_lock_cancel(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 deadlock-guard: _reconcile_start_owned runs the REAL in-lock cancel without deadlock.

        Entering through the reconcile entrypoint with the REAL
        _cancel_restart_tasks_locked (not the _instrument AsyncMock) proves the
        helper does not re-acquire the same non-reentrant lock the entrypoint
        already holds. A re-entrant acquisition would hang, which the 2s ceiling
        converts into a failure.
        """
        cfg = self._cfg("p")
        launcher.start_process = AsyncMock()
        launcher._start_native_process_monitoring = MagicMock()
        sleeper = asyncio.get_running_loop().create_task(asyncio.sleep(30))
        launcher._restart_tasks["p"] = sleeper
        started = await asyncio.wait_for(launcher._reconcile_start_owned(cfg), timeout=2.0)
        await asyncio.sleep(0)
        assert started is True
        assert sleeper.cancelled()
        assert launcher._restart_lock_for("p").locked() is False

    @pytest.mark.asyncio
    async def test_reconcile_restart_real_stop_then_start_no_deadlock(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 deadlock-guard: a real stop and start share one per-name lock hold.

        _reconcile_restart runs the REAL locked stop and the resolved start in
        one transaction. A regression that calls a public lifecycle entrypoint
        and re-acquires the same non-reentrant lock would deadlock — bounded
        here by the 2s ceiling.
        """
        fake = FakeManagedProcess()
        launcher.started_processes["p"] = fake
        launcher.start_process = AsyncMock()
        launcher._start_native_process_monitoring = MagicMock()
        await asyncio.wait_for(
            launcher._reconcile_restart(self._cfg("p", restart_nonce="n1")), timeout=2.0
        )
        assert fake.stop_completed is True
        launcher.start_process.assert_awaited_once()
        assert launcher._restart_lock_for("p").locked() is False

    @pytest.mark.asyncio
    async def test_concurrent_nonce_bump_applies_later_nonce_not_lost(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 tick-vs-nudge (no lost nudge): a nonce advancing between two overlapping passes is applied.

        The complement of the same-nonce no-double-bounce case: two concurrent
        passes read n1 then n2 (a nudge-carried bump landing while a tick is
        mid-pass); serialized on _reconcile_lock, the later pass must still see
        and apply n2 through a REAL stop rather than swallow it.
        """
        _trust_supplied_reconcile_configs(launcher)
        launcher._start_native_process_monitoring = MagicMock()
        launcher.autostart_includes = MagicMock(return_value=True)
        launcher.started_processes["p"] = FakeManagedProcess()

        async def _spawn(config: ProcessConfigModel) -> None:
            await asyncio.sleep(0.02)
            launcher.started_processes[config.name] = FakeManagedProcess()

        launcher.start_process = AsyncMock(side_effect=_spawn)
        reads = iter(
            [
                [self._cfg("p", restart_nonce="n1")],
                [self._cfg("p", restart_nonce="n2")],
            ]
        )
        launcher.get_process_configs = AsyncMock(side_effect=lambda: next(reads))
        await asyncio.gather(launcher.reconcile_desired_state(), launcher.reconcile_desired_state())
        assert launcher.start_process.await_count == 2
        assert launcher._last_applied_restart_nonce["p"] == "n2"
        assert "p" in launcher.started_processes

    def test_clear_watchdog_state_drops_reconcile_counters(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Terminal cleanup forgets the damping counter and attempted nonce."""
        launcher._reconcile_start_failures["p"] = 4
        launcher._reconcile_attempted_nonce["p"] = "n1"
        launcher._clear_watchdog_state("p")
        assert "p" not in launcher._reconcile_start_failures
        assert "p" not in launcher._reconcile_attempted_nonce

    @pytest.mark.asyncio
    async def test_park_cancels_a_pending_watchdog_restart_task(
        self, launcher: ProcessLauncherService
    ) -> None:
        """Crossing the budget cancels a delayed-restart scheduled in the race window.

        A watchdog _maybe_schedule_restart can slip in between a failed
        (or cancelled) start and the park — the helper runs outside the
        per-name lock's original hold. _clear_watchdog_state pops
        _restart_tasks WITHOUT cancelling, so without the explicit
        locked cancel the sleeper would survive untracked and later
        respawn the parked name.
        """
        cfg = self._cfg("p")
        launcher._reconcile_start_failures["p"] = (
            launcher_module._RECONCILE_START_FAILURE_BUDGET - 1
        )
        sleeper = asyncio.get_running_loop().create_task(asyncio.sleep(30))
        launcher._restart_tasks["p"] = sleeper
        await launcher._register_reconcile_start_failure(cfg)
        await asyncio.sleep(0)
        assert sleeper.cancelled()
        assert "p" not in launcher._restart_tasks
        assert launcher.is_parked("p") is True


class TestReconcileRealStop:
    """§8 state-matrix with a REAL, non-AsyncMock instance.stop().

    The §3 matrix rows all mock stop_process_by_name, so instance.stop() is
    never awaited and the per-name lock it holds around the real stop is never
    taken during a matrix row. These tests drive the REAL stop through
    reconcile so a lock-structural regression (a stop that runs without the
    transaction lock, or a start that re-nests inside its held lock) is caught
    — the blind spot the AsyncMock stub can never surface.
    """

    @staticmethod
    def _cfg(
        name: str,
        *,
        enabled: bool = True,
        restart_nonce: str | None = None,
    ) -> ProcessConfigModel:
        """Build a minimal owned config (delegates to the P0.3 helper).

        Args:
            name: Process name.
            enabled: Desired-state enabled flag.
            restart_nonce: Persisted operator restart nonce.

        Returns:
            A populated ProcessConfigModel.
        """
        return TestReconcileDesiredState._cfg(name, enabled=enabled, restart_nonce=restart_nonce)

    @pytest.mark.asyncio
    async def test_disabled_running_real_stop_completes_and_releases_lock(
        self, launcher: ProcessLauncherService
    ) -> None:
        """A disabled+running row stops a REAL instance and releases the per-name lock.

        Everything on the stop path stays real (no _instrument): the fake's
        awaitable stop actually runs under _restart_lock_for('p'), and the lock
        must be free afterwards.
        """
        fake = FakeManagedProcess(lock=launcher._restart_lock_for("p"))
        launcher.started_processes["p"] = fake
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        assert fake.stop_entered is True
        assert fake.stop_completed is True
        assert fake.lock_held_during_stop is True
        assert "p" not in launcher.started_processes
        assert launcher._restart_lock_for("p").locked() is False
        assert "p" not in launcher._terminal_no_restart_generation

    @pytest.mark.asyncio
    async def test_hung_real_stop_is_bounded_and_releases_the_lock(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A wedged REAL stop is cancelled by the ceiling, releasing the per-name lock.

        The core §8 debt: a hung instance.stop() held under _restart_lock_for
        must be bounded by the per-convergence ceiling AND the per-name lock
        must be RELEASED when the cancellation unwinds (asyncio.CancelledError
        is a BaseException, so stop_process_by_name's ``except Exception`` does
        not swallow it and the ``async with`` block releases the lock). The
        A disabled stop timeout does not charge the start-failure budget, and
        the pass still converges the healthy row. An AsyncMock stop can never
        exercise this.
        """
        _trust_supplied_reconcile_configs(launcher)
        monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 0.05)
        fake = FakeManagedProcess(hang=True)
        launcher.started_processes["p"] = fake
        launcher.start_process = AsyncMock()
        launcher._start_native_process_monitoring = MagicMock()
        launcher.get_process_configs = AsyncMock(
            return_value=[self._cfg("p", enabled=False), self._cfg("q", enabled=True)]
        )
        launcher.autostart_includes = MagicMock(return_value=True)
        await launcher.reconcile_desired_state()
        assert fake.stop_entered is True
        assert fake.stop_completed is False
        assert launcher._restart_lock_for("p").locked() is False
        assert launcher._reconcile_start_failures.get("p") is None
        started = {call.args[0].name for call in launcher.start_process.await_args_list}
        assert started == {"q"}
        fake.release.set()

    @pytest.mark.asyncio
    async def test_nonce_bounce_real_stop_then_real_start_no_reentrant_deadlock(
        self, launcher: ProcessLauncherService, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An operator restart runs a REAL stop then a REAL start without deadlocking.

        The restart holds one per-name lock across the locked stop and resolved
        start. A regression that routes either step through a public wrapper
        and re-acquires that lock would hang; the 1s ceiling converts it into a
        failure instead.
        """
        _trust_supplied_reconcile_configs(launcher)
        monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 1.0)
        fake = FakeManagedProcess()
        launcher.started_processes["p"] = fake
        launcher._start_native_process_monitoring = MagicMock()

        def _respawn(config: ProcessConfigModel) -> None:
            launcher.started_processes[config.name] = FakeManagedProcess()

        launcher.start_process = AsyncMock(side_effect=_respawn)
        launcher.get_process_configs = AsyncMock(
            return_value=[self._cfg("p", enabled=True, restart_nonce="n1")]
        )
        launcher.autostart_includes = MagicMock(return_value=True)
        await launcher.reconcile_desired_state()
        assert fake.stop_completed is True
        launcher.start_process.assert_awaited_once()
        assert launcher._last_applied_restart_nonce["p"] == "n1"
        assert launcher._restart_lock_for("p").locked() is False
        assert launcher._reconcile_start_failures.get("p") is None

    @pytest.mark.asyncio
    async def test_public_stop_during_in_flight_reconcile_start_converges_without_hang(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 deadlock-guard: a public stop racing an in-flight reconcile-start converges.

        Given: a reconcile-start that holds _restart_lock_for('p') and is
            suspended inside an instrumented spawn on an event HANDSHAKE (no
            wall-clock sleeps: the spawn signals spawn_started, then blocks
            on spawn_release BEFORE registering the instance), with the REAL
            public stop created only after spawn_started fired and then
            queued on that same lock — contention PROVEN by the lock still
            being held with the stop task unfinished after its scheduling
            slot,
        When: spawn_release is set and both complete under a 2s ceiling (a
            refactor nesting the public stop inside a held per-name lock, or
            holding the lock across the stop-start seam, would hang here and
            fail the wait_for),
        Then: the stop generation overtakes the in-flight start, so reconcile
            tears its just-spawned instance down under the lock and reports no
            successful start (False); the queued public stop then observes the
            converged absence (NOT_RUNNING), with no watchdog residue.
        """
        spawned: list[FakeManagedProcess] = []
        spawn_started = asyncio.Event()
        spawn_release = asyncio.Event()

        async def _spawn(config: ProcessConfigModel) -> None:
            spawn_started.set()
            await spawn_release.wait()
            fake = FakeManagedProcess(lock=launcher._restart_lock_for(config.name))
            spawned.append(fake)
            launcher.started_processes[config.name] = fake

        launcher.start_process = AsyncMock(side_effect=_spawn)
        launcher._start_native_process_monitoring = MagicMock()
        start_task = asyncio.create_task(launcher._reconcile_start_owned(self._cfg("p")))
        stop_task: asyncio.Task[ProcessStopResult] | None = None
        try:
            await asyncio.wait_for(spawn_started.wait(), timeout=2.0)
            stop_task = asyncio.create_task(launcher.stop_process_by_name("p"))
            await asyncio.sleep(0)
            assert launcher._restart_lock_for("p").locked() is True
            assert stop_task.done() is False
            spawn_release.set()
            started, stop_result = await asyncio.wait_for(
                asyncio.gather(start_task, stop_task), timeout=2.0
            )
            assert started is False
            assert stop_result.status is StopProcessStatusEnum.NOT_RUNNING
            fake = spawned[0]
            assert fake.stop_completed is True
            assert fake.lock_held_during_stop is True
            assert "p" not in launcher.started_processes
            assert "p" not in launcher.process_tasks
            assert launcher._restart_lock_for("p").locked() is False
            assert "p" not in launcher._desired_state
        finally:
            spawn_release.set()
            for task in (start_task, stop_task):
                if task is not None and not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    if task is not None:
                        await asyncio.wait_for(task, timeout=2.0)
        assert "p" not in launcher._restart_tasks

    @pytest.mark.asyncio
    async def test_external_stop_in_nonce_bounce_seam_prevents_successor(
        self,
        launcher: ProcessLauncherService,
    ) -> None:
        """A public stop waiting on the bounce lock invalidates its successor."""
        predecessor = FakeManagedProcess(lock=launcher._restart_lock_for("p"))
        launcher.started_processes["p"] = predecessor
        launcher._desired_state["p"] = _DesiredState.RUNNING
        summary_entered = asyncio.Event()
        release_summary = asyncio.Event()

        async def _block_internal_stop_summary() -> None:
            summary_entered.set()
            await release_summary.wait()

        launcher._emit_summary_snapshot = AsyncMock(side_effect=_block_internal_stop_summary)
        start_mock = AsyncMock()
        launcher.start_process = start_mock
        bounce_task = asyncio.create_task(
            launcher._reconcile_restart(self._cfg("p", restart_nonce="nonce-2"))
        )
        external_stop_task: asyncio.Task[ProcessStopResult] | None = None
        try:
            await asyncio.wait_for(summary_entered.wait(), timeout=2.0)
            assert launcher._restart_lock_for("p").locked() is True
            external_stop_task = asyncio.create_task(launcher.stop_process_by_name("p"))
            await asyncio.sleep(0)
            assert external_stop_task.done() is False
            assert launcher._stop_request_generation["p"] == 2
            assert launcher._desired_state["p"] is _DesiredState.STOPPED
            release_summary.set()
            bounce_result, external_stop = await asyncio.wait_for(
                asyncio.gather(bounce_task, external_stop_task),
                timeout=2.0,
            )
            assert bounce_result is False
            assert external_stop.status is StopProcessStatusEnum.NOT_RUNNING
        finally:
            release_summary.set()
            for task in (bounce_task, external_stop_task):
                if task is not None and not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    if task is not None:
                        await asyncio.wait_for(task, timeout=2.0)

        start_mock.assert_not_awaited()
        assert predecessor.stop_completed is True
        assert launcher._stop_request_generation["p"] == 2
        assert "p" not in launcher.started_processes
        assert "p" not in launcher._desired_state

    @pytest.mark.asyncio
    async def test_nonce_bounce_real_stop_and_real_start_spawn_live_successor(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 matrix: a nonce bounce runs the REAL stop AND the REAL start end-to-end.

        Given: a running FakeManagedProcess observing the per-name lock,
            import_class returning a blocking successor class, and run
            recording stubbed so the real start mints no DB rows,
        When: one reconcile pass converges a restart_nonce='n1' config (real
            stop under the lock, then real start_process spawning a live
            asyncio task),
        Then: the predecessor's stop ran under the per-name lock, the
            successor is a REAL live instance with a live task, the nonce is
            recorded applied, no failure was charged, and a subsequent real
            public stop tears the successor down cleanly — run in a finally
            block so even a failing assertion never strands the live
            successor task.
        """
        _trust_supplied_reconcile_configs(launcher)

        class _LongRunning(RegisterableProcess):
            """Blocking successor whose start waits until cancelled."""

            async def start(self) -> None:
                """Wait forever; unwinds cleanly on task cancellation."""
                await asyncio.Event().wait()

            async def stop(self) -> None:
                """No-op stop matching the launcher's instance-stop contract."""
                return None

        _stub_run_tracking(launcher)
        fake = FakeManagedProcess(lock=launcher._restart_lock_for("p"))
        launcher.started_processes["p"] = fake
        launcher.import_class = lambda path, name=None, template=None: _LongRunning
        launcher._start_native_process_monitoring = MagicMock()
        launcher.get_process_configs = AsyncMock(
            return_value=[self._cfg("p", enabled=True, restart_nonce="n1")]
        )
        launcher.autostart_includes = MagicMock(return_value=True)
        await launcher.reconcile_desired_state()
        try:
            assert fake.stop_entered is True
            assert fake.stop_completed is True
            assert fake.lock_held_during_stop is True
            assert isinstance(launcher.started_processes.get("p"), _LongRunning)
            successor_task = launcher.process_tasks.get("p")
            assert successor_task is not None
            assert successor_task.done() is False
            assert launcher._restart_lock_for("p").locked() is False
            assert launcher._last_applied_restart_nonce["p"] == "n1"
            assert launcher._reconcile_start_failures.get("p") is None
        finally:
            result = await launcher.stop_process_by_name("p")
            await asyncio.sleep(0.05)
        assert result.status is StopProcessStatusEnum.SUCCESS
        assert "p" not in launcher.started_processes
        assert "p" not in launcher.process_tasks
        assert launcher._restart_lock_for("p").locked() is False

    @pytest.mark.asyncio
    async def test_disabled_running_process_mode_row_stops_via_spawner(
        self, launcher: ProcessLauncherService
    ) -> None:
        """§8 matrix: a disabled PROCESS-mode row runs the REAL ProcessInstanceInfo.stop.

        Given: a running native ProcessInstanceInfo whose spawner registry
            holds this exact instance under its name,
        When: a disabled-row _reconcile_one drives the REAL stop path,
        Then: the spawner's terminate and cleanup both fired exactly once for
            the name, the instance left started_processes, and the per-name
            lock is released.
        """
        spawner = SimpleNamespace(processes={}, terminate=MagicMock(), cleanup=MagicMock())
        info = ProcessInstanceInfo(
            name="p",
            pid=4321,
            started_at=datetime.now(UTC),
            config={},
            process=MagicMock(),
            spawner=spawner,
        )
        spawner.processes["p"] = info
        launcher.started_processes["p"] = info
        await launcher._reconcile_one(self._cfg("p", enabled=False))
        spawner.terminate.assert_called_once_with("p")
        spawner.cleanup.assert_called_once_with("p")
        assert "p" not in launcher.started_processes
        assert launcher._restart_lock_for("p").locked() is False
