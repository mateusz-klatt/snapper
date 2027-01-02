"""Compose and discovery contract for read-only strategy schema exposure on the API."""

import sys
from pathlib import Path
from typing import Final
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
import yaml

from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.registry import _PROCESS_REGISTRY
from snapper.application.process_manager.registry import discover_processes
from snapper.application.process_manager.registry import get_registered_processes
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import StartProcessStatusEnum

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
_COMPOSE_FILE: Final[Path] = _REPO_ROOT / "docker-compose.yml"
_STRATEGIES_SOURCE: Final[str] = "${SNAPPER_STRATEGIES_DIR:-./proprietary}/src"
_API_PYTHONPATH_VALUE: Final[str] = "/app/proprietary-strategies/src"
_STRATEGIES_PYTHONPATH_VALUE: Final[str] = "/app/proprietary/src"
_EXTRA_PACKAGES_VALUE: Final[str] = "strategies"


def _compose_services() -> dict[str, dict[str, object]]:
    """Load the repository Compose services mapping."""
    document: object = yaml.safe_load(_COMPOSE_FILE.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    raw_services = document.get("services")
    assert isinstance(raw_services, dict)
    services: dict[str, dict[str, object]] = {}
    for name, definition in raw_services.items():
        assert isinstance(name, str)
        assert isinstance(definition, dict)
        services[name] = definition
    return services


def _service_env_map(service: dict[str, object]) -> dict[str, str]:
    """Parse a Compose service environment block into a string key-value mapping."""
    raw_env = service.get("environment")
    result: dict[str, str] = {}
    if isinstance(raw_env, list):
        for entry in raw_env:
            assert isinstance(entry, str)
            key, sep, value = entry.partition("=")
            assert sep == "="
            result[key] = value
    elif isinstance(raw_env, dict):
        for key, value in raw_env.items():
            assert isinstance(key, str)
            result[key] = str(value)
    return result


def _strategy_mounts(service: dict[str, object]) -> list[object]:
    """Find every mount targeting either proprietary package directory."""
    raw_volumes = service.get("volumes")
    assert isinstance(raw_volumes, list)
    mounts: list[object] = []
    for entry in raw_volumes:
        if isinstance(entry, dict):
            target = entry.get("target")
        else:
            assert isinstance(entry, str)
            source, _, remainder = entry.partition(":")
            target = remainder.partition(":")[0] or source
        assert isinstance(target, str)
        if target.startswith("/app/proprietary"):
            mounts.append(entry)
    return mounts


def test_api_service_mirrors_read_only_strategy_package_discovery() -> None:
    """API service shares read-only strategy discovery with the strategies container.

    Given: The repository docker-compose.yml defining snapper and snapper-strategies,
    When: Both services' environment variables and volumes are inspected,
    Then: Each service mounts the configured checkout's src directory read-only at
        its own PYTHONPATH. This keeps the API's baked migrations available and
        lets the API expose strategy schemas with embedded execution disabled.
    """
    services = _compose_services()
    api_service = services["snapper"]
    strategies_service = services["snapper-strategies"]

    api_env = _service_env_map(api_service)
    strategies_env = _service_env_map(strategies_service)

    assert api_env["PROCESS_AUTOSTART_PROFILE"] == "api"
    assert api_env["STRATEGIES_EMBEDDED"] == "false"
    assert api_env["PYTHONPATH"] == _API_PYTHONPATH_VALUE
    assert api_env["STRATEGY_EXTRA_PACKAGES"] == _EXTRA_PACKAGES_VALUE
    assert strategies_env["PYTHONPATH"] == _STRATEGIES_PYTHONPATH_VALUE
    assert api_env["STRATEGY_EXTRA_PACKAGES"] == strategies_env["STRATEGY_EXTRA_PACKAGES"]

    for service, environment in ((api_service, api_env), (strategies_service, strategies_env)):
        assert _strategy_mounts(service) == [
            {
                "type": "bind",
                "source": _STRATEGIES_SOURCE,
                "target": environment["PYTHONPATH"],
                "read_only": True,
                "bind": {"create_host_path": True},
            }
        ]


def test_api_discovers_extra_strategy_schema_without_running_duplicate_instance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """API discovers extra strategy schemas while refusing local strategy execution.

    Given: An out-of-tree strategy package mounted on sys.path and configured via
        STRATEGY_EXTRA_PACKAGES alongside an API launcher with STRATEGIES_EMBEDDED=false,
    When: Process discovery runs and a local start is requested for the discovered strategy,
    Then: The strategy's parameter schema is registered for API schema reads while
        the API launcher refuses to start a duplicate local strategy instance.
    """
    pkg_name = "xapi_strategy_probe"
    process_name = "strategy_xapi_probe"
    pkg_dir = tmp_path / pkg_name
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text('"""Synthetic API discovery package."""\n')
    (pkg_dir / "probe_strategy.py").write_text(
        '"""Synthetic out-of-tree strategy for API schema discovery verification."""\n'
        "\n"
        "from pydantic import BaseModel\n"
        "\n"
        "from snapper.application.process_manager.models import RegisterableProcess\n"
        "from snapper.application.process_manager.registry import register_process\n"
        "from snapper.core.types import ProcessRoleEnum\n"
        "\n"
        "\n"
        "class ProbeParams(BaseModel):\n"
        '    """Minimal parameter schema."""\n'
        "\n"
        "    lookback_days: int = 50\n"
        "\n"
        "\n"
        f'@register_process("{process_name}", role=ProcessRoleEnum.STRATEGY, '
        "parameters_model=ProbeParams)\n"
        "class ProbeStrategy(RegisterableProcess):\n"
        '    """Minimal registerable strategy process."""\n'
        "\n"
        "    async def start(self) -> None:\n"
        '        """No-op start hook."""\n'
        "\n"
        "    async def stop(self) -> None:\n"
        '        """No-op stop hook."""\n',
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    fake_bootstrap = MagicMock()
    fake_bootstrap.strategy_extra_packages = pkg_name
    try:
        with patch(
            "snapper.application.process_manager.registry.get_bootstrap_settings",
            return_value=fake_bootstrap,
        ):
            discover_processes()

        registered = get_registered_processes()
        assert process_name in registered
        entry = registered[process_name]
        assert entry.role is ProcessRoleEnum.STRATEGY
        assert entry.parameters_schema is not None
        properties = entry.parameters_schema.get("properties")
        assert isinstance(properties, dict)
        assert "lookback_days" in properties

        api_settings = MagicMock()
        api_settings.process_autostart_profile = ProcessAutostartProfileEnum.API
        api_settings.strategies_embedded = False
        api_settings.zmq_broker_embedded = False
        launcher = ProcessLauncherService(api_settings)
        config = ProcessConfigModel(
            name=process_name,
            class_path=entry.class_path,
            enabled=True,
            mode=ProcessModeEnum.THREAD,
            method="start",
            parameters={},
            role=ProcessRoleEnum.STRATEGY,
        )
        refusal = launcher._reject_external_process_start(
            process_name,
            config,
            {"role": ProcessRoleEnum.STRATEGY.value},
        )
        assert refusal is not None
        assert refusal.status is StartProcessStatusEnum.ERROR
        assert "STRATEGIES_EMBEDDED=false" in refusal.message
    finally:
        _PROCESS_REGISTRY.pop(process_name, None)
        for mod_name in list(sys.modules):
            if mod_name == pkg_name or mod_name.startswith(f"{pkg_name}."):
                sys.modules.pop(mod_name, None)
