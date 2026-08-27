"""Deployment contract tests for bounded PostgreSQL recovery settings."""

from pathlib import Path
from typing import Final
from typing import cast

import yaml

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
_COMPOSE_FILE: Final[Path] = _REPO_ROOT / "docker-compose.yml"
_ENV_EXAMPLE_FILE: Final[Path] = _REPO_ROOT / ".env.example"
_TIMEOUT_KEYS: Final[frozenset[str]] = frozenset({"DB_CONNECT_TIMEOUT_S", "DB_COMMAND_TIMEOUT_S"})


def _compose_services() -> dict[str, dict[str, object]]:
    """Load typed service mappings from the production Compose document."""
    document = cast(
        dict[str, object],
        yaml.safe_load(_COMPOSE_FILE.read_text(encoding="utf-8")),
    )
    return cast(dict[str, dict[str, object]], document["services"])


def _environment(service: dict[str, object]) -> dict[str, str]:
    """Return list- or mapping-style Compose environment as a mapping."""
    raw_environment = service.get("environment", [])
    if isinstance(raw_environment, dict):
        return {str(key): str(value) for key, value in raw_environment.items()}
    entries = cast(list[str], raw_environment)
    return dict(entry.split("=", 1) for entry in entries)


def test_postgres_timeouts_are_explicitly_pinned_only_on_api_service() -> None:
    """Spec — default Compose configuration scopes timeout pins to the API.

    Given: The production Compose topology and shared environment example,
    When: Explicit PostgreSQL timeout entries are inspected,
    Then: The API pins 10/120 and neither siblings nor shared defaults pin them.
    """
    services = _compose_services()
    api_environment = _environment(services["snapper"])
    assert api_environment["DB_CONNECT_TIMEOUT_S"] == "10"
    assert api_environment["DB_COMMAND_TIMEOUT_S"] == "120"

    for service_name, service in services.items():
        if service_name == "snapper":
            continue
        assert _TIMEOUT_KEYS.isdisjoint(_environment(service))

    active_example_lines = {
        line.strip()
        for line in _ENV_EXAMPLE_FILE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }
    assert all(
        not any(line.startswith(f"{key}=") for line in active_example_lines)
        for key in _TIMEOUT_KEYS
    )
