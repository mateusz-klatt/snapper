"""Run the Docker migration targets against a fake Docker CLI.

The image contains no private seed profile. These tests prove that ``db-seed``
gets the profiles of the checkout as a read-only mount, that no other
container sees them, and that a profile it can't use stops the migration.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Final

import pytest

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
_PROD_IMAGE: Final = "registry.example/snapper@sha256:" + ("a" * 64)
_PROD_REVISION: Final = "b" * 40
_COMPOSE_PROJECT: Final = "isolated-release"
_COMPOSE_FILES: Final = "compose.yml:compose.override.yml"
_COMPOSE_CONTEXT: Final = (
    f"cwd=ROOT project={_COMPOSE_PROJECT} files={_COMPOSE_FILES} image={_PROD_IMAGE}"
)
_PREFLIGHT: Final = (
    f"{_COMPOSE_CONTEXT} preflight scripts/check_release_image.py --image {_PROD_IMAGE}"
    f" --strategies-dir ./release-strategies --expected-revision {_PROD_REVISION}"
)
_COMPOSE_RUN: Final = f"{_COMPOSE_CONTEXT} compose run --rm --no-deps --pull never -T"
_PROD_SEED_PATH: Final = "ROOT/proprietary/data/seed"
_PROD_SEED: Final = (
    f"{_COMPOSE_RUN} --volume {_PROD_SEED_PATH}:/app/proprietary/data/seed:ro"
    " snapper db-seed --profile prod"
)
_FAKE_DOCKER: Final[str] = r"""#!/bin/sh
case "$1 ${2-}" in
    "compose run"|"preflight "*)
        printf 'cwd=%s project=%s files=%s image=%s %s\n' \
            "$PWD" "$COMPOSE_PROJECT_NAME" "$COMPOSE_FILE" "$SNAPPER_IMAGE" "$*" \
            >> "$FAKE_DOCKER_LOG" ;;
    "run "*) printf '%s\n' "$*" >> "$FAKE_DOCKER_LOG" ;;
    *) exit 2 ;;
esac
if [ "$1" = preflight ]; then exit "$FAKE_PREFLIGHT_STATUS"; fi
case "$*" in *" --check") exit "$FAKE_CHECK_STATUS" ;; esac
"""

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("make") is None,
    reason="the fake Docker CLI is a POSIX shell script run through make",
)


def _migrate(
    tmp_path: Path,
    target: str,
    *,
    private_files: tuple[str, ...] | None = None,
    usable: bool = True,
    preflight_ok: bool = True,
) -> tuple[bool, list[str]]:
    """Run a migration target and return its preflight and container commands.

    Args:
        tmp_path: Empty directory for the checkout and the fake Docker CLI.
        target: Make recipe for initial setup or schema-only upgrade.
        private_files: Files to create in the private seed folder, or None to omit the folder.
        usable: Whether the check of the profile succeeds.
        preflight_ok: Whether the supplied release preflight succeeds.

    Returns:
        Whether the target succeeded, and the commands with the checkout written as ``ROOT``.
    """
    checkout = tmp_path / "checkout"
    seeds = checkout / "proprietary" / "data" / "seed"
    binaries = tmp_path / "bin"
    checkout.mkdir()
    binaries.mkdir()
    if private_files is not None:
        seeds.mkdir(parents=True)
        for name in private_files:
            (seeds / name).touch()
    shutil.copy(_REPO_ROOT / "Makefile", checkout / "Makefile")
    docker = binaries / "docker"
    docker.write_text(_FAKE_DOCKER)
    docker.chmod(0o755)
    log = tmp_path / "containers"
    environment = {
        **os.environ,
        "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
        "FAKE_DOCKER_LOG": str(log),
        "FAKE_CHECK_STATUS": "0" if usable else "1",
        "FAKE_PREFLIGHT_STATUS": "0" if preflight_ok else "1",
        "SNAPPER_IMAGE": _PROD_IMAGE if target.endswith("-prod") else "klattm/snapper:latest",
        "SNAPPER_RELEASE_PYTHON": "docker preflight",
        "SNAPPER_EXPECTED_REVISION": _PROD_REVISION,
        "SNAPPER_STRATEGIES_DIR": "./release-strategies",
        "SNAPPER_SEED_DIR": "proprietary/data/seed",
        "COMPOSE_PROJECT_NAME": _COMPOSE_PROJECT,
        "COMPOSE_FILE": _COMPOSE_FILES,
    }
    result = subprocess.run(
        ["make", target, "DOCKER_NETWORK="],
        cwd=checkout,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )
    assert log.exists(), result.stderr
    commands = log.read_text().replace(str(checkout.resolve()), "ROOT").splitlines()
    return result.returncode == 0, commands


@pytest.mark.parametrize("profile", ["dev", "prod"])
def test_only_the_seed_container_sees_the_private_profiles(tmp_path: Path, profile: str) -> None:
    """Spec — private profiles come from the checkout, read-only.

    Given a checkout with a private seed profile,
    When running a Docker migration target,
    Then the check comes first, ``db-seed`` gets the folder read-only where the loader
        looks, and ``db-init`` doesn't get it.
    """
    succeeded, commands = _migrate(
        tmp_path, f"docker-migrate-{profile}", private_files=(f"{profile}.toml",)
    )

    assert succeeded
    if profile == "prod":
        assert commands == [
            f"{_PREFLIGHT} --seed-dir {_PROD_SEED_PATH}",
            f"{_PROD_SEED} --check",
            f"{_COMPOSE_RUN} snapper db-init",
            _PROD_SEED,
        ]
        return
    check, database, seed = commands
    assert database.endswith("klattm/snapper:latest db-init")
    assert "proprietary" not in database
    assert (
        "--mount type=bind,source=ROOT/proprietary/data/seed,"
        "target=/app/proprietary/data/seed,readonly " in seed
    )
    assert seed.endswith(f"klattm/snapper:latest db-seed --profile {profile}")
    assert check == f"{seed} --check"


@pytest.mark.parametrize("profile", ["dev", "prod"])
def test_an_unusable_profile_stops_before_the_database_changes(
    tmp_path: Path, profile: str
) -> None:
    """Spec — the profile is checked before the migration.

    Given a seed directory whose profile check fails,
    When running a Docker migration target,
    Then make fails after the check, and neither ``db-init`` nor ``db-seed`` runs.
    """
    succeeded, commands = _migrate(
        tmp_path, f"docker-migrate-{profile}", private_files=(), usable=False
    )

    assert not succeeded
    if profile == "prod":
        assert commands == [
            f"{_PREFLIGHT} --seed-dir {_PROD_SEED_PATH}",
            f"{_PROD_SEED} --check",
        ]
        return
    assert len(commands) == 1
    assert "source=ROOT/proprietary/data/seed" in commands[0]
    assert commands[0].endswith(f"db-seed --profile {profile} --check")


def test_checkout_without_private_seed_directory_mounts_nothing(tmp_path: Path) -> None:
    """Spec — a public checkout still seeds the bundled profile.

    Given a checkout without a private seed folder,
    When running the Docker migration for development,
    Then ``db-seed`` runs without the mount.
    """
    succeeded, commands = _migrate(tmp_path, "docker-migrate-dev")

    assert succeeded
    assert "proprietary" not in " ".join(commands)
    assert commands[-1].endswith("klattm/snapper:latest db-seed --profile dev")


def test_schema_only_upgrade_uses_the_compose_service_without_seed(tmp_path: Path) -> None:
    """Use the selected image through Compose for a schema-only upgrade.

    Given the release project configuration and a successful preflight,
    When the operator upgrades the schema without bootstrapping,
    Then only the API service's database initializer runs, without a seed mount.
    """
    succeeded, commands = _migrate(tmp_path, "docker-upgrade-prod")

    assert succeeded
    assert commands == [_PREFLIGHT, f"{_COMPOSE_RUN} snapper db-init"]


@pytest.mark.parametrize(
    ("target", "seed_option"),
    [
        ("docker-migrate-prod", f" --seed-dir {_PROD_SEED_PATH}"),
        ("docker-upgrade-prod", ""),
    ],
)
def test_rejected_release_preflight_stops_before_any_container(
    tmp_path: Path, target: str, seed_option: str
) -> None:
    """Stop a production database operation before starting any container.

    Given a release configuration that the supplied preflight rejects,
    When the operator requests a bootstrap or a schema-only upgrade,
    Then only preflight runs and receives the seed directory for bootstrap alone.
    """
    succeeded, commands = _migrate(tmp_path, target, preflight_ok=False)

    assert not succeeded
    assert commands == [f"{_PREFLIGHT}{seed_option}"]
