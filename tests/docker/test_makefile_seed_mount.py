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
_FAKE_DOCKER: Final[str] = """#!/bin/sh
case "$1" in run) echo "$*" >> "$FAKE_DOCKER_LOG" ;; esac
case "$*" in *--check) exit "$FAKE_CHECK_STATUS" ;; esac
"""

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("make") is None,
    reason="the fake Docker CLI is a POSIX shell script run through make",
)


def _migrate(
    tmp_path: Path, profile: str, *, private_files: tuple[str, ...] | None, usable: bool = True
) -> tuple[bool, list[str]]:
    """Run one migration target and return its container commands in order.

    Args:
        tmp_path: Empty directory for the checkout and the fake Docker CLI.
        profile: Seed profile that names the target, ``dev`` or ``prod``.
        private_files: Files to create in the private seed folder, or None to omit the folder.
        usable: Whether the check of the profile succeeds.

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
    }
    result = subprocess.run(
        ["make", f"docker-migrate-{profile}", "DOCKER_NETWORK="],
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
    succeeded, commands = _migrate(tmp_path, profile, private_files=(f"{profile}.toml",))

    assert succeeded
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
    succeeded, commands = _migrate(tmp_path, profile, private_files=(), usable=False)

    assert not succeeded
    assert len(commands) == 1
    assert "source=ROOT/proprietary/data/seed" in commands[0]
    assert commands[0].endswith(f"db-seed --profile {profile} --check")


def test_checkout_without_private_seed_directory_mounts_nothing(tmp_path: Path) -> None:
    """Spec — a public checkout still seeds the bundled profile.

    Given a checkout without a private seed folder,
    When running the Docker migration for development,
    Then ``db-seed`` runs without the mount.
    """
    succeeded, commands = _migrate(tmp_path, "dev", private_files=None)

    assert succeeded
    assert "proprietary" not in " ".join(commands)
    assert commands[-1].endswith("klattm/snapper:latest db-seed --profile dev")
