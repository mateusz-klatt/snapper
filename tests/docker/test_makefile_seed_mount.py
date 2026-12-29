"""Run the Docker migration targets against a fake Docker CLI.

The image contains no private seed profile. These tests prove that ``db-seed``
gets the profiles of the checkout as a read-only mount, and that no other
container sees them.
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
"""

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("make") is None,
    reason="the fake Docker CLI is a POSIX shell script run through make",
)


def _migrate(tmp_path: Path, profile: str, *, private_files: tuple[str, ...]) -> tuple[str, str]:
    """Run one migration target and return its two container commands.

    Args:
        tmp_path: Empty directory for the checkout and the fake Docker CLI.
        profile: Seed profile that names the target, ``dev`` or ``prod``.
        private_files: Files to create in the private seed folder of the checkout.

    Returns:
        The ``db-init`` and the ``db-seed`` command, with the checkout written as ``ROOT``.
    """
    checkout = tmp_path / "checkout"
    seeds = checkout / "proprietary" / "data" / "seed"
    binaries = tmp_path / "bin"
    for directory in (seeds, binaries):
        directory.mkdir(parents=True)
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
    }
    subprocess.run(
        ["make", f"docker-migrate-{profile}", "DOCKER_NETWORK="],
        cwd=checkout,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    database, seed = log.read_text().replace(str(checkout.resolve()), "ROOT").splitlines()
    return database, seed


@pytest.mark.parametrize("profile", ["dev", "prod"])
def test_only_the_seed_container_sees_the_private_profiles(tmp_path: Path, profile: str) -> None:
    """Spec — private profiles come from the checkout, read-only.

    Given a checkout with a private seed profile,
    When running a Docker migration target,
    Then ``db-seed`` gets the folder read-only where the loader looks, and ``db-init`` doesn't.
    """
    database, seed = _migrate(tmp_path, profile, private_files=(f"{profile}.toml",))

    assert database.endswith("klattm/snapper:latest db-init")
    assert "proprietary" not in database
    assert "-v ROOT/proprietary/data/seed:/app/proprietary/data/seed:ro " in seed
    assert seed.endswith(f"klattm/snapper:latest db-seed --profile {profile}")


@pytest.mark.parametrize("private_files", [(), ("README.md",)])
def test_checkout_without_private_profiles_mounts_nothing(
    tmp_path: Path, private_files: tuple[str, ...]
) -> None:
    """Spec — a public checkout still seeds the bundled profile.

    Given a checkout whose private seed folder holds no profile,
    When running the Docker migration for development,
    Then ``db-seed`` runs without the mount.
    """
    _, seed = _migrate(tmp_path, "dev", private_files=private_files)

    assert "proprietary" not in seed
    assert seed.endswith("klattm/snapper:latest db-seed --profile dev")
