"""Run ``make docker-push`` against a fake Docker CLI.

The target publishes one image under two names: the checked-out commit and
``latest``. These tests prove that it publishes nothing when the names differ.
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
last=
for argument in "$@"; do last=$argument; done
case "$1" in
    push) echo "$last" >> "$FAKE_DOCKER_DIR/pushed" ;;
    image) cat "$FAKE_DOCKER_DIR/${last##*:}" && test ! -e "$FAKE_DOCKER_DIR/broken" ;;
esac
"""

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("make") is None,
    reason="the fake Docker CLI is a POSIX shell script run through make",
)


def _git(checkout: Path, *arguments: str) -> str:
    """Run one Git command in the temporary checkout and return its output."""
    identity = ("-c", "user.name=test", "-c", "user.email=test@example.invalid")
    command = ["git", *identity, *arguments]
    return subprocess.run(
        command, cwd=checkout, check=True, capture_output=True, text=True
    ).stdout.strip()


def _push(
    tmp_path: Path, commit_image: str | None, latest_image: str | None, *, broken: bool = False
) -> tuple[int, str]:
    """Push from a clean checkout whose two tags name the given images.

    Args:
        tmp_path: Empty directory for the checkout and the fake Docker CLI.
        commit_image: Image ID behind the commit tag, or None when the tag is missing.
        latest_image: Image ID behind ``latest``, or None when the tag is missing.
        broken: Let every image lookup print its answer and still fail.

    Returns:
        The exit status of make, and the pushed names with the commit written as ``COMMIT``.
    """
    checkout = tmp_path / "checkout"
    images = tmp_path / "images"
    binaries = tmp_path / "bin"
    for directory in (checkout, images, binaries):
        directory.mkdir()
    shutil.copy(_REPO_ROOT / "Makefile", checkout / "Makefile")
    _git(checkout, "init", "--quiet")
    _git(checkout, "add", "Makefile")
    _git(checkout, "commit", "--quiet", "--no-verify", "--no-gpg-sign", "-m", "Makefile only")
    commit = _git(checkout, "rev-parse", "--short=9", "HEAD")
    for tag, image in ((commit, commit_image), ("latest", latest_image)):
        if image is not None:
            (images / tag).write_text(f"{image}\n")
    if broken:
        (images / "broken").touch()
    docker = binaries / "docker"
    docker.write_text(_FAKE_DOCKER)
    docker.chmod(0o755)
    environment = {
        **os.environ,
        "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
        "FAKE_DOCKER_DIR": str(images),
    }
    result = subprocess.run(
        ["make", "docker-push"],
        cwd=checkout,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )
    pushed = images / "pushed"
    names = pushed.read_text() if pushed.exists() else ""
    return result.returncode, names.replace(commit, "COMMIT")


def test_push_sends_the_commit_tag_before_latest(tmp_path: Path) -> None:
    """Spec — one image under both names is published.

    Given the commit tag and ``latest`` on the same local image,
    When running ``make docker-push``,
    Then the commit tag is pushed first and ``latest`` second.
    """
    status, pushed = _push(tmp_path, "sha256:a", "sha256:a")

    assert status == 0
    assert pushed == "klattm/snapper:COMMIT\nklattm/snapper:latest\n"


@pytest.mark.parametrize(
    ("commit_image", "latest_image"),
    [("sha256:a", "sha256:b"), (None, "sha256:b"), ("sha256:a", None), (None, None)],
)
def test_push_refuses_tags_that_are_not_one_image(
    tmp_path: Path, commit_image: str | None, latest_image: str | None
) -> None:
    """Spec — nothing is published under a wrong or missing name.

    Given two tags on different images, or at least one missing tag,
    When running ``make docker-push``,
    Then make fails before the first push.
    """
    status, pushed = _push(tmp_path, commit_image, latest_image)

    assert status != 0
    assert pushed == ""


def test_push_refuses_an_image_id_from_a_failed_lookup(tmp_path: Path) -> None:
    """Spec — an answer that came with an error proves nothing.

    Given a Docker CLI that prints the same image ID for both tags but fails,
    When running ``make docker-push``,
    Then make fails before the first push.
    """
    status, pushed = _push(tmp_path, "sha256:a", "sha256:a", broken=True)

    assert status != 0
    assert pushed == ""
