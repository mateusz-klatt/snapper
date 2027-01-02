"""Verify release preflight without a Docker daemon or production configuration."""

import csv
import json
import os
import runpy
import subprocess
import sys
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import TypedDict
from unittest.mock import Mock
from unittest.mock import patch

import pytest

from scripts import check_release_image

_IMAGE = "registry.example/snapper@sha256:" + "a" * 64
_IMAGE_ID = "sha256:" + "b" * 64
_REVISION = "c" * 40
_PRIVATE = "PRIVATE_CONFIGURATION_SENTINEL"
_RUNTIME_SERVICES = (
    "snapper",
    "snapper-broker",
    "snapper-feed",
    "snapper-strategies",
    "snapper-egress",
    "snapper-notify",
    "snapper-web",
    "snapper-delegate",
)


class Service(TypedDict):
    """The Compose fields needed for one service fixture."""

    image: str
    volumes: list[object]


def _bind(source: Path, target: str, *, read_only: bool = True) -> dict[str, object]:
    """Build a resolved Compose bind without an environment block."""
    return {"type": "bind", "source": str(source), "target": target, "read_only": read_only}


@dataclass
class Docker:
    """Return scripted data and keep every invocation available for assertions."""

    services: dict[str, Service]
    image_record: dict[str, object]
    calls: list[tuple[list[str], object]] = field(default_factory=list)
    help_output: dict[str, str] = field(default_factory=dict)
    failure: str = ""
    compose_output: str | None = None
    inspect_output: str | None = None
    volume_metadata: dict[str, object] = field(default_factory=dict)
    project: str | None = "release"
    volume_listing: str = ""
    volume_probe_status: int = 0
    volume_mount_statuses: dict[str, int] = field(default_factory=dict)

    def run(self, arguments: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        """Simulate inspection, Compose configuration, and isolated probes."""
        self.calls.append((arguments, kwargs["env"]))
        operation = arguments[1]
        if operation == self.failure:
            raise subprocess.CalledProcessError(1, arguments, _PRIVATE, _PRIVATE)
        if operation == "image":
            output = self.inspect_output or json.dumps([self.image_record])
        elif operation == "compose":
            output = self.compose_output or json.dumps(
                {"services": self.services, "volumes": self.volume_metadata, "name": self.project}
            )
        elif operation == "volume":
            output = self.volume_listing
        elif "--mount" in arguments:
            assert operation == "run" and arguments[-2] == "-c"
            mount = arguments[arguments.index("--mount") + 1]
            status = self.volume_mount_statuses.get(mount, self.volume_probe_status)
            if status:
                raise subprocess.CalledProcessError(status, arguments, _PRIVATE, _PRIVATE)
            output = ""
        else:
            assert operation == "run" and arguments[-1] == "--help"
            command = arguments[-2]
            output = self.help_output.get(
                command,
                f"\x1b[1m Usage: snapper {command} [OPTIONS]\x1b[0m\n"
                "╭─ Options ────────────────────────────────────────────╮\n"
                "│ --profile               <str>   Seed profile name  │\n"
                "│ --check                 <bool>  Validate profile   │\n"
                "│ --expected-setting-id   <int>   Current setting ID │\n"
                "╰─────────────────────────────────────────────────────╯\n",
            )
        return subprocess.CompletedProcess(arguments, 0, stdout=output, stderr="")


@pytest.fixture
def docker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Docker:
    """Replace Docker and point runtime mount paths at an isolated checkout."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SNAPPER_IMAGE", "some-other-image:old")
    monkeypatch.setenv("SNAPPER_STRATEGIES_DIR", "some-other-strategies")
    (tmp_path / "private/src").mkdir(parents=True)
    services: dict[str, Service] = {
        name: {"image": _IMAGE, "volumes": []} for name in _RUNTIME_SERVICES
    }
    services["snapper"]["volumes"] = [
        _bind(tmp_path / "release data", "/app/data", read_only=False),
        _bind(tmp_path / "private/src", "/app/proprietary-strategies/src"),
        {"type": "volume", "source": "reports", "target": "/app/reports"},
    ]
    services["snapper-strategies"]["volumes"] = [
        _bind(tmp_path / "private/src", "/app/proprietary/src")
    ]
    instance = Docker(
        services,
        {
            "Id": _IMAGE_ID,
            "RepoDigests": [_IMAGE],
            "Config": {"Labels": {"org.opencontainers.image.revision": _REVISION}},
        },
    )
    monkeypatch.setattr(check_release_image.subprocess, "run", instance.run)
    return instance


def _named_data(key: str = "database", *, subpath: str | None = None) -> dict[str, object]:
    """Mount a named Compose volume at the runtime data root."""
    mount: dict[str, object] = {"type": "volume", "source": key, "target": "/app/data"}
    if subpath is not None:
        mount["volume"] = {"subpath": subpath}
    return mount


def _volume_mount_arguments(docker: Docker) -> list[str]:
    """Read the single CSV argument supplied to each named volume probe."""
    return [
        arguments[arguments.index("--mount") + 1]
        for arguments, _ in docker.calls
        if "--mount" in arguments
    ]


def _arguments(*extra: str) -> list[str]:
    """Select a digest and its revision with a checkout-relative strategy root."""
    return [
        "--image",
        _IMAGE,
        "--strategies-dir",
        "./private",
        "--expected-revision",
        _REVISION,
        *extra,
    ]


def test_preflight_has_no_runtime_or_seed_side_effects(
    docker: Docker, capsys: pytest.CaptureFixture[str]
) -> None:
    """Print the exact local image identity after read-only release checks.

    Given: Resolved Compose services select the same digest and source-only mounts.
    When: Schema-only preflight runs without a seed directory.
    Then: It passes one image and the strategy root to Compose and only probes db-init help.
    """
    assert check_release_image.main(_arguments()) == 0
    inspect, compose, probe = docker.calls
    assert inspect == (["docker", "image", "inspect", _IMAGE], None)
    assert compose[0] == [
        "docker",
        "compose",
        "--profile",
        "delegate",
        "config",
        "--format",
        "json",
        "--no-env-resolution",
    ]
    assert isinstance(compose[1], dict)
    assert compose[1]["SNAPPER_IMAGE"] == _IMAGE
    assert compose[1]["SNAPPER_STRATEGIES_DIR"] == "./private"
    assert os.environ["SNAPPER_IMAGE"] == "some-other-image:old"
    assert probe == (
        [
            "docker",
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--entrypoint",
            "snapper",
            _IMAGE,
            "db-init",
            "--help",
        ],
        None,
    )
    output = capsys.readouterr()
    assert not output.err
    assert f"Release image {_IMAGE}" in output.out
    assert f"Image ID {_IMAGE_ID}" in output.out
    assert f"Repository digests {_IMAGE}" in output.out
    assert f"OCI revision {_REVISION}" in output.out


@pytest.mark.parametrize("missing", (False, True), ids=("inaccessible", "missing"))
def test_strategy_src_must_exist_and_be_searchable(
    docker: Docker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: bool
) -> None:
    """Refuse a broken strategy source before running an image probe.

    Given: The declared source is absent or unreadable by the deployment user.
    When: Release preflight checks the source directory.
    Then: It refuses the release without creating a directory or running a container.
    """
    strategy_source = tmp_path / "private/src"
    if missing:
        strategy_source.rmdir()
    access = Mock(return_value=False)
    with monkeypatch.context() as patch:
        patch.setattr(check_release_image.os, "access", access)
        assert check_release_image.main(_arguments()) == 1
    if missing:
        access.assert_not_called()
        assert not strategy_source.exists()
    else:
        access.assert_called_once_with(strategy_source, os.R_OK | os.X_OK)
    assert len(docker.calls) == 2


def test_readable_strategy_src_symlink_is_resolved(docker: Docker, tmp_path: Path) -> None:
    """Use the same canonical source when verifying a symlinked strategy directory.

    Given: The checkout's src symlink points at a readable strategy source directory.
    When: Release preflight compares both Compose strategy binds.
    Then: It accepts the resolved directory as the intended source.
    """
    source = tmp_path / "private/src"
    external = tmp_path / "strategy source"
    source.rmdir()
    external.mkdir()
    source.symlink_to(external, target_is_directory=True)
    assert check_release_image.main(_arguments()) == 0
    assert len(docker.calls) == 3


def test_named_data_probe_uses_resolved_existing_volume_name(docker: Docker) -> None:
    """Inspect an existing volume once under its actual daemon name.

    Given: Two runtime services share an externally named data volume.
    When: Release preflight inspects the data directory.
    Then: The exact listed name is mounted read-only and the only program checks seed absence.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.services["snapper-feed"]["volumes"].append(_named_data())
    docker.volume_metadata = {"database": {"name": "existing_runtime_data", "external": True}}
    docker.volume_listing = "other_runtime_data\nx\nexisting_runtime_data\n"
    assert check_release_image.main(_arguments()) == 0
    volume, probe, help_probe = docker.calls[2:]
    assert volume == (["docker", "volume", "ls", "--format", "{{.Name}}"], None)
    assert probe == (
        [
            "docker",
            "run",
            "--network=none",
            "--read-only",
            "--pull=never",
            "--rm",
            "--mount",
            "type=volume,source=existing_runtime_data,target=/release-data,readonly,volume-nocopy",
            "--entrypoint",
            "python",
            _IMAGE,
            "-I",
            "-B",
            "-c",
            check_release_image._VOLUME_SEED_PROBE,
        ],
        None,
    )
    assert help_probe[0][-2:] == ["db-init", "--help"]


def test_effective_named_volume_subpaths_are_preserved_and_deduplicated(docker: Docker) -> None:
    """Probe each effective data location with the original Docker volume subpath.

    Given: Two Compose keys resolve to one volume, with root and nested mounts.
    When: Release preflight checks the data locations for a seed entry.
    Then: Each location is probed once and CSV characters remain inside the subpath field.
    """
    subpath = 'staging/archive, "mirror"'
    docker.services["snapper"]["volumes"][0] = _named_data(subpath=subpath)
    docker.services["snapper-feed"]["volumes"].append(
        _named_data("database_alias", subpath=subpath)
    )
    docker.services["snapper-strategies"]["volumes"].append(_named_data())
    docker.services["snapper-notify"]["volumes"].append(_named_data(subpath="staging/other"))
    docker.volume_metadata = {
        "database": {"name": "external_runtime_data"},
        "database_alias": {"name": "external_runtime_data"},
    }
    docker.volume_listing = "external_runtime_data\n"
    assert check_release_image.main(_arguments()) == 0
    probes = list(csv.reader(_volume_mount_arguments(docker), strict=True))
    mount = [
        "type=volume",
        "source=external_runtime_data",
        "target=/release-data",
        "readonly",
        "volume-nocopy",
    ]
    assert probes == [
        mount,
        [*mount, f"volume-subpath={subpath}"],
        [*mount, "volume-subpath=staging/other"],
    ]


@pytest.mark.parametrize("status", (1, 125), ids=("seed-present", "subpath-does-not-exist"))
def test_subpath_must_pass_even_when_volume_root_is_clean(
    docker: Docker, capsys: pytest.CaptureFixture[str], status: int
) -> None:
    """Fail closed when the effective subpath has a seed entry or cannot be mounted.

    Given: The daemon has a clean volume root, but the subpath's probe will fail.
    When: Release preflight sees both mounts in the Compose configuration.
    Then: It refuses the release without falling back to the clean root or printing Docker output.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.services["snapper-feed"]["volumes"].append(_named_data(subpath="nested"))
    docker.volume_metadata = {"database": {"name": "release_database"}}
    docker.volume_listing = "release_database\n"
    root_mount = "type=volume,source=release_database,target=/release-data,readonly,volume-nocopy"
    subpath_mount = root_mount + ",volume-subpath=nested"
    docker.volume_mount_statuses[subpath_mount] = status
    assert check_release_image.main(_arguments()) == 1
    assert _volume_mount_arguments(docker) == [root_mount, subpath_mount]
    assert all(arguments[-1] != "--help" for arguments, _ in docker.calls)
    assert _PRIVATE not in capsys.readouterr().err


@pytest.mark.parametrize(
    "options",
    (
        [],
        {"subpath": 123},
        {"subpath": "/absolute"},
        {"subpath": "a/../b"},
        {"subpath": "trailing "},
        {"subpath": f"{_PRIVATE}\nother"},
    ),
    ids=("not-an-object", "not-a-string", "absolute", "traversal", "whitespace", "control"),
)
def test_unverifiable_runtime_data_subpath_is_rejected(
    docker: Docker, capsys: pytest.CaptureFixture[str], options: object
) -> None:
    """Reject unverifiable subpaths before consulting the daemon's volumes.

    Given: The runtime data mount declares malformed subpath metadata.
    When: Release preflight loads the Compose mounts.
    Then: It refuses the release without exposing the malformed data or starting a volume probe.
    """
    docker.services["snapper"]["volumes"][0] = {**_named_data(), "volume": options}
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2
    assert _PRIVATE not in capsys.readouterr().err


def test_missing_default_volume_with_subpath_is_rejected(docker: Docker) -> None:
    """Do not permit first-start creation when the data volume needs a subdirectory.

    Given: A Compose-owned volume is missing and a data mount selects a subpath in it.
    When: Release preflight confirms the volume is absent.
    Then: It refuses the release without starting a volume or migration probe.
    """
    docker.services["snapper"]["volumes"][0] = _named_data(subpath="nested")
    docker.volume_metadata = {"database": {"name": "release_database"}}
    assert check_release_image.main(_arguments()) == 1
    assert [arguments[1] for arguments, _ in docker.calls] == ["image", "compose", "volume"]


@pytest.mark.parametrize("status", (1, 2), ids=("seed-present", "seed-inaccessible"))
def test_failed_named_volume_probe_stops_before_cli_help(
    docker: Docker, capsys: pytest.CaptureFixture[str], status: int
) -> None:
    """Fail closed when seed absence cannot be shown.

    Given: The read-only probe detects a seed entry or cannot inspect it.
    When: Release preflight checks the data volume.
    Then: It refuses the release and does not print container output.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.volume_metadata = {"database": {"name": "release_database"}}
    docker.volume_listing = "release_database\n"
    docker.volume_probe_status = status
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 4
    output = capsys.readouterr()
    assert "contains a seed entry or could not be checked" in output.err
    assert _PRIVATE not in output.err


@pytest.mark.parametrize(
    ("error", "status"), ((None, 1), (FileNotFoundError, 0), (PermissionError, 2))
)
def test_volume_probe_uses_lstat_and_only_accepts_absence(
    error: type[OSError] | None, status: int
) -> None:
    """Check the container probe without starting a container.

    Given: A seed path exists, is absent, or its mode prevents inspection.
    When: The isolated probe runs its single stat operation.
    Then: Only confirmed absence returns a successful status.
    """
    with patch.object(Path, "lstat", autospec=True, side_effect=error) as stat, pytest.raises(
        SystemExit
    ) as result:
        exec(check_release_image._VOLUME_SEED_PROBE, {})
    stat.assert_called_once_with(Path("/release-data/seed"))
    assert result.value.code == status


@pytest.mark.parametrize("configuration", ({}, {"driver": "local", "driver_opts": {}}))
def test_missing_compose_default_volume_is_left_for_compose_to_create(
    docker: Docker, configuration: dict[str, object]
) -> None:
    """Accept a missing ordinary Compose volume without mounting it during preflight.

    Given: The only resolved data volume is an absent default local volume.
    When: Release preflight confirms its absence in the daemon's listing.
    Then: No volume probe is started and Compose remains responsible for creating it later.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.volume_metadata = {"database": {"name": "release_database", **configuration}}
    docker.volume_listing = "release_database_backup\n"
    assert check_release_image.main(_arguments()) == 0
    assert [arguments[1] for arguments, _ in docker.calls] == ["image", "compose", "volume", "run"]
    assert docker.calls[-1][0][-2:] == ["db-init", "--help"]


@pytest.mark.parametrize(
    "configuration",
    (
        {"external": True},
        {"name": "custom_runtime_name"},
        {"driver": "custom-driver"},
        {"driver_opts": {"device": "/private"}},
    ),
    ids=("external", "custom-name", "custom-driver", "driver-options"),
)
def test_missing_custom_volume_is_rejected(
    docker: Docker, configuration: dict[str, object]
) -> None:
    """Never implicitly create a non-default runtime data volume.

    Given: The selected custom or external volume does not exist in the daemon.
    When: Release preflight validates the volume.
    Then: It fails before starting an isolated container.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.volume_metadata = {"database": {"name": "release_database", **configuration}}
    assert check_release_image.main(_arguments()) == 1
    assert [arguments[1] for arguments, _ in docker.calls] == ["image", "compose", "volume"]


@pytest.mark.parametrize("metadata", ({}, {"database": {}}, {"database": {"name": "a,b"}}))
def test_unverifiable_volume_identity_is_rejected(
    docker: Docker, metadata: dict[str, object]
) -> None:
    """Require a syntactically valid resolved Docker volume name.

    Given: The resolved volume name is unavailable or invalid as a mount source.
    When: Release preflight loads the Compose model.
    Then: It refuses before a daemon volume lookup or a mount probe.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.volume_metadata = metadata
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


def test_anonymous_data_volume_is_rejected(docker: Docker) -> None:
    """Fail if the data mount cannot be linked to an existing named volume.

    Given: The runtime data mount declares no named volume source.
    When: Release preflight resolves the mount.
    Then: It refuses before a volume lookup or a container probe.
    """
    docker.services["snapper"]["volumes"][0] = {"type": "volume", "target": "/app/data"}
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


@pytest.mark.parametrize("failed_listing", (False, True), ids=("invalid-output", "daemon-error"))
def test_unverifiable_volume_listing_does_not_allow_a_mount(
    docker: Docker, capsys: pytest.CaptureFixture[str], failed_listing: bool
) -> None:
    """Keep unverifiable daemon state distinct from confirmed volume absence.

    Given: Docker cannot provide a reliable list of existing volumes.
    When: Release preflight checks the resolved data volume.
    Then: It refuses without trying a mount and without printing daemon output.
    """
    docker.services["snapper"]["volumes"][0] = _named_data()
    docker.volume_metadata = {"database": {"name": "release_database"}}
    if failed_listing:
        docker.failure = "volume"
    else:
        docker.volume_listing = f"header {_PRIVATE}"
    assert check_release_image.main(_arguments()) == 1
    assert [arguments[1] for arguments, _ in docker.calls] == ["image", "compose", "volume"]
    assert _PRIVATE not in capsys.readouterr().err


@pytest.mark.parametrize("command", ("db-seed", "android-push-apply"))
def test_seed_probe_checks_selected_help_without_mounting_profile(
    docker: Docker, tmp_path: Path, command: str
) -> None:
    """Probe exactly one optional seed command without reading the seed files.

    Given: The seed directory lives outside all runtime binds.
    When: The operator preflights a seed command.
    Then: Only its isolated help runs after the migration help.
    """
    seed_options = () if command == "db-seed" else ("--seed-command", command)
    seed_dir = tmp_path / "standalone seed"
    seed_dir.mkdir()
    (seed_dir / "prod.toml").write_text(_PRIVATE, encoding="utf-8")
    assert check_release_image.main(_arguments("--seed-dir", str(seed_dir), *seed_options)) == 0
    assert docker.calls[-1][0][-3:] == [_IMAGE, command, "--help"]
    assert "--mount" not in docker.calls[-1][0]
    assert str(seed_dir) not in docker.calls[-1][0]


@pytest.mark.parametrize(
    "field", ("Id", "Labels", "revision", "RepoDigests", "inspect_json", "inspect_records")
)
def test_incomplete_or_wrong_image_identity_blocks_preflight(
    docker: Docker, field: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Refuse malformed Docker output and unknown image provenance.

    Given: Local image inspection cannot demonstrate the required identity.
    When: Release preflight runs.
    Then: It stops before resolving Compose or starting any help probe.
    """
    if field == "Labels":
        docker.image_record["Config"] = {"Labels": None}
    elif field == "revision":
        docker.image_record["Config"] = {"Labels": {"org.opencontainers.image.revision": _PRIVATE}}
    elif field == "inspect_json":
        docker.inspect_output = "not JSON " + _PRIVATE
    elif field == "inspect_records":
        docker.inspect_output = "[]"
    else:
        docker.image_record[field] = 123
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 1
    assert _PRIVATE not in capsys.readouterr().err


@pytest.mark.parametrize("operation", ("image", "compose", "run"))
def test_docker_failure_does_not_disclose_captured_output(
    docker: Docker, capsys: pytest.CaptureFixture[str], operation: str
) -> None:
    """Keep unexpected Docker output out of deployment logs.

    Given: A command fails with private information on both captured streams.
    When: The helper prints its diagnostic.
    Then: The diagnostic contains no private information.
    """
    docker.failure = operation
    assert check_release_image.main(_arguments()) == 1
    output = capsys.readouterr()
    assert not output.out
    assert "Release preflight failed" in output.err
    assert _PRIVATE not in output.err


@pytest.mark.parametrize("change", ("wrong_image", "missing_delegate", "invalid_json"))
def test_compose_requires_every_shared_image_reference(
    docker: Docker, capsys: pytest.CaptureFixture[str], change: str
) -> None:
    """Stop before CLI validation when the resolved model cannot prove image parity.

    Given: A resolved service retains the old reference or Compose output is incomplete.
    When: Release preflight validates the model.
    Then: No container probe can start and resolved configuration is not disclosed.
    """
    if change == "wrong_image":
        docker.services["snapper-web"]["image"] = _PRIVATE
    elif change == "missing_delegate":
        del docker.services["snapper-delegate"]
    else:
        docker.compose_output = "invalid Compose output " + _PRIVATE
    assert check_release_image.main(_arguments()) == 1
    assert all(call[0][1] != "run" for call in docker.calls)
    assert _PRIVATE not in capsys.readouterr().err


@pytest.mark.parametrize("case", ("parent", "nested", "writable", "wrong_src", "not_a_bind"))
def test_strategy_mounts_are_narrow_read_only_and_unshadowed(
    docker: Docker, tmp_path: Path, case: str
) -> None:
    """Require the real private source bind without a second overlapping mount.

    Given: An override shadows the private source or changes its source or access mode.
    When: Release preflight validates the API mount.
    Then: It stops before any image CLI probe.
    """
    target = "/app/proprietary-strategies/src"
    mounts = docker.services["snapper"]["volumes"]
    if case == "parent":
        mounts.append(_bind(tmp_path / "private", target + "/child/../.."))
    elif case == "nested":
        mounts.append(_bind(tmp_path / "private", target + "/strategies"))
    elif case == "writable":
        mounts[1] = _bind(tmp_path / "private/src", target, read_only=False)
    elif case == "wrong_src":
        mounts[1] = _bind(tmp_path / "alternate/src", target)
    else:
        mounts[1] = {"type": "volume", "source": "unrelated", "target": target, "read_only": True}
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


@pytest.mark.parametrize(
    "volumes",
    ({}, ["raw bind"], [{"type": "bind"}], [{"type": "bind", "target": "/app/data"}]),
)
def test_malformed_compose_mounts_are_rejected(docker: Docker, volumes: object) -> None:
    """Fail closed if any service mount list or entry is malformed.

    Given: The resolved model contains invalid volume metadata.
    When: Release preflight parses it.
    Then: It refuses to certify the release.
    """
    docker.compose_output = json.dumps(
        {"services": docker.services | {"snapper-feed": {"image": _IMAGE, "volumes": volumes}}}
    )
    assert check_release_image.main(_arguments()) == 1


@pytest.mark.parametrize("directory", ("data", "release data"))
def test_any_shared_data_seed_entry_blocks_preflight(
    docker: Docker, tmp_path: Path, directory: str
) -> None:
    """Catch both the default and resolved data paths before probing the image.

    Given: A shared data directory has a dangling seed symlink.
    When: Release preflight checks the data mounts.
    Then: It rejects the seed entry without trying to read its target.
    """
    data = tmp_path / directory
    data.mkdir()
    (data / "seed").symlink_to(tmp_path / "missing")
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


@pytest.mark.parametrize("directory", ("data", "release data", "private/src"))
def test_seed_directory_cannot_be_inside_a_runtime_bind(
    docker: Docker, tmp_path: Path, directory: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Refuse a seed path whose contents would also be visible to a long-running service.

    Given: The seed directory is a descendant of a runtime source directory.
    When: Release preflight checks the mount boundaries.
    Then: It stops before validating a CLI inside the image.
    """
    seed_dir = tmp_path / directory / "profiles"
    seed_dir.mkdir(parents=True)
    assert check_release_image.main(_arguments("--seed-dir", str(seed_dir))) == 1
    assert len(docker.calls) == 2
    assert "inside a shared runtime bind" in capsys.readouterr().err


def test_explicit_runtime_seed_target_is_rejected(docker: Docker, tmp_path: Path) -> None:
    """Do not let an overlay expose a seed profile under the shared runtime data root.

    Given: A service mounts a specific file under /app/data/seed.
    When: Release preflight validates the resolved mounts.
    Then: It refuses the release even if no private profile was requested.
    """
    docker.services["snapper-notify"]["volumes"].append(
        _bind(tmp_path / "prod.toml", "/app/data/seed/prod.toml")
    )
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


@pytest.mark.parametrize(
    ("target", "mount_type"),
    (
        ("/app/proprietary/data/seed", "bind"),
        ("/app/proprietary/data/seed/profiles", "bind"),
        ("/app/proprietary/data", "volume"),
    ),
    ids=("exact", "descendant", "ancestor"),
)
def test_runtime_mount_cannot_expose_the_one_shot_seed_target(
    docker: Docker, tmp_path: Path, target: str, mount_type: str
) -> None:
    """Keep the one-shot private seed target unavailable to runtime services.

    Given: A runtime service mounts an external path over the seed target or a related path.
    When: Release preflight runs without a seed directory.
    Then: It refuses the release before any image CLI probe.
    """
    external = tmp_path / "external"
    external.mkdir()
    source = str(external) if mount_type == "bind" else "external-profiles"
    docker.services["snapper-notify"]["volumes"].append(
        {"type": mount_type, "source": source, "target": target, "read_only": True}
    )
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2


@pytest.mark.parametrize("regular_file", (False, True), ids=("absent", "regular-file"))
def test_seed_path_must_name_an_existing_directory_before_any_cli_probe(
    docker: Docker, tmp_path: Path, regular_file: bool
) -> None:
    """Reject an unavailable host seed directory before starting any help probe.

    Given: The selected seed path is missing or is a regular file outside runtime binds.
    When: Release preflight validates the host configuration.
    Then: It stops without starting the isolated CLI container.
    """
    seed_path = tmp_path / "standalone seed"
    if regular_file:
        seed_path.touch()
    assert check_release_image.main(_arguments("--seed-dir", str(seed_path))) == 1
    assert all(call[0][1] != "run" for call in docker.calls)


@pytest.mark.parametrize(
    ("command", "output"),
    (
        ("db-init", "Usage: snapper [OPTIONS] COMMAND\nCommands: db-init"),
        (
            "db-seed",
            (
                " Usage: snapper db-seed [OPTIONS]\n"
                "╭─ Options ───────────────────────────╮\n"
                "│ --profile <str>  Seed profile name  │\n"
                "│ --help    <bool> Show this message  │\n"
                "╰─────────────────────────────────────╯\n"
            ),
        ),
        ("db-seed", "Usage: snapper db-seed [OPTIONS]\n  --profile  --check-only"),
        ("android-push-apply", "Usage: snapper android-push-apply [OPTIONS]\n  --profile"),
    ),
)
def test_missing_cli_surface_blocks_preflight(
    docker: Docker, tmp_path: Path, command: str, output: str
) -> None:
    """Catch images that cannot support the chosen rollout command.

    Given: A help probe exits successfully but omits the command or a required flag.
    When: Release preflight validates the help output.
    Then: It rejects the selected image.
    """
    docker.help_output[command] = output
    choice = "android-push-apply" if command == "android-push-apply" else "db-seed"
    (tmp_path / "elsewhere").mkdir()
    assert (
        check_release_image.main(_arguments("--seed-dir", "elsewhere", "--seed-command", choice))
        == 1
    )
    assert docker.calls[-1][0][-3:] == [_IMAGE, command, "--help"]


def test_inaccessible_shared_data_is_rejected(
    docker: Docker, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Do not treat an uncheckable data directory as safely seed-free.

    Given: The host refuses to check for a seed entry.
    When: Release preflight validates the shared data paths.
    Then: It stops with a safe diagnostic before probing any CLI.
    """

    def unreadable(_path: Path) -> None:
        raise PermissionError(_PRIVATE)

    monkeypatch.setattr(check_release_image, "_check_no_shared_seed", unreadable)
    assert check_release_image.main(_arguments()) == 1
    assert len(docker.calls) == 2
    assert _PRIVATE not in capsys.readouterr().err


@pytest.mark.parametrize(
    ("flag", "value"),
    (
        ("--image", ""),
        ("--image", "-x"),
        ("--image", "registry.example/snapper latest"),
        ("--image", "registry.example/snapper;id"),
        ("--expected-revision", ""),
    ),
)
def test_missing_explicit_image_or_revision_refuses_all_docker_calls(
    docker: Docker, flag: str, value: str
) -> None:
    """Reject unsafe or missing explicit release parameters before touching Docker.

    Given: The image resembles a CLI option or the expected revision is empty.
    When: The operator starts preflight.
    Then: Argument validation exits without invoking Docker.
    """
    with pytest.raises(SystemExit) as failure:
        check_release_image.main(_arguments(f"{flag}={value}"))
    assert failure.value.code == 2
    assert docker.calls == []


def test_script_entrypoint_and_unpushed_image_metadata(
    docker: Docker, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Allow a locally tagged image while reporting its unavailable registry digest.

    Given: The local image has a revision label and no registry digest.
    When: The operator runs the script entrypoint.
    Then: Preflight succeeds and reports that no registry digest is available.
    """
    del docker.image_record["RepoDigests"]
    script = str(Path(check_release_image.__file__).resolve())
    monkeypatch.setattr(sys, "argv", [script, *_arguments()])
    with pytest.raises(SystemExit) as completion:
        runpy.run_path(script, run_name="__main__")
    assert completion.value.code == 0
    assert "Repository digests (none)" in capsys.readouterr().out
