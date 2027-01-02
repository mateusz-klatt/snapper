"""Check the local release image and Compose mount boundaries before deployment."""

import argparse
import csv
import json
import os
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from pathlib import PurePosixPath
from typing import Final
from typing import cast

_IMAGE_SERVICES: Final = (
    "snapper",
    "snapper-broker",
    "snapper-feed",
    "snapper-strategies",
    "snapper-egress",
    "snapper-notify",
    "snapper-web",
    "snapper-delegate",
)
_STRATEGY_TARGETS: Final = {
    "snapper": PurePosixPath("/app/proprietary-strategies/src"),
    "snapper-strategies": PurePosixPath("/app/proprietary/src"),
}
_SEED_COMMANDS: Final = {
    "db-seed": "db-seed",
    "android-push-apply": "android-push-apply",
}
_SEED_OPTIONS: Final = {
    "db-seed": ("--profile", "--check"),
    "android-push-apply": ("--profile", "--expected-setting-id"),
}
_DATA_TARGET: Final = PurePosixPath("/app/data")
_PRIVATE_SEED_TARGET: Final = PurePosixPath("/app/proprietary/data/seed")
_ANSI_ESCAPE: Final = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_VOLUME_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_VOLUME_SEED_PROBE: Final = """\
from pathlib import Path
try:
    Path('/release-data/seed').lstat()
except FileNotFoundError:
    raise SystemExit(0) from None
except OSError:
    raise SystemExit(2) from None
raise SystemExit(1)
"""


class PreflightError(Exception):
    """A release precondition failed with a message safe to print."""


@dataclass(frozen=True)
class ImageMetadata:
    """Local Docker identity and revision for the requested image reference."""

    image_id: str
    digests: tuple[str, ...]
    revision: str


@dataclass(frozen=True)
class Mount:
    """Normalized container target, optional host bind source, and access mode."""

    target: PurePosixPath
    source: Path | None
    read_only: bool
    volume_key: str | None = None
    volume_subpath: str = ""


@dataclass(frozen=True)
class DataVolume:
    """Resolved Docker volume identity and whether Compose may create it later."""

    name: str
    allow_missing: bool
    subpath: str


def _read_command(arguments: list[str], failure: str, *, env: dict[str, str] | None = None) -> str:
    """Capture Docker output privately so a failure cannot expose configuration."""
    try:
        return subprocess.run(
            arguments, check=True, capture_output=True, encoding="utf-8", env=env
        ).stdout
    except (OSError, UnicodeError, subprocess.SubprocessError):
        raise PreflightError(failure) from None


def _parse_json(output: str, failure: str) -> object:
    """Decode Docker JSON without printing any of its contents on failure."""
    try:
        return json.loads(output)
    except ValueError:
        raise PreflightError(failure) from None


def _object(value: object, failure: str) -> dict[str, object]:
    """Require a JSON object at the expected location."""
    if not isinstance(value, dict):
        raise PreflightError(failure)
    return cast(dict[str, object], value)


def _inspect_image(image: str, expected_revision: str) -> ImageMetadata:
    """Read and validate the image identity from the local Docker daemon."""
    output = _read_command(
        ["docker", "image", "inspect", image], "The requested release image is unavailable locally."
    )
    malformed = "Docker returned incomplete release image metadata."
    records = _parse_json(output, malformed)
    if not isinstance(records, list) or len(records) != 1:
        raise PreflightError(malformed)
    record = _object(records[0], malformed)
    image_id = record.get("Id")
    if not isinstance(image_id, str) or not image_id.strip():
        raise PreflightError("The requested release image has no image ID.")
    config = _object(record.get("Config"), malformed)
    labels = _object(config.get("Labels"), "The release image has no OCI revision label.")
    revision = labels.get("org.opencontainers.image.revision")
    if not isinstance(revision, str) or revision != expected_revision:
        raise PreflightError("The release image OCI revision does not match the expected revision.")
    digests = record.get("RepoDigests") or []
    if not isinstance(digests, list) or not all(isinstance(digest, str) for digest in digests):
        raise PreflightError(malformed)
    return ImageMetadata(image_id, tuple(digests), revision)


def _data_mount_subpath(entry: dict[str, object]) -> str:
    """Preserve a relative Compose volume subpath that Docker CLI can represent."""
    failure = "A Compose runtime data mount has no verifiable Docker volume subpath."
    options = _object(entry.get("volume", {}), failure)
    subpath = options.get("subpath", "")
    if not isinstance(subpath, str):
        raise PreflightError(failure)
    if not subpath:
        return ""
    if not subpath.isprintable() or subpath.strip() != subpath:
        raise PreflightError(failure)
    path = PurePosixPath(subpath)
    if path.is_absolute() or ".." in path.parts:
        raise PreflightError(failure)
    return subpath


def _service_mounts(service: dict[str, object], name: str) -> tuple[Mount, ...]:
    """Read the canonical mount entries from a resolved Compose service."""
    failure = f"Compose service {name} has invalid mount metadata."
    volumes = service.get("volumes", [])
    if not isinstance(volumes, list):
        raise PreflightError(failure)
    mounts: list[Mount] = []
    for volume in volumes:
        entry = _object(volume, failure)
        target = entry.get("target")
        if not isinstance(target, str) or not target.startswith("/"):
            raise PreflightError(failure)
        source = entry.get("source")
        mount_type = entry.get("type")
        bind_source = None
        if mount_type == "bind":
            if not isinstance(source, str) or not source:
                raise PreflightError(failure)
            bind_source = Path(source).resolve()
        target_path = PurePosixPath(posixpath.normpath("/" + target.lstrip("/")))
        volume_key = source if mount_type == "volume" and isinstance(source, str) else None
        subpath = _data_mount_subpath(entry) if target_path == _DATA_TARGET and volume_key else ""
        mounts.append(
            Mount(target_path, bind_source, entry.get("read_only") is True, volume_key, subpath)
        )
    return tuple(mounts)


def _check_strategy_mount(name: str, mounts: tuple[Mount, ...], source: Path) -> None:
    """Require the checkout's source bind and forbid mounts that can shadow it."""
    target = _STRATEGY_TARGETS[name]
    related = tuple(
        mount
        for mount in mounts
        if mount.target.is_relative_to(target) or target.is_relative_to(mount.target)
    )
    if related != (Mount(target, source, True),):
        raise PreflightError(
            f"Compose service {name} must use only the read-only strategy src bind."
        )


def _strategy_source(strategies_dir: str) -> Path:
    """Require a directory the deployment can read and traverse, even if it is empty."""
    source = (Path(strategies_dir) / "src").resolve()
    if not source.is_dir() or not os.access(source, os.R_OK | os.X_OK):
        raise PreflightError(
            "The strategy src directory must exist and be readable and searchable."
        )
    return source


def _data_volume(mount: Mount, config: dict[str, object]) -> DataVolume:
    """Resolve a named Compose volume without deriving the name to probe."""
    failure = "A Compose runtime data mount has no verifiable Docker volume name."
    if not mount.volume_key:
        raise PreflightError(failure)
    definitions = _object(config.get("volumes"), failure)
    definition = _object(definitions.get(mount.volume_key), failure)
    name = definition.get("name")
    if not isinstance(name, str) or not _VOLUME_NAME.fullmatch(name):
        raise PreflightError(failure)
    project = config.get("name")
    allow_missing = (
        not mount.volume_subpath
        and isinstance(project, str)
        and name == f"{project}_{mount.volume_key}"
        and definition.get("external", False) is False
        and definition.get("driver") in (None, "local")
        and definition.get("driver_opts") in (None, {})
    )
    return DataVolume(name, allow_missing, mount.volume_subpath)


def _compose_mounts(
    image: str, strategies_dir: str
) -> tuple[tuple[Mount, ...], tuple[DataVolume, ...]]:
    """Check all services that share the release image and the strategy source binds."""
    env = os.environ | {"SNAPPER_IMAGE": image, "SNAPPER_STRATEGIES_DIR": strategies_dir}
    command = ["docker", "compose", "--profile", "delegate", "config"]
    output = _read_command(
        [*command, "--format", "json", "--no-env-resolution"],
        "Compose could not resolve the release configuration.",
        env=env,
    )
    malformed = "Compose returned invalid release configuration metadata."
    config = _object(_parse_json(output, malformed), malformed)
    services = _object(config.get("services"), malformed)
    mounts: list[Mount] = []
    strategy_source = _strategy_source(strategies_dir)
    for name in _IMAGE_SERVICES:
        service = _object(services.get(name), f"Compose is missing service {name}.")
        if service.get("image") != image:
            raise PreflightError(
                f"Compose service {name} does not use the requested release image."
            )
        service_mounts = _service_mounts(service, name)
        if name in _STRATEGY_TARGETS:
            _check_strategy_mount(name, service_mounts, strategy_source)
        mounts.extend(service_mounts)
    data_volumes = tuple(
        _data_volume(mount, config)
        for mount in mounts
        if mount.target == _DATA_TARGET and mount.source is None
    )
    return tuple(mounts), data_volumes


def _existing_volume_names() -> set[str]:
    """Read exact Docker volume names without creating any volume."""
    failure = "Docker could not provide a verifiable list of existing volumes."
    output = _read_command(["docker", "volume", "ls", "--format", "{{.Name}}"], failure)
    names = set(output.splitlines())
    if not all(_VOLUME_NAME.fullmatch(name) for name in names):
        raise PreflightError(failure)
    return names


def _volume_mount_option(name: str, subpath: str) -> str:
    """Build a single Docker CSV mount argument without injecting extra fields."""
    fields = ["type=volume", f"source={name}", "target=/release-data", "readonly", "volume-nocopy"]
    if subpath:
        fields.append(f"volume-subpath={subpath}")
    output = StringIO()
    csv.writer(output, lineterminator="\n").writerow(fields)
    return output.getvalue().removesuffix("\n")


def _check_data_volumes(image: str, volumes: tuple[DataVolume, ...]) -> None:
    """Verify seed absence in existing named data volumes using a read-only mount."""
    if not volumes:
        return
    existing = _existing_volume_names()
    if any(volume.name not in existing and not volume.allow_missing for volume in volumes):
        raise PreflightError("A required runtime data volume does not exist.")
    targets = {(volume.name, volume.subpath) for volume in volumes if volume.name in existing}
    for name, subpath in sorted(targets):
        _read_command(
            [
                "docker",
                "run",
                "--network=none",
                "--read-only",
                "--pull=never",
                "--rm",
                "--mount",
                _volume_mount_option(name, subpath),
                "--entrypoint",
                "python",
                image,
                "-I",
                "-B",
                "-c",
                _VOLUME_SEED_PROBE,
            ],
            "A runtime data volume contains a seed entry or could not be checked.",
        )


def _check_no_shared_seed(data_dir: Path) -> None:
    """Refuse a runtime data seed entry, including a dangling symlink."""
    try:
        (data_dir / "seed").lstat()
    except (FileNotFoundError, NotADirectoryError):
        return
    raise PreflightError("A shared runtime data directory contains a seed entry.")


def _check_seed_boundary(mounts: tuple[Mount, ...], seed_dir: Path | None) -> None:
    """Keep the seed directory outside data and every configured runtime bind."""
    data_dirs = {Path("data").resolve()}
    bind_sources = {mount.source for mount in mounts if mount.source is not None}
    for mount in mounts:
        if mount.target == _DATA_TARGET and mount.source is not None:
            data_dirs.add(mount.source)
        if mount.target.is_relative_to(_DATA_TARGET / "seed"):
            raise PreflightError(
                "A Compose service mounts a path under the runtime seed directory."
            )
        if mount.target.is_relative_to(_PRIVATE_SEED_TARGET) or _PRIVATE_SEED_TARGET.is_relative_to(
            mount.target
        ):
            raise PreflightError("A Compose service already mounts the one-shot private seed path.")
    for directory in data_dirs:
        _check_no_shared_seed(directory)
    if seed_dir is None:
        return
    resolved_seed = seed_dir.resolve()
    if any(resolved_seed.is_relative_to(directory) for directory in data_dirs | bind_sources):
        raise PreflightError("The one-shot seed directory is inside a shared runtime bind.")
    if not resolved_seed.is_dir():
        raise PreflightError("The one-shot seed directory does not exist or is inaccessible.")


def _check_cli(image: str, command: str, options: tuple[str, ...] = ()) -> None:
    """Check the image exposes the exact CLI subcommand without running it."""
    docker = ["docker", "run", "--rm", "--pull=never", "--network=none", "--entrypoint", "snapper"]
    failure = f"The release image does not expose the expected {command} CLI."
    help_text = _ANSI_ESCAPE.sub("", _read_command([*docker, image, command, "--help"], failure))
    if re.search(rf"(?m)^\s*Usage:\s+\S+\s+{command}(?:\s|$)", help_text) is None:
        raise PreflightError(failure)
    for option in options:
        if re.search(rf"(?<![\w-]){option}(?![\w-])", help_text) is None:
            raise PreflightError(failure)


def _validated_image_reference(image: str) -> str:
    """Require a strict OCI image reference so CLI input cannot inject flags."""
    if not re.fullmatch(r"^[A-Za-z0-9][A-Za-z0-9._/:-]*(?:@sha256:[0-9a-fA-F]{64})?$", image):
        raise ValueError("--image must be an explicit image reference")
    return image


def main(argv: list[str] | None = None) -> int:
    """Verify image identity, mount isolation, and the CLI needed by a release.

    Args:
        argv: Optional arguments to parse instead of process arguments.

    Returns:
        Status zero when all checks pass and one on a preflight failure.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--strategies-dir", required=True)
    parser.add_argument("--expected-revision", required=True)
    parser.add_argument("--seed-dir", type=Path)
    parser.add_argument("--seed-command", choices=tuple(_SEED_OPTIONS), default="db-seed")
    args = parser.parse_args(argv)
    try:
        image = _validated_image_reference(args.image)
    except ValueError as error:
        parser.error(str(error))
    if not args.expected_revision.strip():
        parser.error("--expected-revision must specify the OCI revision")
    try:
        metadata = _inspect_image(image, args.expected_revision)
        mounts, data_volumes = _compose_mounts(image, args.strategies_dir)
        _check_seed_boundary(mounts, args.seed_dir)
        _check_data_volumes(image, data_volumes)
        _check_cli(image, "db-init")
        if args.seed_dir is not None:
            seed_command = _SEED_COMMANDS[args.seed_command]
            _check_cli(image, seed_command, _SEED_OPTIONS[seed_command])
    except PreflightError as error:
        print(f"Release preflight failed: {error}", file=sys.stderr)
        return 1
    except OSError:
        print("Release preflight failed: a host mount path could not be checked.", file=sys.stderr)
        return 1
    print(f"Release image {image}")
    print(f"Image ID {metadata.image_id}")
    print(f"Repository digests {', '.join(metadata.digests) or '(none)'}")
    print(f"OCI revision {metadata.revision}")
    print("Image CLI and Compose mounts verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
