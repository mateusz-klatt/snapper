"""Check the exact OCI archive used for the native public-image smoke test."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path
from pathlib import PurePosixPath
from typing import IO
from typing import Any

_GITLEAKS = "ghcr.io/gitleaks/gitleaks@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f"
_PRIVATE_PATHS = frozenset({"proprietary", "proprietary-strategies", ".git", ".ssh", ".secrets"})
_CREDENTIAL_FILE = re.compile(
    r"\.env(?:\..*)?|prod\.toml|\.netrc|\.git-credentials|id_(?:rsa|ed25519).*"
)
_SHA256 = re.compile(r"[0-9a-f]{64}")
_INDEX = "application/vnd.oci.image.index.v1+json"


def member(archive: tarfile.TarFile, name: str) -> IO[bytes]:
    """Only process regular archive members and leave all image paths unextracted.

    Args:
        archive: Open OCI tar archive to read from.
        name: Archive member path to validate and open.

    Returns:
        Binary stream for the regular archive member.
    """
    entry = archive.getmember(name)
    if not entry.isfile():
        raise ValueError(f"Expected a regular OCI blob at {name}")
    stream = archive.extractfile(entry)
    if stream is None:
        raise ValueError(f"Missing OCI blob at {name}")
    return stream


def blob_path(digest: str) -> str:
    """Convert a validated OCI sha256 descriptor to its archive path.

    Args:
        digest: OCI ``sha256:<hex>`` content digest.

    Returns:
        Relative archive path under ``blobs/sha256/``.
    """
    kind, _, value = digest.partition(":")
    if kind != "sha256" or not _SHA256.fullmatch(value):
        raise ValueError("Invalid OCI sha256 descriptor")
    return f"blobs/sha256/{value}"


def read_json(archive: tarfile.TarFile, name: str) -> dict[str, Any]:
    """Read an external OCI JSON object at the archive boundary.

    Args:
        archive: Open OCI tar archive to read from.
        name: Regular member path containing JSON data.

    Returns:
        Parsed JSON object mapping.
    """
    with member(archive, name) as stream:
        obj = json.load(stream)
    if not isinstance(obj, dict):
        raise ValueError("Expected an OCI JSON object")
    return obj


def unsafe_name(name: str) -> bool:
    """Recognize private repository and credential paths in every historical layer.

    Args:
        name: POSIX path or link target recorded inside a layer tar.

    Returns:
        True when the path matches a forbidden private or credential pattern.
    """
    path = PurePosixPath(name)
    return bool(_PRIVATE_PATHS.intersection(path.parts) or _CREDENTIAL_FILE.fullmatch(path.name))


def stage_layer(archive: tarfile.TarFile, digest: str, staged: Path) -> int:
    """Keep every layer's regular files separate, without extracting any links or devices.

    Args:
        archive: Open OCI tar archive containing the layer blob.
        digest: OCI sha256 digest of the layer to inspect and stage.
        staged: Destination directory for staged regular files.

    Returns:
        Total number of tar entries inspected in the layer.
    """
    entries = 0
    with (
        member(archive, blob_path(digest)) as source,
        tarfile.open(fileobj=source, mode="r|*") as layer,
    ):
        for entry in layer:
            entries += 1
            path = PurePosixPath(entry.name)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"Invalid file path in OCI layer {digest}")
            if unsafe_name(entry.name) or (
                (entry.islnk() or entry.issym()) and unsafe_name(entry.linkname)
            ):
                raise ValueError(f"Private or credential path in OCI layer {digest}")
            if entry.isfile():
                target = staged.joinpath(*path.parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                content = layer.extractfile(entry)
                if content is None:
                    raise ValueError(f"Unreadable file in OCI layer {digest}")
                with content, target.open("xb") as output:
                    shutil.copyfileobj(content, output)
    return entries


def write_json(path: Path, value: object) -> None:
    """Write portable evidence without staging the underlying image.

    Args:
        path: Output JSON file path.
        value: JSON-serializable payload to persist.
    """
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def write_provenance(results: Path, provenance: dict[str, Any]) -> None:
    """Record the base digests from the actual build's attestation.

    Args:
        results: Directory where provenance evidence files are written.
        provenance: Parsed SLSA provenance statement.
    """
    write_json(results / "provenance.json", provenance)
    materials = provenance["predicate"]["materials"]
    bases = [item for item in materials if item["uri"].startswith("pkg:docker/")]
    names = {base["uri"].partition("@")[0].rsplit("/", 1)[-1] for base in bases}
    if not {"python", "node", "caddy"} <= names or not all(
        _SHA256.fullmatch(base["digest"].get("sha256", "")) for base in bases
    ):
        raise ValueError("Missing resolved Python, Node or Caddy base image digest")
    write_json(results / "base-images.json", bases)


def verify_sbom_packages(sboms: list[dict[str, Any]]) -> None:
    """Check that the inventory covers both the frontend and the runtime.

    Args:
        sboms: Parsed SPDX documents attached to the native image manifest.
    """
    frontend = [sbom for sbom in sboms if sbom.get("name") == "sbom-ui-build"]
    if not any(
        package.get("name") == "react"
        and package.get("licenseDeclared") not in {None, "", "NONE", "NOASSERTION"}
        for sbom in frontend
        for package in sbom.get("packages", [])
    ):
        raise ValueError("Frontend package and licence metadata is missing from SPDX")
    runtime = [sbom for sbom in sboms if sbom.get("name") == "sbom"]
    if len(runtime) != 1:
        raise ValueError("Expected one runtime SPDX document")
    package_names = {
        str(package.get("name", "")).casefold() for package in runtime[0].get("packages", [])
    }
    if "ccxt" not in package_names:
        raise ValueError("The runtime ccxt package is missing from SPDX")
    if "orjson" in package_names:
        raise ValueError("SPDX lists the excluded orjson package")


def log_findings(report: Path, layer_count: int) -> None:
    """Show rule IDs with scanner input paths generated by this workflow.

    Args:
        report: Path to the JSON report emitted by the secret scanner.
        layer_count: Number of image layers staged under ``/scan``.
    """
    if not report.is_file():
        return
    allowed_paths = {"image-config.json", "reports"} | {
        f"layer-{index}" for index in range(1, layer_count + 1)
    }
    for finding in json.loads(report.read_text(encoding="utf-8")):
        path = PurePosixPath(finding["File"])
        if path.is_relative_to("/scan"):
            path = path.relative_to("/scan")
        location = path.parts[0] if path.parts and path.parts[0] in allowed_paths else ""
        rule = finding["RuleID"]
        if not re.fullmatch(r"[a-z0-9_.-]{1,80}", rule):
            rule = "unknown"
        print(json.dumps({"rule": rule, "path": str(PurePosixPath("/scan", location))}))


def attestations(
    archive: tarfile.TarFile,
    descriptors: list[dict[str, Any]],
    manifest_digest: str,
    results: Path,
) -> None:
    """Export provenance and SPDX for this platform's exact image manifest.

    Args:
        archive: Open OCI tar archive containing attestation manifests.
        descriptors: Top-level or nested index manifest descriptors.
        manifest_digest: Digest of the selected native image manifest.
        results: Directory where extracted evidence reports are written.
    """
    sboms = []
    provenances = []
    for descriptor in descriptors:
        if descriptor.get("annotations", {}).get("vnd.docker.reference.digest") != manifest_digest:
            continue
        reference = read_json(archive, blob_path(descriptor["digest"]))
        for item in reference["layers"]:
            statement = read_json(archive, blob_path(item["digest"]))
            if not any(
                subject.get("digest", {}).get("sha256") == manifest_digest.split(":", 1)[1]
                for subject in statement.get("subject", [])
            ):
                raise ValueError("Attestation subject differs from the native image manifest")
            predicate = statement["predicate"]
            match statement["predicateType"]:
                case "https://slsa.dev/provenance/v0.2":
                    provenances.append(statement)
                case "https://spdx.dev/Document":
                    sboms.append(predicate)
    if len(provenances) != 1 or not sboms:
        raise ValueError("Expected BuildKit provenance and SPDX for the native image manifest")
    write_provenance(results, provenances[0])
    verify_sbom_packages(sboms)
    for index, sbom in enumerate(sboms, 1):
        write_json(results / f"sbom-{index}.spdx.json", sbom)


def audit(image: Path, results: Path, arch: str, revision: str, loaded_digest: str) -> None:
    """Match the loaded image to the audited OCI manifest, then inspect every layer.

    Args:
        image: Path to the OCI tar archive to audit.
        results: Directory where verified reports are copied on success.
        arch: Target Linux CPU architecture (``amd64`` or ``arm64``).
        revision: Expected 40-character hexadecimal Git commit revision.
        loaded_digest: Digest of the image loaded into containerd.
    """
    with tarfile.open(image) as archive, tempfile.TemporaryDirectory() as work:
        scan_input = Path(work) / "input"
        scan_input.mkdir()
        scan_output = Path(work) / "output"
        scan_output.mkdir()
        reports = scan_input / "reports"
        reports.mkdir()
        with member(archive, "index.json") as index:
            index_content = index.read()
        descriptors = json.loads(index_content)["manifests"]
        index_digests = {f"sha256:{hashlib.sha256(index_content).hexdigest()}"}
        if len(descriptors) == 1 and descriptors[0]["mediaType"] == _INDEX:
            nested_digest = descriptors[0]["digest"]
            index_digests.add(nested_digest)
            descriptors = read_json(archive, blob_path(nested_digest))["manifests"]
        (selected,) = [
            item
            for item in descriptors
            if item.get("platform", {}).get("os") == "linux"
            and item.get("platform", {}).get("architecture") == arch
        ]
        digest = selected["digest"]
        if loaded_digest != digest and loaded_digest not in index_digests:
            raise ValueError("Loaded containerd image does not match the archive index or manifest")
        manifest = read_json(archive, blob_path(digest))
        config_digest = manifest["config"]["digest"]
        config = read_json(archive, blob_path(config_digest))
        labels = config["config"]["Labels"]
        if labels.get("org.opencontainers.image.revision") != revision or not all(
            labels.get(f"org.opencontainers.image.{label}")
            for label in ("source", "licenses", "version")
        ):
            raise ValueError("Required OCI labels are missing or inconsistent")
        write_json(scan_input / "image-config.json", config)
        attestations(archive, descriptors, digest, reports)
        try:
            layers = [
                {
                    "digest": layer["digest"],
                    "entries": stage_layer(archive, layer["digest"], scan_input / f"layer-{index}"),
                }
                for index, layer in enumerate(manifest["layers"], 1)
            ]
        except OSError:
            raise RuntimeError("Could not stage OCI layers for scanning") from None
        write_json(
            reports / "image-layers.json",
            {
                "loaded_image": loaded_digest,
                "manifest": digest,
                "config": config_digest,
                "layers": layers,
            },
        )
        scan = subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--read-only",
                "--network",
                "none",
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "--mount",
                f"type=bind,source={scan_input},target=/scan,readonly",
                "--mount",
                f"type=bind,source={scan_output},target=/scan-output",
                _GITLEAKS,
                "dir",
                "--redact=100",
                "--ignore-gitleaks-allow",
                "--max-archive-depth=2",
                "--report-format=json",
                "--report-path=/scan-output/findings.json",
                "/scan",
            ],
            capture_output=True,
            check=False,
            timeout=600,
        )
        if scan.returncode != 0:
            log_findings(scan_output / "findings.json", len(layers))
            raise RuntimeError(f"The all-layer secret scan failed (exit {scan.returncode})")
        for report in reports.iterdir():
            shutil.copyfile(report, results / report.name)
        write_json(
            results / "secret-scan.json", {"scanner": _GITLEAKS, "exit_code": scan.returncode}
        )
        print(f"Audited {len(layers)} layers and the configuration of {digest}")


def _safe_workspace_path(raw: Path, root: Path) -> Path:
    """Resolve a CLI path and require it to stay inside the trusted work root.

    Args:
        raw: Caller-supplied relative or absolute filesystem path.
        root: Trusted workspace root directory that must contain the path.

    Returns:
        Resolved path verified to lie within ``root``.
    """
    resolved_root = root.resolve()
    candidate = (resolved_root / raw).resolve()
    if not candidate.is_relative_to(resolved_root):
        raise ValueError("Path escapes the allowed workspace root")
    return candidate


def main(argv: list[str] | None = None) -> int:
    """Read workflow arguments and propagate any check failure.

    Args:
        argv: Optional CLI argument list; uses ``sys.argv`` when omitted.

    Returns:
        Zero exit status after all audit checks pass.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("results", type=Path)
    parser.add_argument("arch", choices=("amd64", "arm64"))
    parser.add_argument("revision")
    parser.add_argument("loaded_digest")
    args = parser.parse_args(argv)
    work_root = Path(tempfile.gettempdir()).resolve()
    archive = _safe_workspace_path(args.archive, work_root)
    results = _safe_workspace_path(args.results, work_root)
    if not re.fullmatch(r"^[0-9a-f]{40}$", args.revision):
        raise ValueError("Invalid commit revision")
    if not re.fullmatch(r"^sha256:[0-9a-f]{64}$", args.loaded_digest):
        raise ValueError("Invalid loaded image digest")
    audit(archive, results, args.arch, args.revision, args.loaded_digest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
