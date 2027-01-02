"""Assemble the two validated native OCI archives into one release index."""

import argparse
import hashlib
import json
import re
import tarfile
import tempfile
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from scripts.public_image.audit import _safe_workspace_path
from scripts.public_image.audit import blob_path
from scripts.public_image.audit import member
from scripts.public_image.audit import read_json
from scripts.public_image.audit import write_json

_INDEX = "application/vnd.oci.image.index.v1+json"
_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
_CONFIG = "application/vnd.oci.image.config.v1+json"
_NATIVE_LAYER_TYPES = frozenset(
    {
        "application/vnd.oci.image.layer.v1.tar",
        "application/vnd.oci.image.layer.v1.tar+gzip",
        "application/vnd.oci.image.layer.v1.tar+zstd",
    }
)
_IN_TOTO = "application/vnd.in-toto+json"
_PROVENANCE = "https://slsa.dev/provenance/v0.2"
_SPDX = "https://spdx.dev/Document"
_BLOB_NAME = re.compile(r"blobs/sha256/[0-9a-f]{64}")
_OCI_LAYOUT_FILE = "oci-layout"
_INDEX_FILE = "index.json"
_ARCHITECTURE = "architecture"
_REVISION_RE = re.compile(r"^[0-9a-f]{40}$")
_VERSION_RE = re.compile(
    r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
_LAYOUT = {"imageLayoutVersion": "1.0.0"}


def _check_archive_paths(archive: tarfile.TarFile) -> None:
    """Allow only unique regular OCI files and the two standard directories.

    Args:
        archive: Open OCI tar archive to inspect.
    """
    seen: set[str] = set()
    for entry in archive:
        name = entry.name
        if name in seen:
            raise ValueError(f"Duplicate OCI archive entry {name!r}")
        seen.add(name)
        if entry.isdir() and name in {"blobs", "blobs/sha256"}:
            continue
        if not (entry.isfile() and entry.sparse is None):
            raise ValueError(f"Unexpected OCI archive entry type at {name!r}")
        if name not in {_OCI_LAYOUT_FILE, _INDEX_FILE} and not _BLOB_NAME.fullmatch(name):
            raise ValueError(f"Unexpected OCI archive path {name!r}")


def _verify_blob(
    archive: tarfile.TarFile, descriptor: dict[str, Any], output: Path | None = None
) -> str:
    """Verify a local descriptor and copy its bytes when included in the release graph.

    Args:
        archive: Open OCI tar archive containing the blob.
        descriptor: OCI content descriptor to validate.
        output: Optional destination OCI layout directory for writing verified blobs.

    Returns:
        Relative blob path inside the OCI layout.
    """
    name = blob_path(descriptor["digest"])
    size = descriptor["size"]
    if "urls" in descriptor or "data" in descriptor:
        raise ValueError(f"OCI descriptor has an external or inline source at {name}")
    if not isinstance(size, int) or isinstance(size, bool) or archive.getmember(name).size != size:
        raise ValueError(f"OCI descriptor size differs from the archive at {name}")
    target = output / name if output is not None else None
    destination = target.open("xb") if target is not None and not target.exists() else nullcontext()
    sha256 = hashlib.sha256()
    with member(archive, name) as source, destination as sink:
        while chunk := source.read(1024 * 1024):
            sha256.update(chunk)
            if sink is not None:
                sink.write(chunk)
    if sha256.hexdigest() != name.rsplit("/", 1)[1]:
        raise ValueError(f"OCI blob digest differs from the archive at {name}")
    return name


def _index_manifests(index: dict[str, Any]) -> list[dict[str, Any]]:
    """Read one standard OCI index without an external subject or artifact.

    Args:
        index: Parsed OCI image index dictionary.

    Returns:
        Non-empty list of manifest descriptors from the index.
    """
    if index.get("mediaType", _INDEX) != _INDEX or index.get("schemaVersion") != 2:
        raise ValueError("Expected a version 2 OCI index")
    if "subject" in index or "artifactType" in index:
        raise ValueError("Expected an ordinary OCI image index")
    manifests = index["manifests"]
    if not isinstance(manifests, list) or not manifests:
        raise ValueError("Expected at least one OCI manifest descriptor")
    return manifests


def _platform_manifests(archive: tarfile.TarFile) -> list[dict[str, Any]]:
    """Resolve the single exporter wrapper when present.

    Args:
        archive: Open OCI tar archive to read.

    Returns:
        List of manifest descriptors describing the native image and attestations.
    """
    if (
        read_json(archive, _OCI_LAYOUT_FILE).get("imageLayoutVersion")
        != _LAYOUT["imageLayoutVersion"]
    ):
        raise ValueError("Expected OCI image layout version 1.0.0")
    entries = _index_manifests(read_json(archive, _INDEX_FILE))
    if len(entries) == 1 and entries[0]["mediaType"] == _INDEX:
        inner = _verify_blob(archive, entries[0])
        return _index_manifests(read_json(archive, inner))
    return entries


def _manifest(
    archive: tarfile.TarFile, descriptor: dict[str, Any], output: Path
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Check a legacy OCI image manifest and its local image configuration.

    Args:
        archive: Open OCI tar archive containing the manifest and config blobs.
        descriptor: OCI manifest descriptor to verify and copy.
        output: Destination OCI layout directory.

    Returns:
        Tuple of parsed image configuration dictionary and non-empty layer descriptors.
    """
    if descriptor["mediaType"] != _MANIFEST:
        raise ValueError("Expected an OCI image manifest descriptor")
    name = _verify_blob(archive, descriptor, output)
    manifest = read_json(archive, name)
    if manifest.get("mediaType", _MANIFEST) != _MANIFEST or manifest.get("schemaVersion") != 2:
        raise ValueError(f"Expected a version 2 OCI image manifest at {name}")
    if "subject" in manifest or "artifactType" in manifest:
        raise ValueError(f"Expected the legacy OCI image-manifest format at {name}")
    config = manifest["config"]
    if config["mediaType"] != _CONFIG:
        raise ValueError(f"Expected an OCI image config at {name}")
    config_name = _verify_blob(archive, config, output)
    layers = manifest["layers"]
    if not isinstance(layers, list) or not layers:
        raise ValueError(f"Expected at least one OCI layer descriptor at {name}")
    return read_json(archive, config_name), layers


def _platform(document: dict[str, Any]) -> tuple[str | None, str | None]:
    """Return the operating system and CPU declared in a descriptor or image config.

    Args:
        document: OCI descriptor platform mapping or image config mapping.

    Returns:
        Two-tuple of ``(os, architecture)`` values.
    """
    return document.get("os"), document.get(_ARCHITECTURE)


def _native_manifest(
    archive: tarfile.TarFile,
    descriptor: dict[str, Any],
    expected: dict[str, str],
    output: Path,
) -> None:
    """Verify platform and release labels, and copy every native filesystem layer.

    Args:
        archive: Open OCI tar archive containing the native image.
        descriptor: Native image manifest descriptor.
        expected: Expected architecture, revision, and version metadata.
        output: Destination OCI layout directory.
    """
    config, layers = _manifest(archive, descriptor, output)
    if _platform(config) != ("linux", expected[_ARCHITECTURE]):
        raise ValueError("Native OCI config does not match the requested platform")
    labels = config["config"]["Labels"]
    if any(
        labels.get(f"org.opencontainers.image.{key}") != expected[key]
        for key in ("revision", "version")
    ):
        raise ValueError("Native OCI revision or version label differs from the release evidence")
    for layer in layers:
        if layer["mediaType"] not in _NATIVE_LAYER_TYPES:
            raise ValueError("Unexpected OCI filesystem layer media type")
        _verify_blob(archive, layer, output)


def _attestation_manifest(
    archive: tarfile.TarFile, descriptor: dict[str, Any], native: str, output: Path
) -> list[str]:
    """Verify BuildKit's platform binding and every in-toto subject before retaining it.

    Args:
        archive: Open OCI tar archive containing the attestation manifest.
        descriptor: Attestation manifest descriptor.
        native: Digest of the native image manifest that attestations must reference.
        output: Destination OCI layout directory.

    Returns:
        Verified in-toto predicate type URIs found in the attestation manifest.
    """
    annotations = descriptor.get("annotations", {})
    if (
        _platform(descriptor.get("platform", {})) != ("unknown", "unknown")
        or annotations.get("vnd.docker.reference.type") != "attestation-manifest"
        or annotations.get("vnd.docker.reference.digest") != native
    ):
        raise ValueError("Unexpected OCI manifest or attestation platform binding")
    config, layers = _manifest(archive, descriptor, output)
    if _platform(config) != ("unknown", "unknown"):
        raise ValueError("Attestation config is not marked as non-runnable")
    predicates: list[str] = []
    for layer in layers:
        if layer["mediaType"] != _IN_TOTO:
            raise ValueError("Unexpected OCI attestation layer media type")
        name = _verify_blob(archive, layer, output)
        statement = read_json(archive, name)
        if not any(
            subject["digest"].get("sha256") == native.split(":", 1)[1]
            for subject in statement["subject"]
        ):
            raise ValueError("Attestation subject differs from the native image manifest")
        predicate = statement["predicateType"]
        if predicate not in {_PROVENANCE, _SPDX} or predicate != layer.get("annotations", {}).get(
            "in-toto.io/predicate-type"
        ):
            raise ValueError("Unexpected or inconsistent attestation predicate type")
        predicates.append(predicate)
    return predicates


def _input_manifests(
    path: Path, expected: dict[str, str], output: Path
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Bind the smoke-test evidence to its tar and verify the full platform graph.

    Args:
        path: Path to the native OCI tar archive.
        expected: Expected architecture, revision, and version metadata.
        output: Destination OCI layout directory.

    Returns:
        Tuple of the verified native manifest descriptor and its attestation descriptors.
    """
    evidence_path = path.with_name("release-evidence.json")
    evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
    if any(evidence.get(key) != value for key, value in expected.items()):
        raise ValueError(f"Unexpected release evidence for linux/{expected[_ARCHITECTURE]}")
    with path.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != evidence["archive_sha256"]:
            raise ValueError(f"OCI archive checksum differs from {evidence_path.name}")
        source.seek(0)
        with tarfile.open(fileobj=source, mode="r:") as archive:
            _check_archive_paths(archive)
            return _verify_platform(archive, evidence["manifest"], expected, output)


def _verify_platform(
    archive: tarfile.TarFile, manifest: str, expected: dict[str, str], output: Path
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Keep the one validated native manifest and its compatible attestation descriptors.

    Args:
        archive: Open OCI tar archive for a single platform.
        manifest: Expected native manifest digest recorded in release evidence.
        expected: Expected architecture, revision, and version metadata.
        output: Destination OCI layout directory.

    Returns:
        Tuple of the native manifest descriptor and its attestation manifest descriptors.
    """
    entries = _platform_manifests(archive)
    (native,) = [
        item
        for item in entries
        if _platform(item.get("platform", {})) == ("linux", expected[_ARCHITECTURE])
    ]
    if native["digest"] != manifest:
        raise ValueError("Native OCI manifest differs from the release evidence")
    _native_manifest(archive, native, expected, output)
    refs = [item for item in entries if item is not native]
    predicates = [
        predicate
        for ref in refs
        for predicate in _attestation_manifest(archive, ref, manifest, output)
    ]
    if predicates.count(_PROVENANCE) != 1 or _SPDX not in predicates:
        raise ValueError("Expected BuildKit provenance and SPDX for each native image")
    return native, refs


def assemble(archives: dict[str, Path], revision: str, version: str, output: Path) -> str:
    """Write the two-platform index and name its OCI layout reference 'release'.

    Args:
        archives: Mapping from ``amd64`` and ``arm64`` to validated OCI tar archives.
        revision: Expected 40-character lowercase Git commit SHA.
        version: Expected semantic release version label.
        output: Non-existent destination directory for the assembled OCI layout.

    Returns:
        Content digest (``sha256:<hex>``) of the combined OCI image index.
    """
    output.mkdir()
    (output / "blobs/sha256").mkdir(parents=True)
    native_manifests: list[dict[str, Any]] = []
    attestations: list[dict[str, Any]] = []
    for architecture in ("amd64", "arm64"):
        expected = {_ARCHITECTURE: architecture, "revision": revision, "version": version}
        native, refs = _input_manifests(archives[architecture], expected, output)
        native_manifests.append(native)
        attestations.extend(refs)
    index = {
        "mediaType": _INDEX,
        "schemaVersion": 2,
        "manifests": native_manifests + attestations,
    }
    data = json.dumps(index, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = f"sha256:{hashlib.sha256(data).hexdigest()}"
    with (output / blob_path(digest)).open("xb") as stream:
        stream.write(data)
    write_json(output / _OCI_LAYOUT_FILE, _LAYOUT)
    release = {
        "mediaType": _INDEX,
        "digest": digest,
        "size": len(data),
        "annotations": {"org.opencontainers.image.ref.name": "release"},
    }
    write_json(output / _INDEX_FILE, {**index, "manifests": [release]})
    return digest


def main(argv: list[str] | None = None) -> int:
    """Read both native artifacts and emit the combined digest for the publishing workflow.

    Args:
        argv: Optional CLI argument list; uses ``sys.argv`` when omitted.

    Returns:
        Zero exit status after writing the combined OCI layout and printing its digest.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--amd64", type=Path, required=True)
    parser.add_argument("--arm64", type=Path, required=True)
    args = parser.parse_args(argv)
    if (
        not _REVISION_RE.fullmatch(args.revision)
        or len(args.version) > 128
        or not _VERSION_RE.fullmatch(args.version)
    ):
        raise ValueError("Expected a 40-character lowercase revision and a valid release version")
    work_root = Path(tempfile.gettempdir()).resolve()
    output = _safe_workspace_path(args.output, work_root)
    amd64 = _safe_workspace_path(args.amd64, work_root)
    arm64 = _safe_workspace_path(args.arm64, work_root)
    index = assemble({"amd64": amd64, "arm64": arm64}, args.revision, args.version, output)
    print(json.dumps({"index": index}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
