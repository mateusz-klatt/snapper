"""Tests for the public Docker image multi-platform OCI layout assembler."""

import hashlib
import io
import json
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from scripts.public_image import assemble as public_assemble
from scripts.public_image import audit as public_audit

_REVISION = "a" * 40
_VERSION = "0.1.0-rc.1"
_INDEX = "application/vnd.oci.image.index.v1+json"
_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
_CONFIG = "application/vnd.oci.image.config.v1+json"
_LAYER_GZIP = "application/vnd.oci.image.layer.v1.tar+gzip"
_IN_TOTO = "application/vnd.in-toto+json"
_PROVENANCE = "https://slsa.dev/provenance/v0.2"
_SPDX = "https://spdx.dev/Document"


@dataclass(frozen=True)
class _PlatformArchiveSpec:
    """Knobs for building synthetic native OCI archives and evidence files."""

    architecture: str = "amd64"
    revision: str = _REVISION
    version: str = _VERSION
    nested_index: bool = False
    include_standard_dirs: bool = True
    layer_payload: bytes = b"shared-layer-bytes"
    layout_version: str = "1.0.0"
    index_media_type: str = _INDEX
    index_schema_version: int = 2
    index_extra: dict[str, Any] | None = None
    empty_index_manifests: bool = False
    native_descriptor_media_type: str = _MANIFEST
    manifest_media_type: str = _MANIFEST
    manifest_schema_version: int = 2
    manifest_extra: dict[str, Any] | None = None
    config_media_type: str = _CONFIG
    empty_native_layers: bool = False
    config_os: str = "linux"
    config_arch: str | None = None
    label_revision: str | None = None
    label_version: str | None = None
    layer_media_type: str = _LAYER_GZIP
    att_platform: tuple[str, str] = ("unknown", "unknown")
    att_ref_type: str = "attestation-manifest"
    att_ref_digest_override: str | None = None
    att_config_platform: tuple[str, str] = ("unknown", "unknown")
    att_layer_media_type: str = _IN_TOTO
    att_subject_mismatch: bool = False
    att_predicate_annotation_override: str | None = None
    att_predicates: tuple[str, ...] = (_PROVENANCE, _SPDX)
    descriptor_urls: list[str] | None = None
    descriptor_size_override: Any = None
    corrupt_layer_blob: bool = False
    duplicate_entry: bool = False
    extra_non_regular_entry: bool = False
    extra_unexpected_file: bool = False
    evidence_override: dict[str, Any] | None = None


def _blob(data: bytes) -> tuple[str, bytes]:
    """Return an OCI sha256 digest paired with its raw payload.

    Args:
        data: Raw blob bytes.

    Returns:
        Tuple of ``("sha256:<hex>", data)``.
    """
    return f"sha256:{hashlib.sha256(data).hexdigest()}", data


def _add_file(archive: tarfile.TarFile, name: str, data: bytes) -> None:
    """Append one regular file entry to an open tar archive.

    Args:
        archive: Open writable tar archive.
        name: Archive entry path.
        data: Raw file bytes.
    """
    info = tarfile.TarInfo(name=name)
    info.size = len(data)
    archive.addfile(info, io.BytesIO(data))


def _add_dir(archive: tarfile.TarFile, name: str) -> None:
    """Append one directory entry to an open tar archive.

    Args:
        archive: Open writable tar archive.
        name: Directory path inside the archive.
    """
    info = tarfile.TarInfo(name=name)
    info.type = tarfile.DIRTYPE
    archive.addfile(info)


def _build_native_blobs(spec: _PlatformArchiveSpec, blobs: dict[str, bytes]) -> tuple[str, bytes]:
    """Populate layer, config, and native manifest blobs for one platform archive.

    Args:
        spec: Fixture specification controlling native manifest and layer fields.
        blobs: Mutable mapping from OCI digest to blob bytes.

    Returns:
        Tuple of native manifest digest and serialized manifest bytes.
    """
    layer_digest, layer_bytes = _blob(spec.layer_payload)
    blobs[layer_digest] = b"X" * len(layer_bytes) if spec.corrupt_layer_blob else layer_bytes
    config_payload = json.dumps(
        {
            "os": spec.config_os,
            "architecture": spec.config_arch or spec.architecture,
            "config": {
                "Labels": {
                    "org.opencontainers.image.revision": (
                        spec.revision if spec.label_revision is None else spec.label_revision
                    ),
                    "org.opencontainers.image.version": (
                        spec.version if spec.label_version is None else spec.label_version
                    ),
                }
            },
        }
    ).encode("utf-8")
    config_digest, config_bytes = _blob(config_payload)
    blobs[config_digest] = config_bytes

    layer_descriptor: dict[str, Any] = {
        "mediaType": spec.layer_media_type,
        "digest": layer_digest,
        "size": (
            len(layer_bytes)
            if spec.descriptor_size_override is None
            else spec.descriptor_size_override
        ),
    }
    if spec.descriptor_urls is not None:
        layer_descriptor["urls"] = spec.descriptor_urls

    native_manifest_doc: dict[str, Any] = {
        "mediaType": spec.manifest_media_type,
        "schemaVersion": spec.manifest_schema_version,
        "config": {
            "mediaType": spec.config_media_type,
            "digest": config_digest,
            "size": len(config_bytes),
        },
        "layers": [] if spec.empty_native_layers else [layer_descriptor],
    }
    if spec.manifest_extra:
        native_manifest_doc.update(spec.manifest_extra)
    native_manifest_bytes = json.dumps(native_manifest_doc).encode("utf-8")
    native_digest, _ = _blob(native_manifest_bytes)
    blobs[native_digest] = native_manifest_bytes
    return native_digest, native_manifest_bytes


def _build_attestation_blobs(
    spec: _PlatformArchiveSpec, native_digest: str, blobs: dict[str, bytes]
) -> tuple[str, bytes]:
    """Populate attestation config, statement layers, and manifest blobs.

    Args:
        spec: Fixture specification controlling attestation metadata and predicates.
        native_digest: Native image manifest digest targeted by attestations.
        blobs: Mutable mapping from OCI digest to blob bytes.

    Returns:
        Tuple of attestation manifest digest and serialized manifest bytes.
    """
    att_config_bytes = json.dumps(
        {"os": spec.att_config_platform[0], "architecture": spec.att_config_platform[1]}
    ).encode("utf-8")
    att_config_digest, _ = _blob(att_config_bytes)
    blobs[att_config_digest] = att_config_bytes

    subject_hex = "f" * 64 if spec.att_subject_mismatch else native_digest.split(":", 1)[1]
    att_layers: list[dict[str, Any]] = []
    for predicate in spec.att_predicates:
        statement_bytes = json.dumps(
            {
                "predicateType": predicate,
                "subject": [{"digest": {"sha256": subject_hex}}],
                "predicate": {},
            }
        ).encode("utf-8")
        stmt_digest, _ = _blob(statement_bytes)
        blobs[stmt_digest] = statement_bytes
        att_layers.append(
            {
                "mediaType": spec.att_layer_media_type,
                "digest": stmt_digest,
                "size": len(statement_bytes),
                "annotations": {
                    "in-toto.io/predicate-type": (
                        predicate
                        if spec.att_predicate_annotation_override is None
                        else spec.att_predicate_annotation_override
                    )
                },
            }
        )

    att_manifest_bytes = json.dumps(
        {
            "mediaType": _MANIFEST,
            "schemaVersion": 2,
            "config": {
                "mediaType": _CONFIG,
                "digest": att_config_digest,
                "size": len(att_config_bytes),
            },
            "layers": att_layers,
        }
    ).encode("utf-8")
    att_digest, _ = _blob(att_manifest_bytes)
    blobs[att_digest] = att_manifest_bytes
    return att_digest, att_manifest_bytes


def _write_archive_tar(
    archive_path: Path,
    spec: _PlatformArchiveSpec,
    layout_bytes: bytes,
    index_bytes: bytes,
    blobs: dict[str, bytes],
) -> None:
    """Write the OCI layout tar archive and optional fault-injection entries.

    Args:
        archive_path: Destination tar file path.
        spec: Fixture specification controlling extra or invalid tar entries.
        layout_bytes: Serialized ``oci-layout`` bytes.
        index_bytes: Serialized ``index.json`` bytes.
        blobs: Mapping from OCI digest to blob bytes.
    """
    with tarfile.open(archive_path, "w") as archive:
        if spec.include_standard_dirs:
            _add_dir(archive, "blobs")
            _add_dir(archive, "blobs/sha256")
        _add_file(archive, "oci-layout", layout_bytes)
        _add_file(archive, "index.json", index_bytes)
        for digest, content in blobs.items():
            _add_file(archive, public_audit.blob_path(digest), content)
        if spec.duplicate_entry:
            _add_file(archive, "oci-layout", layout_bytes)
        if spec.extra_non_regular_entry:
            symlink = tarfile.TarInfo("blobs/link")
            symlink.type = tarfile.SYMTYPE
            symlink.linkname = "oci-layout"
            archive.addfile(symlink)
        if spec.extra_unexpected_file:
            _add_file(archive, "unexpected.txt", b"nope")


def _write_platform_archive(directory: Path, spec: _PlatformArchiveSpec) -> Path:
    """Create a synthetic OCI tar archive and sibling release-evidence.json.

    Args:
        directory: Directory to populate with the tar archive and evidence file.
        spec: Fixture specification controlling valid or corrupted archive invariants.

    Returns:
        Path to the created ``snapper-image.oci.tar`` archive.
    """
    directory.mkdir(parents=True, exist_ok=True)
    blobs: dict[str, bytes] = {}
    native_digest, native_manifest_bytes = _build_native_blobs(spec, blobs)
    att_digest, att_manifest_bytes = _build_attestation_blobs(spec, native_digest, blobs)

    entries: list[dict[str, Any]] = [
        {
            "mediaType": spec.native_descriptor_media_type,
            "digest": native_digest,
            "size": len(native_manifest_bytes),
            "platform": {"os": "linux", "architecture": spec.architecture},
        },
        {
            "mediaType": _MANIFEST,
            "digest": att_digest,
            "size": len(att_manifest_bytes),
            "platform": {"os": spec.att_platform[0], "architecture": spec.att_platform[1]},
            "annotations": {
                "vnd.docker.reference.type": spec.att_ref_type,
                "vnd.docker.reference.digest": spec.att_ref_digest_override or native_digest,
            },
        },
    ]

    if spec.nested_index:
        inner_bytes = json.dumps(
            {"mediaType": _INDEX, "schemaVersion": 2, "manifests": entries}
        ).encode("utf-8")
        inner_digest, _ = _blob(inner_bytes)
        blobs[inner_digest] = inner_bytes
        outer_manifests: list[dict[str, Any]] = [
            {"mediaType": _INDEX, "digest": inner_digest, "size": len(inner_bytes)}
        ]
    else:
        outer_manifests = [] if spec.empty_index_manifests else entries

    index_doc: dict[str, Any] = {
        "mediaType": spec.index_media_type,
        "schemaVersion": spec.index_schema_version,
        "manifests": outer_manifests,
    }
    if spec.index_extra:
        index_doc.update(spec.index_extra)
    index_bytes = json.dumps(index_doc).encode("utf-8")
    layout_bytes = json.dumps({"imageLayoutVersion": spec.layout_version}).encode("utf-8")

    archive_path = directory / "snapper-image.oci.tar"
    _write_archive_tar(archive_path, spec, layout_bytes, index_bytes, blobs)

    with archive_path.open("rb") as stream:
        archive_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    evidence: dict[str, Any] = {
        "archive_sha256": archive_sha256,
        "revision": spec.revision,
        "architecture": spec.architecture,
        "version": spec.version,
        "manifest": native_digest,
    }
    if spec.evidence_override:
        evidence.update(spec.evidence_override)
    (directory / "release-evidence.json").write_text(json.dumps(evidence) + "\n", encoding="utf-8")
    return archive_path


def test_assemble_happy_path_flat_and_nested_deduplicates_shared_blobs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Assemble amd64 and arm64 archives with shared blobs and nested exporter indexes.

    Given: Valid flat amd64 and nested-index arm64 OCI archives sharing a filesystem layer blob.
    When: main() runs with arguments inside the temporary workspace root.
    Then: A valid multi-platform OCI layout is written with reference 'release' and printed digest.
    """
    amd64 = _write_platform_archive(
        tmp_path / "amd64",
        _PlatformArchiveSpec(architecture="amd64", nested_index=False, layer_payload=b"same"),
    )
    arm64 = _write_platform_archive(
        tmp_path / "arm64",
        _PlatformArchiveSpec(architecture="arm64", nested_index=True, layer_payload=b"same"),
    )
    output = tmp_path / "layout"

    exit_code = public_assemble.main(
        [
            "--revision",
            _REVISION,
            "--version",
            _VERSION,
            "--output",
            str(output),
            "--amd64",
            str(amd64),
            "--arm64",
            str(arm64),
        ]
    )

    assert exit_code == 0
    emitted = json.loads(capsys.readouterr().out)
    index_digest = emitted["index"]
    assert index_digest.startswith("sha256:")
    assert json.loads((output / "oci-layout").read_text(encoding="utf-8")) == {
        "imageLayoutVersion": "1.0.0"
    }
    outer = json.loads((output / "index.json").read_text(encoding="utf-8"))
    assert outer["manifests"][0]["digest"] == index_digest
    assert outer["manifests"][0]["annotations"]["org.opencontainers.image.ref.name"] == "release"
    combined = json.loads((output / public_audit.blob_path(index_digest)).read_text("utf-8"))
    assert len(combined["manifests"]) == 4


@pytest.mark.parametrize(
    ("name", "spec", "pattern"),
    [
        ("duplicate-entry", _PlatformArchiveSpec(duplicate_entry=True), "Duplicate OCI archive"),
        (
            "non-regular",
            _PlatformArchiveSpec(extra_non_regular_entry=True),
            "Unexpected OCI archive entry type",
        ),
        (
            "unexpected-path",
            _PlatformArchiveSpec(extra_unexpected_file=True),
            "Unexpected OCI archive path",
        ),
        (
            "external-url",
            _PlatformArchiveSpec(descriptor_urls=["https://example.invalid/blob"]),
            "external or inline source",
        ),
        (
            "bool-size",
            _PlatformArchiveSpec(descriptor_size_override=True),
            "size differs",
        ),
        (
            "wrong-size",
            _PlatformArchiveSpec(descriptor_size_override=99999),
            "size differs",
        ),
        (
            "corrupt-blob",
            _PlatformArchiveSpec(corrupt_layer_blob=True),
            "digest differs",
        ),
        (
            "bad-layout",
            _PlatformArchiveSpec(layout_version="2.0.0"),
            "layout version 1.0.0",
        ),
        (
            "bad-index-schema",
            _PlatformArchiveSpec(index_schema_version=1),
            "version 2 OCI index",
        ),
        (
            "index-subject",
            _PlatformArchiveSpec(index_extra={"subject": {"digest": "sha256:0"}}),
            "ordinary OCI image index",
        ),
        (
            "empty-index",
            _PlatformArchiveSpec(empty_index_manifests=True),
            "at least one OCI manifest",
        ),
        (
            "bad-descriptor-mt",
            _PlatformArchiveSpec(native_descriptor_media_type="application/octet-stream"),
            "image manifest descriptor",
        ),
        (
            "bad-manifest-schema",
            _PlatformArchiveSpec(manifest_schema_version=1),
            "version 2 OCI image manifest",
        ),
        (
            "manifest-artifact",
            _PlatformArchiveSpec(manifest_extra={"artifactType": "application/example"}),
            "legacy OCI image-manifest",
        ),
        (
            "bad-config-mt",
            _PlatformArchiveSpec(config_media_type="application/octet-stream"),
            "OCI image config",
        ),
        (
            "empty-layers",
            _PlatformArchiveSpec(empty_native_layers=True),
            "at least one OCI layer",
        ),
        (
            "wrong-config-platform",
            _PlatformArchiveSpec(config_arch="arm64"),
            "requested platform",
        ),
        (
            "wrong-label",
            _PlatformArchiveSpec(label_version="9.9.9"),
            "revision or version label differs",
        ),
        (
            "bad-layer-mt",
            _PlatformArchiveSpec(layer_media_type="application/octet-stream"),
            "filesystem layer media type",
        ),
        (
            "bad-att-binding",
            _PlatformArchiveSpec(att_ref_type="wrong"),
            "attestation platform binding",
        ),
        (
            "bad-att-config-platform",
            _PlatformArchiveSpec(att_config_platform=("linux", "amd64")),
            "non-runnable",
        ),
        (
            "bad-att-layer-mt",
            _PlatformArchiveSpec(att_layer_media_type="application/octet-stream"),
            "attestation layer media type",
        ),
        (
            "bad-att-subject",
            _PlatformArchiveSpec(att_subject_mismatch=True),
            "Attestation subject differs",
        ),
        (
            "bad-att-predicate",
            _PlatformArchiveSpec(att_predicate_annotation_override="https://example.invalid/bad"),
            "inconsistent attestation predicate",
        ),
        (
            "missing-spdx",
            _PlatformArchiveSpec(att_predicates=(_PROVENANCE,)),
            "BuildKit provenance and SPDX",
        ),
        (
            "duplicate-provenance",
            _PlatformArchiveSpec(att_predicates=(_PROVENANCE, _PROVENANCE, _SPDX)),
            "BuildKit provenance and SPDX",
        ),
        (
            "bad-evidence-meta",
            _PlatformArchiveSpec(evidence_override={"version": "9.9.9"}),
            "Unexpected release evidence",
        ),
        (
            "bad-evidence-checksum",
            _PlatformArchiveSpec(evidence_override={"archive_sha256": "0" * 64}),
            "archive checksum differs",
        ),
        (
            "bad-evidence-manifest",
            _PlatformArchiveSpec(evidence_override={"manifest": f"sha256:{'1' * 64}"}),
            "Native OCI manifest differs",
        ),
    ],
)
def test_assemble_rejects_invalid_archives(
    tmp_path: Path, name: str, spec: _PlatformArchiveSpec, pattern: str
) -> None:
    """Reject every corrupted, tampered, or non-conforming OCI archive invariant.

    Given: One invalid amd64 archive violating a specific descriptor, attestation, or evidence rule.
    When: assemble() validates the amd64 and arm64 archives.
    Then: ValueError is raised matching the violated invariant.
    """
    amd64 = _write_platform_archive(tmp_path / f"{name}-amd64", spec)
    arm64 = _write_platform_archive(
        tmp_path / f"{name}-arm64", _PlatformArchiveSpec(architecture="arm64")
    )
    with pytest.raises(ValueError, match=pattern):
        public_assemble.assemble(
            {"amd64": amd64, "arm64": arm64},
            _REVISION,
            _VERSION,
            tmp_path / f"{name}-out",
        )


def test_main_rejects_invalid_identifiers_and_escaping_paths(tmp_path: Path) -> None:
    """Validate revision, release version, and temp-root path containment before assembly.

    Given: Invalid commit revisions, versions, or a CLI path escaping the temp workspace root.
    When: main() parses and validates the arguments.
    Then: ValueError is raised before reading any archive.
    """
    amd64 = tmp_path / "a.tar"
    arm64 = tmp_path / "b.tar"
    out = tmp_path / "out"
    outside = Path(tempfile.gettempdir()).resolve().parent / "outside-snapper-assemble"

    for revision, version in (
        ("bad", _VERSION),
        (_REVISION, "not-a-version"),
        (_REVISION, "1.0.0-" + "a" * 130),
    ):
        with pytest.raises(ValueError, match="40-character lowercase revision"):
            public_assemble.main(
                [
                    "--revision",
                    revision,
                    "--version",
                    version,
                    "--output",
                    str(out),
                    "--amd64",
                    str(amd64),
                    "--arm64",
                    str(arm64),
                ]
            )

    with pytest.raises(ValueError, match="escapes the allowed workspace root"):
        public_assemble.main(
            [
                "--revision",
                _REVISION,
                "--version",
                _VERSION,
                "--output",
                str(outside),
                "--amd64",
                str(amd64),
                "--arm64",
                str(arm64),
            ]
        )
