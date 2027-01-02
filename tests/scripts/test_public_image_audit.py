"""Tests for the public Docker image OCI archive auditor."""

import hashlib
import io
import json
import subprocess
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from scripts.public_image import audit as public_audit

_REVISION = "a" * 40


@dataclass(frozen=True)
class _ArchiveSpec:
    """Configuration knobs for synthetic OCI archive test fixtures."""

    nested_index: bool = False
    labels: dict[str, str] | None = None
    layer_entries: list[tuple[str, bytes | tuple[str, str]]] | None = None
    include_caddy: bool = True
    runtime_packages: list[dict[str, object]] | None = None
    frontend_packages: list[dict[str, object]] | None = None
    include_unknown_predicate: bool = True
    extra_runtime_sbom: bool = False
    omit_provenance: bool = False
    subject_mismatch: bool = False


def _sha256_bytes(data: bytes) -> str:
    """Return a formatted OCI sha256 digest for raw bytes."""
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _add_bytes(archive: tarfile.TarFile, name: str, data: bytes) -> None:
    """Write one regular file member into an open tar archive."""
    info = tarfile.TarInfo(name=name)
    info.size = len(data)
    archive.addfile(info, io.BytesIO(data))


def _tar_bytes(entries: list[tuple[str, bytes | tuple[str, str]]]) -> bytes:
    """Build an in-memory gzipped tar layer from regular files and links."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as layer:
        for name, payload in entries:
            info = tarfile.TarInfo(name=name)
            if isinstance(payload, bytes):
                info.size = len(payload)
                layer.addfile(info, io.BytesIO(payload))
            else:
                kind, target = payload
                info.type = tarfile.SYMTYPE if kind == "sym" else tarfile.LNKTYPE
                info.linkname = target
                layer.addfile(info)
    return buffer.getvalue()


def _base_provenance(manifest_digest: str, *, include_caddy: bool = True) -> dict[str, Any]:
    """Build a minimal BuildKit provenance statement matching the manifest digest."""
    base_digest = "b" * 64
    materials = [
        {"uri": "pkg:docker/python@3.14", "digest": {"sha256": base_digest}},
        {"uri": "pkg:docker/node@26", "digest": {"sha256": base_digest}},
        {"uri": "pkg:github/mateusz-klatt/snapper", "digest": {"sha1": _REVISION}},
    ]
    if include_caddy:
        materials.append({"uri": "pkg:docker/caddy@2", "digest": {"sha256": base_digest}})
    return {
        "predicateType": "https://slsa.dev/provenance/v0.2",
        "subject": [{"digest": {"sha256": manifest_digest.split(":", 1)[1]}}],
        "predicate": {"materials": materials},
    }


def _spdx_statement(
    manifest_digest: str,
    name: str,
    packages: list[dict[str, object]],
    *,
    subject_digest: str | None = None,
) -> dict[str, Any]:
    """Build a minimal SPDX attestation statement."""
    target = (subject_digest or manifest_digest).split(":", 1)[1]
    return {
        "predicateType": "https://spdx.dev/Document",
        "subject": [{"digest": {"sha256": target}}],
        "predicate": {"name": name, "packages": packages},
    }


def _build_oci_archive(
    path: Path,
    spec: _ArchiveSpec | None = None,
) -> tuple[str, str]:
    """Create a complete synthetic OCI archive and return manifest and index digests."""
    cfg = spec or _ArchiveSpec()
    layer_data = _tar_bytes(cfg.layer_entries or [("app/hello.txt", b"hello\n")])
    layer_digest = _sha256_bytes(layer_data)
    image_labels = (
        {
            "org.opencontainers.image.revision": _REVISION,
            "org.opencontainers.image.source": "https://github.com/mateusz-klatt/snapper",
            "org.opencontainers.image.licenses": "Apache-2.0",
            "org.opencontainers.image.version": "1.0.0",
        }
        if cfg.labels is None
        else cfg.labels
    )
    config_bytes = json.dumps({"config": {"Labels": image_labels}}).encode()
    config_digest = _sha256_bytes(config_bytes)
    manifest_bytes = json.dumps(
        {
            "config": {"digest": config_digest},
            "layers": [{"digest": layer_digest}],
        }
    ).encode()
    manifest_digest = _sha256_bytes(manifest_bytes)

    statements: list[dict[str, Any]] = []
    if not cfg.omit_provenance:
        statements.append(_base_provenance(manifest_digest, include_caddy=cfg.include_caddy))
    fe_pkgs = (
        [{"name": "react", "licenseDeclared": "MIT"}]
        if cfg.frontend_packages is None
        else cfg.frontend_packages
    )
    rt_pkgs = [{"name": "ccxt"}] if cfg.runtime_packages is None else cfg.runtime_packages
    bad_subject = f"sha256:{'f' * 64}" if cfg.subject_mismatch else None
    statements.append(
        _spdx_statement(manifest_digest, "sbom-ui-build", fe_pkgs, subject_digest=bad_subject)
    )
    statements.append(_spdx_statement(manifest_digest, "sbom", rt_pkgs))
    if cfg.extra_runtime_sbom:
        statements.append(_spdx_statement(manifest_digest, "sbom", rt_pkgs))
    if cfg.include_unknown_predicate:
        statements.append(
            {
                "predicateType": "https://example.invalid/other/v1",
                "subject": [{"digest": {"sha256": manifest_digest.split(":", 1)[1]}}],
                "predicate": {},
            }
        )

    blobs: dict[str, bytes] = {
        layer_digest: layer_data,
        config_digest: config_bytes,
        manifest_digest: manifest_bytes,
    }
    att_layers: list[dict[str, str]] = []
    for statement in statements:
        raw = json.dumps(statement).encode()
        digest = _sha256_bytes(raw)
        blobs[digest] = raw
        att_layers.append({"digest": digest})
    att_manifest = json.dumps({"layers": att_layers}).encode()
    att_digest = _sha256_bytes(att_manifest)
    blobs[att_digest] = att_manifest

    descriptors: list[dict[str, Any]] = [
        {
            "digest": manifest_digest,
            "platform": {"os": "linux", "architecture": "amd64"},
        },
        {
            "digest": att_digest,
            "annotations": {"vnd.docker.reference.digest": manifest_digest},
        },
        {
            "digest": att_digest,
            "annotations": {"vnd.docker.reference.digest": f"sha256:{'0' * 64}"},
        },
    ]
    if cfg.nested_index:
        nested_bytes = json.dumps({"manifests": descriptors}).encode()
        nested_digest = _sha256_bytes(nested_bytes)
        blobs[nested_digest] = nested_bytes
        index_bytes = json.dumps(
            {
                "manifests": [
                    {
                        "mediaType": "application/vnd.oci.image.index.v1+json",
                        "digest": nested_digest,
                    }
                ]
            }
        ).encode()
    else:
        index_bytes = json.dumps({"manifests": descriptors}).encode()
    index_digest = _sha256_bytes(index_bytes)

    with tarfile.open(path, "w") as archive:
        _add_bytes(archive, "index.json", index_bytes)
        for digest, content in blobs.items():
            _add_bytes(archive, public_audit.blob_path(digest), content)
    return manifest_digest, index_digest


def test_member_blob_path_read_json_and_unsafe_name_validation(tmp_path: Path) -> None:
    """Reject malformed OCI descriptors, non-regular entries, and non-object JSON.

    Given: An archive containing a directory entry, a JSON array, and a missing file.
    When: Helper readers inspect those entries and validate descriptors.
    Then: Each invalid shape raises ValueError and unsafe paths are classified accurately.
    """
    tar_path = tmp_path / "sample.tar"
    with tarfile.open(tar_path, "w") as archive:
        dir_info = tarfile.TarInfo("dir")
        dir_info.type = tarfile.DIRTYPE
        archive.addfile(dir_info)
        _add_bytes(archive, "list.json", b"[]")
        _add_bytes(archive, "file.txt", b"ok")

    with pytest.raises(ValueError, match="Invalid OCI sha256 descriptor"):
        public_audit.blob_path("sha512:abc")

    with tarfile.open(tar_path, "r") as archive:
        with pytest.raises(ValueError, match="regular OCI blob"):
            public_audit.member(archive, "dir")
        with pytest.raises(ValueError, match="Expected an OCI JSON object"):
            public_audit.read_json(archive, "list.json")

    fake_archive = MagicMock()
    entry = MagicMock()
    entry.isfile.return_value = True
    fake_archive.getmember.return_value = entry
    fake_archive.extractfile.return_value = None
    with pytest.raises(ValueError, match="Missing OCI blob"):
        public_audit.member(fake_archive, "blobs/sha256/" + "a" * 64)

    assert public_audit.unsafe_name("app/.env.prod") is True
    assert public_audit.unsafe_name("app/proprietary/x.py") is True
    assert public_audit.unsafe_name("app/safe.py") is False


def test_stage_layer_rejects_traversal_private_paths_links_and_unreadable_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Block unsafe layer entries before staging any files for scanning.

    Given: Synthetic OCI layers with traversal, private paths, unsafe links, and safe symlinks.
    When: stage_layer inspects each layer.
    Then: Safe symlinks are skipped without extraction while unsafe entries raise ValueError.
    """
    safe_tar = tmp_path / "safe.tar"
    safe_layer = _tar_bytes([("ok.txt", b"1"), ("link", ("sym", "ok.txt"))])
    safe_digest = _sha256_bytes(safe_layer)
    with tarfile.open(safe_tar, "w") as archive:
        _add_bytes(archive, public_audit.blob_path(safe_digest), safe_layer)
    with tarfile.open(safe_tar, "r") as archive:
        assert public_audit.stage_layer(archive, safe_digest, tmp_path / "staged") == 2

    for bad_entries, pattern in (
        ([("../escape.txt", b"x")], "Invalid file path"),
        ([("app/.env", b"x")], "Private or credential path"),
        ([("safe", ("sym", ".ssh/id_rsa"))], "Private or credential path"),
        ([("safe", ("lnk", "proprietary/secret"))], "Private or credential path"),
    ):
        bad_tar = tmp_path / "bad.tar"
        bad_layer = _tar_bytes(bad_entries)
        bad_digest = _sha256_bytes(bad_layer)
        with tarfile.open(bad_tar, "w") as archive:
            _add_bytes(archive, public_audit.blob_path(bad_digest), bad_layer)
        with (
            tarfile.open(bad_tar, "r") as archive,
            pytest.raises(ValueError, match=pattern),
        ):
            public_audit.stage_layer(archive, bad_digest, tmp_path / "out")

    real_extract = tarfile.TarFile.extractfile
    monkeypatch.setattr(
        tarfile.TarFile,
        "extractfile",
        lambda self, m: None if getattr(m, "name", "") == "ok.txt" else real_extract(self, m),
    )
    with (
        tarfile.open(safe_tar, "r") as archive,
        pytest.raises(ValueError, match="Unreadable file"),
    ):
        public_audit.stage_layer(archive, safe_digest, tmp_path / "unreadable")


def test_audit_main_end_to_end_and_nested_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Audit both flat and nested OCI archives and export sanitized evidence.

    Given: Valid OCI archives with provenance, frontend/runtime SPDX, and clean gitleaks scan.
    When: main() runs against flat and nested OCI archives inside the temp workspace.
    Then: Evidence files are copied into results and CLI returns zero.
    """
    monkeypatch.setattr(public_audit.os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(public_audit.os, "getgid", lambda: 1000, raising=False)
    monkeypatch.setattr(
        public_audit.subprocess,
        "run",
        lambda *_args, **_kwargs: subprocess.CompletedProcess([], 0, stdout=b"", stderr=b""),
    )

    for nested in (False, True):
        archive_path = tmp_path / f"img-{nested}.tar"
        results_dir = tmp_path / f"results-{nested}"
        results_dir.mkdir()
        manifest_digest, index_digest = _build_oci_archive(
            archive_path, _ArchiveSpec(nested_index=nested)
        )
        loaded = index_digest if nested else manifest_digest
        exit_code = public_audit.main(
            [str(archive_path), str(results_dir), "amd64", _REVISION, loaded]
        )
        assert exit_code == 0
        assert (results_dir / "secret-scan.json").is_file()
        assert (results_dir / "base-images.json").is_file()
        assert (results_dir / "sbom-1.spdx.json").is_file()
    assert "Audited 1 layers" in capsys.readouterr().out


def test_audit_error_branches_and_redacted_findings_logging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fail closed on digest, label, attestation, staging, and gitleaks failures.

    Given: Archives violating each audit invariant and a failing gitleaks report.
    When: audit() and log_findings() run on each failure case.
    Then: Each invalid archive raises and findings are logged with bounded bucket and rule ID.
    """
    monkeypatch.setattr(public_audit.os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(public_audit.os, "getgid", lambda: 1000, raising=False)
    results = tmp_path / "results"
    results.mkdir()

    archive_path = tmp_path / "good.tar"
    manifest_digest, _ = _build_oci_archive(archive_path)

    with pytest.raises(ValueError, match="Loaded containerd image"):
        public_audit.audit(archive_path, results, "amd64", _REVISION, f"sha256:{'1' * 64}")

    bad_labels = tmp_path / "bad-labels.tar"
    bad_manifest, _ = _build_oci_archive(bad_labels, _ArchiveSpec(labels={}))
    with pytest.raises(ValueError, match="Required OCI labels"):
        public_audit.audit(bad_labels, results, "amd64", _REVISION, bad_manifest)

    for name, spec, pattern in (
        ("no-caddy", _ArchiveSpec(include_caddy=False), "Missing resolved Python"),
        ("no-react", _ArchiveSpec(frontend_packages=[]), "Frontend package"),
        ("two-rt", _ArchiveSpec(extra_runtime_sbom=True), "Expected one runtime SPDX"),
        ("no-ccxt", _ArchiveSpec(runtime_packages=[]), "ccxt package is missing"),
        (
            "has-orjson",
            _ArchiveSpec(runtime_packages=[{"name": "ccxt"}, {"name": "orjson"}]),
            "orjson",
        ),
        ("no-prov", _ArchiveSpec(omit_provenance=True), "Expected BuildKit provenance"),
        ("bad-subj", _ArchiveSpec(subject_mismatch=True), "Attestation subject differs"),
    ):
        case_tar = tmp_path / f"{name}.tar"
        case_manifest, _ = _build_oci_archive(case_tar, spec)
        with pytest.raises(ValueError, match=pattern):
            public_audit.audit(case_tar, results, "amd64", _REVISION, case_manifest)

    with (
        monkeypatch.context() as patch,
        pytest.raises(RuntimeError, match="Could not stage OCI layers"),
    ):
        patch.setattr(
            public_audit,
            "stage_layer",
            MagicMock(side_effect=OSError("disk full")),
        )
        public_audit.audit(archive_path, results, "amd64", _REVISION, manifest_digest)

    def _failing_scan(command: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
        """Write synthetic findings to the mounted scan output and return exit code 1."""
        for part in command:
            if part.startswith("type=bind,source=") and "target=/scan-output" in part:
                out_dir = Path(part.split("source=", 1)[1].split(",", 1)[0])
                (out_dir / "findings.json").write_text(
                    json.dumps(
                        [
                            {"File": "/scan/layer-1/secret.txt", "RuleID": "generic-api-key"},
                            {"File": "outside/other.txt", "RuleID": "INVALID RULE!!"},
                        ]
                    ),
                    encoding="utf-8",
                )
        return subprocess.CompletedProcess(command, 1, stdout=b"", stderr=b"")

    monkeypatch.setattr(public_audit.subprocess, "run", _failing_scan)
    with pytest.raises(RuntimeError, match="secret scan failed"):
        public_audit.audit(archive_path, results, "amd64", _REVISION, manifest_digest)
    captured = capsys.readouterr().out
    assert '{"rule": "generic-api-key", "path": "/scan/layer-1"}' in captured
    assert '{"rule": "unknown", "path": "/scan"}' in captured

    public_audit.log_findings(tmp_path / "missing-findings.json", 1)


def test_main_rejects_path_traversal_and_invalid_identifiers(tmp_path: Path) -> None:
    """Reject paths outside the temp workspace and malformed commit or image digests.

    Given: CLI arguments containing an out-of-root path, bad revision, or bad digest.
    When: main() validates arguments before auditing.
    Then: ValueError is raised without opening any archive.
    """
    outside = Path(tempfile.gettempdir()).resolve().parent / "outside-snapper-audit.tar"
    results = tmp_path / "res"
    results.mkdir()
    valid_digest = f"sha256:{'a' * 64}"

    with pytest.raises(ValueError, match="escapes the allowed workspace root"):
        public_audit.main([str(outside), str(results), "amd64", _REVISION, valid_digest])
    with pytest.raises(ValueError, match="Invalid commit revision"):
        public_audit.main([str(tmp_path / "a.tar"), str(results), "amd64", "bad", valid_digest])
    with pytest.raises(ValueError, match="Invalid loaded image digest"):
        public_audit.main([str(tmp_path / "a.tar"), str(results), "amd64", _REVISION, "bad"])
