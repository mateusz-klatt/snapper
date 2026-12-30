"""Verify private and atomic publication of Walutomat scan receipts."""

import os
import stat
from hashlib import sha256
from pathlib import Path
from unittest.mock import Mock

import pytest

from snapper.application.portfolio import walutomat_scan_receipt
from snapper.application.portfolio.walutomat_scan_receipt import write_walutomat_scan_receipt

_CANONICAL = b'{"evidence":"synthetic private value"}'
_DIGEST = sha256(_CANONICAL).hexdigest()
_POSIX_ONLY = pytest.mark.skipif(os.name != "posix", reason="receipt mode requires POSIX")


@_POSIX_ONLY
def test_publishes_complete_private_bytes_atomically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Publish only after the complete input is visible in the staging file.

    Given: Canonical bytes and their exact digest.
    When: The receipt becomes visible at the destination.
    Then: The complete bytes appear with mode 0600 and no staging file remains.
    """
    link = walutomat_scan_receipt.os.link
    destination = tmp_path / f"{_DIGEST}.json"

    def inspect_staged(source: str, target: Path, *, follow_symlinks: bool) -> None:
        """Inspect the staging file just before creating the final link."""
        staged = Path(source)
        assert staged.parent == tmp_path
        assert stat.S_IMODE(staged.stat().st_mode) == 0o600
        assert staged.read_bytes() == _CANONICAL
        assert target == destination and not target.exists()
        assert not follow_symlinks
        link(source, target, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(walutomat_scan_receipt.os, "link", inspect_staged)
    write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)

    assert list(tmp_path.iterdir()) == [destination]
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600
    assert destination.read_bytes() == _CANONICAL


@_POSIX_ONLY
def test_publishing_same_digest_keeps_original_file(tmp_path: Path) -> None:
    """Keep the original receipt through repeated publication.

    Given: A complete receipt already published for the digest.
    When: The caller repeats the write.
    Then: The single file retains its inode and bytes.
    """
    write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)
    destination = tmp_path / f"{_DIGEST}.json"
    inode = destination.stat().st_ino

    write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)

    assert list(tmp_path.iterdir()) == [destination]
    assert destination.stat().st_ino == inode
    assert destination.read_bytes() == _CANONICAL


@_POSIX_ONLY
def test_publishing_does_not_follow_an_existing_destination_symlink(tmp_path: Path) -> None:
    """Leave both an incumbent link and its unrelated target alone.

    Given: A name collision with a link to another file.
    When: The caller tries to publish a receipt at that name.
    Then: Neither the symlink nor the target is changed or opened for writing.
    """
    directory = tmp_path / "receipts"
    directory.mkdir()
    unrelated = tmp_path / "unrelated"
    unrelated.write_bytes(b"unrelated data")
    destination = directory / f"{_DIGEST}.json"
    destination.symlink_to(unrelated)

    write_walutomat_scan_receipt(directory, _DIGEST, _CANONICAL)

    assert list(directory.iterdir()) == [destination]
    assert destination.readlink() == unrelated
    assert unrelated.read_bytes() == b"unrelated data"


@pytest.mark.parametrize("digest", ["../escape", _DIGEST.upper(), "0" * 64])
def test_rejects_malformed_or_mismatched_digest(tmp_path: Path, digest: str) -> None:
    """Validate the key before touching the configured directory.

    Given: A noncanonical digest or a digest for different bytes.
    When: The caller requests publication.
    Then: The call raises a bounded error and creates no files.
    """
    with pytest.raises(ValueError, match="^Invalid Walutomat scan receipt digest$"):
        write_walutomat_scan_receipt(tmp_path, digest, _CANONICAL)

    assert list(tmp_path.iterdir()) == []


def test_unsupported_platform_refuses_before_creating_a_staged_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the canonical bytes off filesystems without POSIX mode control.

    Given: A valid receipt on a platform without POSIX file permissions.
    When: The operator requests publication.
    Then: The writer refuses before opening a file.
    """
    tempfile = Mock()
    monkeypatch.setattr(walutomat_scan_receipt, "_POSIX_PRIVATE_RECEIPTS", False)
    monkeypatch.setattr(walutomat_scan_receipt, "NamedTemporaryFile", tempfile)

    with pytest.raises(OSError, match="require POSIX file permissions"):
        write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)

    tempfile.assert_not_called()
    assert list(tmp_path.iterdir()) == []


@_POSIX_ONLY
def test_filesystem_emulating_private_mode_is_refused_before_bytes_are_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check the file mode itself before passing private bytes to the writer.

    Given: A writeable filesystem that reports success without giving mode 0600.
    When: The writer tries to set private permissions.
    Then: It observes an empty staged file and refuses to publish a receipt.
    """
    chmod = os.fchmod

    def retain_group_access(descriptor: int, mode: int) -> None:
        """Return success with group access still enabled."""
        assert mode == 0o600
        assert os.fstat(descriptor).st_size == 0
        chmod(descriptor, 0o640)

    monkeypatch.setattr(walutomat_scan_receipt.os, "fchmod", retain_group_access)

    with pytest.raises(OSError, match="^Could not publish the Walutomat scan receipt$"):
        write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)

    assert list(tmp_path.iterdir()) == []


@_POSIX_ONLY
@pytest.mark.parametrize("operation", ["fsync", "link"])
def test_filesystem_failure_removes_staging_and_keeps_errors_private(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """Clean up after a failing write or failed publication.

    Given: A filesystem error carrying synthetic private details.
    When: The staged receipt cannot be synced or linked into place.
    Then: No receipt is left and the error contains only the bounded status.
    """

    def fail(*_args: object, **_kwargs: object) -> None:
        """Simulate a filesystem failure before publication."""
        raise PermissionError("synthetic private filesystem detail")

    monkeypatch.setattr(walutomat_scan_receipt.os, operation, fail)

    with pytest.raises(OSError, match="^Could not publish the Walutomat scan receipt$"):
        write_walutomat_scan_receipt(tmp_path, _DIGEST, _CANONICAL)

    assert list(tmp_path.iterdir()) == []
