"""Publish exact Walutomat scan evidence in the operator's private directory."""

import os
import re
import stat
from contextlib import suppress
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

_POSIX_PRIVATE_RECEIPTS = os.name == "posix"


def write_walutomat_scan_receipt(directory: Path, digest: str, canonical: bytes) -> None:
    """Publish a complete scan receipt once with owner-only permissions.

    A staged file lives alongside the final path so a hard link can publish it
    atomically. An existing name, including a symlink, is left in place.

    Args:
        directory: Existing trusted directory designated by the operator.
        digest: Lowercase SHA-256 digest of the canonical scan input.
        canonical: Exact input bytes used to calculate the digest.

    Raises:
        ValueError: The name is malformed or the bytes do not match the digest.
        OSError: Private file modes are unsupported or publication fails.
    """
    if re.fullmatch(r"[0-9a-f]{64}", digest) is None or sha256(canonical).hexdigest() != digest:
        raise ValueError("Invalid Walutomat scan receipt digest")
    if not _POSIX_PRIVATE_RECEIPTS:
        raise OSError("Walutomat scan receipts require POSIX file permissions")

    destination = directory / f"{digest}.json"
    try:
        with NamedTemporaryFile(mode="wb", prefix=".scan-", dir=directory) as staged:
            descriptor = staged.fileno()
            os.fchmod(descriptor, 0o600)
            if stat.S_IMODE(os.fstat(descriptor).st_mode) != 0o600:
                raise PermissionError("Walutomat scan receipt staging mode is not private")
            staged.write(canonical)
            staged.flush()
            os.fsync(descriptor)
            with suppress(FileExistsError):
                os.link(staged.name, destination, follow_symlinks=False)
    except OSError:
        raise OSError("Could not publish the Walutomat scan receipt") from None
