"""Publish exact Walutomat scan evidence in the operator's private directory."""

import os
import re
from contextlib import suppress
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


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
        OSError: The filesystem could not publish or clean up the receipt.
    """
    if re.fullmatch(r"[0-9a-f]{64}", digest) is None or sha256(canonical).hexdigest() != digest:
        raise ValueError("Invalid Walutomat scan receipt digest")

    destination = directory / f"{digest}.json"
    try:
        with NamedTemporaryFile(mode="wb", prefix=".scan-", dir=directory) as staged:
            os.fchmod(staged.fileno(), 0o600)
            staged.write(canonical)
            staged.flush()
            os.fsync(staged.fileno())
            with suppress(FileExistsError):
                os.link(staged.name, destination, follow_symlinks=False)
    except OSError:
        raise OSError("Could not publish the Walutomat scan receipt") from None
