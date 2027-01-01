"""Encode and protect Android push preview keys at the registration boundary."""

import re
from base64 import urlsafe_b64decode
from base64 import urlsafe_b64encode
from hmac import compare_digest

from cryptography.fernet import InvalidToken

from snapper.data.android_devices import AndroidPreviewRegistration
from snapper.infrastructure.security.encryption import get_encryption_service

_KEY_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}")


def _encode(key: bytes) -> str:
    """Use canonical unpadded base64url for the 256-bit preview key."""
    return urlsafe_b64encode(key).decode("ascii").rstrip("=")


def decode_preview_key(value: str) -> bytes | None:
    """Accept only the canonical unpadded representation of a 32-byte key.

    Args:
        value: Preview key as received from Android or recovered from storage.

    Returns:
        The decoded key, or None for malformed or noncanonical text.
    """
    if _KEY_PATTERN.fullmatch(value) is None:
        return None
    key = urlsafe_b64decode(value + "=")
    return key if _encode(key) == value else None


def decrypt_preview_key(encrypted: str | None) -> bytes | None:
    """Recover the preview key without requiring one for generic delivery.

    Args:
        encrypted: Ciphertext stored on the notification binding, if present.

    Returns:
        The key bytes, or None when the ciphertext is missing or unusable.
    """
    if encrypted is None:
        return None
    try:
        return decode_preview_key(get_encryption_service().decrypt(encrypted))
    except (InvalidToken, ValueError):
        return None


def prepare_preview_registration(key: bytes | None) -> AndroidPreviewRegistration | None:
    """Encrypt the key and support idempotent retries of the same registration.

    Args:
        key: Validated key from an opted-in installation, if provided.

    Returns:
        Ciphertext and an opaque key comparator, or None for generic registration.
    """
    if key is None:
        return None

    def matches(encrypted: str) -> bool:
        """Compare only validated keys and leave malformed stored values unusable."""
        stored_key = decrypt_preview_key(encrypted)
        return stored_key is not None and compare_digest(stored_key, key)

    return AndroidPreviewRegistration(get_encryption_service().encrypt(_encode(key)), matches)
