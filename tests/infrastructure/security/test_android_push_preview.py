"""Android private-preview key boundary tests."""

from snapper.infrastructure.security.android_push_preview import decrypt_preview_key


def test_missing_preview_ciphertext_has_no_private_key() -> None:
    """Treat an absent stored key as ineligible for a private preview.

    Given: A registration with no encrypted preview key.
    When: The preview key is read from the binding.
    Then: The caller receives no key for the private preview.
    """
    assert decrypt_preview_key(None) is None
