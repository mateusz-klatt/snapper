"""One private database setting for Android push activation and delivery."""

from dataclasses import dataclass

from pydantic import Field
from pydantic import ValidationError

from snapper.api.schemas.android_devices import AndroidPushConfiguration
from snapper.api.schemas.android_devices import UuidText
from snapper.api.schemas.base import StrictBody
from snapper.application.notify.fcm_client import FcmServiceAccount


@dataclass(frozen=True, repr=False)
class AndroidPushDecision:
    """A validated activation or explicit retirement from one encrypted settings row."""

    expected_configuration_revision: str | None
    apns_enabled: bool
    sender: tuple[AndroidPushConfiguration, FcmServiceAccount] | None


class _AndroidPushCredentials(StrictBody):
    """One explicit activation or retirement decision for the shared Android sender."""

    enabled: bool
    apns_enabled: bool = True
    expected_configuration_revision: UuidText | None = None
    configuration: AndroidPushConfiguration | None = Field(default=None, repr=False)
    credentials: FcmServiceAccount | None = Field(default=None, repr=False)


def validate_android_push_credentials(value: str) -> AndroidPushDecision:
    """Check one private setting before seeding or applying it.

    Args:
        value: Decrypted JSON for the complete decision and sender, if enabled.

    Returns:
        Validated settings with the public configuration separate from the signing key.

    Raises:
        ValueError: Invalid settings, with sensitive input omitted from diagnostics.
    """
    try:
        settings = _AndroidPushCredentials.model_validate_json(value)
    except ValidationError:
        raise ValueError("Invalid Android push configuration") from None
    config = settings.configuration
    account = settings.credentials
    sender = None
    if settings.enabled:
        if config is None or config.package_name != "ch.snapper.android" or account is None:
            raise ValueError("Android push requires a package configuration and credentials")
        account.validate_for(config)
        sender = (config, account)
    elif config is not None or account is not None:
        raise ValueError("A disabled Android sender must omit configuration and credentials")
    return AndroidPushDecision(
        settings.expected_configuration_revision, settings.apns_enabled, sender
    )
