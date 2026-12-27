"""Configure Android delivery from one encrypted database setting."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import httpx
from cryptography.fernet import InvalidToken
from fastapi import FastAPI
from loguru import logger

from snapper.application.notify.android_config import AndroidPushRuntime
from snapper.application.notify.android_credentials import AndroidPushDecision
from snapper.application.notify.android_credentials import validate_android_push_credentials
from snapper.application.notify.fcm_client import FcmClient
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.data.android_devices import AndroidConfigurationError
from snapper.data.android_devices import RegistrationWrite
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import Repository
from snapper.infrastructure.security.encryption import get_encryption_service


def _utc_now() -> datetime:
    """Provide an injectable UTC clock to the provider adapter."""
    return datetime.now(UTC)


async def _read_settings(repo: Repository) -> AndroidPushDecision | None:
    """Require the active setting to be encrypted before reading its contents."""
    row = await repo.get_active_setting_value(CREDENTIALS_KEY)
    if row is None:
        return None
    encrypted, is_encrypted = row
    if not is_encrypted:
        raise ValueError("Android push credentials require encrypted storage")
    try:
        value = get_encryption_service().decrypt(encrypted)
    except (InvalidToken, ValueError):
        raise ValueError("Could not decrypt Android push credentials") from None
    return validate_android_push_credentials(value)


async def build_android_runtime(repo: Repository) -> AndroidPushRuntime:
    """Validate sender configuration before atomically activating its immutable project ID.

    Args:
        repo: Repository for encrypted settings and atomic configuration admission.

    Returns:
        Validated runtime with its owned sender, or a disabled runtime.
    """
    settings = await _read_settings(repo)
    if settings is None:
        return AndroidPushRuntime()
    try:
        return await _apply_decision(repo, settings)
    except AndroidConfigurationError:
        logger.error(
            "Android push disabled for this process. Check the configuration ID "
            "and compare the expected revision with android-push-state."
        )
        return AndroidPushRuntime(apns_enabled=settings.apns_enabled)


async def _apply_decision(repo: Repository, settings: AndroidPushDecision) -> AndroidPushRuntime:
    """Apply the validated decision, closing the transport on admission failure."""
    if settings.sender is None:
        await AndroidConfigurationStore(repo).disable(
            settings.expected_configuration_revision,
            RegistrationWrite("", str(uuid7()), 1, _utc_now()),
        )
        return AndroidPushRuntime(apns_enabled=settings.apns_enabled)
    configuration, credentials = settings.sender
    client = httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=False)
    try:
        sender = FcmClient(configuration, credentials, client, _utc_now)
        write = RegistrationWrite("", str(uuid7()), 1, _utc_now())
        await AndroidConfigurationStore(repo).activate(
            configuration, settings.expected_configuration_revision, write
        )
        return AndroidPushRuntime(configuration, True, sender, settings.apns_enabled)
    except BaseException:
        await client.aclose()
        raise


@asynccontextmanager
async def android_runtime_context(repo: Repository) -> AsyncGenerator[AndroidPushRuntime]:
    """Close private sender resources even when later composition fails.

    Args:
        repo: Repository used for configuration admission.

    Yields:
        The runtime whose sender is closed when the context exits.
    """
    try:
        runtime = await build_android_runtime(repo)
    except ValueError:
        logger.error(
            "Android push disabled for this process. Check the encrypted credentials "
            "and use android-push-state to inspect the setting version."
        )
        runtime = AndroidPushRuntime()
    try:
        yield runtime
    finally:
        if runtime.sender is not None:
            await runtime.sender.aclose()


@asynccontextmanager
async def android_runtime_lifespan(app: FastAPI, repo: Repository) -> AsyncGenerator[None]:
    """Activate at startup; GET handlers never mutate configuration state.

    Args:
        app: API application receiving the public runtime capability.
        repo: Repository used for configuration admission.

    Yields:
        Control while the runtime is available to API handlers.
    """
    async with android_runtime_context(repo) as runtime:
        app.state.android_push_runtime = runtime
        try:
            yield
        finally:
            app.state.android_push_runtime = AndroidPushRuntime()
