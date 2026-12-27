"""Encrypted Android push settings, safe failures and sender lifetime without provider traffic."""

import json
import traceback
from collections.abc import AsyncGenerator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI

from snapper.application.notify.android_runtime import android_runtime_context
from snapper.application.notify.android_runtime import android_runtime_lifespan
from snapper.application.notify.android_runtime import build_android_runtime
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.data.android_devices import AndroidConfigurationError
from snapper.data.models import Setting
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_open_setting
from snapper.data.seed.loader import load_seed_profile
from snapper.data.seed.loader import seed_settings
from snapper.infrastructure.security import encryption
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.messaging.infrastructure.publisher import SequenceTracker

_MARKER = "SYNTHETIC_PRIVATE_KEY_MUST_NEVER_LEAK"


@pytest.fixture
async def repo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[SQLAlchemyRepository]:
    """Isolate runtime activation and encryption from existing databases and credentials."""
    monkeypatch.setattr(
        encryption,
        "BootstrapSettingsLoader",
        lambda: SimpleNamespace(master_password="synthetic-test-runtime-only"),
    )
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'runtime.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()
        encryption.clear_encryption()


@pytest.fixture(scope="module")
def pem() -> str:
    """Generate an ephemeral service-account signing key without opening any key files."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()


def _configuration() -> dict[str, str]:
    """Construct public Android options with a unique project configuration identity."""
    return {
        "configuration_id": str(uuid4()),
        "package_name": "ch.snapper.android",
        "project_id": "synthetic",
        "application_id": "app",
        "api_key": "public",
        "messaging_sender_id": "123",
    }


def _credentials(pem: str) -> dict[str, str]:
    """Return private credentials for the synthetic project."""
    return {
        "type": "service_account",
        "project_id": "synthetic",
        "client_email": "synthetic@example.invalid",
        "private_key": pem,
        "private_key_id": _MARKER,
        "token_uri": "https://oauth2.googleapis.com/token",
    }


def _enabled(pem: str) -> dict[str, object]:
    """Return one complete Android runtime value with the APNs default."""
    return {"enabled": True, "credentials": _credentials(pem), "configuration": _configuration()}


async def _store(
    repo: SQLAlchemyRepository,
    value: str | None,
    *,
    encrypt: bool = True,
    marked: bool = True,
) -> None:
    """Version the test setting, optionally simulating corrupt storage or a missing current row."""
    async with repo.session() as session:
        await begin_scd2_write(session)
        now = datetime.now(UTC)
        await close_open_setting(session, CREDENTIALS_KEY, now)
        await session.flush()
        if value is not None:
            session.add(
                Setting(
                    key=CREDENTIALS_KEY,
                    value=get_encryption_service().encrypt(value) if encrypt else value,
                    category="notification",
                    is_encrypted=marked,
                    timestamp=now,
                    session_id=str(uuid4()),
                    sequence_id=1,
                )
            )
        await session.commit()


@pytest.mark.asyncio
async def test_seeded_android_sender_starts_from_the_database_without_the_profile(
    repo: SQLAlchemyRepository, tmp_path: Path, pem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Load an encrypted sender through the deployment seed path.

    Given: A temporary production profile containing a synthetic Android setting.
    When: Two imports run against isolated SQLite and the profile is removed.
    Then: The original ciphertext supplies the Android sender and APNs stays enabled.
    """
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "data" / "seed" / "prod.toml"
    path.parent.mkdir(parents=True)
    decision = _enabled(pem)
    payload = json.dumps(decision)
    path.write_text(
        f"""[profile]
name = "prod"
format_version = 2
tier = 1

[runtime_owned]
user_roles = []

[[settings]]
key = "android_push_credentials"
value = '{payload}'
category = "fcm"
description = "Synthetic Android push"
""",
        encoding="utf-8",
    )
    async with repo.engine.begin() as conn:
        profile = load_seed_profile("prod")
        assert await conn.run_sync(seed_settings, profile.settings, SequenceTracker()) == 1
    row = await repo.get_active_setting_value(CREDENTIALS_KEY)
    assert row is not None
    ciphertext, encrypted = row
    assert encrypted and pem not in ciphertext
    now = datetime.now(UTC)
    assert await repo.get_settings(now, category="fcm") == []
    assert await repo.get_setting_by_key(CREDENTIALS_KEY, now) is None
    assert "fcm" not in await repo.get_setting_categories(now)
    assert get_encryption_service().decrypt(ciphertext) == payload
    async with repo.engine.begin() as conn:
        duplicate = load_seed_profile("prod")
        assert await conn.run_sync(seed_settings, duplicate.settings, SequenceTracker()) == 0
    assert await repo.get_active_setting_value(CREDENTIALS_KEY) == row

    path.unlink()
    runtime = await build_android_runtime(repo)
    assert runtime.sender is not None
    try:
        assert runtime.apns_enabled
        assert runtime.available_configuration is not None
        assert (
            runtime.available_configuration.model_dump(exclude_unset=True)
            == decision["configuration"]
        )
    finally:
        await runtime.sender.aclose()


@pytest.mark.asyncio
async def test_runtime_restarts_and_absence_preserve_the_active_configuration(
    repo: SQLAlchemyRepository, pem: str
) -> None:
    """Only explicit predecessor-matched disable can retire a shared active configuration.

    Given: The API and notifier share one encrypted configuration.
    When: Both start, the setting disappears and then a matching disable is stored.
    Then: The head remains stable through duplicate activation and absence until explicit disable.
    """
    assert CREDENTIALS_KEY == "android_push_credentials"
    await _store(repo, json.dumps({**_enabled(pem), "apns_enabled": False}))
    store = AndroidConfigurationStore(repo)
    app = FastAPI()
    async with android_runtime_context(repo) as runtime:
        configuration = runtime.available_configuration
        assert configuration is not None and runtime.sender is not None
        assert not runtime.apns_enabled
        assert _MARKER not in repr(runtime)
        assert "private_key" not in configuration.model_dump_json()
        current = await store.revision()
        assert current.revision is not None
        assert current.active_configuration_id == configuration.configuration_id
        await store.check_replacement(configuration, current.revision)
        changed = configuration.model_copy(update={"application_id": "changed"})
        with pytest.raises(AndroidConfigurationError, match="android_push_configuration_immutable"):
            await store.check_replacement(changed, current.revision)
        fresh = configuration.model_copy(update={"configuration_id": str(uuid4())})
        await store.check_replacement(fresh, current.revision)
        with pytest.raises(AndroidConfigurationError, match="android_push_configuration_changed"):
            await store.check_replacement(fresh, None)
        async with android_runtime_lifespan(app, repo):
            api = app.state.android_push_runtime
            assert api.available_configuration == configuration
            assert api.sender is not None and api.sender is not runtime.sender
            assert not api.apns_enabled
        assert await store.revision() == current

        await _store(repo, None)
        absent = await build_android_runtime(repo)
        assert absent.available_configuration is None and absent.apns_enabled
        assert await store.matches(configuration)

        await _store(repo, json.dumps({"enabled": False}))
        rejected = await build_android_runtime(repo)
        assert rejected.sender is None and rejected.apns_enabled
        assert await store.revision() == current

        await _store(
            repo,
            json.dumps({"enabled": False, "expected_configuration_revision": current.revision}),
        )
        disabled = await build_android_runtime(repo)
        assert disabled.available_configuration is None and disabled.sender is None
        assert disabled.apns_enabled
        assert not await store.matches(configuration)
        retired = await store.revision()
        assert retired.active_configuration_id is None
        with pytest.raises(AndroidConfigurationError, match="android_push_configuration_retired"):
            await store.check_replacement(configuration, retired.revision)
        await store.check_replacement(None, retired.revision)


@pytest.mark.asyncio
async def test_explicit_disable_is_idempotent_across_process_restarts(
    repo: SQLAlchemyRepository,
) -> None:
    """Restart both processes with the same explicit decision.

    Given: An encrypted disable with no previous revision.
    When: Both processes start twice.
    Then: Both see one stable disabled head with APNs enabled.
    """
    await _store(repo, json.dumps({"enabled": False, "expected_configuration_revision": None}))
    store = AndroidConfigurationStore(repo)
    app = FastAPI()
    revisions: set[str] = set()
    for _ in range(2):
        async with android_runtime_context(repo) as runtime:
            assert runtime.sender is None and runtime.available_configuration is None
            assert runtime.apns_enabled
        current = await store.revision()
        assert current.revision is not None and current.active_configuration_id is None
        revisions.add(current.revision)
        async with android_runtime_lifespan(app, repo):
            assert app.state.android_push_runtime.sender is None
        assert await store.revision() == current
    assert len(revisions) == 1


@pytest.mark.asyncio
async def test_lifespan_always_resets_public_capability_and_closes_sender(
    repo: SQLAlchemyRepository, pem: str
) -> None:
    """Even composition failure clears readiness and releases the runtime-owned HTTP pool.

    Given: An API lifespan with an admitted synthetic sender.
    When: Composition raises after the runtime becomes available.
    Then: The sender closes once and public readiness resets.
    """
    await _store(repo, json.dumps(_enabled(pem)))
    app = FastAPI()
    closed = AsyncMock()
    with pytest.raises(RuntimeError, match="synthetic startup failure"):
        async with android_runtime_lifespan(app, repo):
            assert app.state.android_push_runtime.apns_enabled
            sender = app.state.android_push_runtime.sender
            original = sender.aclose

            async def close_sender() -> None:
                """Record shutdown while still closing the actual local HTTP client."""
                await closed()
                await original()

            sender.aclose = close_sender
            raise RuntimeError("synthetic startup failure")
    closed.assert_awaited_once()
    assert app.state.android_push_runtime.available_configuration is None
    assert app.state.android_push_runtime.sender is None


@pytest.mark.asyncio
async def test_stale_activation_closes_transport_without_replacing_the_head(
    repo: SQLAlchemyRepository, pem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A competing activation has to name its predecessor.

    Given: A committed active project followed by a new identity with a stale revision.
    When: The store rejects the new sender during startup.
    Then: The losing client is closed exactly once and the original project remains active.
    """
    await _store(repo, json.dumps(_enabled(pem)))
    async with android_runtime_context(repo):
        current = await AndroidConfigurationStore(repo).revision()
    await _store(
        repo,
        json.dumps(
            {
                **_enabled(pem),
                "apns_enabled": False,
                "expected_configuration_revision": str(uuid4()),
            }
        ),
    )
    closed: list[httpx.AsyncClient] = []
    original = httpx.AsyncClient.aclose

    async def close_client(client: httpx.AsyncClient) -> None:
        """Observe the real HTTP transport being closed after failed activation."""
        await original(client)
        closed.append(client)

    monkeypatch.setattr(httpx.AsyncClient, "aclose", close_client)
    with patch("snapper.application.notify.android_runtime.logger.error") as log:
        async with android_runtime_context(repo) as rejected:
            assert rejected.sender is None and not rejected.apns_enabled
        log.assert_called_once()
        assert "android-push-state" in str(log.call_args)
    assert len(closed) == 1 and closed[0].is_closed
    assert await AndroidConfigurationStore(repo).revision() == current


@pytest.mark.asyncio
@pytest.mark.parametrize(("encrypt", "marked"), [(False, False), (False, True), (True, False)])
async def test_runtime_requires_both_encryption_and_the_protected_flag(
    repo: SQLAlchemyRepository, pem: str, encrypt: bool, marked: bool
) -> None:
    """Valid JSON cannot authorize a plaintext fallback or bypass the storage flag.

    Given: A complete project stored with missing encryption or a false encryption flag.
    When: The process starts.
    Then: It refuses to activate without exposing private data.
    """
    await _store(repo, json.dumps(_enabled(pem)), encrypt=encrypt, marked=marked)
    await _assert_redacted_failure(repo)


@pytest.mark.asyncio
async def test_ciphertext_from_another_key_cannot_replace_the_active_sender(
    repo: SQLAlchemyRepository, pem: str
) -> None:
    """Decryption failure must leave the active head intact.

    Given: A valid active configuration and a replacement encrypted with an unrelated key.
    When: Another process attempts to activate the replacement.
    Then: Startup fails without exposing ciphertext or changing the active configuration.
    """
    await _store(repo, json.dumps(_enabled(pem)))
    async with android_runtime_context(repo) as runtime:
        configuration = runtime.available_configuration
        assert configuration is not None
        ciphertext = (
            Fernet(Fernet.generate_key()).encrypt(json.dumps(_enabled(pem)).encode()).decode()
        )
        await _store(repo, ciphertext, encrypt=False)
        with pytest.raises(ValueError) as caught:
            await build_android_runtime(repo)
        assert ciphertext not in "".join(traceback.format_exception(caught.value))
        assert await AndroidConfigurationStore(repo).matches(configuration)


async def _assert_redacted_failure(repo: SQLAlchemyRepository) -> None:
    """Check the rendered exception and ensure rejected settings produce no configuration head."""
    with pytest.raises(ValueError) as caught:
        await build_android_runtime(repo)
    formatted = "".join(traceback.format_exception(caught.value))
    assert _MARKER not in formatted
    assert "BEGIN PRIVATE KEY" not in formatted
    assert "ValidationError" not in formatted
    assert "InvalidToken" not in formatted
    assert (await AndroidConfigurationStore(repo).revision()).revision is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_value",
    [
        _MARKER,
        "null",
        "{}",
        '{"enabled": "false"}',
        '{"enabled": 0}',
        '{"enabled": false, "apns_enabled": "true"}',
        '{"enabled": false, "expected_configuration_revision": "invalid"}',
        '{"enabled": true}',
    ],
)
async def test_malformed_encrypted_settings_cannot_disable_or_enable_push(
    repo: SQLAlchemyRepository, bad_value: str
) -> None:
    """Require a full and explicit decision before mutating Android state.

    Given: Invalid JSON, an absent decision or invalid flag and revision types.
    When: The encrypted row is loaded.
    Then: The runtime rejects it without publishing even a disabled head.
    """
    await _store(repo, bad_value)
    await _assert_redacted_failure(repo)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        "missing_configuration",
        "missing_credentials",
        "wrong_package",
        "disabled_configuration",
        "disabled_credentials",
        "bad_credentials",
        "wrong_project",
        "invalid_key",
        "token_url",
        "unknown_field",
    ],
)
async def test_configuration_failures_never_expose_private_input(
    repo: SQLAlchemyRepository, pem: str, failure: str
) -> None:
    """Inspect actual formatted exceptions for accidental raw input disclosure.

    Given: Malformed runtime or credential input containing a synthetic private marker.
    When: Runtime construction validates the input and fails.
    Then: Formatted exceptions contain neither the marker nor raw Pydantic input.
    """
    config = _configuration()
    credentials = _credentials(pem)
    raw: dict[str, object] = {"enabled": True, "credentials": credentials, "configuration": config}
    if failure == "wrong_package":
        config["package_name"] = "other.package"
    elif failure in {"missing_configuration", "missing_credentials"}:
        del raw[failure.removeprefix("missing_")]
    elif failure in {"disabled_configuration", "disabled_credentials"}:
        field = failure.removeprefix("disabled_")
        raw = {"enabled": False, field: raw[field]}
    elif failure == "bad_credentials":
        raw["credentials"] = _MARKER
    elif failure == "wrong_project":
        credentials["project_id"] = "other"
    elif failure == "invalid_key":
        credentials["private_key"] = _MARKER
    elif failure == "token_url":
        credentials["token_uri"] = "https://example.invalid/" + _MARKER
    else:
        raw["unexpected"] = _MARKER
    await _store(repo, json.dumps(raw))
    await _assert_redacted_failure(repo)


@pytest.mark.asyncio
async def test_absent_runtime_context_has_no_sender_to_close(repo: SQLAlchemyRepository) -> None:
    """Ordinary APNs-only composition does not activate Android configuration.

    Given: An empty configuration store and no current Android setting.
    When: An ordinary runtime context opens and closes.
    Then: APNs defaults remain enabled and no Android head is created.
    """
    async with android_runtime_context(repo) as runtime:
        assert runtime.sender is None and runtime.apns_enabled
    assert (await AndroidConfigurationStore(repo).revision()).revision is None


@pytest.mark.asyncio
async def test_invalid_sender_stays_local_and_preserves_apns(repo: SQLAlchemyRepository) -> None:
    """Isolate a bad sender from API and notification startup.

    Given an invalid encrypted decision containing a private marker,
    When the server and the notification sidecar start,
    Then both withhold Android delivery, keep APNs on and log only recovery advice.
    """
    await _store(repo, _MARKER)
    app = FastAPI()
    with patch("snapper.application.notify.android_runtime.logger.error") as log:
        async with android_runtime_lifespan(app, repo), android_runtime_context(repo) as notify:
            assert app.state.android_push_runtime.available_configuration is None
            assert notify.sender is None and notify.apns_enabled
        assert log.call_count == 2
        assert "android-push-state" in str(log.call_args_list)
        assert _MARKER not in str(log.call_args_list)
    assert (await AndroidConfigurationStore(repo).revision()).revision is None
