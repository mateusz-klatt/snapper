"""CLI composition tests with synthetic transports and no network sockets."""

import asyncio
import contextlib
import json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from click.testing import Result
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from sqlalchemy import select
from typer.testing import CliRunner

import snapper.application.notify.android_runtime as runtime_module
import snapper.cli.android_push as state_module
import snapper.cli.app as app_module
from snapper.api.schemas.android_devices import AndroidPushConfiguration
from snapper.application.notify.android_config import AndroidPushRuntime
from snapper.application.notify.fcm_client import FcmClient
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.data.android_devices import RegistrationWrite
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.seed.loader import SeedProfile
from snapper.data.seed.loader import SeedSetting
from snapper.infrastructure.security import encryption

_PRIVATE = "SYNTHETIC_PRIVATE_INPUT_MUST_STAY_HIDDEN"
_DISABLE = json.dumps({"enabled": False, "expected_configuration_revision": None})


@pytest.fixture(autouse=True)
def isolate_cli_encryption(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep the CLI bootstrap callback and sender encryption on the same synthetic key."""
    monkeypatch.setattr(
        encryption,
        "BootstrapSettingsLoader",
        lambda: SimpleNamespace(master_password="synthetic-test-runtime-only"),
    )
    yield
    encryption.clear_encryption()


@pytest.fixture
def operator_repo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[SQLAlchemyRepository]:
    """Keep operator reads and mutations inside a disposable test database."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'operator.db').as_posix()}"
    repo = SQLAlchemyRepository(url)
    monkeypatch.setattr(state_module, "get_repository", MagicMock(return_value=repo))
    monkeypatch.setattr(state_module, "get_bootstrap_settings", lambda: SimpleNamespace(db_url=url))
    try:
        asyncio.run(repo.create_all())
        yield repo
    finally:
        asyncio.run(repo.engine.dispose())


@pytest.fixture
def profile(monkeypatch: pytest.MonkeyPatch) -> SeedProfile:
    """Supply only synthetic profile entries, including an unrelated setting to ignore."""
    seed = SeedProfile(
        name="prod",
        settings=[
            SeedSetting("other", _PRIVATE, "system", "Unrelated"),
            SeedSetting(CREDENTIALS_KEY, _DISABLE, "fcm", "Profile description"),
        ],
    )
    monkeypatch.setattr(state_module, "load_seed_profile", MagicMock(return_value=seed))
    return seed


def _configuration() -> AndroidPushConfiguration:
    """Keep the public options identical across synthetic project and sender fixtures."""
    return AndroidPushConfiguration(
        configuration_id=str(uuid4()),
        package_name="ch.snapper.android",
        project_id="synthetic",
        application_id="app",
        api_key="public",
        messaging_sender_id="123",
    )


def _enabled(private_key: str) -> str:
    """Prepare a synthetic sender with a marker that must stay out of operator output."""
    return json.dumps(
        {
            "enabled": True,
            "configuration": _configuration().model_dump(),
            "credentials": {
                "type": "service_account",
                "project_id": "synthetic",
                "client_email": "synthetic@example.invalid",
                "private_key": private_key,
                "private_key_id": _PRIVATE,
                "token_uri": "https://oauth2.googleapis.com/token",
            },
        }
    )


async def _store_broken_sender(repo: SQLAlchemyRepository) -> Setting:
    """Simulate an encrypted but malformed sender that prevents normal startup."""
    async with repo.session() as session:
        row = Setting(
            key=CREDENTIALS_KEY,
            value=encryption.get_encryption_service().encrypt(_PRIVATE),
            category="notification",
            description="Original description",
            is_encrypted=True,
            timestamp=datetime.now(UTC),
            session_id=str(uuid4()),
            sequence_id=1,
        )
        session.add(row)
        await session.commit()
        await session.refresh(row)
        return row


async def _versions(repo: SQLAlchemyRepository) -> list[Setting]:
    """Read closed and open versions to detect stray writes and destructive replacements."""
    async with repo.session() as session:
        return list(await session.scalars(select(Setting).order_by(Setting.id)))


def _apply(setting_id: int, profile_name: str = "prod") -> Result:
    """Exercise the actual operator command and its option parsing."""
    return CliRunner().invoke(
        app_module.app,
        ["android-push-apply", "--profile", profile_name, "--expected-setting-id", str(setting_id)],
    )


def _assert_refused(result: Result) -> None:
    """Require a bounded diagnostic with no validation input or traceback."""
    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr.strip() == "Android push setting update failed."
    assert _PRIVATE not in result.output


def test_operator_state_command_is_read_only_and_credential_free(
    operator_repo: SQLAlchemyRepository,
    profile: SeedProfile,
) -> None:
    """Operator inspection must work before provisioning and cannot create a setting.

    Given: An active public configuration and no sender setting.
    When: The operator reads state and attempts a replacement with an invented ID.
    Then: State shows a null setting ID and the attempted insert is refused.
    """
    store = AndroidConfigurationStore(operator_repo)
    config = _configuration()
    asyncio.run(
        store.activate(config, None, RegistrationWrite("", str(uuid4()), 1, datetime.now(UTC)))
    )
    revision = asyncio.run(store.revision())
    assert revision.revision is not None
    profile.settings[-1].value = json.dumps(
        {"enabled": False, "expected_configuration_revision": revision.revision}
    )
    result = CliRunner().invoke(app_module.app, ["android-push-state"])
    assert result.exit_code == 0
    assert json.loads(result.stdout) == {
        "revision": revision.revision,
        "active_configuration_id": config.configuration_id,
        "setting_id": None,
    }
    _assert_refused(_apply(1))
    assert asyncio.run(_versions(operator_repo)) == []
    assert asyncio.run(store.revision()) == revision


def test_operator_state_masks_storage_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Database initialization failures may contain connection details.

    Given: A bootstrap failure carrying private data.
    When: An operator requests Android push state.
    Then: The CLI emits only a fixed diagnostic and exits with an error.
    """
    monkeypatch.setattr(
        state_module, "get_bootstrap_settings", MagicMock(side_effect=RuntimeError(_PRIVATE))
    )
    result = CliRunner().invoke(app_module.app, ["android-push-state"])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr.strip() == "Android push state read failed."
    assert _PRIVATE not in result.output


def test_apply_recovers_broken_sender_and_rejects_replayed_id(
    operator_repo: SQLAlchemyRepository, profile: SeedProfile
) -> None:
    """An operator can recover a broken sender without first decrypting the old decision.

    Given: An unreadable decision and a profile explicitly disabling Android push.
    When: The operator applies that decision twice with the same predecessor ID.
    Then: One encrypted successor is recorded and the original history is preserved.
    """
    before = asyncio.run(_store_broken_sender(operator_repo))
    result = _apply(before.id, profile.name)
    assert result.exit_code == 0
    assert (
        result.stdout.strip()
        == "Android push setting updated. Restart the API and notification sidecar."
    )
    assert _PRIVATE not in result.output
    assert before.value not in result.output
    _assert_refused(_apply(before.id))
    previous, current = asyncio.run(_versions(operator_repo))
    assert previous.id == before.id != current.id
    assert previous.public_id == current.public_id == before.public_id
    assert previous.timestamp == before.timestamp
    assert previous.value == before.value
    assert previous.known_to == current.timestamp
    assert current.known_to == KNOWN_TO_MAX
    assert current.key == CREDENTIALS_KEY
    assert current.category == before.category
    assert current.description == before.description
    assert current.updated_by == "android-push-apply"
    assert current.is_encrypted
    assert encryption.get_encryption_service().decrypt(current.value) == _DISABLE
    state = CliRunner().invoke(app_module.app, ["android-push-state"])
    assert state.exit_code == 0
    assert current.value not in state.output
    assert json.loads(state.stdout) == {
        "revision": None,
        "active_configuration_id": None,
        "setting_id": current.id,
    }


def test_apply_stages_encrypted_sender_without_activating_it(
    operator_repo: SQLAlchemyRepository, profile: SeedProfile
) -> None:
    """Applying a sender is separate from activating public options on process restart.

    Given: A fresh project identity and an ephemeral RSA signing key.
    When: The operator repairs the stored sender.
    Then: The new setting decrypts exactly once and the configuration head is unchanged.
    """
    before = asyncio.run(_store_broken_sender(operator_repo))
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()
    decision = _enabled(pem)
    profile.settings[-1].value = decision
    result = _apply(before.id)
    assert result.exit_code == 0
    _, current = asyncio.run(_versions(operator_repo))
    assert current.is_encrypted
    assert _PRIVATE not in current.value
    assert encryption.get_encryption_service().decrypt(current.value) == decision
    assert _PRIVATE not in result.output
    assert "BEGIN PRIVATE KEY" not in result.output
    assert current.value not in result.output
    assert asyncio.run(AndroidConfigurationStore(operator_repo).revision()).revision is None


@pytest.mark.parametrize("failure", ["missing", "duplicate", "stale", "invalid_key", "profile"])
def test_apply_rejects_invalid_decisions_without_exposing_credentials(
    operator_repo: SQLAlchemyRepository, profile: SeedProfile, failure: str
) -> None:
    """Reject ambiguous, malformed and stale profiles before changing any setting.

    Given: An existing private setting and a profile with one unsafe condition.
    When: The operator applies the profile against the correct setting ID.
    Then: The diagnostic is safe to display and the predecessor remains open.
    """
    before = asyncio.run(_store_broken_sender(operator_repo))
    setting = profile.settings[-1]
    if failure == "missing":
        profile.settings.remove(setting)
    elif failure == "duplicate":
        profile.settings.append(setting)
    elif failure == "stale":
        setting.value = json.dumps(
            {"enabled": False, "expected_configuration_revision": str(uuid4())}
        )
    elif failure == "invalid_key":
        setting.value = _enabled(_PRIVATE)
    _assert_refused(_apply(before.id, "unsupported" if failure == "profile" else profile.name))
    (remaining,) = asyncio.run(_versions(operator_repo))
    assert remaining.id == before.id
    assert remaining.value == before.value
    assert remaining.known_to == KNOWN_TO_MAX


def test_fcm_only_notify_does_not_load_apns_and_closes_owned_sender(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An FCM-only process starts without APNs settings and owns sender cleanup.

    Given: An FCM-only runtime with synthetic transport collaborators.
    When: The notify command starts and stops.
    Then: APNs settings are never loaded and the owned sender closes once.
    """
    sender = MagicMock(spec=FcmClient)
    sender.aclose = AsyncMock()
    runtime = AndroidPushRuntime(sender_configured=True, sender=sender, apns_enabled=False)
    monkeypatch.setattr(runtime_module, "build_android_runtime", AsyncMock(return_value=runtime))
    bootstrap = SimpleNamespace(
        db_url="synthetic", zmq_broker_xsub="tcp://127.0.0.1:1", zmq_broker_xpub="tcp://127.0.0.1:2"
    )
    monkeypatch.setattr(app_module, "get_bootstrap_settings", lambda: bootstrap)
    monkeypatch.setattr(app_module, "get_repository", MagicMock())
    monkeypatch.setattr(app_module, "get_settings_service", AsyncMock(return_value=MagicMock()))
    apns = MagicMock(side_effect=AssertionError("APNs must not load"))
    monkeypatch.setattr(app_module, "load_apns_config", apns)
    sidecar = MagicMock(start=AsyncMock(), stop=AsyncMock())
    constructor = MagicMock(return_value=sidecar)
    monkeypatch.setattr(app_module, "NotifySidecar", constructor)
    monkeypatch.setattr(app_module, "ValidatedSubscriber", MagicMock())
    monkeypatch.setattr(app_module, "apply_hwm", MagicMock())
    context = MagicMock()
    monkeypatch.setattr(app_module.zmq.asyncio, "Context", lambda: context)
    monkeypatch.setattr(
        app_module, "_shutdown_event", lambda: contextlib.nullcontext(asyncio.Event())
    )
    result = CliRunner().invoke(app_module.app, ["notify"])
    assert result.exit_code == 0
    assert constructor.call_args.kwargs["apns"] is None
    sidecar.configure_android.assert_called_once_with(sender)
    sidecar.start.assert_awaited_once()
    sidecar.stop.assert_awaited_once()
    sender.aclose.assert_awaited_once()
    apns.assert_not_called()
    context.destroy.assert_called_once_with(linger=app_module._NOTIFY_LINGER_MS)
