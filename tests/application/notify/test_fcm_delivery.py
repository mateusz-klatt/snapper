"""Actual SQLite outbox witnesses with an in-process synthetic provider."""

import asyncio
from collections.abc import AsyncGenerator
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from loguru import logger
from sqlalchemy import select
from sqlalchemy import update

from snapper.api.schemas.android_devices import AndroidPushConfiguration
from snapper.api.schemas.android_devices import RegisterAndroidDeviceBody
from snapper.application.notify.fcm_client import FcmAdmission
from snapper.application.notify.fcm_client import FcmClient
from snapper.application.notify.fcm_client import FcmHint
from snapper.application.notify.fcm_client import FcmSendResult
from snapper.application.notify.fcm_delivery import FcmDeliveryService
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.push_beta import PushBetaConfig
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.notify.sidecar import _build_apns_payload
from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.user_service import UserService
from snapper.core.json_types import JsonObject
from snapper.data.android_devices import AndroidDeliveryResult
from snapper.data.android_devices import RegistrationWrite
from snapper.data.android_devices import registration_revision
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertDelivery
from snapper.data.models import NotificationDevice
from snapper.data.models import User
from snapper.data.models import UserOperatorMembership
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import AndroidDeviceStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertDeliveryRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.data.repository_types import NotificationDeviceUpsertRow
from snapper.data.repository_types import UserAlertDefaultUpsertRow
from snapper.infrastructure.security.android_push_preview import prepare_preview_registration
from snapper.messaging.infrastructure.publisher import SequenceTracker

_NOW = datetime(2026, 10, 16, tzinfo=UTC)
_OWNER = str(uuid4())


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncGenerator[SQLAlchemyRepository]:
    """Seed only a synthetic active viewer in an exclusively owned database."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fcm.db'}")
    await repository.create_all()
    async with repository.session() as session:
        session.add(
            User(
                public_id=_OWNER,
                username="synthetic",
                password_hash="unused",
                role="viewer",
                is_active=True,
                created_at=_NOW,
                session_id=str(uuid4()),
                sequence_id=1,
                timestamp=_NOW,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _service(
    repo: SQLAlchemyRepository, *, preview_key: bytes | None = None
) -> tuple[FcmDeliveryService, MagicMock]:
    """Activate a project and register a synthetic SDK FID before constructing the sender."""
    configuration = AndroidPushConfiguration(
        configuration_id=str(uuid4()),
        package_name="ch.snapper.android",
        project_id="synthetic",
        application_id="app",
        api_key="public",
        messaging_sender_id="123",
    )
    write = RegistrationWrite(_OWNER, str(uuid4()), 1, _NOW)
    await AndroidConfigurationStore(repo).activate(configuration, None, write)
    await AndroidDeviceStore(repo).register(
        RegisterAndroidDeviceBody(
            protocol="fcm_fid",
            configuration_id=configuration.configuration_id,
            package_name=configuration.package_name,
            installation_id=str(uuid4()),
            binding_id=str(uuid4()),
            expected_revision=registration_revision(None),
            firebase_installation_id="synthetic-fid",
            expected_user_public_id=_OWNER,
        ),
        write,
        preview=prepare_preview_registration(preview_key),
    )
    sender = MagicMock(spec=FcmClient)
    sender.configuration = configuration
    sender.send = AsyncMock(return_value=FcmSendResult("accepted", "accepted", receipt="receipt"))
    tracker = SequenceTracker()
    service = FcmDeliveryService(repo, sender, tracker, ScopeRevalidator(tracker))
    service.clock = lambda: _NOW + timedelta(seconds=1)
    return service, sender


async def _event(
    repo: SQLAlchemyRepository,
    *,
    payload: JsonObject | None = None,
    operator: str | None = None,
    wallet: str | None = None,
    dedup_key: str | None = None,
) -> AlertEventRow:
    """Create a high-priority event while keeping its private text out of provider calls."""
    public_id = await repo.insert_alert_event(
        AlertEventInsertRow(
            session_id=str(uuid4()),
            sequence_id=1,
            timestamp=_NOW,
            user_public_id=_OWNER,
            alert_type="drift",
            priority="high",
            title="Private synthetic title",
            body="Private synthetic account details",
            payload=payload,
            operator_public_id=operator,
            wallet_public_id=wallet,
            dedup_key=dedup_key,
        )
    )
    event = await repo.get_alert_event_by_public_id(public_id)
    assert event is not None
    return event


async def _delivery(repo: SQLAlchemyRepository) -> AlertDelivery:
    """Read the current durable result without assuming a provider outcome."""
    async with repo.session() as session:
        rows = (
            await session.scalars(select(AlertDelivery).order_by(AlertDelivery.id.desc()))
        ).all()
    assert rows
    return rows[0]


@pytest.mark.asyncio
async def test_accepted_hint_retains_exact_bound_history_and_provider_receipt(
    repo: SQLAlchemyRepository,
) -> None:
    """FCM acceptance persists only a provider receipt and immutable opaque references.

    Given: An active viewer, Android binding and private alert in SQLite.
    When: The synthetic provider accepts the hint.
    Then: SCD2 history retains binding and expiry while recording a separate provider receipt.
    """
    service, sender = await _service(repo)
    event = await _event(repo)
    await service.fanout(event, _NOW, None)
    row = await _delivery(repo)
    assert row.status == "sent" and row.attempt_count == 1
    assert row.provider == "fcm" and row.apns_id is None
    assert row.provider_receipt == "receipt"
    assert row.expires_at == _NOW + timedelta(hours=24)
    args = sender.send.await_args
    assert args is not None
    assert args.args[0] == "synthetic-fid"
    hint = args.args[1]
    assert isinstance(hint, FcmHint)
    assert hint.registration_public_id == row.device_public_id
    assert hint.binding_id == row.binding_id
    assert hint.alert_public_id == event["public_id"]
    assert "Private" not in repr(hint)
    async with repo.session() as session:
        versions = (await session.scalars(select(AlertDelivery))).all()
    assert len(versions) == 3
    assert {version.binding_id for version in versions} == {row.binding_id}
    assert {version.expires_at for version in versions} == {row.expires_at}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("language", "role"), [("pl", "viewer"), (None, "viewer"), ("pl", "ai_researcher")]
)
async def test_opted_in_binding_renders_the_same_localized_text_as_apns(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, language: str | None, role: str
) -> None:
    """Render the freshly admitted alert after OAuth.

    Given: An opted-in registration and an alert queued before provider authorization.
    When: The alert, recipient locale and permissions are resolved again at send time.
    Then: An authorized preview matches APNs, with stored text as the locale fallback.
    """
    key = bytes(range(32))
    service, sender = await _service(repo, preview_key=key)
    event = await _event(repo)
    latest = event.copy()
    latest["title"] = "Corrected alert"
    latest["payload"] = {
        "title_loc_key": "alerts.title.order_fill_full",
        "body_loc_key": "alerts.body.order_fill_full",
        "body_loc_args": ["BUY", "100", "BTCUSD", "50000.00", "Kraken"],
    }

    async def delayed_send(
        _fid: str, hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Change the latest alert revision and the user's settings during OAuth."""
        assert hint.alert_public_id == latest["public_id"]
        async with repo.session() as session:
            owner = await session.scalar(select(User).where(User.public_id == _OWNER))
            assert owner is not None
            owner.default_language = language
            owner.role = role
            await session.commit()
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", AsyncMock(return_value=latest))
        admission = await admit()
        assert admission is not None
        preview = admission.preview
        if role == "ai_researcher":
            assert preview is None
        else:
            assert preview is not None and preview.key == key
            apns = _build_apns_payload(latest, user_language=language)["aps"]
            assert isinstance(apns, dict)
            assert {"title": preview.title, "body": preview.body} == apns["alert"]
            assert preview.title == ("Zlecenie zrealizowane" if language else latest["title"])
            assert preview.title not in repr(admission)
        return FcmSendResult("accepted", "accepted", receipt="receipt")

    sender.send.side_effect = delayed_send
    await service.fanout(event, _NOW, None)
    assert (await _delivery(repo)).status == "sent"


@pytest.mark.asyncio
async def test_unreadable_preview_key_falls_back_to_generic_delivery(
    repo: SQLAlchemyRepository,
) -> None:
    """Keep generic delivery available when the encrypted key cannot be opened.

    Given: An opted-in binding with unreadable ciphertext in storage.
    When: The sidecar admits a send.
    Then: The delivery proceeds without a private preview.
    """
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    async with repo.session() as session:
        device = await session.scalar(select(NotificationDevice))
        assert device is not None
        device.android_preview_key_encrypted = "unreadable"
        await session.commit()

    async def send_generic(
        _fid: str, _hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Retain the delivery with no private text when the key is unusable."""
        assert await admit() == FcmAdmission()
        return FcmSendResult("accepted", "accepted", receipt="receipt")

    sender.send.side_effect = send_generic
    await service.fanout(await _event(repo), _NOW, None)
    assert (await _delivery(repo)).status == "sent"


@pytest.mark.asyncio
async def test_role_replacement_after_admission_keeps_only_the_generic_hint(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Authorize private text against the active role in the last read before the send.

    Given: A viewer with an opted-in device whose delivery has just passed admission.
    When: An admin replaces the role before the final read of the preview permission.
    Then: The same active registration receives only the generic hint.
    """
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    devices = AndroidDeviceStore(repo)
    original = await devices.list_owned(_OWNER)
    assert len(original) == 1
    users = object.__new__(UserService)
    users.repository = repo
    users._tracker = service.tracker

    async def replace_role() -> None:
        """Commit a same-account role replacement without touching the registration."""
        updated = await users.update_user("synthetic", role=UserRole.AI_RESEARCHER)
        assert updated is not None and updated.public_id == _OWNER and updated.is_active
        assert await devices.list_owned(_OWNER) == original

    async def send_generic(
        _fid: str, _hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Accept only the opaque hint after notification access is removed."""
        _run_after_admission(service, monkeypatch, replace_role)
        assert await admit() == FcmAdmission()
        return FcmSendResult("accepted", "accepted", receipt="receipt")

    sender.send.side_effect = send_generic
    await service.fanout(await _event(repo), _NOW, None)
    assert (await _delivery(repo)).status == "sent"


def _run_after_admission(
    service: FcmDeliveryService,
    monkeypatch: pytest.MonkeyPatch,
    change: Callable[[], Awaitable[None]],
) -> None:
    """Commit a change between the complete admission and the final database snapshot."""
    admitted = service._admitted

    async def admitted_then_changed(row: AlertDeliveryRow, event: AlertEventRow) -> bool:
        """Let the delivery pass first, so only the final snapshot can notice the change."""
        assert await admitted(row, event)
        await change()
        return True

    monkeypatch.setattr(service, "_admitted", admitted_then_changed)


def _run_during_locale_read(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    change: Callable[[], Awaitable[None]],
) -> None:
    """Commit a change while an opted-in delivery is still preparing its text."""
    read_languages = repo.get_default_languages_for_users

    async def read_after_change(recipients: list[str]) -> dict[str, str | None]:
        """Apply the change, then answer with the stored locale."""
        await change()
        return await read_languages(recipients)

    monkeypatch.setattr(repo, "get_default_languages_for_users", read_after_change)


@pytest.mark.asyncio
async def test_rotation_during_oauth_prevents_fid_send_and_cancels_outbox(
    repo: SQLAlchemyRepository,
) -> None:
    """A late OAuth response cannot send after startup activated the next configuration.

    Given: A charged hint waiting for OAuth under the original configuration.
    When: A replacement configuration activates before final admission.
    Then: Admission fails and the old outbox row becomes cancelled.
    """
    service, sender = await _service(repo)
    event = await _event(repo)

    async def delayed_send(
        fid: str, hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Commit rotation in the gap reserved for acquiring provider authorization."""
        assert fid == "synthetic-fid" and hint.alert_public_id == event["public_id"]
        replacement = service.sender.configuration.model_copy(
            update={"configuration_id": str(uuid4())}
        )
        await AndroidConfigurationStore(repo).activate(
            replacement,
            (await AndroidConfigurationStore(repo).revision()).revision,
            RegistrationWrite(_OWNER, str(uuid4()), 2, _NOW + timedelta(seconds=1)),
        )
        assert await admit() is None
        return FcmSendResult("cancelled", "binding_or_scope_changed")

    sender.send.side_effect = delayed_send
    await service.fanout(event, _NOW, None)
    assert (await _delivery(repo)).status == "cancelled_scope"
    assert await AndroidDeviceStore(repo).list_owned(_OWNER) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("moment", ["locale_read", "after_admission"])
@pytest.mark.parametrize("transition", ["rotation", "newer_attempt", "terminal"])
async def test_changes_while_a_preview_is_admitted_prevent_fid_send(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, transition: str, moment: str
) -> None:
    """Refuse the send if the registration or charged attempt is no longer current.

    Given: A private preview for a charged attempt that waits for its final admission.
    When: The registration or the outbox row changes before or after the authority checks.
    Then: The sender receives no admission and the newer outbox state is preserved.
    """
    service, sender = await _service(repo, preview_key=bytes(range(32)))

    async def change() -> None:
        """Commit the transition of this case."""
        await _commit_transition(service, transition)

    async def send_if_admitted(
        _fid: str, _hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Require cancellation before a provider message can be constructed."""
        if moment == "after_admission":
            _run_after_admission(service, monkeypatch, change)
        assert await admit() is None
        return FcmSendResult("cancelled", "binding_or_scope_changed")

    if moment == "locale_read":
        _run_during_locale_read(repo, monkeypatch, change)
    sender.send.side_effect = send_if_admitted
    await service.fanout(await _event(repo), _NOW, None)
    row = await _delivery(repo)
    if transition == "rotation":
        assert row.status == "cancelled_scope"
        assert await AndroidDeviceStore(repo).list_owned(_OWNER) == []
    elif transition == "newer_attempt":
        assert row.status == "queued" and row.attempt_count == 2
    else:
        assert row.status == "sent" and row.provider_receipt == "earlier-receipt"


async def _commit_transition(service: FcmDeliveryService, transition: str) -> None:
    """Retire the registration or move the outbox row on behalf of another worker."""
    repo = service.repo
    assert isinstance(repo, SQLAlchemyRepository)
    row = await _delivery(repo)
    at = _NOW + timedelta(seconds=1)
    if transition == "rotation":
        store = AndroidConfigurationStore(repo)
        replacement = service.sender.configuration.model_copy(
            update={"configuration_id": str(uuid4())}
        )
        await store.activate(
            replacement,
            (await store.revision()).revision,
            RegistrationWrite(_OWNER, str(uuid4()), 2, at),
        )
    elif transition == "newer_attempt":
        assert (
            await repo.begin_delivery_attempt(
                row.public_id, transition_at=at, session_id=str(uuid4()), sequence_id=1
            )
            == 2
        )
    else:
        assert await repo.finish_android_delivery(
            row.public_id,
            AndroidDeliveryResult("sent", 1, receipt="earlier-receipt"),
            RegistrationWrite(_OWNER, str(uuid4()), 1, at),
        )


async def _open_scope(repo: SQLAlchemyRepository, operator: str, wallets: tuple[str, ...]) -> None:
    """Make the synthetic viewer a member of one desk that holds the listed wallets."""
    async with repo.session() as session:
        session.add(
            UserOperatorMembership(
                user_public_id=_OWNER,
                operator_public_id=operator,
                session_id=str(uuid4()),
                sequence_id=1,
                timestamp=_NOW,
            )
        )
        session.add_all(
            WalletOperatorScopeGrant(
                operator_public_id=operator,
                wallet_public_id=wallet,
                granted_by_user_public_id=_OWNER,
                scope_kind="instrument",
                instrument_public_id=str(uuid4()),
                session_id=str(uuid4()),
                sequence_id=1,
                timestamp=_NOW,
            )
            for wallet in wallets
        )
        await session.commit()


async def _close_scope(repo: SQLAlchemyRepository, operator: str, wallet: str | None) -> None:
    """End the desk membership or one wallet grant without a cancellation event."""
    model = UserOperatorMembership if wallet is None else WalletOperatorScopeGrant
    statement = update(model).where(model.operator_public_id == operator)
    if wallet is not None:
        statement = statement.where(WalletOperatorScopeGrant.wallet_public_id == wallet)
    async with repo.session() as session:
        await session.execute(statement.values(known_to=_NOW + timedelta(seconds=1)))
        await session.commit()


async def _set_role(repo: SQLAlchemyRepository, role: str) -> None:
    """Set the role in the isolated account fixture."""
    async with repo.session() as session:
        await session.execute(update(User).where(User.public_id == _OWNER).values(role=role))
        await session.commit()


def _arm(
    service: FcmDeliveryService,
    monkeypatch: pytest.MonkeyPatch,
    moment: str,
    change: Callable[[], Awaitable[None]],
) -> Callable[[], None]:
    """Return what makes a change happen during or right after the checks before a send."""
    repo = service.repo
    assert isinstance(repo, SQLAlchemyRepository)
    if moment == "locale_read":
        return lambda: _run_during_locale_read(repo, monkeypatch, change)
    return lambda: _run_after_admission(service, monkeypatch, change)


async def _assert_admission(
    service: FcmDeliveryService,
    sender: MagicMock,
    event: AlertEventRow,
    expected: Literal["cancelled", "generic", "preview"],
    arm: Callable[[], None] = lambda: None,
) -> None:
    """Send one alert and compare the final admission and the outbox with the expectation."""

    async def send(
        _fid: str, _hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Answer like the provider client, without any provider."""
        arm()
        admission = await admit()
        if expected == "cancelled":
            assert admission is None
            return FcmSendResult("cancelled", "binding_or_scope_changed")
        assert admission is not None
        assert (admission.preview is not None) is (expected == "preview")
        return FcmSendResult("accepted", "accepted", receipt="receipt")

    sender.send.side_effect = send
    await service.fanout(event, _NOW, None)
    sender.send.assert_awaited_once()
    status = "cancelled_scope" if expected == "cancelled" else "sent"
    repo = service.repo
    assert isinstance(repo, SQLAlchemyRepository)
    assert (await _delivery(repo)).status == status


@pytest.mark.asyncio
@pytest.mark.parametrize("moment", ["locale_read", "after_admission"])
@pytest.mark.parametrize(
    ("case", "expected"),
    [
        (("desk", "none"), "preview"),
        (("desk", "membership"), "cancelled"),
        (("wallet", "none"), "preview"),
        (("wallet", "membership"), "cancelled"),
        (("wallet", "grant"), "cancelled"),
        (("wallet", "grant_of_admin"), "preview"),
        (("wallet", "grant_for_role"), "cancelled"),
        (("unscoped", "unknown_role"), "generic"),
    ],
)
async def test_preview_needs_the_alert_scope_that_holds_right_before_the_send(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    moment: str,
    case: tuple[str, str],
    expected: Literal["cancelled", "generic", "preview"],
) -> None:
    """Never send private text under a desk or wallet scope that ended while it was prepared.

    Given: An opted-in binding and an alert that its recipient may see.
    When: The membership, the wallet grant or the role changes during the locale read, or
        between the complete admission and the final snapshot. In one case the recipient
        gains notification access in the same moment in which the grant ends.
    Then: A lost scope sends nothing, and a role without notification access gets the hint.
    """
    scope, change = case
    operator = None if scope == "unscoped" else str(uuid4())
    wallet = str(uuid4()) if scope == "wallet" else None
    if operator is not None:
        await _open_scope(repo, operator, () if wallet is None else (wallet,))
    if change == "grant_of_admin":
        await _set_role(repo, UserRole.ADMIN.value)
    elif change == "grant_for_role":
        await _set_role(repo, UserRole.AI_RESEARCHER.value)
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    event = await _event(repo, operator=operator, wallet=wallet)

    async def apply() -> None:
        """Commit the change of this case."""
        if change == "unknown_role":
            await _set_role(repo, "unknown-role")
        elif operator is not None and change != "none":
            await _close_scope(repo, operator, None if change == "membership" else wallet)
        if change == "grant_for_role":
            await _set_role(repo, UserRole.VIEWER.value)

    await _assert_admission(
        service, sender, event, expected, _arm(service, monkeypatch, moment, apply)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("moment", ["locale_read", "after_admission"])
@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("none", "preview"),
        ("wallet_revoked", "cancelled"),
        ("desk_authority_only", "cancelled"),
        ("reset_authority", "preview"),
        ("reset_authority_revoked", "cancelled"),
    ],
)
async def test_preview_of_a_wallet_page_needs_every_named_wallet_or_reset_authority(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    moment: str,
    change: str,
    expected: Literal["cancelled", "preview"],
) -> None:
    """Apply the stricter rule of live wallet pages to the state right before the send.

    Given: A live wallet page that names two wallets of two desks, or only a reason.
    When: One wallet or the halt-reset permission is lost during the locale read, or between
        the complete admission and the final snapshot.
    Then: The private text needs access to every named wallet or a current reset permission.
    """
    wallet, other_wallet, other_operator = (str(uuid4()) for _ in range(3))
    payload: JsonObject = {"reason": "synthetic detail without a wallet"}
    if not change.startswith("reset_authority"):
        await _open_scope(repo, str(uuid4()), (wallet,))
        await _open_scope(repo, other_operator, (other_wallet,))
        payload = {
            "open_positions": [{"wallet_public_id": wallet}, {"wallet_public_id": other_wallet}]
        }
    if change not in {"none", "wallet_revoked"}:
        await _set_role(repo, UserRole.ADMIN.value)
    if change == "desk_authority_only":
        monkeypatch.setitem(
            ROLE_PERMISSIONS,
            UserRole.ADMIN,
            ROLE_PERMISSIONS[UserRole.ADMIN] - {Permission.RESET_LIVE_HALT},
        )
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    event = await _event(repo, payload=payload, dedup_key=f"{LIVE_WALLET_PAGE_PREFIX}synthetic")

    async def apply() -> None:
        """Commit the change of this case."""
        if change in {"wallet_revoked", "desk_authority_only"}:
            await _close_scope(repo, other_operator, other_wallet)
        elif change == "reset_authority_revoked":
            await _set_role(repo, UserRole.VIEWER.value)

    await _assert_admission(
        service, sender, event, expected, _arm(service, monkeypatch, moment, apply)
    )


@pytest.mark.asyncio
async def test_preview_follows_a_role_change_written_by_a_faster_clock(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read the latest committed role, whatever the clocks of writer and reader say.

    Given: An opted-in viewer and a server whose clock runs one hour ahead.
    When: That server takes away the notification permission during the locale read.
    Then: The sender uses the new role at once and sends only the generic hint.
    """
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    changed_at = datetime.now(UTC) + timedelta(hours=1)

    async def replace_role() -> None:
        """Close the viewer version and open its successor at the faster clock's time."""
        async with repo.session() as session:
            viewer = await session.scalar(select(User).where(User.public_id == _OWNER))
            assert viewer is not None
            viewer.known_to = changed_at
            await session.flush()
            session.add(
                User(
                    public_id=_OWNER,
                    username=viewer.username,
                    password_hash=viewer.password_hash,
                    role=UserRole.AI_RESEARCHER.value,
                    is_active=True,
                    created_at=viewer.created_at,
                    session_id=str(uuid4()),
                    sequence_id=1,
                    timestamp=changed_at,
                )
            )
            await session.commit()

    _run_during_locale_read(repo, monkeypatch, replace_role)
    await _assert_admission(service, sender, await _event(repo), "generic")


@pytest.mark.asyncio
async def test_preview_shows_an_alert_corrected_during_the_locale_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Render the same alert revision that passed the final admission.

    Given: An opted-in binding and a queued alert without catalog keys.
    When: The alert is corrected while the recipient's locale is read.
    Then: The private preview carries the corrected text and not the earlier one.
    """
    service, sender = await _service(repo, preview_key=bytes(range(32)))
    event = await _event(repo)
    corrected = event.copy()
    corrected["title"] = "Corrected synthetic title"

    async def correct() -> None:
        """Serve the corrected revision to every later read."""
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", AsyncMock(return_value=corrected))

    async def send_corrected(
        _fid: str, _hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Read the title from the admission that the sender would encrypt."""
        admission = await admit()
        assert admission is not None and admission.preview is not None
        assert admission.preview.title == corrected["title"]
        return FcmSendResult("accepted", "accepted", receipt="receipt")

    _run_during_locale_read(repo, monkeypatch, correct)
    sender.send.side_effect = send_corrected
    await service.fanout(event, _NOW, None)
    assert (await _delivery(repo)).status == "sent"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome,expected",
    [
        ("retry", "queued"),
        ("unregistered", "unregistered"),
        ("permanent", "failed"),
        ("expired", "failed"),
    ],
)
async def test_provider_outcomes_preserve_original_expiry(
    repo: SQLAlchemyRepository,
    outcome: str,
    expected: str,
) -> None:
    """Retry schedules do not renew the immutable 24-hour hint lifetime.

    Given: An admitted binding and representative provider outcomes.
    When: The outbox processes one attempt.
    Then: Status and retry timing follow the result without renewing expiry.
    """
    service, sender = await _service(repo)
    results = {
        "retry": FcmSendResult(
            "retry", "provider_unavailable", retry_at=_NOW + timedelta(minutes=4)
        ),
        "unregistered": FcmSendResult("unregistered", "unregistered"),
        "permanent": FcmSendResult("permanent", "provider_rejected"),
        "expired": FcmSendResult("expired", "expired"),
    }
    sender.send.return_value = results[outcome]
    await service.fanout(await _event(repo), _NOW, None)
    row = await _delivery(repo)
    assert row.status == expected
    assert row.expires_at == _NOW + timedelta(hours=24)
    if outcome == "retry":
        assert row.next_attempt_at == _NOW + timedelta(minutes=4)
    if outcome == "unregistered":
        assert await AndroidDeviceStore(repo).list_owned(_OWNER) == []


@pytest.mark.asyncio
async def test_post_claim_database_failures_cannot_exceed_three_provider_attempts(
    repo: SQLAlchemyRepository,
) -> None:
    """Charged attempts survive admission failures and cap the next restart before sending.

    Given: A provider path failing after durable attempt allocation.
    When: Recovery retries the same hint through the attempt budget.
    Then: The fourth admission is refused and only three provider attempts were invoked.
    """
    service, sender = await _service(repo)
    sender.send.side_effect = RuntimeError("synthetic admission database failure")
    with pytest.raises(RuntimeError, match="synthetic admission"):
        await service.fanout(await _event(repo), _NOW, None)
    for number in (2, 3):
        current = await _delivery(repo)
        row = await repo.get_delivery_by_public_id(current.public_id)
        assert row is not None
        with pytest.raises(RuntimeError, match="synthetic admission"):
            await service.attempt(row, _NOW + timedelta(seconds=number))
    current = await _delivery(repo)
    row = await repo.get_delivery_by_public_id(current.public_id)
    assert row is not None and row["attempt_count"] == 3
    await service.attempt(row, _NOW + timedelta(seconds=4))
    assert sender.send.await_count == 3
    assert (await _delivery(repo)).status == "failed"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "owner",
        "operator",
        "wallet",
        "expired",
        "missing_event",
        "configuration",
        "retired_binding",
        "quiet_preferences",
        "rollout",
    ],
)
async def test_retry_revalidates_bound_identity_scope_expiry_and_current_policy(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """A queued hint cannot escape a later authority, expiry or preference change.

    Given: A queued retry whose original provider call was transiently unsuccessful.
    When: One current identity, scope, expiry or policy fact changes.
    Then: The next attempt terminates without another provider call.
    """
    service, sender = await _service(repo)
    sender.send.return_value = FcmSendResult("retry", "provider_unavailable")
    event = await _event(repo)
    await service.fanout(event, _NOW, None)
    current = await _delivery(repo)
    row = await repo.get_delivery_by_public_id(current.public_id)
    assert row is not None
    await _change_admission(service, row, event, monkeypatch, change)
    await service.attempt(row, _NOW + timedelta(seconds=2))
    assert sender.send.await_count == 1
    assert (await _delivery(repo)).status in {"cancelled_scope", "failed"}


async def _change_admission(
    service: FcmDeliveryService,
    row: AlertDeliveryRow,
    event: AlertEventRow,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """Change one independent current admission fact after the initial retry was persisted."""
    if change in {"owner", "operator", "wallet"}:
        changed = _changed_scope(event, change)
        monkeypatch.setattr(
            service.repo, "get_alert_event_by_public_id", AsyncMock(return_value=changed)
        )
    elif change == "expired":
        row["expires_at"] = _NOW
    elif change == "missing_event":
        monkeypatch.setattr(
            service.repo, "get_alert_event_by_public_id", AsyncMock(return_value=None)
        )
    elif change == "configuration":
        row["configuration_id"] = str(uuid4())
    elif change == "retired_binding":
        await service.repo.deactivate_notification_device_scd2(
            row["device_public_id"],
            reason="user_unregistered",
            timestamp=_NOW + timedelta(seconds=2),
            session_id=str(uuid4()),
            sequence_id=1,
        )
    elif change == "quiet_preferences":
        await service.repo.upsert_user_alert_default(
            UserAlertDefaultUpsertRow(
                user_public_id=_OWNER,
                alert_type=event["alert_type"],
                enabled=False,
                min_priority="low",
                session_id=str(uuid4()),
                sequence_id=1,
                timestamp=_NOW + timedelta(seconds=2),
            )
        )
    else:
        service.push_beta_provider = lambda: PushBetaConfig(enabled=True)


@pytest.mark.asyncio
async def test_expiring_or_exhausted_retry_is_terminal_without_expiry_renewal(
    repo: SQLAlchemyRepository,
) -> None:
    """A Retry-After beyond the original lifetime never schedules another send.

    Given: A provider Retry-After beyond the original hint lifetime.
    When: The retry result is persisted.
    Then: The delivery fails terminally and keeps its original expiry.
    """
    service, sender = await _service(repo)
    sender.send.return_value = FcmSendResult(
        "retry", "provider_unavailable", retry_at=_NOW + timedelta(days=2)
    )
    await service.fanout(await _event(repo), _NOW, None)
    row = await _delivery(repo)
    assert row.status == "failed"
    assert row.expires_at == _NOW + timedelta(hours=24)


def _changed_scope(event: AlertEventRow, change: str) -> AlertEventRow:
    """Build a corrected event with a different captured authority component."""
    changed = event.copy()
    if change == "owner":
        changed["user_public_id"] = str(uuid4())
    elif change == "operator":
        changed["operator_public_id"] = str(uuid4())
    else:
        changed["wallet_public_id"] = str(uuid4())
    return changed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "old_outcome", ["cancelled", "unregistered", "permanent", "accepted", "retry"]
)
async def test_obsolete_oauth_admission_cannot_cancel_newer_charged_attempt(
    repo: SQLAlchemyRepository,
    old_outcome: str,
) -> None:
    """A superseded worker's cancelled result leaves the current worker free to send.

    Given: Two charged attempts with held asynchronous provider completions.
    When: The obsolete attempt finishes before the current one.
    Then: Its outcome cannot terminate the newer attempt, which records its own receipt.
    """
    service, sender = await _service(repo)
    event = await _event(repo)
    first_held, second_held, release_first, release_second = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    calls = 0

    async def send(
        fid: str, hint: FcmHint, admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Hold both OAuth phases and resolve the obsolete one first."""
        nonlocal calls
        assert fid == "synthetic-fid" and hint.alert_public_id == event["public_id"]
        calls += 1
        if calls == 1:
            first_held.set()
            await release_first.wait()
            assert await admit() is None
            results = {
                "cancelled": FcmSendResult("cancelled", "binding_or_scope_changed"),
                "unregistered": FcmSendResult("unregistered", "unregistered"),
                "permanent": FcmSendResult("permanent", "provider_rejected"),
                "accepted": FcmSendResult("accepted", "accepted", receipt="obsolete"),
                "retry": FcmSendResult("retry", "provider_unavailable"),
            }
            return results[old_outcome]
        second_held.set()
        await release_second.wait()
        assert await admit() == FcmAdmission()
        return FcmSendResult("accepted", "accepted", receipt="second-attempt")

    sender.send.side_effect = send
    first = asyncio.create_task(service.fanout(event, _NOW, None))
    second: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(first_held.wait(), 5)
        current = await _delivery(repo)
        row = await repo.get_delivery_by_public_id(current.public_id)
        assert row is not None
        second = asyncio.create_task(service.attempt(row, _NOW + timedelta(seconds=1)))
        await asyncio.wait_for(second_held.wait(), 5)
        release_first.set()
        await asyncio.wait_for(first, 5)
        pending = await _delivery(repo)
        assert pending.status == "queued" and pending.attempt_count == 2
        release_second.set()
        await asyncio.wait_for(second, 5)
        result = await _delivery(repo)
        assert result.status == "sent" and result.provider_receipt == "second-attempt"
    finally:
        release_first.set()
        release_second.set()
        await asyncio.gather(first, *([] if second is None else [second]), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition", ["rollout", "configuration", "foreign_config", "disabled_pref", "missing_readback"]
)
async def test_fanout_refusals_never_dispatch_a_provider_message(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    condition: str,
) -> None:
    """Independent policy and stale-snapshot refusals leave the sender untouched.

    Given: Independent rollout, configuration, preference or readback refusal conditions.
    When: The sidecar attempts to allocate and send a hint.
    Then: No provider message is dispatched.
    """
    service, sender = await _service(repo)
    event = await _event(repo)
    beta = PushBetaConfig(enabled=True) if condition == "rollout" else None
    if condition == "configuration":
        await AndroidConfigurationStore(repo).disable(
            (await AndroidConfigurationStore(repo).revision()).revision,
            RegistrationWrite(_OWNER, str(uuid4()), 1, _NOW + timedelta(seconds=1)),
        )
    elif condition == "foreign_config":
        devices = await AndroidDeviceStore(repo).list_owned(_OWNER)
        foreign = devices[0].model_copy(update={"configuration_id": str(uuid4())})
        monkeypatch.setattr(AndroidDeviceStore, "list_owned", AsyncMock(return_value=[foreign]))
    elif condition == "disabled_pref":
        await repo.upsert_user_alert_default(
            UserAlertDefaultUpsertRow(
                user_public_id=_OWNER,
                alert_type="drift",
                enabled=False,
                min_priority="low",
                session_id=str(uuid4()),
                sequence_id=1,
                timestamp=_NOW,
            )
        )
    elif condition == "missing_readback":
        monkeypatch.setattr(repo, "get_delivery_by_public_id", AsyncMock(return_value=None))
    await service.fanout(event, _NOW, beta)
    sender.send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("condition", ["terminal", "stale_budget", "retired_after_claim"])
async def test_claim_boundary_rejects_terminal_stale_budget_or_retired_target(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    condition: str,
) -> None:
    """Database changes after an old queue snapshot cannot admit another provider request.

    Given: An old queue snapshot and a later terminal, budget or retirement change.
    When: The old snapshot reaches the durable claim boundary.
    Then: The changed state prevents another provider request.
    """
    service, sender = await _service(repo)
    sender.send.return_value = FcmSendResult("retry", "provider_unavailable")
    await service.fanout(await _event(repo), _NOW, None)
    current = await _delivery(repo)
    row = await repo.get_delivery_by_public_id(current.public_id)
    assert row is not None
    if condition == "terminal":
        await repo.mark_delivery_failed(
            row["public_id"],
            "synthetic",
            transition_at=_NOW,
            session_id=str(uuid4()),
            sequence_id=1,
        )
    elif condition == "stale_budget":
        for _ in range(2):
            await repo.begin_delivery_attempt(
                row["public_id"], transition_at=_NOW, session_id=str(uuid4()), sequence_id=1
            )
    else:

        async def retiring_claim(
            public_id: str, *, transition_at: datetime, session_id: str, sequence_id: int
        ) -> int | None:
            """Retire the exact registration after charging the attempt."""
            count = await SQLAlchemyRepository.begin_delivery_attempt(
                repo,
                public_id,
                transition_at=transition_at,
                session_id=session_id,
                sequence_id=sequence_id,
            )
            await repo.deactivate_notification_device_scd2(
                row["device_public_id"],
                reason="user_unregistered",
                timestamp=transition_at,
                session_id=session_id,
                sequence_id=sequence_id,
            )
            assert count is None or isinstance(count, int)
            return count

        monkeypatch.setattr(repo, "begin_delivery_attempt", retiring_claim)
    service.push_beta_provider = lambda: PushBetaConfig()
    await service.attempt(row, _NOW + timedelta(seconds=3))
    assert sender.send.await_count == 1


@pytest.mark.asyncio
async def test_scope_cancellation_preserves_bound_android_delivery_metadata(
    repo: SQLAlchemyRepository,
) -> None:
    """The shared scope-event cancellation path retains configuration/binding and original expiry.

    Given: A queued Android delivery with immutable identity and expiry.
    When: The shared user-scope cancellation path runs.
    Then: The cancelled successor preserves provider, configuration, binding and expiry.
    """
    service, sender = await _service(repo)
    sender.send.return_value = FcmSendResult("retry", "provider_unavailable")
    await service.fanout(await _event(repo), _NOW, None)
    before = await _delivery(repo)
    await repo.cancel_pending_deliveries_for_user(
        _OWNER,
        transition_at=_NOW + timedelta(seconds=2),
        session_id=str(uuid4()),
        sequence_id=1,
    )
    after = await _delivery(repo)
    assert after.status == "cancelled_scope"
    assert (after.configuration_id, after.binding_id, after.expires_at, after.provider) == (
        before.configuration_id,
        before.binding_id,
        before.expires_at,
        "fcm",
    )


@pytest.mark.asyncio
async def test_real_sidecar_fcm_only_fanout_and_retry_never_enter_apns(
    repo: SQLAlchemyRepository,
) -> None:
    """Actual sidecar routing admits FCM independently and preserves queued APNs when disabled.

    Given: A real sidecar with an injected Android sender and APNs disabled.
    When: It fans out an alert, retries the FCM row and encounters APNs work.
    Then: FCM completes independently while APNs remains untouched.
    """
    service, sender = await _service(repo)
    sender.send.return_value = FcmSendResult("retry", "provider_unavailable")
    publisher = MagicMock(tracker=service.tracker, send=AsyncMock())
    sidecar = NotifySidecar(MagicMock(), repo, None, "", service.tracker, publisher)
    sidecar.configure_android(sender)
    assert sidecar._android is not None
    sidecar._android.clock = service.clock
    await sidecar._persist_and_fanout_row(
        AlertEventInsertRow(
            user_public_id=_OWNER,
            alert_type="drift",
            priority="high",
            title="Synthetic",
            body="Private",
            dedup_key="synthetic-drift",
        ),
        _NOW,
    )
    current = await _delivery(repo)
    assert current.status == "queued" and current.provider == "fcm"
    row = await repo.get_delivery_by_public_id(current.public_id)
    assert row is not None
    unconfigured = NotifySidecar(MagicMock(), repo, None, "", service.tracker, publisher)
    await unconfigured._attempt_on_queued_row(row, _NOW)
    assert sender.send.await_count == 1
    sender.send.return_value = FcmSendResult("accepted", "accepted", receipt="retry-receipt")
    await sidecar._attempt_on_queued_row(row, _NOW + timedelta(seconds=2))
    assert (await _delivery(repo)).provider_receipt == "retry-receipt"
    await repo.upsert_notification_device(
        NotificationDeviceUpsertRow(
            user_public_id=_OWNER,
            device_token="synthetic-apns",
            device_id="synthetic-device",
            env="sandbox",
            registered_at=_NOW,
            session_id=str(uuid4()),
            sequence_id=1,
            timestamp=_NOW,
        )
    )
    device = (await repo.list_active_notification_devices_for_user(_OWNER))[0]
    event = await repo.get_alert_event_by_public_id(row["alert_event_public_id"])
    assert event is not None
    await sidecar._attempt_once(row["public_id"], device, event, _NOW)
    assert sender.send.await_count == 2


@pytest.mark.asyncio
async def test_fcm_rejected_retry_schedule_reapplies_once_on_stale_clock_rollback(
    repo: SQLAlchemyRepository,
) -> None:
    """Stale clock rollback during FCM retry rescheduling re-applies backoff once.

    Given: An active Android binding where attempt 1 starts at ``_NOW + 10s``
        and the service clock rolls back to ``_NOW + 5s`` when persisting retry.
    When: ``fanout`` handles a transient ``retry`` response.
    Then: The initial rejected schedule write re-reads the unscheduled active
        row, logs at INFO, and re-applies once with ``max(clock(), active_ts)``
        so ``next_attempt_at`` is persisted rather than left NULL.
    """
    service, sender = await _service(repo)
    service.clock = lambda: _NOW + timedelta(seconds=5)
    sender.send.return_value = FcmSendResult("retry", "provider_unavailable")
    event = await _event(repo)

    info_logs: list[str] = []
    handler_id = logger.add(info_logs.append, level="INFO")
    try:
        await service.fanout(event, _NOW + timedelta(seconds=10), None)
    finally:
        logger.remove(handler_id)

    row = await _delivery(repo)
    assert row.status == "queued"
    assert row.attempt_count == 1
    assert row.timestamp == _NOW + timedelta(seconds=10)
    assert row.next_attempt_at == _NOW + timedelta(seconds=65)
    assert any("reapplying rejected retry schedule" in msg for msg in info_logs)


@pytest.mark.asyncio
async def test_fcm_rejected_retry_schedule_skips_reapply_on_lost_race(
    repo: SQLAlchemyRepository,
) -> None:
    """Concurrent delivery completion during FCM send skips schedule re-apply.

    Given: An Android delivery where a competing transition marks the row
        ``sent`` before the in-flight ``retry`` result reaches ``_retry``.
    When: ``update_delivery_retry_schedule`` rejects the retry write.
    Then: Re-reading finds the terminal ``sent`` version, logs at INFO, and
        does not overwrite it.
    """
    service, sender = await _service(repo)
    event = await _event(repo)

    async def complete_concurrently(
        _fid: str, hint: FcmHint, _admit: Callable[[], Awaitable[FcmAdmission | None]]
    ) -> FcmSendResult:
        """Resolve the queued row before returning a stale retry outcome."""
        assert hint.alert_public_id == event["public_id"]
        current = await _delivery(repo)
        await repo.finish_android_delivery(
            current.public_id,
            AndroidDeliveryResult("sent", 1, receipt="race-winner"),
            RegistrationWrite(_OWNER, str(uuid4()), 99, _NOW + timedelta(seconds=15)),
        )
        return FcmSendResult("retry", "provider_unavailable")

    sender.send.side_effect = complete_concurrently
    service.clock = lambda: _NOW + timedelta(seconds=5)
    info_logs: list[str] = []
    handler_id = logger.add(info_logs.append, level="INFO")
    try:
        await service.fanout(event, _NOW + timedelta(seconds=10), None)
    finally:
        logger.remove(handler_id)

    row = await _delivery(repo)
    assert row.status == "sent"
    assert row.provider_receipt == "race-winner"
    assert row.next_attempt_at is None
    assert any("skipping rejected retry schedule after lost race" in msg for msg in info_logs)
