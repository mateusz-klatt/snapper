"""Bound Android outbox delivery alongside the unchanged APNs transport."""

from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid7

from snapper.application.notify.fcm_client import FcmAdmission
from snapper.application.notify.fcm_client import FcmClient
from snapper.application.notify.fcm_client import FcmHint
from snapper.application.notify.fcm_client import FcmPreview
from snapper.application.notify.fcm_client import FcmSendResult
from snapper.application.notify.push_beta import PushBetaConfig
from snapper.application.notify.retry_schedule import RetryScheduleUpdate
from snapper.application.notify.retry_schedule import persist_retry_schedule
from snapper.application.notify.routing import allows_device_alert
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.data.android_devices import AndroidDeliveryResult
from snapper.data.android_devices import RegistrationWrite
from snapper.data.database_outage import database_outage_boundary
from snapper.data.models import NotificationDevice
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import AndroidDeviceStore
from snapper.data.repository import Repository
from snapper.data.repository import read_snapshot
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertDeliveryRow
from snapper.data.repository_types import AlertEventRow
from snapper.i18n import catalog
from snapper.infrastructure.security.android_push_preview import decrypt_preview_key
from snapper.messaging.infrastructure.publisher import SequenceTracker


class FcmDeliveryService:
    """Never retarget a persisted hint onto a replacement account, FID or project."""

    def __init__(
        self, repo: Repository, sender: FcmClient, tracker: SequenceTracker, scope: ScopeRevalidator
    ) -> None:
        """Share the sidecar's repository, provenance and authority revocation cache."""
        self.repo = repo
        self.sender = sender
        self.tracker = tracker
        self.scope = scope
        self.push_beta_provider: Callable[[], PushBetaConfig] | None = None
        self.clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    def _write(self, now: datetime) -> RegistrationWrite:
        """Allocate one provenance sequence per durable transition."""
        return RegistrationWrite(
            "", self.tracker.session_id, self.tracker.next_sequence("sidecar.notify.fcm"), now
        )

    async def fanout(
        self, event: AlertEventRow, now: datetime, beta: PushBetaConfig | None
    ) -> None:
        """Allocate immutable 24-hour hints after the existing preference/rollout cascade.

        Args:
            event: Persisted alert with its captured user and authority scope.
            now: UTC allocation boundary for the immutable hint expiry.
            beta: Current rollout policy, or None when no gate is supplied.
        """
        for delivery in await self.prepare_deliveries(event, now, beta):
            public_id = await self.repo.insert_alert_delivery(delivery)
            await self.attempt_queued(public_id, now)

    async def attempt_queued(self, public_id: str, now: datetime) -> None:
        """Read a committed Android hint before its first provider attempt.

        Args:
            public_id: Delivery identity.
            now: Time of the attempt.
        """
        with database_outage_boundary():
            row = await self.repo.get_delivery_by_public_id(public_id)
        if row is not None:
            await self.attempt(row, now)

    async def prepare_deliveries(
        self, event: AlertEventRow, now: datetime, beta: PushBetaConfig | None
    ) -> list[AlertDeliveryInsertRow]:
        """Resolve Android targets before committing the alert and its outbox.

        Args:
            event: Alert with its captured authority scope.
            now: Queue time.
            beta: Rollout policy.

        Returns:
            Immutable device bindings for the initial delivery attempts.
        """
        deliveries: list[AlertDeliveryInsertRow] = []
        if beta is not None and not beta.includes(event["user_public_id"]):
            return deliveries
        if not await AndroidConfigurationStore(self.repo).matches(self.sender.configuration):
            return deliveries
        devices = await AndroidDeviceStore(self.repo).list_owned(event["user_public_id"])
        prefs = await self.repo.list_device_alert_prefs_for_user(event["user_public_id"])
        defaults = await self.repo.list_user_alert_defaults(event["user_public_id"])
        for device in devices:
            if device.configuration_id != self.sender.configuration.configuration_id:
                continue
            if not allows_device_alert(device.public_id, event, prefs, defaults, now):
                continue
            write = self._write(now)
            deliveries.append(
                AlertDeliveryInsertRow(
                    public_id=str(uuid7()),
                    session_id=write.session_id,
                    sequence_id=write.sequence_id,
                    timestamp=now,
                    alert_event_public_id=event["public_id"],
                    device_public_id=device.public_id,
                    user_public_id=event["user_public_id"],
                    operator_public_id=event.get("operator_public_id"),
                    wallet_public_id=event.get("wallet_public_id"),
                    status="queued",
                    attempt_count=0,
                    created_at=now,
                    provider="fcm",
                    configuration_id=device.configuration_id,
                    binding_id=device.binding_id,
                    expires_at=now + timedelta(hours=24),
                )
            )
        return deliveries

    async def attempt(self, row: AlertDeliveryRow, now: datetime) -> None:
        """Claim a durable attempt, then repeat binding/scope checks after OAuth acquisition.

        Provider HTTP sends stay outside ``database_outage_boundary()``; only
        database admission, re-check, and outcome writes are wrapped so a
        transient database drop leaves the row ``queued`` for the retry loop
        (which may resend the hint after a post-send drop) instead of crashing
        the receive worker.

        Args:
            row: Queued outbox snapshot retaining its original binding and expiry.
            now: UTC boundary for checking expiry and charging the attempt.
        """
        if row["attempt_count"] >= 3:
            await self._failed(row, "retry_exhausted_or_expired", now)
            return
        expiry = row.get("expires_at")
        if expiry is None or expiry <= now:
            await self._failed(row, "expired", now)
            return
        with database_outage_boundary():
            event = await self.repo.get_alert_event_by_public_id(row["alert_event_public_id"])
            if event is None or not await self._admitted(row, event):
                await self._cancelled(row, now)
                return
            write = self._write(now)
            count = await self.repo.begin_delivery_attempt(
                row["public_id"],
                transition_at=now,
                session_id=write.session_id,
                sequence_id=write.sequence_id,
            )
            if count is None:
                return
            row = row.copy()
            row["attempt_count"] = count
            if count > 3:
                await self._failed(row, "retry_exhausted_or_expired", now)
                return
            target = await AndroidDeviceStore(self.repo).delivery_target(row)
            if target is None or target.firebase_installation_id is None:
                await self._cancelled(row, now)
                return
        hint = FcmHint(
            row["device_public_id"],
            row.get("binding_id") or "",
            row["alert_event_public_id"],
            expiry,
        )

        async def admit() -> FcmAdmission | None:
            """Repeat the admission once the provider authorization is available."""
            with database_outage_boundary():
                return await self._admit(row, target)

        result = await self.sender.send(target.firebase_installation_id, hint, admit)
        with database_outage_boundary():
            await self._apply(row, count, result, self.clock())

    async def _admit(
        self, row: AlertDeliveryRow, target: NotificationDevice
    ) -> FcmAdmission | None:
        """Decide one send on authority that is read after the preview is prepared.

        A private preview needs the recipient's locale, which is read first. Then the
        delivery and the alert are read again and have to pass every rule. At last one
        database snapshot decides about the alert's operator and wallet scope together with
        the recipient's role, the registration version and the charged attempt. The text
        comes from the alert that passed, without another await.
        """
        preview_key = decrypt_preview_key(target.android_preview_key_encrypted)
        language = None if preview_key is None else await self._recipient_language(row)
        current = await self.repo.get_delivery_by_public_id(row["public_id"])
        event = await self.repo.get_alert_event_by_public_id(row["alert_event_public_id"])
        if (
            current is None
            or current["status"] != "queued"
            or current["attempt_count"] != row["attempt_count"]
            or event is None
            or not await self._admitted(current, event)
        ):
            return None
        if preview_key is None:
            return FcmAdmission()
        async with read_snapshot(self.repo) as snapshot:
            allowed = await AndroidDeviceStore(snapshot).preview_allowed(row, target.id)
            if allowed is None or await self._scope_ended(event, snapshot):
                return None
        return FcmAdmission(self._preview(preview_key, event, language) if allowed else None)

    async def _recipient_language(self, row: AlertDeliveryRow) -> str | None:
        """Read the locale that APNs would use for the same recipient."""
        recipient = row["user_public_id"]
        return (await self.repo.get_default_languages_for_users([recipient])).get(recipient)

    @staticmethod
    def _preview(key: bytes, event: AlertEventRow, language: str | None) -> FcmPreview:
        """Fill in private text with the same strings as APNs."""
        title, body = catalog.resolve_alert_strings(
            payload=event.get("payload"),
            fallback_title=event["title"],
            fallback_body=event["body"],
            user_language=language,
            log_context=f"alert_event={event['public_id']}",
        )
        return FcmPreview(key, title, body)

    async def _admitted(self, row: AlertDeliveryRow, event: AlertEventRow) -> bool:
        """Use current server authority and exact persisted identities before each send."""
        if not self._scope_matches(row, event):
            return False
        if row.get("configuration_id") != self.sender.configuration.configuration_id:
            return False
        if not await AndroidConfigurationStore(self.repo).matches(self.sender.configuration):
            return False
        if await AndroidDeviceStore(self.repo).delivery_target(row) is None:
            return False
        if not await self._policy_admitted(row, event):
            return False
        return not await self._scope_ended(event, self.repo)

    async def _scope_ended(self, event: AlertEventRow, repo: Repository) -> bool:
        """Check the alert's scope in the database, also for alerts that aren't critical."""
        authoritative = event.copy()
        authoritative["is_safety_critical"] = True
        return await self.scope.should_skip_send(authoritative, repo, self.clock())

    @staticmethod
    def _scope_matches(row: AlertDeliveryRow, event: AlertEventRow) -> bool:
        """Never let corrected alert history retarget an existing queued scope."""
        return (
            row["user_public_id"] == event["user_public_id"]
            and row.get("operator_public_id") == event.get("operator_public_id")
            and row.get("wallet_public_id") == event.get("wallet_public_id")
        )

    async def _policy_admitted(self, row: AlertDeliveryRow, event: AlertEventRow) -> bool:
        """Re-read quiet hours, priorities and current rollout before every network send."""
        if self.push_beta_provider is not None:
            if not self.push_beta_provider().includes(row["user_public_id"]):
                return False
        prefs = await self.repo.list_device_alert_prefs_for_user(row["user_public_id"])
        defaults = await self.repo.list_user_alert_defaults(row["user_public_id"])
        return allows_device_alert(row["device_public_id"], event, prefs, defaults, self.clock())

    async def _apply(
        self, row: AlertDeliveryRow, count: int, result: FcmSendResult, now: datetime
    ) -> None:
        """Map provider outcomes without changing APNs result interpretation."""
        write = self._write(now)
        if result.outcome == "accepted" and result.receipt is not None:
            await self.repo.finish_android_delivery(
                row["public_id"],
                AndroidDeliveryResult("sent", count, receipt=result.receipt),
                write,
            )
        elif result.outcome == "unregistered":
            committed = await self.repo.finish_android_delivery(
                row["public_id"],
                AndroidDeliveryResult("unregistered", count, reason="unregistered"),
                write,
            )
            if committed:
                await self.repo.deactivate_notification_device_scd2(
                    row["device_public_id"],
                    reason="unregistered",
                    timestamp=now,
                    session_id=write.session_id,
                    sequence_id=write.sequence_id,
                )
        elif result.outcome == "cancelled":
            await self._cancelled(row, now)
        elif result.outcome == "retry":
            await self._retry(row, count, result, now)
        else:
            await self._failed(row, result.reason, now)

    async def _retry(
        self, row: AlertDeliveryRow, count: int, result: FcmSendResult, now: datetime
    ) -> None:
        """Honor provider Retry-After without extending the original hint lifetime."""
        next_at = max(
            now + timedelta(seconds=min(300, 30 * 2 ** min(count, 4))), result.retry_at or now
        )
        expiry = row.get("expires_at")
        if count >= 3 or expiry is None or next_at >= expiry:
            await self._failed(row, "retry_exhausted_or_expired", now)
            return
        await persist_retry_schedule(
            self.repo,
            RetryScheduleUpdate(
                delivery_public_id=row["public_id"],
                attempt_count=count,
                next_attempt_at=next_at,
                error_reason=result.reason,
                transition_at=now,
            ),
            clock=self.clock,
            allocate_write=lambda: (
                self.tracker.session_id,
                self.tracker.next_sequence("sidecar.notify.fcm"),
            ),
        )

    async def _failed(self, row: AlertDeliveryRow, reason: str, now: datetime) -> None:
        """Record a sanitized terminal reason only if this attempt is still current."""
        await self.repo.finish_android_delivery(
            row["public_id"],
            AndroidDeliveryResult("failed", row["attempt_count"], reason=reason),
            self._write(now),
        )

    async def _cancelled(self, row: AlertDeliveryRow, now: datetime) -> None:
        """An obsolete admission result cannot cancel another worker's newer attempt."""
        await self.repo.finish_android_delivery(
            row["public_id"],
            AndroidDeliveryResult(
                "cancelled_scope", row["attempt_count"], reason="binding_or_scope_changed"
            ),
            self._write(now),
        )
