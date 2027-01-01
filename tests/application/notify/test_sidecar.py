"""Tests for ``snapper.application.notify.sidecar.NotifySidecar`` rule-dispatch flow.

Exercises the rule-dispatch pipeline: receive a domain event (orders.events.* /
plans.decisions.* / system.heartbeats.* / bus.portfolio_drift_episode) ->
``_dispatch`` runs rules ->
each produced ``AlertEventInsertRow`` is persisted + routed via the
4-level precedence cascade + fanned out to matching devices via APNs.
Uses in-memory SQLite via the real repository so SCD2 semantics get
honest exercise; the ZMQ subscriber, rule registry, and aioapns client
are mocked or swapped in per test.
"""

import asyncio
import errno
import inspect
import json
import socket
from collections.abc import AsyncGenerator
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import UUID

import httpx
import pytest
from aioapns.common import NotificationResult
from aioapns.exceptions import MaxAttemptsExceeded
from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError

from snapper.application.notify import live_halt_paging
from snapper.application.notify.apns_client import ApnsSendResult
from snapper.application.notify.apns_client import _map_result
from snapper.application.notify.fcm_delivery import FcmDeliveryService
from snapper.application.notify.live_halt_paging import build_live_halt_alert_row
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.margin_residual_paging import MARGIN_RESIDUAL_INCIDENT_TOPIC
from snapper.application.notify.portfolio_drift_recovery import PortfolioDriftRecoveryScanner
from snapper.application.notify.push_beta import PushBetaConfig
from snapper.application.notify.recovery_refusal_paging import RECOVERY_REFUSAL_TOPIC
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.base import RuleRegistry
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.notify.sidecar import _DISPATCH_OUTAGE_RETRY_DELAYS_S
from snapper.application.notify.sidecar import _NETWORK_BACKOFF_CAP_S
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.notify.sidecar import _apns_notification_id
from snapper.application.notify.sidecar import _backoff_seconds
from snapper.application.notify.sidecar import _build_apns_payload
from snapper.application.notify.sidecar import _DeliveryTarget
from snapper.application.notify.sidecar import _expired_error_reason
from snapper.application.notify.sidecar import _format_exception_reason
from snapper.application.notify.sidecar import _is_pg_serialization_failure
from snapper.application.notify.sidecar import _OutageDelay
from snapper.application.notify.sidecar import _PrefetchedBatchCaches
from snapper.application.notify.sidecar import _priority_to_apns
from snapper.application.notify.sidecar import describe_sidecar_task
from snapper.application.notify.unmatched_fill_paging import UNMATCHED_FILL_TOPIC
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.core.json_types import JsonObject
from snapper.data.live_halt_store import LatchedEpisode
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertDelivery
from snapper.data.models import AlertEvent
from snapper.data.models import NotificationDevice
from snapper.data.models import User
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertDeliveryRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.data.repository_types import ApnsAdmissionCharge
from snapper.data.repository_types import ApnsAdmissionContext
from snapper.data.repository_types import ApnsAdmissionRefusal
from snapper.data.repository_types import ApnsAdmissionRequest
from snapper.data.repository_types import ApnsAdmissionResult
from snapper.data.repository_types import DeviceAlertPrefUpsertRow
from snapper.data.repository_types import NotificationDeviceRow
from snapper.data.repository_types import NotificationDeviceUpsertRow
from snapper.data.repository_types import UserAlertDefaultUpsertRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import AlertEventData
from snapper.messaging.schemas.data import HeartbeatData


def _ts(minutes: int = 0) -> datetime:
    """Deterministic UTC timestamp offset by ``minutes`` from a fixed base."""
    return datetime(2026, 4, 23, 12, 0, 0, tzinfo=UTC) + timedelta(minutes=minutes)


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncGenerator[SQLAlchemyRepository]:
    """Disposable on-disk SQLite repository with the full schema materialised."""
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path}/sidecar.db")
    await r.create_all()
    try:
        yield r
    finally:
        await r.engine.dispose()


async def _seed_user(
    repo: SQLAlchemyRepository,
    user_public_id: str,
    *,
    default_language: str | None = None,
) -> None:
    """Insert a minimal active ``User`` row the fanout will target.

    ``default_language`` lets a test scenario pin the SCD2 row to a
    specific catalog language code (the i18n path) without going
    through the full update path.
    """
    async with repo.session() as s:
        s.add(
            User(
                public_id=user_public_id,
                username=f"u_{user_public_id}",
                email=f"{user_public_id}@example.test",
                password_hash="x",
                role="viewer",
                default_language=default_language,
                created_at=_ts(),
                session_id="t",
                sequence_id=1,
                timestamp=_ts(),
                known_to=KNOWN_TO_MAX,
            )
        )
        await s.commit()


async def _seed_device(
    repo: SQLAlchemyRepository,
    user_public_id: str,
    *,
    device_token: str = "a" * 64,
    env: str = "sandbox",
) -> str:
    """Upsert an active notification_device and return its public_id."""
    return await repo.upsert_notification_device(
        NotificationDeviceUpsertRow(
            session_id="seed",
            sequence_id=1,
            timestamp=_ts(),
            user_public_id=user_public_id,
            device_token=device_token,
            device_id="dev-1",
            env=env,
            registered_at=_ts(),
        )
    )


class _SingleRowRule(AlertRule):
    """Minimal rule emitting exactly one alert per dispatch — for flow tests.

    Optional ``row_payload`` lets a test pin localization loc_keys on
    the emitted row so we can exercise the live-fanout localization path
    (``sidecar._persist_and_fanout_row`` must look up the recipient's
    ``default_language`` and pass it through ``_attempt_once``).
    """

    def __init__(
        self,
        *,
        user_public_id: str,
        topic_prefix: str = "test.",
        alert_type: str = "order_fill_full",
        priority: str = "medium",
        safety_critical: bool = False,
        row_payload: dict[str, object] | None = None,
    ) -> None:
        self.alert_type = alert_type
        self.subscribe_topic_prefixes = (topic_prefix,)
        self.priority = priority
        self.is_safety_critical = safety_critical
        self.thread_key_prefix = "test"
        self.suppression_window_seconds = 0
        self._user = user_public_id
        self._counter = 0
        self._row_payload = row_payload

    async def evaluate(
        self, topic: str, payload: bytes, repo: Repository, now: datetime
    ) -> list[AlertEventInsertRow]:
        self._counter += 1
        row = AlertEventInsertRow(
            user_public_id=self._user,
            operator_public_id=None,
            wallet_public_id=None,
            alert_type=self.alert_type,
            priority=self.priority,
            is_safety_critical=self.is_safety_critical,
            title="Fixture",
            body="Fixture body",
            dedup_key=f"fixture.{self._counter}",
            thread_key=f"test.{self._counter}",
            source_topic=topic,
        )
        if self._row_payload is not None:
            row["payload"] = cast(JsonObject, self._row_payload)
        return [row]


class _NoopRule(AlertRule):
    """Rule that always returns []."""

    def __init__(self, topic_prefix: str = "noop.") -> None:
        self.alert_type = "order_fill_full"
        self.subscribe_topic_prefixes = (topic_prefix,)
        self.priority = "medium"
        self.is_safety_critical = False
        self.thread_key_prefix = "noop"
        self.suppression_window_seconds = 0

    async def evaluate(
        self, topic: str, payload: bytes, repo: Repository, now: datetime
    ) -> list[AlertEventInsertRow]:
        return []


class _RaisingRule(AlertRule):
    """Rule that raises — used to prove the dispatcher catches rule exceptions."""

    def __init__(self) -> None:
        self.alert_type = "order_fill_full"
        self.subscribe_topic_prefixes = ("boom.",)
        self.priority = "medium"
        self.is_safety_critical = False
        self.thread_key_prefix = "boom"
        self.suppression_window_seconds = 0

    async def evaluate(
        self, topic: str, payload: bytes, repo: Repository, now: datetime
    ) -> list[AlertEventInsertRow]:
        raise RuntimeError("rule explosion")


class _FakeMessagePublisher:
    """In-memory ``MessagePublisher`` stand-in that captures every send.

    Mirrors the real publisher's surface area sufficiently for the
    sidecar to publish a frame: exposes a ``tracker`` property and an
    async ``send`` that records the (topic, data) tuple. Tests inspect
    ``sends`` to assert the publish path ran with the expected
    arguments and ordering relative to the APNs fanout.
    """

    def __init__(self) -> None:
        self._tracker = SequenceTracker()
        self.sends: list[tuple[str, AlertEventData]] = []

    @property
    def tracker(self) -> SequenceTracker:
        return self._tracker

    async def send(self, stream_key: str, data: AlertEventData) -> None:
        self.sends.append((stream_key, data))


def _pin_clock(sidecar: NotifySidecar, at: datetime) -> None:
    """Pin ``sidecar._clock`` to a deterministic timestamp for virtual-time tests."""
    sidecar._clock = lambda: at


def _make_sidecar(
    repo: SQLAlchemyRepository,
    *,
    send_result: ApnsSendResult | Exception | None = None,
    registry: RuleRegistry | None = None,
    portfolio_drift_recovery_scanner: PortfolioDriftRecoveryScanner | None = None,
    clock: Callable[[], datetime] | None = None,
) -> tuple[NotifySidecar, MagicMock]:
    """Construct a sidecar with a mock subscriber + mock APNs pool.

    The injected publisher is a ``_FakeMessagePublisher`` reachable via
    ``sidecar._publisher`` for tests that assert on the web (WebSocket)
    fanout path; tests that don't care about it ignore the
    attribute. ``_publisher`` shares its ``SequenceTracker`` with the
    sidecar exactly like the production CLI wiring.
    """
    subscriber = MagicMock()
    subscriber.subscribe = MagicMock()
    apns = MagicMock()
    if send_result is None:
        default = ApnsSendResult(
            status_code=200, status="success", apns_id="apns-xyz", description=""
        )
        apns.send = AsyncMock(return_value=default)
    elif isinstance(send_result, Exception):
        apns.send = AsyncMock(side_effect=send_result)
    else:
        apns.send = AsyncMock(return_value=send_result)
    publisher = _FakeMessagePublisher()
    sidecar = NotifySidecar(
        subscriber=subscriber,
        repo=repo,
        apns=apns,
        apns_topic="ie.klatt.snapper",
        tracker=publisher.tracker,
        publisher=cast(MessagePublisher, publisher),
        registry=registry,
        portfolio_drift_recovery_scanner=portfolio_drift_recovery_scanner,
    )
    if clock is not None:
        sidecar._clock = clock
    return sidecar, apns


async def _seed_alert_event(repo: SQLAlchemyRepository, user_public_id: str) -> AlertEventRow:
    """Persist a minimal AlertEvent the way the rules would, for delivery tests."""
    pid = await repo.insert_alert_event(
        AlertEventInsertRow(
            session_id="t",
            sequence_id=1,
            timestamp=_ts(),
            user_public_id=user_public_id,
            alert_type="order_fill_full",
            priority="medium",
            title="Filled",
            body="BTC-USD 0.1 filled",
        )
    )
    row = await repo.get_alert_event_by_public_id(pid)
    assert row is not None
    return row


async def _seed_queued_delivery(
    repo: SQLAlchemyRepository,
    *,
    event_public_id: str,
    device_public_id: str,
    user_public_id: str,
) -> str:
    """Seed a queued alert_delivery row directly (bypasses rule evaluation)."""
    return await repo.insert_alert_delivery(
        AlertDeliveryInsertRow(
            session_id="t",
            sequence_id=2,
            timestamp=_ts(),
            alert_event_public_id=event_public_id,
            device_public_id=device_public_id,
            user_public_id=user_public_id,
            status="queued",
            created_at=_ts(),
        )
    )


class TestBackoff:
    """``_backoff_seconds`` implements the exponential schedule."""

    def test_first_attempt_30s(self) -> None:
        """Covered by test body."""
        assert _backoff_seconds(1) == 30.0

    def test_second_attempt_60s(self) -> None:
        """Covered by test body."""
        assert _backoff_seconds(2) == 60.0

    def test_third_attempt_120s(self) -> None:
        """Covered by test body."""
        assert _backoff_seconds(3) == 120.0

    def test_caps_at_five_minutes(self) -> None:
        """Covered by test body."""
        assert _backoff_seconds(20) == 300.0

    def test_zero_or_negative_stays_base(self) -> None:
        """Covered by test body."""
        assert _backoff_seconds(0) == 30.0
        assert _backoff_seconds(-5) == 30.0

    def test_network_cap_extends_to_fifteen_minutes(self) -> None:
        """Network backoff honours the higher 15-minute cap.

        Given: High retry attempt counts under a network outage cap.
        When: ``_backoff_seconds`` is called with ``cap_s=_NETWORK_BACKOFF_CAP_S``.
        Then: Delays scale 240s, 480s, and cap at 900s (15 min).
        """
        assert _backoff_seconds(4, cap_s=_NETWORK_BACKOFF_CAP_S) == 240.0
        assert _backoff_seconds(5, cap_s=_NETWORK_BACKOFF_CAP_S) == 480.0
        assert _backoff_seconds(6, cap_s=_NETWORK_BACKOFF_CAP_S) == 900.0
        assert _backoff_seconds(20, cap_s=_NETWORK_BACKOFF_CAP_S) == 900.0


class TestPriorityMapping:
    """``_priority_to_apns`` maps the Literal to the APNs header value."""

    def test_high_maps_to_ten(self) -> None:
        """Covered by test body."""
        assert _priority_to_apns("high") == 10

    def test_medium_and_low_map_to_five(self) -> None:
        """Covered by test body."""
        assert _priority_to_apns("medium") == 5
        assert _priority_to_apns("low") == 5


class TestBuildApnsPayload:
    """``_build_apns_payload`` assembles the ``aps`` envelope from AlertEventRow."""

    def _row(self, **overrides: object) -> AlertEventRow:
        """Build an AlertEventRow fixture, overriding specific fields."""
        base: dict[str, object] = {
            "public_id": "pid-1",
            "session_id": "s",
            "sequence_id": 1,
            "timestamp": _ts(),
            "known_to": KNOWN_TO_MAX,
            "user_public_id": "u-1",
            "operator_public_id": None,
            "wallet_public_id": None,
            "alert_type": "order_fill_full",
            "priority": "medium",
            "is_safety_critical": False,
            "title": "Filled",
            "body": "body",
            "payload": None,
            "dedup_key": None,
            "thread_key": None,
            "source_topic": None,
        }
        base.update(overrides)
        return cast(AlertEventRow, base)

    def test_minimal_payload_has_title_and_body(self) -> None:
        """Covered by test body."""
        payload = _build_apns_payload(self._row())
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Filled"
        assert alert["body"] == "body"

    def test_thread_key_becomes_thread_id(self) -> None:
        """Covered by test body."""
        payload = _build_apns_payload(self._row(thread_key="snapper.order.coid-1"))
        aps = payload["aps"]
        assert isinstance(aps, dict)
        assert aps["thread-id"] == "snapper.order.coid-1"

    def test_custom_payload_fields_leak_through_aps_key_filtered(self) -> None:
        """Covered by test body."""
        payload = _build_apns_payload(
            self._row(payload={"deep_link_path": "/orders/1", "aps": "ignored"})
        )
        assert payload["deep_link_path"] == "/orders/1"
        assert payload["aps"] != "ignored"

    def test_alert_type_and_priority_echoed(self) -> None:
        """Covered by test body."""
        payload = _build_apns_payload(self._row(alert_type="order_rejected", priority="high"))
        assert payload["alert_type"] == "order_rejected"
        assert payload["priority"] == "high"

    @pytest.mark.parametrize("language", ["en", "pl", "my", "ja"])
    def test_large_halt_page_fits_the_apns_limit(self, language: str) -> None:
        """A halt page with many orders is still small enough for APNs.

        Given: A protection update with thirty cancelled orders, positions and
            kept orders.
        When: Its APNs payload is built.
        Then: It fits in 4096 bytes without the lists and still names the halt.
        """
        reference = "0" * 36
        protection = HaltProtection(
            "unknown",
            tuple(
                HaltProtectiveCancel(
                    reference, "kraken", "BTC-EUR", reference, reference, "stop-loss", False
                )
                for _ in range(30)
            ),
            tuple(HaltOpenPosition(reference, "BTC-EUR", "long", 1.5) for _ in range(30)),
        )
        kept = HaltKeptOrder(
            reference, "kraken", "BTC-EUR", reference, reference, "limit", "sell", 1.5, True, "r"
        )
        episode = LatchedEpisode("episode-1", "manual", "user", "u-1", _ts(), True)
        row = build_live_halt_alert_row(episode, "u-1", None, protection, kept_orders=(kept,) * 30)
        payload = _build_apns_payload(
            self._row(title=row["title"], body=row["body"], payload=row["payload"]),
            user_language=language,
        )
        assert len(json.dumps(payload, ensure_ascii=False).encode()) <= 4096
        assert payload["episode_id"] == "episode-1"
        assert not {"cancelled_protective_orders", "kept_orders", "open_positions"} & set(payload)

    @pytest.mark.parametrize(
        ("size", "keeps_context"), [(3900, True), (4096, False)], ids=["fits", "too large"]
    )
    def test_oversized_context_is_dropped_but_the_tap_target_stays(
        self, size: int, keeps_context: bool
    ) -> None:
        """An unexpected large field never costs the user the push.

        Given: An alert whose custom context fits or exceeds the APNs limit.
        When: Its APNs payload is built.
        Then: The text and the tap target stay, and only a context that is too
            large is dropped.
        """
        payload = _build_apns_payload(
            self._row(payload={"deep_link_path": "/orders/1", "detail": "x" * size})
        )
        assert ("detail" in payload) is keeps_context
        assert payload["deep_link_path"] == "/orders/1"
        assert payload["aps"] == {"alert": {"title": "Filled", "body": "body"}}

    def test_oversized_localized_text_falls_back_to_the_stored_text(self) -> None:
        """A translated body with a huge argument is replaced by the stored one.

        Given: A localized alert whose diagnostic argument alone exceeds the limit.
        When: Its APNs payload is built for a Polish user.
        Then: The push shows the stored title and body.
        """
        payload = _build_apns_payload(
            self._row(
                payload={
                    "title_loc_key": "alerts.title.order_rejected",
                    "body_loc_key": "alerts.body.order_rejected",
                    "body_loc_args": ["BTC-EUR", "buy", "1", "x" * 5000],
                }
            ),
            user_language="pl",
        )
        assert payload["aps"] == {"alert": {"title": "Filled", "body": "body"}}

    def test_user_language_none_keeps_english_title_body(self) -> None:
        """No-preference path emits stored EN title/body.

        Given: An AlertEventRow with loc_key/loc_args populated and
            ``user_language=None``.
        When: ``_build_apns_payload`` is called.
        Then: ``aps.alert.title``/``body`` use the EN columns; the
            catalog is NOT consulted.
        """
        row = self._row(
            title="Order filled",
            body="BUY 100 BTCUSD @ $50000.00 filled on Kraken",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full",
                "body_loc_args": ["BUY", "100", "BTCUSD", "50000.00", "Kraken"],
            },
        )
        payload = _build_apns_payload(row, user_language=None)
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Order filled"
        assert alert["body"] == "BUY 100 BTCUSD @ $50000.00 filled on Kraken"

    @pytest.mark.parametrize("language", [None, "en", "pl", "pt", "no", "sr", "zh", "my-MM"])
    def test_quoted_fill_push_is_safe_without_client_catalog(self, language: str | None) -> None:
        """Given a quote-aware fill, APNs carries resolved text and no client loc-key.

        A recipient with an older application receives the correct explicit
        currency and precision without consulting its bundled dollar template.
        """
        row = self._row(
            title="Order filled",
            body="BUY 1 ETH/BTC @ 0.00234 BTC filled on venue",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full_quoted",
                "body_loc_args": ["BUY", "1", "ETH/BTC", "0.00234 BTC", "venue"],
            },
        )
        payload = _build_apns_payload(row, user_language=language)
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        body = alert["body"]
        assert isinstance(body, str)
        assert "0.00234 BTC" in body
        assert "$" not in body
        assert "loc-key" not in alert
        assert "body_loc_key" not in payload
        assert "body_loc_args" not in payload

    def test_user_language_pl_resolves_polish_title_body(self) -> None:
        """PL user with loc_key set gets Polish APNs payload.

        Given: An AlertEventRow with body_loc_key + body_loc_args set
            and ``user_language='pl'``.
        When: ``_build_apns_payload`` is called.
        Then: ``aps.alert.title``/``body`` render in Polish via the
            backend catalog; ``%@`` placeholders are substituted in
            source order.
        """
        row = self._row(
            title="Order filled",
            body="BUY 100 BTCUSD @ $50000.00 filled on Kraken",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full",
                "body_loc_args": ["BUY", "100", "BTCUSD", "50000.00", "Kraken"],
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Zlecenie zrealizowane"
        body_pl = alert["body"]
        assert isinstance(body_pl, str)
        assert "zrealizowane na Kraken" in body_pl

    def test_user_language_ar_renders_rtl_template(self) -> None:
        """Arabic recipient gets RTL APNs title/body.

        Given: A ``critical_system_error`` row with loc_keys set and
            ``user_language='ar'``.
        When: ``_build_apns_payload`` is called.
        Then: title + body render in Arabic; ``%lld`` placeholder for
            the threshold count is substituted as an int.
        """
        row = self._row(
            title="System degraded: executor",
            body="executor/kraken reported warning for 3 consecutive heartbeats",
            alert_type="critical_system_error",
            payload={
                "title_loc_key": "alerts.title.critical_system_error",
                "title_loc_args": ["executor"],
                "body_loc_key": "alerts.body.critical_system_error",
                "body_loc_args": ["executor", "kraken", "warning", 3],
            },
        )
        payload = _build_apns_payload(row, user_language="ar")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] != "System degraded: executor"
        body_ar = alert["body"]
        assert isinstance(body_ar, str)
        assert body_ar != "executor/kraken reported warning for 3 consecutive heartbeats"
        assert "executor" in body_ar

    def test_user_language_set_but_payload_missing_loc_keys_falls_back(self) -> None:
        """Legacy rows without loc_keys emit EN even with a PL user.

        Given: An AlertEventRow whose payload lacks
            ``title_loc_key``/``body_loc_key`` (predates localization,
            or a rule that opted out).
        When: ``_build_apns_payload`` is called with
            ``user_language='pl'``.
        Then: The stored EN columns drive ``aps.alert`` — fallback
            keeps push delivery working for legacy data.
        """
        row = self._row(
            title="Custom title",
            body="Custom body",
            payload={"deep_link_path": "/x"},
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Custom title"
        assert alert["body"] == "Custom body"

    def test_loc_key_unknown_in_catalog_falls_back_to_en(self) -> None:
        """Unrecognized loc_key (catalog miss) falls back to EN.

        Given: A loc_key that doesn't exist in the backend catalog.
        When: ``_build_apns_payload`` is called with a non-EN language.
        Then: The EN ``event.title``/``body`` are used — the catalog
            ``render`` returns the key itself on miss, which the
            resolver detects and substitutes back to EN to avoid
            shipping the literal key as an alert title.
        """
        row = self._row(
            title="Custom title",
            body="Custom body",
            payload={
                "title_loc_key": "alerts.title.nonexistent",
                "body_loc_key": "alerts.body.nonexistent",
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Custom title"
        assert alert["body"] == "Custom body"

    def test_loc_args_must_be_lists_to_render(self) -> None:
        """Malformed loc_args (non-list) falls back to EN.

        Given: ``body_loc_args`` is a string (corrupt payload).
        When: ``_build_apns_payload`` is called.
        Then: Fallback to EN — avoids a crash on bad inputs and
            surfaces the bug in the EN render.
        """
        row = self._row(
            title="Custom title",
            body="Custom body",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full",
                "body_loc_args": "should-be-a-list",
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Custom title"
        assert alert["body"] == "Custom body"

    def test_loc_args_arity_mismatch_falls_back_to_en(self) -> None:
        """Wrong argument count for a real catalog key falls back to EN.

        Given: ``body_loc_key`` resolves to a template that takes 5
            placeholders, but ``body_loc_args`` only supplies 2.
        When: ``_build_apns_payload`` runs with a non-EN language.
        Then: ``catalog.render`` raises ``ValueError`` internally; the
            resolver catches it and emits the stored EN columns so the
            user still gets a (legible) push instead of a crash that
            leaves the delivery stuck in retry.
        """
        row = self._row(
            title="Filled fallback",
            body="Filled body fallback",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full",
                "body_loc_args": ["BUY", "100"],
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "Filled fallback"
        assert alert["body"] == "Filled body fallback"

    def test_loc_keys_are_stripped_from_apns_custom_payload(self) -> None:
        """Internal localization fields never reach the APNs wire payload.

        Given: An event payload that carries the
            ``title_loc_key``/``body_loc_key``/``title_loc_args``/
            ``body_loc_args`` set emitted by the localizing notify rules.
        When: ``_build_apns_payload`` assembles the dict.
        Then: The APNs custom payload contains the public deep link
            but NOT the four localization keys — they're a backend-only
            contract once title/body are resolved server-side, and
            the 4 KB APNs budget would otherwise re-pay for the same
            exchange/instrument values already in ``aps.alert.body``.
        """
        row = self._row(
            payload={
                "deep_link_path": "/orders/1",
                "title_loc_key": "alerts.title.order_fill_full",
                "title_loc_args": ["unused"],
                "body_loc_key": "alerts.body.order_fill_full",
                "body_loc_args": ["BUY", "100", "BTCUSD", "50000.00", "Kraken"],
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        assert payload["deep_link_path"] == "/orders/1"
        assert "title_loc_key" not in payload
        assert "title_loc_args" not in payload
        assert "body_loc_key" not in payload
        assert "body_loc_args" not in payload

    def test_partial_catalog_miss_falls_back_both_fields_to_en(self) -> None:
        """All-or-nothing locale resolution: title-miss forces body to EN too.

        Given: A ``title_loc_key`` that exists in the catalog but
            a ``body_loc_key`` that does not (drift between rule and
            catalog after a key rename, say).
        When: ``_build_apns_payload`` runs with ``user_language='pl'``.
        Then: The push goes out in EN for BOTH fields — a mixed PL
            title + EN body would look broken to the user, so we treat
            either miss as a full catalog drop.
        """
        row = self._row(
            title="EN title",
            body="EN body",
            payload={
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.does_not_exist",
                "body_loc_args": [],
            },
        )
        payload = _build_apns_payload(row, user_language="pl")
        aps = payload["aps"]
        assert isinstance(aps, dict)
        alert = aps["alert"]
        assert isinstance(alert, dict)
        assert alert["title"] == "EN title"
        assert alert["body"] == "EN body"


class TestDispatchFlow:
    """Rule-registry based dispatch: topic matches → rule emits → persist + fanout."""

    @pytest.mark.asyncio
    async def test_dispatch_persists_and_fans_out_via_routing(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Happy path: a matching rule's row is inserted + APNs called once per device."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        await sidecar._dispatch("test.something", b"{}", _ts())

        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert len(history) == 1
        apns.send.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_terminal_replay_is_persisted_and_routed_once(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A terminal replay after restart cannot queue a second full-fill push.

        Given: A user with one registered device and a full-fill rule result.
        When: Another sidecar sees the same command and then a distinct order.
        Then: Each command has one alert, one web frame and one device send.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        first, first_apns = _make_sidecar(repo, clock=lambda: _ts())
        second, second_apns = _make_sidecar(repo, clock=lambda: _ts())
        rule = _SingleRowRule(user_public_id=user)
        (row,) = await rule.evaluate("test.executed", b"{}", repo, _ts())
        row["dedup_key"] = "order_fill_full.command.first"

        await first._persist_and_fanout_row(row.copy(), _ts())
        await second._persist_and_fanout_row(row.copy(), _ts())
        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert len(history) == 1
        first_apns.send.assert_awaited_once()
        second_apns.send.assert_not_awaited()
        assert len(cast("_FakeMessagePublisher", first._publisher).sends) == 1
        assert cast("_FakeMessagePublisher", second._publisher).sends == []

        row["dedup_key"] = "order_fill_full.command.second"
        await second._persist_and_fanout_row(row, _ts())
        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert {item["dedup_key"] for item in history} == {
            "order_fill_full.command.first",
            "order_fill_full.command.second",
        }
        second_apns.send.assert_awaited_once()
        assert len(cast("_FakeMessagePublisher", second._publisher).sends) == 1
        async with repo.session() as session:
            deliveries = await session.scalars(
                select(AlertDelivery.alert_event_public_id).where(
                    AlertDelivery.user_public_id == user, AlertDelivery.known_to == KNOWN_TO_MAX
                )
            )
            assert sorted(deliveries) == sorted(event["public_id"] for event in history)

        other = "019dbb34-f439-77bd-afa8-ee5321d60308"
        await _seed_user(repo, other)
        row["user_public_id"] = other
        await second._persist_and_fanout_row(row, _ts())
        assert len(await repo.list_recent_alerts_for_user(other, limit=10, before=None)) == 1
        second_apns.send.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_dispatch_publishes_alert_event_frame_before_apns(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """The web (WebSocket) fanout publishes onto the bus before APNs delivery.

        Given: A matching rule + one device for the recipient user.
        When: ``_dispatch`` runs the persist + fanout chain.
        Then:
            (a) The publisher captured exactly one frame on topic
                ``alerts.{user}.{alert_type}``.
            (b) The frame's ``user_public_id`` / ``alert_type`` / ``title`` /
                ``body`` mirror the persisted ``alert_events`` row, and
                provenance is stamped (``session_id`` non-empty,
                ``sequence_id`` allocated by the shared tracker).
            (c) ``MessagePublisher.send`` is called before
                ``ApnsClientPool.send`` — proves the publish step
                landed in ``_persist_and_fanout_row`` ahead of the
                APNs path, matching the web-fanout latency-sensitivity
                rationale.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())
        order_log: list[str] = []
        publisher = cast("_FakeMessagePublisher", sidecar._publisher)
        original_send = publisher.send

        async def recording_send(stream_key: str, data: AlertEventData) -> None:
            order_log.append("publish")
            await original_send(stream_key, data)

        publisher.send = recording_send

        async def recording_apns_send(**_kwargs: object) -> ApnsSendResult:
            order_log.append("apns")
            return ApnsSendResult(
                status_code=200, status="success", apns_id="apns-xyz", description=""
            )

        apns.send = AsyncMock(side_effect=recording_apns_send)

        await sidecar._dispatch("test.something", b"{}", _ts())

        assert len(publisher.sends) == 1
        sent_topic, sent_frame = publisher.sends[0]
        assert sent_topic == f"alerts.{user}.order_fill_full"
        assert sent_frame.type == "alert_event"
        assert sent_frame.user_public_id == user
        assert sent_frame.alert_type == "order_fill_full"
        assert sent_frame.title == "Fixture"
        assert sent_frame.body == "Fixture body"
        assert sent_frame.session_id != ""
        assert sent_frame.sequence_id > 0
        assert order_log == ["publish", "apns"]

    @pytest.mark.asyncio
    async def test_live_fanout_resolves_user_language_from_repo(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """The first-attempt push (live fanout) localizes to the recipient.

        Given: A user pinned to ``default_language='pl'`` and a rule
            emitting a row with the localization loc_key contract.
        When: ``_dispatch`` runs the live path
            (``_persist_and_fanout_row`` → ``_attempt_once``).
        Then: ``apns.send`` receives an ``aps.alert.title`` rendered
            via the Polish catalog — proves the live path looks up the
            user's language from the repo, not just the drain/retry
            loop which previously read from a prefetched cache.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user, default_language="pl")
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(
            _SingleRowRule(
                user_public_id=user,
                topic_prefix="test.",
                row_payload={
                    "title_loc_key": "alerts.title.order_fill_full",
                    "body_loc_key": "alerts.body.order_fill_full",
                    "body_loc_args": [
                        "BUY",
                        "100",
                        "BTCUSD",
                        "50000.00",
                        "Kraken",
                    ],
                },
            )
        )
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        await sidecar._dispatch("test.something", b"{}", _ts())

        apns.send.assert_awaited_once()
        sent_payload = apns.send.await_args.kwargs["payload"]
        aps = sent_payload["aps"]
        alert = aps["alert"]
        assert alert["title"] == "Zlecenie zrealizowane"
        assert "zrealizowane na Kraken" in alert["body"]

    @pytest.mark.asyncio
    async def test_unknown_topic_silent_skip(self, repo: SQLAlchemyRepository) -> None:
        """A topic no rule covers yields a silent no-op."""
        reg = RuleRegistry()
        reg.register(_NoopRule(topic_prefix="noop."))
        sidecar, apns = _make_sidecar(repo, registry=reg)

        await sidecar._dispatch("unrelated.topic", b"{}", _ts())

        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_rule_exception_does_not_poison_loop(self, repo: SQLAlchemyRepository) -> None:
        """An evaluator raising is caught — other rules still run."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_RaisingRule())
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="boom."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        await sidecar._dispatch("boom.anything", b"{}", _ts())

        apns.send.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_rule_returning_empty_suppresses_alert(self, repo: SQLAlchemyRepository) -> None:
        """Evaluate -> [] means no row inserted, no APNs call."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_NoopRule(topic_prefix="noop."))
        sidecar, apns = _make_sidecar(repo, registry=reg)

        await sidecar._dispatch("noop.x", b"{}", _ts())

        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert history == []
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_active_devices_persists_but_no_fanout(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Rule emits, row persists, routing returns [] → no APNs call."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        await sidecar._dispatch("test.topic", b"{}", _ts())

        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert len(history) == 1
        apns.send.assert_not_awaited()


class TestScopeRevalidationDispatch:
    """Administrative revocation events route to the scope revalidator."""

    @pytest.mark.asyncio
    async def test_scope_revoked_routed_to_revalidator(self, repo: SQLAlchemyRepository) -> None:
        """Frames on ``admin.scope_revoked`` bypass rules and hit the revalidator."""
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_scope_revoked = AsyncMock()

        await sidecar._dispatch("admin.scope_revoked", b"{}", _ts())

        sidecar._scope_revalidator.handle_scope_revoked.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_user_deactivated_routed_to_revalidator(self, repo: SQLAlchemyRepository) -> None:
        """Frames on ``admin.user_deactivated`` hit the kill-switch handler."""
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_user_deactivated = AsyncMock()

        await sidecar._dispatch("admin.user_deactivated", b"{}", _ts())

        sidecar._scope_revalidator.handle_user_deactivated.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_membership_revoked_routed_to_revalidator(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Desk detach frames bypass alert rules and hit the membership handler."""
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_membership_revoked = AsyncMock()

        await sidecar._dispatch("admin.membership_revoked", b"{}", _ts())

        sidecar._scope_revalidator.handle_membership_revoked.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_scope_revoked_handler_exception_does_not_kill_loop(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """An exception from the scope-revoked handler is caught + logged.

        A DB race in bulk cancel (e.g. IntegrityError on a partial-unique index)
        previously bubbled out of the admin-topic handler and killed
        the sidecar's receive loop. ``_dispatch`` now wraps both
        admin handlers in try/except so a single event-handling
        failure is a logged warning, not a process death.
        """
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_scope_revoked = AsyncMock(
            side_effect=RuntimeError("db race boom")
        )

        await sidecar._dispatch("admin.scope_revoked", b"{}", _ts())

    @pytest.mark.asyncio
    async def test_user_deactivated_handler_exception_does_not_kill_loop(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Same exception-isolation guard applies to ``admin.user_deactivated``."""
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_user_deactivated = AsyncMock(
            side_effect=RuntimeError("db race boom")
        )

        await sidecar._dispatch("admin.user_deactivated", b"{}", _ts())

    @pytest.mark.asyncio
    async def test_membership_revoked_handler_exception_does_not_kill_loop(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A failed desk cancellation is isolated from the receive loop."""
        sidecar, _ = _make_sidecar(repo)
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.handle_membership_revoked = AsyncMock(
            side_effect=RuntimeError("db race boom")
        )

        await sidecar._dispatch("admin.membership_revoked", b"{}", _ts())


class TestScopePreSendSkip:
    """Scope pre-send skip: ``should_skip_send`` gates the APNs call in ``_attempt_once``."""

    @pytest.mark.asyncio
    async def test_attempt_aborts_when_bump_loses_to_concurrent_cancel(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """``_bump_attempt`` returning None aborts the APNs call.

        Between the ``should_skip_send`` check and the attempt-count bump, an
        admin handler can cancel the queued delivery. The attempt-count
        bump then sees the row is no longer queued and returns None.
        Without the guard in ``_attempt_once``, the sidecar would still
        call ``_apns.send`` for an already-cancelled delivery.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        await repo.mark_delivery_cancelled(
            delivery_pid,
            reason="scope_revoked",
            transition_at=_ts(1),
            session_id="admin",
            sequence_id=1,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(2))
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts(2))

        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skips_when_revalidator_returns_true(self, repo: SQLAlchemyRepository) -> None:
        """Cancel transition fires without calling APNs when scope is stale."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts())
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(return_value=True)
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        apns.send.assert_not_awaited()
        queued = await repo.list_queued_deliveries_all()
        assert queued == []

    @pytest.mark.asyncio
    async def test_detach_during_attempt_reservation_blocks_apns_admission(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A detach committed during the bump prevents the APNs call from starting.

        Given: The first scope check passes but the post-bump check observes a
            revoked desk membership.
        When: The sidecar reserves the durable attempt and reaches send admission.
        Then: It cancels the delivery without invoking the APNs client.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts())
        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(side_effect=[False, True])
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        assert sidecar._scope_revalidator.should_skip_send.await_count == 2
        apns.send.assert_not_awaited()
        queued = await repo.list_queued_deliveries_all()
        assert queued == []

    """APNs response → terminal / retry routing. Tests seed deliveries directly."""

    @pytest.mark.asyncio
    async def test_410_unregistered_deactivates_device(self, repo: SQLAlchemyRepository) -> None:
        """APNs 410 transitions delivery to 'unregistered' + tombstones the device."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        unreg = ApnsSendResult(
            status_code=410, status="unregistered", apns_id="", description="BadDeviceToken"
        )
        sidecar, _ = _make_sidecar(repo, send_result=unreg, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        active = await repo.list_active_notification_devices_for_user(user)
        assert active == []

    @pytest.mark.asyncio
    async def test_400_bad_device_token_deactivates_device_without_retry(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """APNs 400 BadDeviceToken deactivates the device immediately without retrying."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        mapped = _map_result(NotificationResult("", "400", "BadDeviceToken", None))
        sidecar, _ = _make_sidecar(repo, send_result=mapped, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        assert await repo.list_active_notification_devices_for_user(user) == []
        counts = await repo.count_deliveries_by_status()
        assert counts == {"unregistered": 1}

    @pytest.mark.asyncio
    async def test_400_device_token_not_for_topic_logs_error_and_keeps_device_active(
        self,
        repo: SQLAlchemyRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """APNs 400 DeviceTokenNotForTopic logs ERROR, fails delivery, and keeps device active."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        mapped = _map_result(NotificationResult("", "400", "DeviceTokenNotForTopic", None))
        sidecar, _ = _make_sidecar(repo, send_result=mapped, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        handler_id = logger.add(caplog.handler, format="{message}", level="ERROR")
        try:
            await sidecar._attempt_once(delivery_pid, device, event, _ts())
        finally:
            logger.remove(handler_id)

        active = await repo.list_active_notification_devices_for_user(user)
        assert [d["public_id"] for d in active] == [device_pid]
        assert await repo.list_queued_deliveries_all() == []
        assert await repo.count_deliveries_by_status() == {"failed": 1}
        async with repo.session() as s:
            delivery_row = (
                await s.execute(
                    select(AlertDelivery).where(
                        AlertDelivery.public_id == delivery_pid,
                        AlertDelivery.known_to == KNOWN_TO_MAX,
                    )
                )
            ).scalar_one()
        assert delivery_row.status == "failed"
        assert delivery_row.error_reason == "config_error:DeviceTokenNotForTopic"
        errors = [
            r
            for r in caplog.records
            if r.levelname == "ERROR" and "APNs configuration error" in r.getMessage()
        ]
        assert len(errors) == 1
        assert "DeviceTokenNotForTopic" in errors[0].getMessage()
        assert device_pid in errors[0].getMessage()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "raw_description",
        [
            "BadTopic",
            "MissingDeviceToken",
            "",
            None,
            "<html>not-json</html>",
        ],
    )
    async def test_400_other_reasons_leave_device_active_and_schedule_retry(
        self,
        repo: SQLAlchemyRepository,
        raw_description: str | None,
    ) -> None:
        """Non-unregistered APNs 400 reasons stay 'other', keep device active, and retry."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        mapped = _map_result(NotificationResult("", "400", raw_description, None))
        assert mapped.status == "other"
        sidecar, _ = _make_sidecar(repo, send_result=mapped, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        active = await repo.list_active_notification_devices_for_user(user)
        assert [d["public_id"] for d in active] == [device_pid]
        queued = await repo.list_queued_deliveries_all()
        assert len(queued) == 1
        assert queued[0]["status"] == "queued"
        assert queued[0]["attempt_count"] == 1
        assert await repo.count_deliveries_by_status() == {"queued": 1}

    @pytest.mark.asyncio
    async def test_410_path_writes_inactive_successor_row(self, repo: SQLAlchemyRepository) -> None:
        """Regression: 410 writes a tombstone successor, not a gap."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        unreg = ApnsSendResult(
            status_code=410, status="unregistered", apns_id="", description="BadDeviceToken"
        )
        sidecar, _ = _make_sidecar(repo, send_result=unreg, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        async with repo.session() as s:
            rows = (
                (
                    await s.execute(
                        select(NotificationDevice).where(NotificationDevice.user_public_id == user)
                    )
                )
                .scalars()
                .all()
            )
        assert len(rows) == 2
        successor = [r for r in rows if r.known_to == KNOWN_TO_MAX]
        assert len(successor) == 1
        assert successor[0].token_status == "unregistered"

    @pytest.mark.asyncio
    async def test_server_error_schedules_retry(self, repo: SQLAlchemyRepository) -> None:
        """500 on first attempt leaves delivery queued with ``next_attempt_at``."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        err = ApnsSendResult(status_code=500, status="server_error", apns_id="", description="")
        sidecar, _ = _make_sidecar(repo, send_result=err, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        queued = await repo.list_queued_deliveries_all()
        assert len(queued) == 1
        assert queued[0]["status"] == "queued"
        assert queued[0]["next_attempt_at"] is not None
        assert queued[0]["attempt_count"] == 1

    @pytest.mark.asyncio
    async def test_third_server_error_gives_up(self, repo: SQLAlchemyRepository) -> None:
        """Three consecutive server_errors transition to ``failed``."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        err = ApnsSendResult(status_code=500, status="server_error", apns_id="", description="")
        sidecar, _ = _make_sidecar(repo, send_result=err, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())
        await sidecar._attempt_once(delivery_pid, device, event, _ts())
        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        queued = await repo.list_queued_deliveries_all()
        assert queued == []

    @pytest.mark.asyncio
    async def test_send_exception_schedules_retry(self, repo: SQLAlchemyRepository) -> None:
        """ApnsClientPool.send raising is mapped to a non-terminal retry."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, _ = _make_sidecar(
            repo, send_result=RuntimeError("connection reset"), clock=lambda: _ts()
        )
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        queued = await repo.list_queued_deliveries_all()
        assert len(queued) == 1
        error_reason = queued[0]["error_reason"]
        assert error_reason is not None
        assert "connection reset" in error_reason

    @pytest.mark.asyncio
    async def test_retry_exhaustion_logs_warning(
        self,
        repo: SQLAlchemyRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Retry exhaust emits ``logger.warning`` before terminal mark."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        err = ApnsSendResult(status_code=500, status="server_error", apns_id="", description="")
        sidecar, _ = _make_sidecar(repo, send_result=err, clock=lambda: _ts())
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            await sidecar._attempt_once(delivery_pid, device, event, _ts())
            await sidecar._attempt_once(delivery_pid, device, event, _ts())
            await sidecar._attempt_once(delivery_pid, device, event, _ts())
        finally:
            logger.remove(handler_id)

        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        exhaustion = [
            r for r in warnings if "alert delivery failed after retries" in r.getMessage()
        ]
        assert len(exhaustion) == 1
        assert delivery_pid in exhaustion[0].getMessage()
        assert "attempts=3" in exhaustion[0].getMessage()


class TestDrainOutbox:
    """``_drain_outbox`` picks up queued deliveries on startup."""

    @pytest.mark.asyncio
    async def test_drain_retries_queued_deliveries(self, repo: SQLAlchemyRepository) -> None:
        """A queued row that was never attempted gets one fresh attempt on drain."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(5))

        await sidecar._drain_outbox(_ts(5))

        queued = await repo.list_queued_deliveries_all()
        assert queued == []
        apns.send.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("unregister", "final_status"),
        [(False, "cancelled_scope"), (True, "unregistered")],
        ids=["opt-out", "device-removed"],
    )
    async def test_drain_rechecks_policy_after_previous_send(
        self, repo: SQLAlchemyRepository, unregister: bool, final_status: str
    ) -> None:
        """Read current policy for the next queued APNs delivery.

        Given: Two ordered deliveries for active devices allowed to receive alerts.
        When: The first APNs call changes the second device's preference or registration.
        Then: Only the first push is sent and the second row terminates without an attempt.
        """
        first_user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        second_user = "019dbb34-f439-77bd-afa8-ee5321d60308"
        for user in (first_user, second_user):
            await _seed_user(repo, user)
        first_device = await _seed_device(repo, first_user)
        second_device = await _seed_device(repo, second_user, device_token="b" * 64)
        first_event = await _seed_alert_event(repo, first_user)
        second_event = await _seed_alert_event(repo, second_user)
        first_pid = await _seed_queued_delivery(
            repo,
            event_public_id=first_event["public_id"],
            device_public_id=first_device,
            user_public_id=first_user,
        )
        second_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(1),
                alert_event_public_id=second_event["public_id"],
                device_public_id=second_device,
                user_public_id=second_user,
                status="queued",
                created_at=_ts(1),
            )
        )
        drain_at = _ts(2)
        sidecar, apns = _make_sidecar(repo, clock=lambda: drain_at)

        async def send_then_update_policy(**kwargs: object) -> ApnsSendResult:
            """Record a policy change while the first provider request is in flight."""
            if kwargs["device_token"] == "a" * 64:
                if unregister:
                    await repo.deactivate_notification_device_scd2(
                        second_device,
                        reason="user_unregistered",
                        timestamp=drain_at,
                        session_id="policy-change",
                        sequence_id=1,
                    )
                else:
                    await repo.upsert_device_alert_pref(
                        DeviceAlertPrefUpsertRow(
                            session_id="policy-change",
                            sequence_id=1,
                            timestamp=drain_at,
                            device_public_id=second_device,
                            alert_type="order_fill_full",
                            enabled=False,
                        )
                    )
            return ApnsSendResult(
                status_code=200, status="success", apns_id="apns-id", description=""
            )

        apns.send = AsyncMock(side_effect=send_then_update_policy)

        await sidecar._drain_outbox(drain_at)

        apns.send.assert_awaited_once()
        assert apns.send.await_args.kwargs["device_token"] == "a" * 64
        first = await repo.get_delivery_by_public_id(first_pid)
        second = await repo.get_delivery_by_public_id(second_pid)
        assert first is not None and first["status"] == "sent"
        assert second is not None and second["status"] == final_status
        assert second["attempt_count"] == 0
        assert second["error_reason"] == (None if unregister else "routing_suppressed")

    @pytest.mark.asyncio
    async def test_drain_skips_queued_when_device_gone(self, repo: SQLAlchemyRepository) -> None:
        """Queued delivery whose device was later deactivated is marked unregistered."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        await repo.deactivate_notification_device_scd2(
            device_pid,
            reason="user_unregistered",
            timestamp=_ts(1),
            session_id="close",
            sequence_id=42,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(2))

        await sidecar._drain_outbox(_ts(2))

        queued = await repo.list_queued_deliveries_all()
        assert queued == []
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_drain_marks_delivery_failed_when_event_missing(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Queued delivery referencing a non-existent alert_event → failed."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        await _seed_queued_delivery(
            repo,
            event_public_id="nonexistent-event-pid",
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts())

        await sidecar._drain_outbox(_ts())

        queued = await repo.list_queued_deliveries_all()
        assert queued == []
        apns.send.assert_not_awaited()


class TestAttemptOnQueuedRowNoCache:
    """``_attempt_on_queued_row`` falls back to per-row repo lookups when caches are absent."""

    @pytest.mark.asyncio
    async def test_per_row_device_lookup_without_batch_cache(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Look up a registered device for a standalone delivery.

        Given: A queued delivery for a registered user and device.
        When: ``_attempt_on_queued_row`` is invoked without a surrounding batch.
        Then: The device is read from the repository and APNs is invoked once.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(5))
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(5))

        apns.send.assert_awaited_once()


class TestRetryLoopLifecycle:
    """``_process_retry_queue_loop`` obeys the stop event."""

    @pytest.mark.asyncio
    async def test_pre_set_stop_event_exits_without_polling_retry_queue(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A loop started after ``stop()`` exits before its first retry SELECT."""
        sidecar, _ = _make_sidecar(repo)
        list_ready = AsyncMock(return_value=[])
        monkeypatch.setattr(repo, "list_deliveries_ready_for_retry", list_ready)

        await sidecar.stop()
        await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=0.5)

        list_ready.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stop_event_breaks_loop(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Setting ``_stop_event`` terminates the loop on the next tick."""
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.05)
        task = asyncio.create_task(sidecar._process_retry_queue_loop())
        await asyncio.sleep(0.02)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_transient_database_outage_retries_on_next_tick(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep the retry loop alive across a transient PostgreSQL restart.

        Given: The first ``list_deliveries_ready_for_retry`` poll fails with
            ``ConnectionRefusedError`` and the second succeeds.
        When: ``_process_retry_queue_loop`` runs across two ticks.
        Then: The loop survives the outage, polls again, and stops cleanly once
            the stop event is set.
        """
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)
        recovered = asyncio.Event()
        calls = 0

        async def _flaky_list(_now: datetime) -> list[AlertDeliveryRow]:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionRefusedError("postgres restarting")
            recovered.set()
            return []

        monkeypatch.setattr(repo, "list_deliveries_ready_for_retry", _flaky_list)
        task = asyncio.create_task(sidecar._process_retry_queue_loop())
        await asyncio.wait_for(recovered.wait(), timeout=2.0)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)
        assert calls >= 2

    @pytest.mark.asyncio
    async def test_non_outage_error_still_propagates_from_retry_loop(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Do not swallow non-outage programming errors inside the retry loop.

        Given: ``list_deliveries_ready_for_retry`` raises a non-outage
            ``RuntimeError``.
        When: ``_process_retry_queue_loop`` runs one tick.
        Then: The error propagates instead of being deferred as a database outage.
        """
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)
        monkeypatch.setattr(
            repo,
            "list_deliveries_ready_for_retry",
            AsyncMock(side_effect=RuntimeError("unexpected defect")),
        )
        with pytest.raises(RuntimeError, match="unexpected defect"):
            await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=2.0)


class TestPersistOutageRetry:
    """``_persist_and_fanout_row`` survives short PostgreSQL outages without duplicating rows."""

    @staticmethod
    def _alert_row() -> AlertEventInsertRow:
        return AlertEventInsertRow(
            session_id="sess-outage",
            sequence_id=1,
            timestamp=datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
            user_public_id="00000000-0000-7000-8000-000000000001",
            alert_type="order_fill_full",
            priority="high",
            title="Filled",
            body="Order filled",
        )

    @pytest.mark.asyncio
    async def test_transient_outage_retries_with_pinned_public_id_and_saves(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Retry an ordinary alert insert after a transient outage using one stable public_id.

        Given: The first ``_insert_alert_event`` attempt fails with
            ``ConnectionRefusedError``, ``get_alert_event_by_public_id`` confirms
            nothing committed, and the second attempt succeeds.
        When: ``_persist_and_fanout_row`` runs.
        Then: Both attempts carry the same pinned ``public_id`` and fanout completes.
        """
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        seen_pids: list[str | None] = []
        now = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)

        async def _flaky_insert(
            row: AlertEventInsertRow,
            _now: datetime,
        ) -> tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]]:
            seen_pids.append(row.get("public_id"))
            if len(seen_pids) == 1:
                raise ConnectionRefusedError("postgres restarting")
            pid = row["public_id"]
            assert isinstance(pid, str)
            return pid, [], []

        lookup = AsyncMock(side_effect=[None, {"public_id": "saved"}])
        monkeypatch.setattr(sidecar, "_insert_alert_event", _flaky_insert)
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", lookup)
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", AsyncMock())

        await sidecar._persist_and_fanout_row(self._alert_row(), now)

        assert len(seen_pids) == 2
        assert seen_pids[0] is not None
        assert seen_pids[0] == seen_pids[1]

    @pytest.mark.asyncio
    async def test_ambiguous_disconnect_after_commit_does_not_duplicate_insert(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Skip re-inserting when the pinned public_id already committed before disconnect.

        Given: The first ``_insert_alert_event`` raises ``ConnectionRefusedError``
            after committing, and the pre-retry lookup finds that ``public_id``.
        When: ``_persist_and_fanout_row`` retries.
        Then: ``_insert_alert_event`` is called only once and no duplicate is created.
        """
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        insert = AsyncMock(side_effect=ConnectionRefusedError("dropped after commit"))
        monkeypatch.setattr(sidecar, "_insert_alert_event", insert)
        row = self._alert_row()
        monkeypatch.setattr(
            repo,
            "get_alert_event_by_public_id",
            AsyncMock(
                return_value={
                    "public_id": "already-there",
                    "user_public_id": row["user_public_id"],
                    "alert_type": row["alert_type"],
                }
            ),
        )

        await sidecar._persist_and_fanout_row(row, datetime(2026, 12, 27, 13, 0, tzinfo=UTC))

        insert.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_prolonged_outage_exhausts_retries_without_crashing_sidecar(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Return cleanly after exhausting retries during a prolonged outage."""
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
        )
        insert = AsyncMock(side_effect=ConnectionRefusedError("still down"))
        monkeypatch.setattr(sidecar, "_insert_alert_event", insert)
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", AsyncMock(return_value=None))

        await sidecar._persist_and_fanout_row(
            self._alert_row(), datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
        )

        assert insert.await_count == 3

    @pytest.mark.asyncio
    async def test_non_outage_insert_error_still_propagates(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Propagate non-outage programming errors instead of retrying or dropping."""
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event",
            AsyncMock(side_effect=RuntimeError("schema defect")),
        )

        with pytest.raises(RuntimeError, match="schema defect"):
            await sidecar._persist_and_fanout_row(
                self._alert_row(), datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
            )

    @pytest.mark.asyncio
    async def test_toctou_commit_between_lookup_and_retry_resolves_pinned_integrity_error(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Resolve a matching IntegrityError when the first commit lands after lookup.

        Given: Attempt 1 raises ``ConnectionRefusedError`` without returning, the
            pre-retry lookup returns ``None``, and the original row commits right
            before attempt 2 inserts into real SQLite with the same ``public_id``.
        When: ``_persist_and_fanout_row`` retries.
        Then: The matching ``IntegrityError`` is treated as already committed and
            no exception escapes (exactly one row exists).
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        now = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
        row = self._alert_row()
        row["user_public_id"] = user
        real_insert = sidecar._insert_alert_event
        real_lookup = repo.get_alert_event_by_public_id
        calls = 0

        async def _reset_then_real_insert(
            pinned: AlertEventInsertRow, ts: datetime
        ) -> tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionRefusedError("reset after send")
            await real_insert(pinned, ts)
            return await real_insert(pinned, ts)

        lookup_calls = 0

        async def _stale_first_lookup(pid: str) -> AlertEventRow | None:
            nonlocal lookup_calls
            lookup_calls += 1
            if lookup_calls == 1:
                return None
            return await real_lookup(pid)

        monkeypatch.setattr(sidecar, "_insert_alert_event", _reset_then_real_insert)
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", _stale_first_lookup)

        await sidecar._persist_and_fanout_row(row, now)

        assert calls == 2
        async with repo.session() as session:
            assert len((await session.scalars(select(AlertEvent))).all()) == 1

    @pytest.mark.asyncio
    async def test_unrelated_integrity_error_still_propagates(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep unrelated IntegrityError failures visible instead of suppressing them."""
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event",
            AsyncMock(side_effect=IntegrityError("stmt", {}, Exception("other unique"))),
        )
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", AsyncMock(return_value=None))

        with pytest.raises(IntegrityError):
            await sidecar._persist_and_fanout_row(
                self._alert_row(), datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
            )

    @pytest.mark.asyncio
    async def test_post_commit_provider_admission_outage_leaves_queued_delivery(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Defer FCM and APNs initial attempts when DB drops after alert commit.

        Given: An alert event and its queued deliveries have already committed.
        When: Post-commit FCM ``get_delivery_by_public_id`` and APNs admission
            both hit ``ConnectionRefusedError``.
        Then: ``_persist_and_fanout_row`` completes cleanly without crashing the
            receive loop, leaving queued rows for the retry loop.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo)
        real_fcm = FcmDeliveryService(repo, MagicMock(), SequenceTracker(), MagicMock())
        sidecar._android = real_fcm
        fcm_row = AlertDeliveryInsertRow(
            public_id="019dbb34-f439-77bd-afa8-ee5321d60399",
            session_id="t",
            sequence_id=9,
            timestamp=_ts(),
            alert_event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
            status="queued",
            created_at=_ts(),
        )
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event_with_outage_retry",
            AsyncMock(return_value=(event["public_id"], [(device, delivery_pid)], [fcm_row])),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", AsyncMock())
        monkeypatch.setattr(
            repo,
            "get_delivery_by_public_id",
            AsyncMock(side_effect=ConnectionRefusedError("postgres down on fcm")),
        )
        monkeypatch.setattr(
            sidecar,
            "_charge_delivery_attempt",
            AsyncMock(side_effect=ConnectionRefusedError("postgres down on apns charge")),
        )
        monkeypatch.setattr(
            sidecar,
            "_cancel_if_scope_revoked",
            AsyncMock(return_value=False),
        )
        monkeypatch.setattr(
            repo,
            "get_default_languages_for_users",
            AsyncMock(return_value={user: "en"}),
        )

        await sidecar._persist_and_fanout_row(self._alert_row(), _ts())

        apns.send.assert_not_awaited()
        assert delivery_pid not in sidecar._apns_in_flight

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["apply_result", "handle_exception"])
    async def test_post_send_apns_outcome_outage_defers_without_crashing(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, path: str
    ) -> None:
        """Keep the receive worker alive when DB drops right after an APNs send.

        Given: A committed alert and queued APNs delivery with a live clock.
        When: ``apns.send`` succeeds (or raises a network error) and persisting
            the outcome hits ``ConnectionRefusedError``.
        Then: ``_persist_and_fanout_row`` catches the classified outage, clears
            ``_apns_in_flight``, and leaves the row for the retry loop.
        """
        now = datetime.now(UTC)
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(
            repo,
            send_result=MaxAttemptsExceeded() if path == "handle_exception" else None,
            clock=lambda: now,
        )
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event_with_outage_retry",
            AsyncMock(return_value=(event["public_id"], [(device, delivery_pid)], [])),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", AsyncMock())
        monkeypatch.setattr(
            sidecar,
            "_cancel_if_scope_revoked",
            AsyncMock(return_value=False),
        )
        monkeypatch.setattr(
            repo,
            "get_default_languages_for_users",
            AsyncMock(return_value={user: "en"}),
        )
        target_attr = "_handle_send_exception" if path == "handle_exception" else "_apply_result"
        monkeypatch.setattr(
            sidecar,
            target_attr,
            AsyncMock(side_effect=ConnectionRefusedError("postgres dropped after send")),
        )

        await sidecar._persist_and_fanout_row(self._alert_row(), now)

        apns.send.assert_awaited_once()
        assert delivery_pid not in sidecar._apns_in_flight

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stage", ["admitted", "apply"])
    async def test_fcm_admitted_and_apply_outage_defer_without_crashing(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, stage: str
    ) -> None:
        """Keep the receive worker alive when DB drops during FCM re-check or apply."""
        now = datetime.now(UTC)
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=9,
                timestamp=now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=0,
                created_at=now,
                expires_at=now + timedelta(hours=24),
            )
        )
        fcm_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert fcm_row is not None
        sender = MagicMock()

        async def _send_calling_admitted(
            _fid: str, _hint: object, admitted: Callable[[], Awaitable[object]]
        ) -> object:
            await admitted()
            return object()

        sender.send = AsyncMock(side_effect=_send_calling_admitted)
        real_fcm = FcmDeliveryService(repo, sender, SequenceTracker(), MagicMock())
        monkeypatch.setattr(real_fcm, "_admitted", AsyncMock(return_value=True))
        monkeypatch.setattr(repo, "begin_delivery_attempt", AsyncMock(return_value=1))
        fake_target = MagicMock(
            firebase_installation_id="fid-1", android_preview_key_encrypted=None
        )
        monkeypatch.setattr(
            "snapper.application.notify.fcm_delivery.AndroidDeviceStore.delivery_target",
            AsyncMock(return_value=fake_target),
        )
        if stage == "admitted":
            real_get = repo.get_delivery_by_public_id
            calls = 0

            async def _drop_on_recheck(pid: str) -> AlertDeliveryRow | None:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise ConnectionRefusedError("postgres dropped during admitted")
                return await real_get(pid)

            monkeypatch.setattr(repo, "get_delivery_by_public_id", _drop_on_recheck)
        else:
            monkeypatch.setattr(
                real_fcm,
                "_apply",
                AsyncMock(side_effect=ConnectionRefusedError("postgres dropped after fcm send")),
            )

        sidecar, _ = _make_sidecar(repo, clock=lambda: now)
        sidecar._android = real_fcm
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event_with_outage_retry",
            AsyncMock(return_value=(event["public_id"], [], [fcm_row])),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", AsyncMock())

        await sidecar._persist_and_fanout_row(self._alert_row(), now)

        sender.send.assert_awaited_once()

    def test_dispatch_retry_budget_covers_database_restart(self) -> None:
        """Keep total dispatch outage backoff at least 60 seconds for PG restarts."""
        assert sum(_DISPATCH_OUTAGE_RETRY_DELAYS_S) >= 60.0

    @pytest.mark.asyncio
    async def test_dispatch_retries_rule_evaluate_outage_without_repeating_siblings(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Retry only the rule whose ``evaluate`` hit a transient database outage.

        Given: Two rules subscribed to ``orders.events.``, where the first
            raises ``ConnectionRefusedError`` once before returning an alert
            and the second succeeds on its first evaluation.
        When: ``_dispatch`` handles one frame.
        Then: Rule 1 is evaluated twice, rule 2 is evaluated once, and both
            alert rows are forwarded to persistence.
        """
        flaky_calls = 0
        sibling_calls = 0
        row_one = self._alert_row()
        row_two = self._alert_row()
        row_two["alert_type"] = "order_rejected"

        class _FlakyRule(AlertRule):
            alert_type = "order_fill_full"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "flaky"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal flaky_calls
                flaky_calls += 1
                if flaky_calls == 1:
                    raise ConnectionRefusedError("postgres restarting")
                return [row_one]

        class _SiblingRule(AlertRule):
            alert_type = "order_rejected"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "sibling"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal sibling_calls
                sibling_calls += 1
                return [row_two]

        registry = RuleRegistry()
        registry.register(_FlakyRule())
        registry.register(_SiblingRule())
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        persist = AsyncMock()
        monkeypatch.setattr(sidecar, "_persist_and_fanout_row", persist)

        await sidecar._dispatch(
            "orders.events.kraken.BTC-USD.executed",
            b"{}",
            datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
        )

        assert flaky_calls == 2
        assert sibling_calls == 1
        assert persist.await_count == 2

    @pytest.mark.asyncio
    async def test_dispatch_does_not_retry_non_outage_evaluate_error(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep single-attempt warning behavior for non-outage rule errors."""
        calls = 0

        class _BrokenRule(AlertRule):
            alert_type = "order_fill_full"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "broken"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal calls
                calls += 1
                raise RuntimeError("rule bug")

        registry = RuleRegistry()
        registry.register(_BrokenRule())
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )

        await sidecar._dispatch(
            "orders.events.kraken.BTC-USD.executed",
            b"{}",
            datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
        )

        assert calls == 1

    @pytest.mark.asyncio
    async def test_dispatch_exhausts_rule_evaluate_outage_without_poisoning_siblings(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Drop one rule after exhausting outage retries while sibling rules still run."""
        flaky_calls = 0
        sibling_calls = 0

        class _DownRule(AlertRule):
            alert_type = "order_fill_full"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "down"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal flaky_calls
                flaky_calls += 1
                raise ConnectionRefusedError("still down")

        class _OkRule(AlertRule):
            alert_type = "order_rejected"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "ok"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal sibling_calls
                sibling_calls += 1
                return []

        registry = RuleRegistry()
        registry.register(_DownRule())
        registry.register(_OkRule())
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
        )

        await sidecar._dispatch(
            "orders.events.kraken.BTC-USD.executed",
            b"{}",
            datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
        )

        assert flaky_calls == 3
        assert sibling_calls == 1

    @staticmethod
    def _warning_frame(now: datetime, code: str | None = None) -> bytes:
        """Build a WARNING heartbeat frame for ``CriticalSystemErrorRule``."""
        meta: JsonObject = {"degraded_code": code} if code is not None else {}
        return (
            HeartbeatData(
                session_id="s1",
                sequence_id=1,
                public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
                timestamp=now,
                component="executor.kraken",
                sequence=1,
                status="warning",
                lag_ms=0,
                meta=meta,
            )
            .to_json()
            .encode("utf-8")
        )

    @pytest.mark.asyncio
    async def test_dispatch_exhausted_persistence_rechecks_next_heartbeat(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Allow the next eligible WARNING to persist after all insert retries fail.

        Given: Real ``_dispatch`` with ``CriticalSystemErrorRule`` and one
            seeded recipient where all alert inserts fail at ``t=2s``.
        When: Persistence recovers and another WARNING arrives at ``t=12s``
            and again at ``t=20s``.
        Then: ``t=12s`` saves the event immediately without 24h suppression,
            and ``t=20s`` stays suppressed at one stored row.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        monkeypatch.setattr(repo, "list_users_with_permission", AsyncMock(return_value=[user]))
        rule = CriticalSystemErrorRule()
        registry = RuleRegistry()
        registry.register(rule)
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
        )
        real_insert = sidecar._insert_alert_event
        fail_inserts = True
        insert_calls = 0

        async def _flaky_insert(
            pinned: AlertEventInsertRow, ts: datetime
        ) -> (
            tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None
        ):
            nonlocal insert_calls
            insert_calls += 1
            if fail_inserts:
                raise ConnectionRefusedError("postgres down")
            return await real_insert(pinned, ts)

        monkeypatch.setattr(sidecar, "_insert_alert_event", _flaky_insert)
        topic = "system.heartbeats.executor.kraken"
        base = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
        for offset in (0, 1, 2):
            ts = base + timedelta(seconds=offset)
            await sidecar._dispatch(topic, self._warning_frame(ts), ts)
        assert insert_calls == 3
        async with repo.session() as session:
            assert (await session.scalars(select(AlertEvent))).all() == []

        fail_inserts = False
        await sidecar._dispatch(
            topic, self._warning_frame(base + timedelta(seconds=12)), base + timedelta(seconds=12)
        )
        assert insert_calls == 4
        await sidecar._dispatch(
            topic, self._warning_frame(base + timedelta(seconds=20)), base + timedelta(seconds=20)
        )
        assert insert_calls == 4
        async with repo.session() as session:
            rows = (await session.scalars(select(AlertEvent))).all()
        assert len(rows) == 1
        assert rows[0].user_public_id == user

    @pytest.mark.asyncio
    async def test_dispatch_partial_exhaustion_retries_only_missing_recipient(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Retry only the recipient whose insert exhausted without duplicating saved pages.

        Given: Two recipients where the first alert insert commits and the
            second exhausts all outage retries at ``t=2s``.
        When: Persistence recovers and another WARNING arrives at ``t=12s``.
        Then: The saved recipient is skipped via durable dedup and only the
            missing recipient receives a row.
        """
        user_a = "019dbb34-f439-77bd-afa8-ee5321d60307"
        user_b = "019dbb34-f439-77bd-afa8-ee5321d60308"
        await _seed_user(repo, user_a)
        await _seed_user(repo, user_b)
        monkeypatch.setattr(
            repo, "list_users_with_permission", AsyncMock(return_value=[user_a, user_b])
        )
        rule = CriticalSystemErrorRule()
        registry = RuleRegistry()
        registry.register(rule)
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
        )
        real_insert = sidecar._insert_alert_event
        fail_user_b = True

        async def _partial_insert(
            pinned: AlertEventInsertRow, ts: datetime
        ) -> (
            tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None
        ):
            if fail_user_b and pinned["user_public_id"] == user_b:
                raise ConnectionRefusedError("postgres dropped for user_b")
            return await real_insert(pinned, ts)

        monkeypatch.setattr(sidecar, "_insert_alert_event", _partial_insert)
        topic = "system.heartbeats.executor.kraken"
        base = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
        for offset in (0, 1, 2):
            ts = base + timedelta(seconds=offset)
            await sidecar._dispatch(topic, self._warning_frame(ts), ts)

        async with repo.session() as session:
            after_partial = (await session.scalars(select(AlertEvent))).all()
        assert [row.user_public_id for row in after_partial] == [user_a]

        fail_user_b = False
        await sidecar._dispatch(
            topic, self._warning_frame(base + timedelta(seconds=12)), base + timedelta(seconds=12)
        )
        async with repo.session() as session:
            rows = (await session.scalars(select(AlertEvent))).all()
        assert sorted(row.user_public_id for row in rows) == [user_a, user_b]

    @pytest.mark.asyncio
    async def test_dispatch_ambiguous_commit_keeps_suppression_without_duplicate(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep suppression active when a prior attempt committed before disconnecting.

        Given: Real ``_dispatch`` with ``CriticalSystemErrorRule`` where the
            insert commits the alert row then raises ``ConnectionRefusedError``.
        When: The pre-retry lookup confirms the committed row and another
            WARNING arrives at ``t=12s``.
        Then: ``_last_fired`` stays set, zero duplicate inserts run, and only
            one alert row exists.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        monkeypatch.setattr(repo, "list_users_with_permission", AsyncMock(return_value=[user]))
        rule = CriticalSystemErrorRule()
        registry = RuleRegistry()
        registry.register(rule)
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0, 0.0)
        )
        real_insert = sidecar._insert_alert_event
        insert_calls = 0

        async def _commit_then_drop(
            pinned: AlertEventInsertRow, ts: datetime
        ) -> (
            tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None
        ):
            nonlocal insert_calls
            insert_calls += 1
            await real_insert(pinned, ts)
            raise ConnectionRefusedError("dropped after commit")

        monkeypatch.setattr(sidecar, "_insert_alert_event", _commit_then_drop)
        topic = "system.heartbeats.executor.kraken"
        base = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
        for offset in (0, 1, 2):
            ts = base + timedelta(seconds=offset)
            await sidecar._dispatch(topic, self._warning_frame(ts), ts)

        await sidecar._dispatch(
            topic, self._warning_frame(base + timedelta(seconds=12)), base + timedelta(seconds=12)
        )
        assert insert_calls == 1
        async with repo.session() as session:
            rows = (await session.scalars(select(AlertEvent))).all()
        assert len(rows) == 1

    @pytest.mark.asyncio
    async def test_dispatch_stop_during_retry_and_dedup_hit_statuses(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Distinguish shutdown during backoff from durable dedup hits.

        Given: A rule whose first row hits a durable dedup skip (``None``) and
            a second row stops during outage retry backoff.
        When: ``_dispatch`` processes both rows.
        Then: Only the stopped row triggers ``on_alert_persist_exhausted``.
        """
        exhausted_rows: list[str] = []

        class _TrackingRule(AlertRule):
            alert_type = "order_fill_full"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "track"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                return [
                    cast(AlertEventInsertRow, {"public_id": "row-dedup", "alert_type": "a"}),
                    cast(AlertEventInsertRow, {"public_id": "row-stop", "alert_type": "b"}),
                ]

            def on_alert_persist_exhausted(
                self,
                alert_row: AlertEventInsertRow,
                _now: datetime,
            ) -> None:
                super().on_alert_persist_exhausted(alert_row, _now)
                exhausted_rows.append(str(alert_row.get("public_id")))

        registry = RuleRegistry()
        registry.register(_TrackingRule())
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )

        async def _fake_insert(
            pinned: AlertEventInsertRow, _ts: datetime
        ) -> (
            tuple[str, list[tuple[NotificationDeviceRow, str]], list[AlertDeliveryInsertRow]] | None
        ):
            if pinned.get("public_id") == "row-dedup":
                return None
            raise ConnectionRefusedError("down before stop")

        monkeypatch.setattr(sidecar, "_insert_alert_event", _fake_insert)
        monkeypatch.setattr(sidecar, "_wait_outage_retry_delay", AsyncMock(return_value=False))

        await sidecar._dispatch(
            "orders.events.kraken.BTC-USD.executed",
            b"{}",
            datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
        )
        assert exhausted_rows == ["row-stop"]

    @pytest.mark.asyncio
    async def test_post_commit_read_back_outage_skips_fanout_without_crashing(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Skip live frame and push fanout when post-commit read-back hits an outage.

        Given: An alert insert that already committed.
        When: ``get_alert_event_by_public_id`` raises ``ConnectionRefusedError``.
        Then: ``_persist_and_fanout_row`` returns cleanly without publishing a live frame.
        """
        sidecar, _ = _make_sidecar(repo)
        publish = AsyncMock()
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event_with_outage_retry",
            AsyncMock(return_value=("019dbb34-f439-77bd-afa8-ee5321d60307", [], [])),
        )
        monkeypatch.setattr(
            repo,
            "get_alert_event_by_public_id",
            AsyncMock(side_effect=ConnectionRefusedError("postgres down on read-back")),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", publish)

        await sidecar._persist_and_fanout_row(self._alert_row(), _ts())

        publish.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_post_commit_language_lookup_outage_keeps_live_frame_and_skips_apns(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Emit the live frame and defer APNs when language lookup hits an outage.

        Given: A committed alert with one routed APNs device.
        When: ``get_default_languages_for_users`` raises ``ConnectionRefusedError``.
        Then: The live WebSocket frame is still emitted and ``apns.send`` is skipped.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        event = await _seed_alert_event(repo, user)
        sidecar, apns = _make_sidecar(repo)
        publish = AsyncMock()
        monkeypatch.setattr(
            sidecar,
            "_insert_alert_event_with_outage_retry",
            AsyncMock(return_value=(event["public_id"], [(device, device_pid)], [])),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", publish)
        monkeypatch.setattr(
            repo,
            "get_default_languages_for_users",
            AsyncMock(side_effect=ConnectionRefusedError("postgres down on languages")),
        )

        await sidecar._persist_and_fanout_row(self._alert_row(), _ts())

        publish.assert_awaited_once()
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_dispatch_rule_evaluate_stop_during_retry_drops_cleanly(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Stop retrying ``rule.evaluate`` immediately when shutdown is signaled.

        Given: A rule whose ``evaluate`` raises ``ConnectionRefusedError``.
        When: ``_wait_outage_retry_delay`` returns ``False``.
        Then: ``_dispatch`` stops after the first attempt without crashing.
        """
        calls = 0

        class _OutageRule(AlertRule):
            alert_type = "order_fill_full"
            subscribe_topic_prefixes = ("orders.events.",)
            priority = "high"
            is_safety_critical = False
            thread_key_prefix = "stop"
            suppression_window_seconds = 0

            async def evaluate(
                self,
                _topic: str,
                _payload: bytes,
                _repo: Repository,
                _now: datetime,
            ) -> list[AlertEventInsertRow]:
                nonlocal calls
                calls += 1
                raise ConnectionRefusedError("postgres down on evaluate")

        registry = RuleRegistry()
        registry.register(_OutageRule())
        sidecar, _ = _make_sidecar(repo, registry=registry)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", (0.0,)
        )
        monkeypatch.setattr(sidecar, "_wait_outage_retry_delay", AsyncMock(return_value=False))

        await sidecar._dispatch(
            "orders.events.kraken.BTC-USD.executed",
            b"{}",
            datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
        )

        assert calls == 1

    @pytest.mark.asyncio
    async def test_dispatch_unmatched_fill_logs_when_persist_raises(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Catch and log persistence errors while dispatching unmatched-fill notices.

        Given: A valid unmatched-fill notice producing one alert row.
        When: ``_persist_and_fanout_row`` raises ``RuntimeError``.
        Then: ``_dispatch_unmatched_fill`` logs a warning and returns cleanly.
        """
        sidecar, _ = _make_sidecar(repo)
        monkeypatch.setattr(
            "snapper.application.notify.sidecar.UnmatchedFillPage.model_validate_json",
            lambda _payload: MagicMock(),
        )
        monkeypatch.setattr(
            "snapper.application.notify.sidecar.build_unmatched_fill_alert_rows",
            AsyncMock(return_value=[self._alert_row()]),
        )
        monkeypatch.setattr(
            sidecar,
            "_persist_and_fanout_row",
            AsyncMock(side_effect=RuntimeError("boom")),
        )

        await sidecar._dispatch_unmatched_fill(b"{}", _ts())


class TestSidecarStart:
    """``start`` subscribes every registry prefix + drains outbox + spawns retry loop."""

    @pytest.mark.asyncio
    async def test_start_with_pre_set_stop_event_skips_receive_loop(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sidecar stopped before start exits without opening a receive wait."""
        sidecar, _ = _make_sidecar(repo)

        async def _instant_retry_loop() -> None:
            """Complete immediately so start can reach its finally branch."""
            return None

        monkeypatch.setattr(sidecar, "_process_retry_queue_loop", _instant_retry_loop)
        sidecar._subscriber.recv_multipart = AsyncMock()

        await sidecar.stop()
        await asyncio.wait_for(sidecar.start(), timeout=1.0)

        sidecar._subscriber.recv_multipart.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_receive_loop_exits_when_stop_event_is_set_during_dispatch(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Receive loop exits cleanly at the loop guard once dispatch sets stop."""
        sidecar, _ = _make_sidecar(repo)
        dispatched: list[tuple[str, bytes]] = []

        async def _recv_once() -> tuple[str, bytes]:
            """Deliver one frame before stop is signalled during dispatch."""
            return ("trade.orders", b"{}")

        async def _dispatch_and_stop(topic: str, payload: bytes, _now: datetime) -> None:
            """Record the frame and signal stop so the while guard exits False."""
            dispatched.append((topic, payload))
            sidecar._stop_event.set()

        sidecar._subscriber.recv_multipart = AsyncMock(side_effect=_recv_once)
        monkeypatch.setattr(sidecar, "_dispatch", _dispatch_and_stop)

        await sidecar._receive_loop()

        assert dispatched == [("trade.orders", b"{}")]
        sidecar._subscriber.recv_multipart.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_start_and_stop_manage_injected_drift_recovery_scanner(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """The notify process owns the recovery scanner's full lifecycle."""
        scanner = MagicMock(spec=PortfolioDriftRecoveryScanner)
        started = asyncio.Event()

        async def start_scanner() -> None:
            """Signal that the injected scanner reached its start boundary."""
            started.set()

        scanner.start = AsyncMock(side_effect=start_scanner)
        scanner.stop = AsyncMock()
        sidecar, _ = _make_sidecar(
            repo,
            portfolio_drift_recovery_scanner=cast(PortfolioDriftRecoveryScanner, scanner),
        )

        async def _blocks_forever() -> tuple[str, bytes]:
            """Keep the receive loop alive until the test stops the process."""
            await asyncio.sleep(3600)
            return ("", b"")

        sidecar._subscriber.recv_multipart = _blocks_forever
        task = asyncio.create_task(sidecar.start())
        started_wait = asyncio.create_task(started.wait())
        try:
            done_start, _ = await asyncio.wait(
                {started_wait, task},
                timeout=5.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if task in done_start and not started.is_set():
                await task
                raise AssertionError(
                    f"Notify sidecar exited before scanner start: {sidecar.diagnostic_state()}"
                )
            if started_wait not in done_start:
                raise TimeoutError(
                    f"Notify sidecar scanner start exceeded 5s: "
                    f"owner={describe_sidecar_task(task)} {sidecar.diagnostic_state()}"
                )
            await sidecar.stop()
            done_stop, _ = await asyncio.wait({task}, timeout=5.0)
            if task not in done_stop:
                raise TimeoutError(
                    f"Notify sidecar owner stop exceeded 5s: "
                    f"owner={describe_sidecar_task(task)} {sidecar.diagnostic_state()}"
                )
            await task
        finally:
            started_wait.cancel()
            await asyncio.gather(started_wait, return_exceptions=True)
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        scanner.start.assert_awaited_once()
        assert scanner.stop.await_count >= 1

    @pytest.mark.asyncio
    async def test_live_halt_page_is_stored_by_the_running_sidecar(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stop from any source reaches the owner through the normal alert path.

        Given: A trigger that only committed the latch, and one recipient.
        When: The sidecar starts.
        Then: It stores one safety-critical alert and stops the scanner on exit.
        """
        async with repo.session() as session:
            await latch_live_halt(session, "Drawdown", LiveHaltActor("system", "dd", "system"))
            await session.commit()
        monkeypatch.setattr(
            live_halt_paging,
            "resolve_live_halt_recipients",
            AsyncMock(return_value={"user-1": None}),
        )
        sidecar, _ = _make_sidecar(repo)
        stored = asyncio.Event()
        persist = sidecar._live_halt_paging_scanner._emit_alert_row

        async def observed(row: AlertEventInsertRow, now: datetime) -> None:
            """Run the real persistence path and signal its completion."""
            await persist(row, now)
            stored.set()

        async def _blocks_forever() -> tuple[str, bytes]:
            """Keep the receive loop alive until the test stops the process."""
            await asyncio.sleep(3600)
            return ("", b"")

        monkeypatch.setattr(sidecar._live_halt_paging_scanner, "_emit_alert_row", observed)
        sidecar._subscriber.recv_multipart = _blocks_forever
        task = asyncio.create_task(sidecar.start())
        await asyncio.wait_for(stored.wait(), timeout=5.0)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)
        async with repo.session() as session:
            alert = (
                await session.scalars(
                    select(AlertEvent).where(AlertEvent.alert_type == "live_halt_latched")
                )
            ).one()
        assert alert.is_safety_critical and alert.user_public_id == "user-1"
        assert sidecar._live_halt_paging_scanner._loop_task is None

    @pytest.mark.asyncio
    async def test_start_subscribes_registry_prefixes(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every prefix from the registry reaches subscriber.subscribe."""
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id="u", topic_prefix="a.b."))
        reg.register(_NoopRule(topic_prefix="x.y."))
        sidecar, _ = _make_sidecar(repo, registry=reg)

        async def _never_ending_recv() -> tuple[str, bytes]:
            """Block until the sidecar's stop event fires."""
            await asyncio.sleep(5.0)
            return ("", b"")

        sidecar._subscriber.recv_multipart = _never_ending_recv
        task = asyncio.create_task(sidecar.start())
        await asyncio.sleep(0.05)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)

        subscribed_prefixes = {c.args[0] for c in sidecar._subscriber.subscribe.call_args_list}
        assert subscribed_prefixes == {
            "a.b.",
            "x.y.",
            "admin.scope_revoked",
            "admin.user_deactivated",
            "admin.membership_revoked",
            LIVE_WALLET_SAFETY_TOPIC,
            MARGIN_RESIDUAL_INCIDENT_TOPIC,
            RECOVERY_REFUSAL_TOPIC,
            UNMATCHED_FILL_TOPIC,
        }

    @pytest.mark.asyncio
    async def test_start_cancels_running_retry_task_on_exit(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``start()`` cancels the retry task in the finally branch if still running.

        Uses a custom ``_process_retry_queue_loop`` replacement that
        ignores the stop event so the task stays running when ``start()``
        exits; the ``if not done()`` branch in the finally block then
        cancels it. Without the override, the retry loop notices the
        stop event on its next tick and exits cleanly, taking the
        "already done" branch.
        """
        sidecar, _ = _make_sidecar(repo)
        cancelled = asyncio.Event()
        retry_running = asyncio.Event()

        async def _unstoppable_retry_loop() -> None:
            """Signal `retry_running`, then sleep indefinitely; only a direct task.cancel() ends us.

            Without the explicit ``retry_running.set()`` rendezvous, the
            assertion below is racy: ``start()`` does an ``await``-heavy
            outbox drain before ``create_task(_process_retry_queue_loop)``,
            so a fixed sleep in the test can return before the retry task
            has even been scheduled. If the test then calls ``stop()`` and
            the finally-block cancel() lands on a task that has not yet
            started its coroutine, the task transitions straight to
            cancelled without entering the ``try`` body — the
            ``CancelledError`` handler never fires and ``cancelled`` stays
            unset.
            """
            retry_running.set()
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                cancelled.set()
                raise

        monkeypatch.setattr(sidecar, "_process_retry_queue_loop", _unstoppable_retry_loop)

        async def _blocks_forever() -> tuple[str, bytes]:
            """Block so the main loop's asyncio.wait hands off to stop_task."""
            await asyncio.sleep(3600)
            return ("", b"")

        sidecar._subscriber.recv_multipart = _blocks_forever
        task = asyncio.create_task(sidecar.start())
        await asyncio.wait_for(retry_running.wait(), timeout=2.0)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)

        assert sidecar._retry_task is not None
        assert sidecar._retry_task.done()
        assert cancelled.is_set()

    @pytest.mark.asyncio
    async def test_start_consumes_received_frame_and_dispatches(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A frame that arrives through recv_multipart is routed via the dispatcher."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        received = asyncio.Event()
        dispatched = asyncio.Event()

        async def _one_frame_then_hang() -> tuple[str, bytes]:
            """Observe the next receive only after the first dispatch completes."""
            if not received.is_set():
                received.set()
                return ("test.anything", b"{}")
            dispatched.set()
            await asyncio.sleep(5.0)
            return ("", b"")

        sidecar._subscriber.recv_multipart = _one_frame_then_hang
        task = asyncio.create_task(sidecar.start())
        try:
            await asyncio.wait_for(dispatched.wait(), timeout=1.0)
        finally:
            await sidecar.stop()
            await asyncio.wait_for(task, timeout=2.0)

        history = await repo.list_recent_alerts_for_user(user, limit=10, before=None)
        assert len(history) == 1
        apns.send.assert_awaited_once()


class TestPersistAndFanoutRow:
    """Edge cases for ``_persist_and_fanout_row``."""

    @pytest.mark.asyncio
    async def test_missing_read_back_row_logs_warning_and_skips(
        self,
        repo: SQLAlchemyRepository,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """If the just-inserted event is gone on read-back, fanout is skipped."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        sidecar, apns = _make_sidecar(repo)

        async def _returns_none(_pid: str) -> AlertEventRow | None:
            """Simulate SCD2 close racing the read-back."""
            return None

        monkeypatch.setattr(repo, "get_alert_event_by_public_id", _returns_none)
        alert_row: AlertEventInsertRow = {
            "user_public_id": user,
            "operator_public_id": None,
            "wallet_public_id": None,
            "alert_type": "order_fill_full",
            "priority": "medium",
            "is_safety_critical": False,
            "title": "t",
            "body": "b",
            "dedup_key": "x",
            "thread_key": None,
            "source_topic": "test.x",
        }

        handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            await sidecar._persist_and_fanout_row(alert_row, _ts())
        finally:
            logger.remove(handler_id)

        warnings = [r for r in caplog.records if "missing on read-back" in r.getMessage()]
        assert len(warnings) == 1
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_atomic_drift_dedup_loser_skips_every_fanout(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A concurrent drift claim loser cannot publish or route a duplicate."""
        sidecar, apns = _make_sidecar(repo)
        insert = AsyncMock(return_value=None)
        read_back = AsyncMock()
        monkeypatch.setattr(sidecar, "_insert_alert_event", insert)
        monkeypatch.setattr(repo, "get_alert_event_by_public_id", read_back)
        alert_row = AlertEventInsertRow(
            user_public_id="user-loser",
            operator_public_id="operator-1",
            wallet_public_id="wallet-1",
            alert_type="drift",
            priority="high",
            is_safety_critical=True,
            title="Portfolio drift detected",
            body="Drift",
            dedup_key="drift.episode-loser",
            thread_key="snapper.drift.episode-loser",
            source_topic="bus.portfolio_drift_episode",
        )

        await sidecar._persist_and_fanout_row(alert_row, _ts())

        insert.assert_awaited_once()
        assert insert.await_args is not None
        inserted_row, inserted_at = insert.await_args.args
        assert {k: v for k, v in inserted_row.items() if k != "public_id"} == alert_row
        assert isinstance(inserted_row["public_id"], str) and inserted_row["public_id"]
        assert inserted_at == _ts()
        read_back.assert_not_awaited()
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_drift_insert_uses_atomic_repository_claim(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Both recovery and bus drift rows use the serialized insert primitive."""
        sidecar, _ = _make_sidecar(repo)
        alert_row = AlertEventInsertRow(
            user_public_id="user-atomic-sidecar",
            operator_public_id="operator-1",
            wallet_public_id="wallet-1",
            alert_type="drift",
            priority="high",
            is_safety_critical=True,
            title="Portfolio drift detected",
            body="Drift",
            dedup_key="drift.episode-sidecar",
            thread_key="snapper.drift.episode-sidecar",
            source_topic="bus.portfolio_drift_episode",
        )

        first = await sidecar._insert_alert_event(alert_row, _ts())
        second = await sidecar._insert_alert_event(alert_row, _ts(1))

        assert first is not None
        assert second is None


class TestRetryQueueLoop:
    """``_process_retry_queue_loop`` picks up deliveries whose timers fired."""

    @pytest.mark.asyncio
    async def test_retry_loop_reattempts_ready_row(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A queued row with a past next_attempt_at is retried on wake."""
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        assert (
            await repo.begin_delivery_attempt(
                delivery_pid, transition_at=_ts(), session_id="prep", sequence_id=98
            )
            == 1
        )
        await repo.update_delivery_retry_schedule(
            delivery_pid,
            attempt_count=1,
            next_attempt_at=datetime(2020, 1, 1, tzinfo=UTC),
            error_reason="server_error",
            transition_at=_ts(),
            session_id="prep",
            sequence_id=99,
        )
        ok = ApnsSendResult(status_code=200, status="success", apns_id="apns-ok", description="")
        sidecar, apns = _make_sidecar(repo, send_result=ok, clock=lambda: _ts(1))

        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.05)
        task = asyncio.create_task(sidecar._process_retry_queue_loop())
        await asyncio.sleep(0.15)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)

        still_queued = await repo.list_queued_deliveries_all()
        assert still_queued == []
        apns.send.assert_awaited()


@pytest.mark.asyncio
async def test_bump_uses_repository_committed_number_without_snapshot_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It returns three without a read.

    Given two committed attempts,
    When sidecar allocates,
    Then it returns three without a read.
    """
    delivery_pid = await _seed_queued_delivery(
        repo, event_public_id="event", device_public_id="device", user_public_id="user"
    )
    for number in (1, 2):
        assert (
            await repo.begin_delivery_attempt(
                delivery_pid, transition_at=_ts(number), session_id="competitor", sequence_id=number
            )
            == number
        )
    sidecar, _ = _make_sidecar(repo)
    read = AsyncMock(side_effect=AssertionError("Sidecar must not read an attempt snapshot"))
    monkeypatch.setattr(repo, "get_delivery_by_public_id", read)

    assert await sidecar._bump_attempt(delivery_pid, _ts(3)) == 3

    read.assert_not_awaited()
    rows = await repo.list_queued_deliveries_all()
    assert len(rows) == 1
    assert rows[0]["attempt_count"] == 3
    assert rows[0]["last_attempt_at"] == _ts(3)


class TestNetworkOutageRetryAndExpiry:
    """Network-class errors retry with 15 min cap until TTL; rejects stop at 3."""

    @pytest.mark.asyncio
    async def test_dispatch_writes_default_six_hour_expires_at(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """New queued APNs rows record a 6 h ``expires_at`` at creation time.

        Given: A user with an active device and a sidecar failing with ``MaxAttemptsExceeded``.
        When: ``_dispatch`` creates and attempts the delivery at ``_ts()``.
        Then: The queued ``alert_deliveries`` row stores ``expires_at == _ts() + 6h``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, _ = _make_sidecar(
            repo, registry=reg, send_result=MaxAttemptsExceeded(), clock=lambda: _ts()
        )

        await sidecar._dispatch("test.outage", b"{}", _ts())

        queued = await repo.list_queued_deliveries_all()
        assert len(queued) == 1
        assert queued[0]["expires_at"] == _ts() + timedelta(hours=6)
        assert queued[0]["error_reason"] == "exception: MaxAttemptsExceeded"

    @pytest.mark.asyncio
    async def test_network_outage_retries_past_three_attempts_until_recovery(
        self,
        repo: SQLAlchemyRepository,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Network failures survive past attempt 3 and log one recovery warning.

        Given: A delivery queued during an outage failing with DNS, proxy,
            timeout, and ``MaxAttemptsExceeded`` errors across 5 attempts.
        When: The outage ends on attempt 6 and a second delivery also succeeds.
        Then: The delivery succeeds on attempt 6 with backoff reaching >300s,
            and exactly one recovery WARNING summarizes ``1 deliveries delayed``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo)
        apns.send = AsyncMock(
            side_effect=[
                socket.gaierror(-3, "temporary DNS failure"),
                httpx.ProxyError("proxy unreachable"),
                TimeoutError("connect timed out"),
                MaxAttemptsExceeded(),
                OSError(errno.ENETUNREACH, "network down"),
                ApnsSendResult(
                    status_code=200, status="success", apns_id="apns-rec", description=""
                ),
                ApnsSendResult(
                    status_code=200, status="success", apns_id="apns-next", description=""
                ),
            ]
        )
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            for idx, minute in enumerate((0, 1, 2, 4, 8), start=1):
                _pin_clock(sidecar, _ts(minute))
                await sidecar._attempt_once(delivery_pid, device, event, _ts(minute))
                queued = await repo.list_queued_deliveries_all()
                assert len(queued) == 1
                assert queued[0]["attempt_count"] == idx
            _pin_clock(sidecar, _ts(23))
            await sidecar._attempt_once(delivery_pid, device, event, _ts(23))
            second_pid = await _seed_queued_delivery(
                repo,
                event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
            )
            _pin_clock(sidecar, _ts(24))
            await sidecar._attempt_once(second_pid, device, event, _ts(24))
        finally:
            logger.remove(handler_id)

        assert await repo.list_queued_deliveries_all() == []
        assert await repo.count_deliveries_by_status() == {"sent": 2}
        recovery_logs = [
            r.getMessage()
            for r in caplog.records
            if r.levelname == "WARNING" and "delayed by an outage" in r.getMessage()
        ]
        assert len(recovery_logs) == 1
        assert "1 deliveries delayed by an outage in env=sandbox" in recovery_logs[0]

    @pytest.mark.asyncio
    async def test_custom_expires_at_honored_and_clamped_before_expiry(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Explicit ``expires_at`` clamps retry schedules and expires to ``failed``.

        Given: A queued row with ``expires_at = _ts(3)`` (3 minutes from creation).
        When: Attempt 1 fails with ``MaxAttemptsExceeded`` at ``_ts(2)`` (backoff 30s
            fits) and attempt 2 fails at ``_ts(2) + 45s`` (backoff 60s overshoots),
            then the retry loop checks at ``_ts(3)``.
        Then: ``next_attempt_at`` clamps to ``expires_at``, and at ``_ts(3)`` the row
            transitions to ``failed`` with reason starting ``expired during outage``
            without issuing a post-expiry APNs call.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        expiry = _ts(3)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=10,
                timestamp=_ts(),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=expiry,
                created_at=_ts(),
            )
        )
        sidecar, apns = _make_sidecar(repo, send_result=MaxAttemptsExceeded())
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        _pin_clock(sidecar, _ts(2))
        await sidecar._attempt_on_queued_row(row, _ts(2))
        row_after_one = await repo.get_delivery_by_public_id(delivery_pid)
        assert row_after_one is not None
        assert row_after_one["next_attempt_at"] == _ts(2) + timedelta(seconds=30)

        _pin_clock(sidecar, _ts(2) + timedelta(seconds=45))
        await sidecar._attempt_on_queued_row(row_after_one, _ts(2) + timedelta(seconds=45))
        row_after_two = await repo.get_delivery_by_public_id(delivery_pid)
        assert row_after_two is not None
        assert row_after_two["next_attempt_at"] == expiry

        calls_before_expiry = apns.send.await_count
        _pin_clock(sidecar, expiry)
        await sidecar._attempt_on_queued_row(row_after_two, expiry)
        assert apns.send.await_count == calls_before_expiry
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["error_reason"] is not None
        assert final_row["error_reason"].startswith("expired during outage")

    @pytest.mark.asyncio
    async def test_network_failure_past_ttl_marks_failed_expired_during_outage(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A legacy row without ``expires_at`` expires 6 h after ``created_at``.

        Given: A queued row with ``expires_at=None`` created at ``_ts()``.
        When: A network failure happens at ``_ts() + 6h`` via ``_attempt_once``
            and when ``expires_at`` is explicit on the DB row or the row vanishes.
        Then: Past TTL transitions to ``failed`` with ``expired during outage``;
            a missing DB row falls back cleanly without crashing.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, _ = _make_sidecar(repo, send_result=MaxAttemptsExceeded(), clock=lambda: _ts(360))
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        await sidecar._attempt_once(delivery_pid, device, event, _ts(360))
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        assert row["status"] == "failed"
        assert row["error_reason"] == "expired during outage"

        explicit_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=11,
                timestamp=_ts(),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(5),
                created_at=_ts(),
            )
        )
        _pin_clock(sidecar, _ts(10))
        await sidecar._attempt_once(explicit_pid, device, event, _ts(10))
        explicit_row = await repo.get_delivery_by_public_id(explicit_pid)
        assert explicit_row is not None
        assert explicit_row["status"] == "failed"

        legacy_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        legacy_row = await repo.get_delivery_by_public_id(legacy_pid)
        assert legacy_row is not None
        assert legacy_row.get("expires_at") is None
        _pin_clock(sidecar, _ts(360))
        await sidecar._attempt_on_queued_row(legacy_row, _ts(360))
        legacy_after = await repo.get_delivery_by_public_id(legacy_pid)
        assert legacy_after is not None
        assert legacy_after["status"] == "failed"
        assert legacy_after["error_reason"] == "expired during outage"

        missing_target = _DeliveryTarget(
            delivery_public_id="nonexistent-delivery",
            device=device,
            event=event,
        )
        assert await sidecar._resolve_delivery_deadline(missing_target, _ts(1)) == _ts(1)
        assert _expired_error_reason(None) == "expired during outage"
        assert _format_exception_reason(MaxAttemptsExceeded()) == "exception: MaxAttemptsExceeded"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "outcome",
        [
            ApnsSendResult(
                status_code=413, status="other", apns_id="", description="PayloadTooLarge"
            ),
            RuntimeError("non-network explosion"),
        ],
        ids=["http-413-reject", "non-network-exception"],
    )
    async def test_rejects_and_non_network_errors_give_up_after_three_attempts(
        self,
        repo: SQLAlchemyRepository,
        outcome: ApnsSendResult | Exception,
    ) -> None:
        """HTTP 4xx rejects and non-network exceptions keep the 3-attempt limit.

        Given: A queued delivery encountering HTTP 413 ``PayloadTooLarge`` or a
            non-network ``RuntimeError``.
        When: Three consecutive attempts fail even within the 6 h TTL.
        Then: The delivery transitions to terminal ``failed`` on attempt 3.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, _ = _make_sidecar(repo, send_result=outcome)
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        for minute in (0, 1, 2):
            _pin_clock(sidecar, _ts(minute))
            await sidecar._attempt_once(delivery_pid, device, event, _ts(minute))

        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["attempt_count"] == 3

    @pytest.mark.asyncio
    async def test_send_timeout_recovers_retry_loop_without_stalling_next_row(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A stalled ``apns.send`` times out as network-class and yields to the next row.

        Given: Two queued deliveries with ``next_attempt_at`` in the past where the
            first call hangs past ``_APNS_SEND_TIMEOUT_S`` and the second succeeds.
        When: ``_process_retry_queue_loop`` ticks once.
        Then: Row 1 is rescheduled as a network retry (``TimeoutError``) instead of
            wedging the loop, and row 2 is delivered in the same tick.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        past = datetime(2020, 1, 1, tzinfo=UTC)
        hanging_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=3,
                next_attempt_at=past,
                expires_at=datetime(2099, 1, 1, tzinfo=UTC),
                created_at=_ts(),
            )
        )
        healthy_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=past + timedelta(seconds=5),
                expires_at=datetime(2099, 1, 1, tzinfo=UTC),
                created_at=_ts(),
            )
        )
        sidecar, apns = _make_sidecar(repo)
        call_count = 0

        async def _hang_then_succeed(**_kwargs: object) -> ApnsSendResult:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                await asyncio.sleep(5.0)
            return ApnsSendResult(
                status_code=200, status="success", apns_id="apns-ok", description=""
            )

        apns.send = AsyncMock(side_effect=_hang_then_succeed)
        original_recovery = sidecar._maybe_log_outage_recovery

        async def _stop_after_first_tick_recovery(
            env: str, recovered_delivery_public_id: str, now: datetime, outcome_sequence: int
        ) -> None:
            await original_recovery(env, recovered_delivery_public_id, now, outcome_sequence)
            await sidecar.stop()

        monkeypatch.setattr(sidecar, "_maybe_log_outage_recovery", _stop_after_first_tick_recovery)
        monkeypatch.setattr("snapper.application.notify.sidecar._APNS_SEND_TIMEOUT_S", 0.02)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)

        await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=2.0)

        row_one = await repo.get_delivery_by_public_id(hanging_pid)
        row_two = await repo.get_delivery_by_public_id(healthy_pid)
        assert row_one is not None
        assert row_one["status"] == "queued"
        assert row_one["attempt_count"] == 4
        assert row_one["error_reason"] == "exception: TimeoutError"
        assert row_two is not None
        assert row_two["status"] == "sent"
        assert row_one["next_attempt_at"] is not None
        assert row_two["last_attempt_at"] is not None
        assert (
            row_two["last_attempt_at"]
            <= row_one["next_attempt_at"]
            < row_two["last_attempt_at"] + timedelta(seconds=5)
        )


class TestTerminalSuppressionAndIsolation:
    """Suppressions leave no queued rows and per-row exceptions do not stop drain."""

    @pytest.mark.asyncio
    async def test_routing_cascade_suppression_at_dispatch_queues_zero_rows(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Routing suppression during live fanout inserts zero delivery rows.

        Given: A user with an active device whose pref disables ``order_fill_full``.
        When: ``_dispatch`` evaluates the alert.
        Then: The ``alert_event`` persists, zero ``alert_deliveries`` are queued,
            and ``apns.send`` is not called.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        await repo.upsert_device_alert_pref(
            DeviceAlertPrefUpsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(),
                device_public_id=device_pid,
                alert_type="order_fill_full",
                enabled=False,
            )
        )
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="test."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts())

        await sidecar._dispatch("test.suppressed", b"{}", _ts())

        assert await repo.count_deliveries_by_status() == {}
        apns.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_queued_delivery_suppressed_by_prefs_transitions_cancelled_scope(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Queued rows suppressed by later preference changes become ``cancelled_scope``.

        Given: Two queued APNs deliveries: one evaluated through ``_drain_outbox``
            after the user disabled the alert type, and one evaluated directly via
            ``_attempt_on_queued_row`` after ``push_beta`` excluded the user.
        When: Drain and per-row retry check routing admission.
        Then: Both transition to terminal ``cancelled_scope`` with reason
            ``routing_suppressed`` and zero APNs sends occur.
        """
        user_pref = "019dbb34-f439-77bd-afa8-ee5321d60307"
        user_beta = "019dbb34-f439-77bd-afa8-ee5321d60308"
        await _seed_user(repo, user_pref)
        await _seed_user(repo, user_beta)
        dev_pref = await _seed_device(repo, user_pref, device_token="a" * 64)
        dev_beta = await _seed_device(repo, user_beta, device_token="b" * 64)
        evt_pref = await _seed_alert_event(repo, user_pref)
        evt_beta = await _seed_alert_event(repo, user_beta)
        pid_pref = await _seed_queued_delivery(
            repo,
            event_public_id=evt_pref["public_id"],
            device_public_id=dev_pref,
            user_public_id=user_pref,
        )
        pid_beta = await _seed_queued_delivery(
            repo,
            event_public_id=evt_beta["public_id"],
            device_public_id=dev_beta,
            user_public_id=user_beta,
        )
        await repo.upsert_device_alert_pref(
            DeviceAlertPrefUpsertRow(
                session_id="seed",
                sequence_id=3,
                timestamp=_ts(),
                device_public_id=dev_pref,
                alert_type="order_fill_full",
                enabled=False,
            )
        )
        sidecar, apns = _make_sidecar(repo)
        sidecar._push_beta_provider = lambda: PushBetaConfig(
            enabled=True, user_public_ids=(user_pref,)
        )

        row_beta = await repo.get_delivery_by_public_id(pid_beta)
        assert row_beta is not None
        _pin_clock(sidecar, _ts(1))
        await sidecar._attempt_on_queued_row(row_beta, _ts(1))

        _pin_clock(sidecar, _ts(2))
        await sidecar._drain_outbox(_ts(2))

        apns.send.assert_not_awaited()
        for pid in (pid_pref, pid_beta):
            final_row = await repo.get_delivery_by_public_id(pid)
            assert final_row is not None
            assert final_row["status"] == "cancelled_scope"
            assert final_row["error_reason"] == "routing_suppressed"

    @pytest.mark.asyncio
    async def test_drain_isolates_unexpected_per_row_exception(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An unexpected per-row error during drain logs a warning and processes remaining rows.

        Given: Two queued deliveries where the first raises ``RuntimeError`` inside
            ``_attempt_on_queued_row`` and the second is healthy.
        When: ``_drain_outbox`` runs.
        Then: The error is logged as a warning and the second delivery still succeeds.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        bad_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        good_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
        original = sidecar._attempt_on_queued_row

        async def _boom_on_first(
            row: AlertDeliveryRow,
            now: datetime,
            *,
            caches: _PrefetchedBatchCaches | None = None,
        ) -> None:
            if row["public_id"] == bad_pid:
                raise RuntimeError("transient db glitch")
            await original(row, now, caches=caches)

        monkeypatch.setattr(sidecar, "_attempt_on_queued_row", _boom_on_first)
        handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            await sidecar._drain_outbox(_ts(1))
        finally:
            logger.remove(handler_id)

        good_row = await repo.get_delivery_by_public_id(good_pid)
        assert good_row is not None
        assert good_row["status"] == "sent"
        apns.send.assert_awaited_once()
        assert any("unexpectedly" in r.getMessage() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_attempt_on_queued_row_noop_when_apns_disabled(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """An APNs-disabled sidecar leaves queued APNs rows untouched.

        Given: A queued APNs delivery and a ``NotifySidecar`` constructed with ``apns=None``.
        When: ``_attempt_on_queued_row`` runs.
        Then: The delivery remains ``queued``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        row = await repo.get_delivery_by_public_id(pid)
        assert row is not None
        sidecar = NotifySidecar(
            MagicMock(),
            repo,
            None,
            "",
            SequenceTracker(),
            cast(MessagePublisher, _FakeMessagePublisher()),
        )

        _pin_clock(sidecar, _ts(1))
        await sidecar._attempt_on_queued_row(row, _ts(1))

        after = await repo.get_delivery_by_public_id(pid)
        assert after is not None
        assert after["status"] == "queued"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "exc",
        [
            FileNotFoundError(errno.ENOENT, "missing key"),
            PermissionError(errno.EACCES, "unreadable key"),
        ],
        ids=["file-not-found", "permission-error"],
    )
    async def test_filesystem_os_errors_stay_on_three_attempt_path(
        self, repo: SQLAlchemyRepository, exc: OSError
    ) -> None:
        """Filesystem ``OSError`` subclasses give up after 3 attempts.

        Given: A queued APNs delivery encountering ``FileNotFoundError`` or
            ``PermissionError`` on every attempt.
        When: Three consecutive attempts run inside the 6 h TTL.
        Then: The delivery transitions to terminal ``failed`` at attempt 3.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, _ = _make_sidecar(repo, send_result=exc)
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        for minute in (0, 1, 2):
            _pin_clock(sidecar, _ts(minute))
            await sidecar._attempt_once(pid, device, event, _ts(minute))

        after = await repo.get_delivery_by_public_id(pid)
        assert after is not None
        assert after["status"] == "failed"
        assert after["attempt_count"] == 3

    @pytest.mark.asyncio
    async def test_recovery_expedites_future_outage_backlog_for_next_tick(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Recovery sets ``next_attempt_at = now`` on still-queued outage rows.

        Given: Outage-delayed rows where one future-scheduled row is queued at
            ``+15 min``, one already-ready row has ``next_attempt_at <= now``,
            one row already transitioned to ``failed``, and one row has a future
            ``next_attempt_at`` with ``error_reason=None``.
        When: Another delivery succeeds and triggers ``_maybe_log_outage_recovery``.
        Then: Still-queued future rows are SCD2-rescheduled to ``next_attempt_at == now``
            without altering ``attempt_count`` or terminal rows, and one retry-loop
            tick drains them immediately without waiting 15 minutes.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        recovery_now = datetime.now(UTC)
        setup_now = recovery_now - timedelta(minutes=10)
        delayed_future_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=setup_now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=setup_now,
            )
        )
        delayed_ready_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=setup_now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=setup_now,
            )
        )
        delayed_terminal_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=3,
                timestamp=setup_now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=setup_now,
            )
        )
        delayed_null_reason_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=4,
                timestamp=setup_now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=setup_now,
            )
        )
        trigger_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=5,
                timestamp=setup_now,
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=setup_now,
            )
        )

        sidecar, apns = _make_sidecar(
            repo, send_result=MaxAttemptsExceeded(), clock=lambda: setup_now
        )
        for pid in (delayed_future_pid, delayed_ready_pid, delayed_terminal_pid, trigger_pid):
            await sidecar._attempt_once(pid, device, event, setup_now)

        future_next = recovery_now + timedelta(minutes=15)
        await repo.update_delivery_retry_schedule(
            delayed_future_pid,
            attempt_count=1,
            next_attempt_at=future_next,
            error_reason="exception: MaxAttemptsExceeded",
            transition_at=recovery_now - timedelta(minutes=1),
            session_id="prep",
            sequence_id=10,
        )
        await repo.update_delivery_retry_schedule(
            delayed_ready_pid,
            attempt_count=1,
            next_attempt_at=recovery_now - timedelta(seconds=5),
            error_reason="exception: MaxAttemptsExceeded",
            transition_at=recovery_now - timedelta(minutes=1),
            session_id="prep",
            sequence_id=11,
        )
        await repo.mark_delivery_failed(
            delayed_terminal_pid,
            error_reason="expired during outage",
            transition_at=recovery_now - timedelta(seconds=1),
            session_id="prep",
            sequence_id=12,
        )
        await repo.update_delivery_retry_schedule(
            delayed_null_reason_pid,
            attempt_count=0,
            next_attempt_at=future_next,
            error_reason=None,
            transition_at=recovery_now - timedelta(minutes=1),
            session_id="prep",
            sequence_id=13,
        )
        sidecar._record_outage_delay(
            "sandbox",
            delayed_null_reason_pid,
            _OutageDelay(0, setup_now + timedelta(hours=6), setup_now, 0),
        )

        apns.send = AsyncMock(
            return_value=ApnsSendResult(
                status_code=200, status="success", apns_id="apns-ok", description=""
            )
        )
        sidecar._clock = lambda: datetime.now(UTC)
        await sidecar._attempt_once(trigger_pid, device, event, recovery_now)
        after_recovery = datetime.now(UTC)

        expedited = await repo.get_delivery_by_public_id(delayed_future_pid)
        assert expedited is not None
        assert expedited["status"] == "queued"
        assert expedited["attempt_count"] == 1
        assert expedited["next_attempt_at"] is not None
        assert recovery_now <= expedited["next_attempt_at"] <= after_recovery

        expedited_null = await repo.get_delivery_by_public_id(delayed_null_reason_pid)
        assert expedited_null is not None
        assert expedited_null["next_attempt_at"] is not None
        assert recovery_now <= expedited_null["next_attempt_at"] <= after_recovery
        assert expedited_null["error_reason"] is None

        still_ready = await repo.get_delivery_by_public_id(delayed_ready_pid)
        assert still_ready is not None
        assert still_ready["next_attempt_at"] == recovery_now - timedelta(seconds=5)

        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.03)
        task = asyncio.create_task(sidecar._process_retry_queue_loop())
        await asyncio.sleep(0.12)
        await sidecar.stop()
        await asyncio.wait_for(task, timeout=2.0)

        assert await repo.list_queued_deliveries_all() == []
        assert await repo.count_deliveries_by_status() == {"sent": 4, "failed": 1}


class TestReviewRegressionFixes:
    """Targeted regression tests for deadline freshness, SCD2 recovery, routing, and drain."""

    @pytest.mark.asyncio
    async def test_legacy_null_expires_at_expired_before_send_never_calls_apns(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Legacy rows without ``expires_at`` expire at ``created_at + 6 h`` before sending.

        Given: A queued legacy delivery with ``expires_at=None`` and a prior
            error reason created at ``_ts(0)``.
        When: ``_attempt_once`` and ``_attempt_on_queued_row`` run at ``_ts(360)``.
        Then: Neither invokes ``apns.send``, and both transition to ``failed``
            preserving the prior error reason in ``expired during outage: ...``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        pid_queued = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        await repo.update_delivery_retry_schedule(
            pid_queued,
            attempt_count=0,
            next_attempt_at=_ts(10),
            error_reason="exception: TimeoutError",
            transition_at=_ts(1),
            session_id="prep",
            sequence_id=1,
        )
        pid_direct = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )

        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(360))
        row_queued = await repo.get_delivery_by_public_id(pid_queued)
        assert row_queued is not None
        assert row_queued.get("expires_at") is None
        await sidecar._attempt_on_queued_row(row_queued, _ts(360))
        await sidecar._attempt_once(pid_direct, device, event, _ts(360))

        apns.send.assert_not_awaited()
        after_queued = await repo.get_delivery_by_public_id(pid_queued)
        after_direct = await repo.get_delivery_by_public_id(pid_direct)
        assert after_queued is not None and after_queued["status"] == "failed"
        assert after_queued["error_reason"] == "expired during outage: exception: TimeoutError"
        assert after_direct is not None and after_direct["status"] == "failed"
        assert after_direct["error_reason"] == "expired during outage"

    @pytest.mark.asyncio
    async def test_row_expiring_during_earlier_send_in_tick_expires_without_sending(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A delivery whose TTL elapses during an earlier row's slow send is not sent.

        Given: Two queued rows ready at ``_ts(0)`` where row 1 takes 40 s to send
            and row 2 expires at ``_ts(0) + 20 s``.
        When: ``_process_retry_queue_loop`` executes one tick.
        Then: Only row 1 calls ``apns.send``, while row 2 checks fresh UTC and
            expires to ``failed`` without calling ``apns.send``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        pid_one = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=_ts(0) - timedelta(seconds=10),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        pid_two = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=_ts(0) - timedelta(seconds=5),
                expires_at=_ts(0) + timedelta(seconds=20),
                created_at=_ts(0),
            )
        )

        current_time = _ts(0)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_time)

        async def _slow_send(**_kwargs: object) -> ApnsSendResult:
            nonlocal current_time
            current_time = _ts(0) + timedelta(seconds=40)
            return ApnsSendResult(
                status_code=200, status="success", apns_id="apns-1", description=""
            )

        apns.send = AsyncMock(side_effect=_slow_send)
        original_safe = sidecar._safe_attempt_on_queued_row

        async def _stop_after_second(
            row: AlertDeliveryRow,
            now: datetime,
            *,
            caches: _PrefetchedBatchCaches | None = None,
        ) -> None:
            await original_safe(row, now, caches=caches)
            if row["public_id"] == pid_two:
                await sidecar.stop()

        monkeypatch.setattr(sidecar, "_safe_attempt_on_queued_row", _stop_after_second)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)

        await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=2.0)

        apns.send.assert_awaited_once()
        row_one = await repo.get_delivery_by_public_id(pid_one)
        row_two = await repo.get_delivery_by_public_id(pid_two)
        assert row_one is not None and row_one["status"] == "sent"
        assert row_two is not None and row_two["status"] == "failed"
        assert row_two["error_reason"] == "expired during outage"

    @pytest.mark.asyncio
    async def test_row_expiring_during_bump_expires_at_send_admission_without_sending(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A delivery expiring between attempt bump and send admission does not send.

        Given: A queued delivery whose ``expires_at`` is ``_ts(5)`` and a clock
            returning ``_ts(4)`` at admission/bump then ``_ts(6)`` at send check.
        When: ``_attempt_once`` runs.
        Then: ``apns.send`` is not called and the delivery fails as expired.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(5),
                created_at=_ts(0),
            )
        )
        ticks = iter([_ts(4), _ts(4), _ts(6), _ts(6)])
        sidecar, apns = _make_sidecar(repo, clock=lambda: next(ticks))

        await sidecar._attempt_once(pid, device, event, _ts(4))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["attempt_count"] == 1
        assert final_row["error_reason"] == "expired during outage"

    @pytest.mark.asyncio
    async def test_failure_backoff_and_transition_at_computed_from_fresh_failure_utc(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Backoff and ``next_attempt_at`` use fresh UTC captured after send failure.

        Given: A queued delivery whose send attempt starts at ``_ts(0)`` and
            fails with ``MaxAttemptsExceeded`` after 25 s.
        When: ``_attempt_once`` handles the failure.
        Then: ``last_attempt_at`` and ``timestamp`` record ``_ts(0) + 25 s``,
            and ``next_attempt_at`` adds the 30 s backoff to that failure time.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )

        current_time = _ts(0)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_time)

        async def _slow_failure(**_kwargs: object) -> ApnsSendResult:
            nonlocal current_time
            current_time = _ts(0) + timedelta(seconds=25)
            raise MaxAttemptsExceeded()

        apns.send = AsyncMock(side_effect=_slow_failure)

        await sidecar._attempt_once(pid, device, event, _ts(0))

        row = await repo.get_delivery_by_public_id(pid)
        assert row is not None
        expected_failure_at = _ts(0) + timedelta(seconds=25)
        assert row["last_attempt_at"] == expected_failure_at
        assert row["timestamp"] == expected_failure_at
        assert row["next_attempt_at"] == expected_failure_at + timedelta(seconds=30)

    @pytest.mark.asyncio
    async def test_network_failure_crossing_deadline_during_send_marks_expired(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A delivery whose TTL expires while ``apns.send`` is in flight fails as expired.

        Given: A queued delivery with ``expires_at = _ts(0) + 10 s`` that starts
            sending at ``_ts(0)`` before expiry and raises ``TimeoutError`` at
            ``_ts(0) + 30 s``.
        When: ``_attempt_once`` processes the post-send network exception.
        Then: Because fresh failure UTC is past ``expires_at``, it transitions
            directly to ``failed`` with ``expired during outage: exception: TimeoutError``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(0) + timedelta(seconds=10),
                created_at=_ts(0),
            )
        )

        current_time = _ts(0)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_time)

        async def _timeout_past_expiry(**_kwargs: object) -> ApnsSendResult:
            nonlocal current_time
            current_time = _ts(0) + timedelta(seconds=30)
            raise TimeoutError("apns send timed out")

        apns.send = AsyncMock(side_effect=_timeout_past_expiry)

        await sidecar._attempt_once(pid, device, event, _ts(0))

        final_row = await repo.get_delivery_by_public_id(pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert (
            final_row["error_reason"]
            == "expired during outage: exception: TimeoutError: apns send timed out"
        )

    @pytest.mark.asyncio
    async def test_recovery_expedites_retry_committed_after_success(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A success during a pending retry write still makes that delivery due.

        Given: A network failure waiting to persist backoff at the delivery's TTL.
        When: A concurrent delivery succeeds in the same APNs environment before that write.
        Then: Recovery sees the committed retry and makes it due before the TTL.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        deadline = _ts() + timedelta(seconds=20)
        delayed_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                created_at=_ts(),
                expires_at=deadline,
            )
        )
        trigger_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=_ts)
        apns.send = AsyncMock(side_effect=[MaxAttemptsExceeded(), apns.send.return_value])
        write_started = asyncio.Event()
        allow_write = asyncio.Event()
        recovery_started = asyncio.Event()
        persist = sidecar._persist_retry_schedule
        recover = sidecar._maybe_log_outage_recovery
        get_delivery = repo.get_delivery_by_public_id

        async def pause_first_write(
            pid: str,
            attempt_number: int,
            next_attempt_at: datetime,
            error_reason: str | None,
            now: datetime,
        ) -> bool:
            """Pause the original outage write while the other delivery succeeds."""
            if not write_started.is_set():
                assert next_attempt_at == deadline
                write_started.set()
                await allow_write.wait()
            return await persist(pid, attempt_number, next_attempt_at, error_reason, now)

        async def observe_recovery(env: str, pid: str, now: datetime, sequence: int) -> None:
            """Signal that the successful delivery reached the recovery path."""
            recovery_started.set()
            await recover(env, pid, now, sequence)

        monkeypatch.setattr(sidecar, "_persist_retry_schedule", pause_first_write)
        monkeypatch.setattr(sidecar, "_maybe_log_outage_recovery", observe_recovery)

        recovered_at = _ts() + timedelta(seconds=5)
        async with asyncio.timeout(10), asyncio.TaskGroup() as group:
            group.create_task(sidecar._attempt_once(delayed_pid, device, event, _ts()))
            await write_started.wait()
            pending = await get_delivery(delayed_pid)
            assert pending is not None and pending["next_attempt_at"] is None

            async def read_delivery(pid: str) -> AlertDeliveryRow | None:
                """Return the visible pending version before releasing the paused write."""
                if pid == delayed_pid and not allow_write.is_set():
                    return pending
                return await get_delivery(pid)

            monkeypatch.setattr(repo, "get_delivery_by_public_id", read_delivery)
            _pin_clock(sidecar, recovered_at)
            group.create_task(sidecar._attempt_once(trigger_pid, device, event, recovered_at))
            await recovery_started.wait()
            allow_write.set()

        delayed = await get_delivery(delayed_pid)
        assert delayed is not None and delayed["status"] == "queued"
        assert delayed["attempt_count"] == 1
        assert delayed["next_attempt_at"] == recovered_at

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("same_delivery", "backoff_seconds"), [(False, 30), (True, 60)], ids=["different", "same"]
    )
    async def test_recovery_leaves_newer_failures_in_an_existing_window(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
        same_delivery: bool,
        backoff_seconds: int,
    ) -> None:
        """An earlier success expedites only failures it could have recovered.

        Given: An outage window and a successful send with a paused sent-state write.
        When: Another network failure commits its schedule before the success is recorded.
        Then: Any original delay is expedited and the recent delay waits for a later success.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        older_pid, success_pid, other_pid, later_success_pid = [
            await _seed_queued_delivery(
                repo,
                event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
            )
            for _ in range(4)
        ]
        newer_pid = older_pid if same_delivery else other_pid
        sidecar, apns = _make_sidecar(repo, clock=_ts)
        success = apns.send.return_value
        apns.send = AsyncMock(
            side_effect=[MaxAttemptsExceeded(), success, MaxAttemptsExceeded(), success]
        )
        success_waiting = asyncio.Event()
        allow_success = asyncio.Event()
        mark_sent = repo.mark_delivery_sent

        async def pause_first_success(
            public_id: str,
            apns_id: str,
            *,
            transition_at: datetime,
            session_id: str,
            sequence_id: int,
        ) -> None:
            """Hold the first success after APNs responded and before its database write."""
            if public_id == success_pid:
                success_waiting.set()
                await allow_success.wait()
            await mark_sent(
                public_id,
                apns_id,
                transition_at=transition_at,
                session_id=session_id,
                sequence_id=sequence_id,
            )

        monkeypatch.setattr(repo, "mark_delivery_sent", pause_first_success)
        await sidecar._attempt_once(older_pid, device, event, _ts())
        success_at = _ts() + timedelta(seconds=5)
        newer_error_at = _ts() + timedelta(seconds=35 if same_delivery else 10)
        _pin_clock(sidecar, success_at)
        async with asyncio.timeout(10), asyncio.TaskGroup() as group:
            group.create_task(sidecar._attempt_once(success_pid, device, event, success_at))
            await success_waiting.wait()
            _pin_clock(sidecar, newer_error_at)
            await sidecar._attempt_once(newer_pid, device, event, newer_error_at)
            newer_before = await repo.get_delivery_by_public_id(newer_pid)
            assert newer_before is not None
            assert newer_before["next_attempt_at"] == newer_error_at + timedelta(
                seconds=backoff_seconds
            )
            allow_success.set()

        if not same_delivery:
            older = await repo.get_delivery_by_public_id(older_pid)
            assert older is not None and older["next_attempt_at"] == newer_error_at
        assert await repo.get_delivery_by_public_id(newer_pid) == newer_before
        assert set(sidecar._outage_windows["sandbox"].delayed) == {newer_pid}

        later_success_at = newer_error_at + timedelta(seconds=5)
        _pin_clock(sidecar, later_success_at)
        await sidecar._attempt_once(later_success_pid, device, event, later_success_at)

        newer = await repo.get_delivery_by_public_id(newer_pid)
        assert newer is not None and newer["next_attempt_at"] == later_success_at
        assert sidecar._outage_windows == {}

    @pytest.mark.asyncio
    async def test_recovery_preserves_later_attempt_throttle_schedule(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Recovery cannot shorten backoff from a later HTTP 429.

        Given: An initial network failure followed by a throttled second attempt.
        When: A different delivery succeeds in the same APNs environment.
        Then: Recovery leaves the second attempt's retry version and deadline alone.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        delayed_pid, trigger_pid = [
            await _seed_queued_delivery(
                repo,
                event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
            )
            for _ in range(2)
        ]
        sidecar, apns = _make_sidecar(repo, clock=_ts)
        throttled = ApnsSendResult(
            status_code=429, status="throttled", apns_id="", description="TooManyRequests"
        )
        apns.send = AsyncMock(
            side_effect=[MaxAttemptsExceeded(), throttled, apns.send.return_value]
        )

        await sidecar._attempt_once(delayed_pid, device, event, _ts())
        _pin_clock(sidecar, _ts(1))
        await sidecar._attempt_once(delayed_pid, device, event, _ts(1))
        scheduled = await repo.get_delivery_by_public_id(delayed_pid)
        assert scheduled is not None and scheduled["attempt_count"] == 2
        assert scheduled["next_attempt_at"] == _ts(2)
        assert scheduled["error_reason"] == "TooManyRequests"

        recovered_at = _ts(1) + timedelta(seconds=5)
        _pin_clock(sidecar, recovered_at)
        await sidecar._attempt_once(trigger_pid, device, event, recovered_at)

        assert await repo.get_delivery_by_public_id(delayed_pid) == scheduled

    @pytest.mark.asyncio
    async def test_recovery_bounds_reads_and_keeps_evicted_schedule(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Recovery skips expired and evicted delays.

        Given: A full backlog that evicted a delivery whose schedule ends at its TTL.
        When: A success closes the outage after one retained delivery expires.
        Then: Recovery reads only the live retained delivery and leaves the evicted schedule.
        """
        monkeypatch.setattr("snapper.application.notify.sidecar._MAX_OUTAGE_EXPEDITE_IDS", 2)
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        evicted_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        deadline = _ts() + timedelta(hours=6)
        outage_at = deadline - timedelta(seconds=20)
        recovered_at = deadline - timedelta(seconds=5)
        sidecar, _ = _make_sidecar(repo, send_result=MaxAttemptsExceeded(), clock=lambda: outage_at)
        await sidecar._attempt_once(evicted_pid, device, event, outage_at)
        sidecar._record_outage_delay(
            "sandbox", "expired", _OutageDelay(1, recovered_at, outage_at, 1)
        )
        sidecar._record_outage_delay("sandbox", "retained", _OutageDelay(1, deadline, outage_at, 2))
        assert set(sidecar._outage_windows["sandbox"].delayed) == {"expired", "retained"}

        get_delivery = repo.get_delivery_by_public_id
        lookups = AsyncMock(return_value=None)
        monkeypatch.setattr(repo, "get_delivery_by_public_id", lookups)
        _pin_clock(sidecar, recovered_at)
        await sidecar._maybe_log_outage_recovery("sandbox", "recovered-other", recovered_at, 3)

        lookups.assert_awaited_once_with("retained")
        evicted = await get_delivery(evicted_pid)
        assert evicted is not None and evicted["next_attempt_at"] == deadline

    @pytest.mark.asyncio
    async def test_older_success_leaves_newer_outage_tracked(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A success sampled before a new outage cannot close that outage.

        Given: An outage recorded after the transport timestamp of a successful send.
        When: The success reaches recovery processing after the new outage starts.
        Then: Its backlog stays tracked without an expedited lookup.
        """
        sidecar, _ = _make_sidecar(repo, clock=lambda: _ts(2))
        delay = _OutageDelay(1, _ts(360), _ts(1), 2)
        sidecar._record_outage_delay("sandbox", "delayed", delay)
        lookups = AsyncMock(return_value=None)
        monkeypatch.setattr(repo, "get_delivery_by_public_id", lookups)

        await sidecar._maybe_log_outage_recovery("sandbox", "older-success", _ts(2), 1)

        lookups.assert_not_awaited()
        window = sidecar._outage_windows["sandbox"]
        assert window.started_at == _ts(1)
        assert window.delayed == {"delayed": delay}

    @pytest.mark.asyncio
    async def test_refused_network_retry_write_is_not_tracked(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A network retry write that loses its race creates no in-memory delay.

        Given: A network exception and a retry write that refuses the attempted schedule.
        When: The sidecar handles the failed send.
        Then: It tracks no outage delay for the uncommitted schedule.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        sidecar, _ = _make_sidecar(repo, send_result=MaxAttemptsExceeded(), clock=_ts)
        persist = AsyncMock(return_value=False)
        monkeypatch.setattr(sidecar, "_persist_retry_schedule", persist)

        await sidecar._attempt_once(delivery_pid, device, event, _ts())

        persist.assert_awaited_once()
        assert sidecar._outage_windows == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("recovery_minute", [3, 1], ids=["advanced", "rolled-back"])
    async def test_expedite_outage_backlog_writes_fresh_utc_after_newer_version(
        self, repo: SQLAlchemyRepository, recovery_minute: int
    ) -> None:
        """Recovery uses fresh UTC for retry eligibility and preserves SCD2 order.

        Given: An outage delay written at ``_ts(2)`` and a later APNs success
            observed with a wall clock rolled back to ``_ts(0)``.
        When: Recovery expedites the row with a fresh clock sample before or after
            the active version timestamp.
        Then: The delivery is immediately due and the new version does not predate
            its predecessor.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delayed_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        await repo.begin_delivery_attempt(
            delayed_pid, transition_at=_ts(1), session_id="s", sequence_id=1
        )
        await repo.update_delivery_retry_schedule(
            delayed_pid,
            attempt_count=1,
            next_attempt_at=_ts(15),
            error_reason="exception: MaxAttemptsExceeded",
            transition_at=_ts(2),
            session_id="s",
            sequence_id=2,
        )
        current_time = _ts(recovery_minute)
        transition_at = max(current_time, _ts(2))
        sidecar, _ = _make_sidecar(repo, clock=lambda: current_time)
        sidecar._record_outage_delay("sandbox", delayed_pid, _OutageDelay(1, _ts(360), _ts(2), 0))

        await sidecar._maybe_log_outage_recovery("sandbox", "recovered-other", _ts(), 1)

        expedited = await repo.get_delivery_by_public_id(delayed_pid)
        assert expedited is not None
        assert expedited["timestamp"] == transition_at
        assert expedited["next_attempt_at"] == current_time

        async with repo.session() as s:
            versions = (
                (
                    await s.execute(
                        select(AlertDelivery)
                        .where(AlertDelivery.public_id == delayed_pid)
                        .order_by(AlertDelivery.id)
                    )
                )
                .scalars()
                .all()
            )
        assert [v.timestamp for v in versions] == [_ts(), _ts(1), _ts(2), transition_at]
        assert [v.known_to for v in versions] == [_ts(1), _ts(2), transition_at, KNOWN_TO_MAX]

    @pytest.mark.asyncio
    async def test_expired_delivery_fails_before_routing_even_with_malformed_timezone(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Expiry is enforced before routing, and malformed pref timezones do not stall retries.

        Given: A device preference with malformed ``timezone='/Bad/Zone'`` and quiet
            hours covering the evaluation timestamp, plus one expired and one
            non-expired queued APNs delivery.
        When: ``_attempt_on_queued_row`` runs on both rows at ``_ts(10)``.
        Then: The expired row transitions to ``failed`` (not cancelled by routing),
            and the non-expired row evaluates quiet hours in UTC without raising.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        await repo.upsert_device_alert_pref(
            DeviceAlertPrefUpsertRow(
                session_id="seed",
                sequence_id=3,
                timestamp=_ts(0),
                device_public_id=device_pid,
                alert_type="order_fill_full",
                enabled=True,
                min_priority="medium",
                quiet_hours_start_min=0,
                quiet_hours_end_min=1439,
                timezone="/Bad/Zone",
            )
        )
        expired_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(5),
                created_at=_ts(0),
            )
        )
        active_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(10))

        expired_row = await repo.get_delivery_by_public_id(expired_pid)
        active_row = await repo.get_delivery_by_public_id(active_pid)
        assert expired_row is not None and active_row is not None
        await sidecar._attempt_on_queued_row(expired_row, _ts(10))
        await sidecar._attempt_on_queued_row(active_row, _ts(10))

        apns.send.assert_not_awaited()
        expired_after = await repo.get_delivery_by_public_id(expired_pid)
        active_after = await repo.get_delivery_by_public_id(active_pid)
        assert expired_after is not None and expired_after["status"] == "failed"
        assert expired_after["error_reason"] == "expired during outage"
        assert active_after is not None and active_after["status"] == "cancelled_scope"
        assert active_after["error_reason"] == "routing_suppressed"

    @pytest.mark.asyncio
    async def test_drain_outbox_honors_future_next_attempt_at_and_expires_past_ttl(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Startup ``_drain_outbox`` respects ``next_attempt_at`` while expiring stale rows.

        Given: Three queued deliveries at ``_ts(5)``: one with ``next_attempt_at``
            in the future and valid TTL, one ready for retry, and one with
            future ``next_attempt_at`` whose ``expires_at`` already passed.
        When: ``_drain_outbox`` runs at ``_ts(5)``.
        Then: The future-backoff row remains ``queued`` untouched, the ready row
            sends and transitions to ``sent``, and the expired row becomes ``failed``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)

        future_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=_ts(15),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        ready_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=_ts(4),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        expired_future_next_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=3,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=_ts(15),
                expires_at=_ts(3),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(5))

        await sidecar._drain_outbox(_ts(5))

        apns.send.assert_awaited_once()
        future_after = await repo.get_delivery_by_public_id(future_pid)
        ready_after = await repo.get_delivery_by_public_id(ready_pid)
        expired_after = await repo.get_delivery_by_public_id(expired_future_next_pid)
        assert future_after is not None and future_after["status"] == "queued"
        assert ready_after is not None and ready_after["status"] == "sent"
        assert expired_after is not None and expired_after["status"] == "failed"
        assert expired_after["error_reason"] == "expired during outage"

    @pytest.mark.asyncio
    async def test_expired_apns_rows_cleaned_up_when_apns_disabled(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Expiry cleanup runs in drain even when APNs sending is disabled.

        Given: A ``NotifySidecar`` with ``apns=None`` and two queued APNs rows:
            one expired at ``_ts(2)`` and one valid until ``_ts(60)``.
        When: ``_drain_outbox`` runs at ``_ts(5)``.
        Then: The expired row transitions to ``failed`` while the valid row stays ``queued``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        expired_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(2),
                created_at=_ts(0),
            )
        )
        valid_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar = NotifySidecar(
            MagicMock(),
            repo,
            None,
            "",
            SequenceTracker(),
            cast(MessagePublisher, _FakeMessagePublisher()),
        )
        _pin_clock(sidecar, _ts(5))

        await sidecar._drain_outbox(_ts(5))

        expired_after = await repo.get_delivery_by_public_id(expired_pid)
        valid_after = await repo.get_delivery_by_public_id(valid_pid)
        assert expired_after is not None and expired_after["status"] == "failed"
        assert expired_after["error_reason"] == "expired during outage"
        assert valid_after is not None and valid_after["status"] == "queued"

    @pytest.mark.asyncio
    async def test_attempt_delivery_expires_when_clock_crosses_deadline_during_scope_check(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Clock crossing ``expires_at`` during the post-bump scope read prevents APNs send.

        Given: A queued delivery expiring at ``_ts(10)`` and a clock that reads
            ``_ts(9)`` at pre-bump, bump, and post-bump scope check start, then
            advances to ``_ts(11)`` while the post-bump ``should_skip_send`` awaits.
        When: ``_attempt_once`` executes.
        Then: Fresh UTC sampled after the post-bump scope read sees
            ``_ts(11) >= _ts(10)``, transitions the delivery to ``failed``
            (``expired during outage``), and never calls ``apns.send``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(10),
                created_at=_ts(0),
            )
        )
        device = (await repo.list_active_notification_devices_for_user(user))[0]

        current_now = _ts(9)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_now)
        scope_calls = 0

        async def _advance_on_second_scope_check(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            nonlocal scope_calls, current_now
            scope_calls += 1
            if scope_calls == 2:
                current_now = _ts(11)
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(
            side_effect=_advance_on_second_scope_check
        )

        await sidecar._attempt_once(delivery_pid, device, event, _ts(9))

        apns.send.assert_not_awaited()
        assert scope_calls == 2
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        assert row["status"] == "failed"
        assert row["attempt_count"] == 1
        assert row["timestamp"] == _ts(11)
        assert row["error_reason"] == "expired during outage"

    @pytest.mark.asyncio
    async def test_outage_recovery_scoped_per_environment_does_not_expedite_other_env(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A recovery in ``prod`` does not clear or expedite an active ``sandbox`` outage.

        Given: A queued ``sandbox`` delivery delayed by ``MaxAttemptsExceeded``
            until ``+30s``, a queued ``prod`` delivery, and a queued second
            ``sandbox`` delivery.
        When: The ``prod`` delivery succeeds at ``+10s``, and later the second
            ``sandbox`` delivery succeeds at ``+15s``.
        Then: The ``prod`` success leaves the ``sandbox`` outage window intact
            and the delayed ``sandbox`` row un-expedited at ``+30s``, whereas
            the subsequent ``sandbox`` success clears the ``sandbox`` window
            and expedites its delayed row to ``+15s``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        sandbox_dev_pid = await _seed_device(repo, user, device_token="a" * 64, env="sandbox")
        prod_dev_pid = await repo.upsert_notification_device(
            NotificationDeviceUpsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                user_public_id=user,
                device_token="b" * 64,
                device_id="dev-prod",
                env="prod",
                registered_at=_ts(0),
            )
        )
        devices = {
            row["env"]: row for row in await repo.list_active_notification_devices_for_user(user)
        }
        event = await _seed_alert_event(repo, user)
        sandbox_delayed_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=sandbox_dev_pid,
            user_public_id=user,
        )
        prod_ok_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=prod_dev_pid,
            user_public_id=user,
        )
        sandbox_recovery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=sandbox_dev_pid,
            user_public_id=user,
        )

        current_now = _ts(0)
        sidecar, apns = _make_sidecar(
            repo,
            send_result=MaxAttemptsExceeded(),
            clock=lambda: current_now,
        )
        await sidecar._attempt_once(sandbox_delayed_pid, devices["sandbox"], event, current_now)

        delayed_after_outage = await repo.get_delivery_by_public_id(sandbox_delayed_pid)
        assert delayed_after_outage is not None
        assert delayed_after_outage["next_attempt_at"] == _ts(0) + timedelta(seconds=30)
        assert list(sidecar._outage_windows) == ["sandbox"]

        current_now = _ts(0) + timedelta(seconds=10)
        apns.send = AsyncMock(
            return_value=ApnsSendResult(
                status_code=200, status="success", apns_id="apns-prod-ok", description=""
            )
        )
        await sidecar._attempt_once(prod_ok_pid, devices["prod"], event, current_now)

        still_delayed = await repo.get_delivery_by_public_id(sandbox_delayed_pid)
        assert still_delayed is not None
        assert still_delayed["next_attempt_at"] == _ts(0) + timedelta(seconds=30)
        assert "sandbox" in sidecar._outage_windows
        assert "prod" not in sidecar._outage_windows

        current_now = _ts(0) + timedelta(seconds=15)
        await sidecar._attempt_once(sandbox_recovery_pid, devices["sandbox"], event, current_now)

        expedited = await repo.get_delivery_by_public_id(sandbox_delayed_pid)
        assert expedited is not None
        assert expedited["next_attempt_at"] == current_now
        assert sidecar._outage_windows == {}

    @pytest.mark.asyncio
    async def test_apns_rejected_schedule_reapplies_once_on_stale_clock_rollback(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A stale-timestamp schedule refusal re-applies once while unscheduled on same attempt.

        Given: A queued APNs delivery whose active version bumped to
            ``attempt_count == 1`` at ``_ts(10)`` with ``next_attempt_at=None``.
        When: ``_persist_retry_schedule`` is called with a rolled-back ``now=_ts(5)``
            while the sidecar clock reads ``_ts(8)``.
        Then: The rejected initial write re-reads the active version, logs at
            INFO, and retries once using ``max(_ts(8), _ts(10)) = _ts(10)``,
            persisting ``next_attempt_at=_ts(15)``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        assert (
            await repo.begin_delivery_attempt(
                delivery_pid, transition_at=_ts(10), session_id="s", sequence_id=1
            )
            == 1
        )
        sidecar, _ = _make_sidecar(repo, clock=lambda: _ts(8))
        info_logs: list[str] = []
        handler_id = logger.add(info_logs.append, level="INFO")
        try:
            await sidecar._persist_retry_schedule(delivery_pid, 1, _ts(15), "server_error", _ts(5))
        finally:
            logger.remove(handler_id)

        updated = await repo.get_delivery_by_public_id(delivery_pid)
        assert updated is not None
        assert updated["status"] == "queued"
        assert updated["attempt_count"] == 1
        assert updated["timestamp"] == _ts(10)
        assert updated["next_attempt_at"] == _ts(15)
        assert updated["error_reason"] == "server_error"
        assert any("reapplying rejected retry schedule" in msg for msg in info_logs)

    @pytest.mark.asyncio
    async def test_apns_rejected_schedule_skips_reapply_on_lost_race(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A schedule refusal lost to a concurrent attempt logs INFO and does not overwrite.

        Given: A queued APNs delivery originally at ``attempt_count == 1`` whose
            active version has already advanced to ``attempt_count == 2``.
        When: The stale attempt-1 writer calls ``_persist_retry_schedule``.
        Then: Re-reading sees ``attempt_count == 2 != 1``, logs at INFO, skips
            the re-apply write, and leaves ``attempt_count == 2`` with
            ``next_attempt_at=None``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        assert (
            await repo.begin_delivery_attempt(
                delivery_pid, transition_at=_ts(10), session_id="s1", sequence_id=1
            )
            == 1
        )
        assert (
            await repo.begin_delivery_attempt(
                delivery_pid, transition_at=_ts(11), session_id="s2", sequence_id=2
            )
            == 2
        )
        sidecar, _ = _make_sidecar(repo, clock=lambda: _ts(12))
        info_logs: list[str] = []
        handler_id = logger.add(info_logs.append, level="INFO")
        try:
            await sidecar._persist_retry_schedule(delivery_pid, 1, _ts(20), "server_error", _ts(5))
        finally:
            logger.remove(handler_id)

        current = await repo.get_delivery_by_public_id(delivery_pid)
        assert current is not None
        assert current["attempt_count"] == 2
        assert current["next_attempt_at"] is None
        assert any("skipping rejected retry schedule after lost race" in msg for msg in info_logs)


class TestQueuedAdmissionRecheckAndPrefetch:
    """Atomic queued admission, retry-loop policy enforcement, fallbacks, and FCM skip."""

    @pytest.mark.asyncio
    async def test_atomic_admission_blocks_deactivated_device_without_charging(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Deactivating a device during scope lookup stops send without charging.

        Given: A queued APNs delivery whose device is active initially.
        When: The device is deactivated during ``should_skip_send`` before
            ``admit_and_charge_apns_delivery`` runs.
        Then: ``apns.send`` is never called, the delivery becomes ``unregistered``,
            and ``attempt_count`` stays 0.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        async def _deactivate_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            await repo.deactivate_notification_device_scd2(
                device_pid,
                reason="user_unregistered",
                timestamp=_ts(1),
                session_id="revoke-during-scope",
                sequence_id=99,
            )
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(
            side_effect=_deactivate_during_scope
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "unregistered"
        assert final_row["attempt_count"] == 0

    @pytest.mark.asyncio
    async def test_atomic_admission_blocks_opt_out_during_scope_lookup_without_charging(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Opt-out landing during scope lookup cancels as ``routing_suppressed`` uncharged.

        Given: A queued APNs delivery initially permitted by routing preferences.
        When: A device preference disables the alert type while ``should_skip_send`` awaits.
        Then: ``apns.send`` is not called and the delivery becomes ``cancelled_scope``
            with reason ``routing_suppressed`` and ``attempt_count == 0``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        async def _opt_out_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            await repo.upsert_device_alert_pref(
                DeviceAlertPrefUpsertRow(
                    session_id="pref-during-scope",
                    sequence_id=99,
                    timestamp=_ts(1),
                    device_public_id=device_pid,
                    alert_type="order_fill_full",
                    enabled=False,
                )
            )
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(side_effect=_opt_out_during_scope)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "cancelled_scope"
        assert final_row["error_reason"] == "routing_suppressed"
        assert final_row["attempt_count"] == 0

    @pytest.mark.asyncio
    async def test_atomic_admission_blocks_push_beta_exclusion_without_charging(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Excluding the user from push-beta before atomic admission cancels uncharged.

        Given: A queued APNs delivery initially inside the active push-beta gate.
        When: Push-beta removes the user during ``should_skip_send`` before admission runs.
        Then: ``apns.send`` is not called and the delivery becomes ``cancelled_scope``
            with reason ``routing_suppressed`` and ``attempt_count == 0``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        beta = PushBetaConfig(enabled=True, user_public_ids=(user,))
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
        sidecar._push_beta_provider = lambda: beta

        async def _exclude_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            nonlocal beta
            beta = PushBetaConfig(enabled=True, user_public_ids=())
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(side_effect=_exclude_during_scope)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "cancelled_scope"
        assert final_row["error_reason"] == "routing_suppressed"
        assert final_row["attempt_count"] == 0

    @pytest.mark.asyncio
    async def test_queued_apns_happy_path_sends_once_via_atomic_admission(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Queued APNs happy path sends once via one atomic admission-and-charge call.

        Given: A queued APNs delivery with an active device, eligible preferences,
            and an active push-beta allowlist including the user.
        When: ``_attempt_on_queued_row`` runs.
        Then: ``apns.send`` is awaited once, status becomes ``sent`` with
            ``attempt_count == 1``, ``admit_and_charge_apns_delivery`` runs once,
            and neither ``get_apns_admission_context``, ``begin_delivery_attempt``,
            nor legacy user listing methods are awaited.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
        sidecar._push_beta_provider = lambda: PushBetaConfig(enabled=True, user_public_ids=(user,))
        atomic_spy = AsyncMock(wraps=repo.admit_and_charge_apns_delivery)
        context_spy = AsyncMock(side_effect=AssertionError("unexpected get_apns_admission_context"))
        bump_spy = AsyncMock(side_effect=AssertionError("unexpected begin_delivery_attempt"))
        legacy_devices = AsyncMock(side_effect=AssertionError("unexpected legacy devices read"))
        legacy_prefs = AsyncMock(side_effect=AssertionError("unexpected legacy prefs read"))
        legacy_defaults = AsyncMock(side_effect=AssertionError("unexpected legacy defaults read"))
        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", atomic_spy)
        monkeypatch.setattr(repo, "get_apns_admission_context", context_spy)
        monkeypatch.setattr(repo, "begin_delivery_attempt", bump_spy)
        monkeypatch.setattr(repo, "list_active_notification_devices_for_user", legacy_devices)
        monkeypatch.setattr(repo, "list_device_alert_prefs_for_user", legacy_prefs)
        monkeypatch.setattr(repo, "list_user_alert_defaults", legacy_defaults)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        apns.send.assert_awaited_once()
        assert atomic_spy.await_count == 1
        context_spy.assert_not_awaited()
        bump_spy.assert_not_awaited()
        legacy_devices.assert_not_awaited()
        legacy_prefs.assert_not_awaited()
        legacy_defaults.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "sent"
        assert final_row["attempt_count"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("unregister", "final_status"),
        [(False, "cancelled_scope"), (True, "unregistered")],
        ids=["opt-out", "device-removed"],
    )
    async def test_retry_loop_rechecks_revocation_and_opt_out(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
        unregister: bool,
        final_status: str,
    ) -> None:
        """Retry loop exercises revocation and preference opt-out across queued rows.

        Given: Two ready queued APNs rows in ``_process_retry_queue_loop``.
        When: Sending the first row revokes the second device or disables its preference.
        Then: Only the first push sends, and the second terminates in the retry loop
            as ``unregistered`` or ``cancelled_scope`` (``routing_suppressed``).
        """
        first_user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        second_user = "019dbb34-f439-77bd-afa8-ee5321d60308"
        for user in (first_user, second_user):
            await _seed_user(repo, user)
        first_device = await _seed_device(repo, first_user, device_token="a" * 64)
        second_device = await _seed_device(repo, second_user, device_token="b" * 64)
        first_event = await _seed_alert_event(repo, first_user)
        second_event = await _seed_alert_event(repo, second_user)
        past = datetime(2020, 1, 1, tzinfo=UTC)
        first_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=first_event["public_id"],
                device_public_id=first_device,
                user_public_id=first_user,
                status="queued",
                next_attempt_at=past,
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        second_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=second_event["public_id"],
                device_public_id=second_device,
                user_public_id=second_user,
                status="queued",
                next_attempt_at=past + timedelta(seconds=5),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        tick_at = _ts(2)
        sidecar, apns = _make_sidecar(repo, clock=lambda: tick_at)

        async def _send_then_mutate_policy(**kwargs: object) -> ApnsSendResult:
            if kwargs["device_token"] == "a" * 64:
                if unregister:
                    await repo.deactivate_notification_device_scd2(
                        second_device,
                        reason="user_unregistered",
                        timestamp=tick_at,
                        session_id="retry-policy",
                        sequence_id=10,
                    )
                else:
                    await repo.upsert_device_alert_pref(
                        DeviceAlertPrefUpsertRow(
                            session_id="retry-policy",
                            sequence_id=10,
                            timestamp=tick_at,
                            device_public_id=second_device,
                            alert_type="order_fill_full",
                            enabled=False,
                        )
                    )
            return ApnsSendResult(
                status_code=200, status="success", apns_id="apns-retry", description=""
            )

        apns.send = AsyncMock(side_effect=_send_then_mutate_policy)
        original_safe = sidecar._safe_attempt_on_queued_row

        async def _stop_after_second(
            row: AlertDeliveryRow,
            now: datetime,
            *,
            caches: _PrefetchedBatchCaches | None = None,
        ) -> None:
            await original_safe(row, now, caches=caches)
            if row["public_id"] == second_pid:
                await sidecar.stop()

        monkeypatch.setattr(sidecar, "_safe_attempt_on_queued_row", _stop_after_second)
        monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)

        await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=2.0)

        apns.send.assert_awaited_once()
        first = await repo.get_delivery_by_public_id(first_pid)
        second = await repo.get_delivery_by_public_id(second_pid)
        assert first is not None and first["status"] == "sent"
        assert second is not None and second["status"] == final_status
        assert second["attempt_count"] == 0
        assert second["error_reason"] == (None if unregister else "routing_suppressed")

    @pytest.mark.asyncio
    async def test_queued_row_without_device_pref_falls_back_to_user_default_suppression(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A queued row with no device prefs respects UserAlertDefault suppression.

        Given: An active APNs device with zero ``DeviceAlertPref`` rows and a
            ``UserAlertDefault`` disabling ``order_fill_full``.
        When: ``_drain_outbox`` evaluates the queued row.
        Then: ``apns.send`` is not called and the delivery becomes ``cancelled_scope``
            with reason ``routing_suppressed``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        await repo.upsert_user_alert_default(
            UserAlertDefaultUpsertRow(
                session_id="seed",
                sequence_id=3,
                timestamp=_ts(0),
                user_public_id=user,
                alert_type="order_fill_full",
                enabled=False,
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        await sidecar._drain_outbox(_ts(1))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "cancelled_scope"
        assert final_row["error_reason"] == "routing_suppressed"
        assert final_row["attempt_count"] == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("via_retry_loop", [False, True], ids=["drain", "retry-loop"])
    @pytest.mark.parametrize("seed_user_row", [True, False], ids=["null-lang", "missing-user"])
    async def test_drain_and_retry_fall_back_to_english_when_user_language_missing(
        self,
        repo: SQLAlchemyRepository,
        monkeypatch: pytest.MonkeyPatch,
        via_retry_loop: bool,
        seed_user_row: bool,
    ) -> None:
        """Missing or null recipient language falls back to EN in drain and retry.

        Given: A localized alert event whose recipient either has ``default_language=None``
            or has no active ``User`` row in the database.
        When: ``_drain_outbox`` or ``_process_retry_queue_loop`` dispatches the queued row.
        Then: ``apns.send`` receives the stored English ``title`` and ``body``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        if seed_user_row:
            await _seed_user(repo, user, default_language=None)
        device_pid = await _seed_device(repo, user)
        event_pid = await repo.insert_alert_event(
            AlertEventInsertRow(
                session_id="t",
                sequence_id=1,
                timestamp=_ts(0),
                user_public_id=user,
                alert_type="order_fill_full",
                priority="medium",
                title="Order filled",
                body="BUY 100 BTCUSD @ $50000.00 filled on Kraken",
                payload={
                    "title_loc_key": "alerts.title.order_fill_full",
                    "body_loc_key": "alerts.body.order_fill_full",
                    "body_loc_args": ["BUY", "100", "BTCUSD", "50000.00", "Kraken"],
                },
            )
        )
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event_pid,
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                next_attempt_at=datetime(2020, 1, 1, tzinfo=UTC),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        if via_retry_loop:
            original_safe = sidecar._safe_attempt_on_queued_row

            async def _stop_after_row(
                row: AlertDeliveryRow,
                now: datetime,
                *,
                caches: _PrefetchedBatchCaches | None = None,
            ) -> None:
                await original_safe(row, now, caches=caches)
                if row["public_id"] == delivery_pid:
                    await sidecar.stop()

            monkeypatch.setattr(sidecar, "_safe_attempt_on_queued_row", _stop_after_row)
            monkeypatch.setattr("snapper.application.notify.sidecar._RETRY_LOOP_INTERVAL_S", 0.01)
            await asyncio.wait_for(sidecar._process_retry_queue_loop(), timeout=2.0)
        else:
            await sidecar._drain_outbox(_ts(1))

        apns.send.assert_awaited_once()
        sent_alert = apns.send.await_args.kwargs["payload"]["aps"]["alert"]
        assert sent_alert["title"] == "Order filled"
        assert sent_alert["body"] == "BUY 100 BTCUSD @ $50000.00 filled on Kraken"

    @pytest.mark.asyncio
    async def test_prefetch_caches_skips_fcm_rows(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Batch prefetch skips ``provider='fcm'`` rows completely.

        Given: An FCM-only queued batch and a mixed APNs+FCM queued batch.
        When: ``_prefetch_caches_for_rows`` runs on each batch.
        Then: FCM-only runs zero bulk queries and the mixed batch prefetches only APNs IDs.
        """
        sidecar, _ = _make_sidecar(repo)
        events_spy = AsyncMock(return_value={})
        langs_spy = AsyncMock(return_value={})
        monkeypatch.setattr(repo, "get_alert_events_by_public_ids", events_spy)
        monkeypatch.setattr(repo, "get_default_languages_for_users", langs_spy)

        fcm_row: AlertDeliveryRow = {
            "public_id": "del-fcm",
            "session_id": "s",
            "sequence_id": 1,
            "timestamp": _ts(0),
            "known_to": KNOWN_TO_MAX,
            "alert_event_public_id": "evt-fcm",
            "device_public_id": "dev-fcm",
            "user_public_id": "user-fcm",
            "operator_public_id": None,
            "wallet_public_id": None,
            "status": "queued",
            "attempt_count": 0,
            "last_attempt_at": None,
            "next_attempt_at": None,
            "provider": "fcm",
            "apns_id": None,
            "error_reason": None,
            "created_at": _ts(0),
        }
        apns_row: AlertDeliveryRow = {
            "public_id": "del-apns",
            "session_id": "s",
            "sequence_id": 2,
            "timestamp": _ts(0),
            "known_to": KNOWN_TO_MAX,
            "alert_event_public_id": "evt-apns",
            "device_public_id": "dev-apns",
            "user_public_id": "user-apns",
            "operator_public_id": None,
            "wallet_public_id": None,
            "status": "queued",
            "attempt_count": 0,
            "last_attempt_at": None,
            "next_attempt_at": None,
            "provider": "apns",
            "apns_id": None,
            "error_reason": None,
            "created_at": _ts(0),
        }

        fcm_only_caches = await sidecar._prefetch_caches_for_rows([fcm_row])
        assert fcm_only_caches == _PrefetchedBatchCaches(events={}, languages={})
        events_spy.assert_not_awaited()
        langs_spy.assert_not_awaited()

        await sidecar._prefetch_caches_for_rows([fcm_row, apns_row])
        events_spy.assert_awaited_once_with(["evt-apns"])
        langs_spy.assert_awaited_once_with(["user-apns"])

    @pytest.mark.asyncio
    async def test_deadline_crossing_after_atomic_charge_expires_without_send(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A deadline passing after atomic admission-and-charge expires instead of sending.

        Given: A queued APNs delivery whose ``expires_at`` is ``_ts(5)`` and a clock
            initially at ``_ts(4)``.
        When: ``admit_and_charge_apns_delivery`` commits attempt 1 at ``_ts(4)`` and
            the clock advances to ``_ts(6)`` before the final deadline check.
        Then: ``apns.send`` is not called and the delivery fails as expired with
            ``attempt_count == 1``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="t",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(5),
                created_at=_ts(0),
            )
        )
        current_now = _ts(4)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_now)
        original_admit = repo.admit_and_charge_apns_delivery

        async def _advance_clock_after_charge(
            request: ApnsAdmissionRequest,
        ) -> ApnsAdmissionResult:
            nonlocal current_now
            outcome = await original_admit(request)
            current_now = _ts(6)
            return outcome

        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", _advance_clock_after_charge)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(4))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["error_reason"] == "expired during outage"
        assert final_row["attempt_count"] == 1
        assert final_row["timestamp"] == _ts(6)

    @pytest.mark.asyncio
    async def test_user_deactivated_cancel_before_charge_stops_without_send(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """A ``user_deactivated`` cancellation landing before charge prevents sending.

        Given: A queued APNs delivery active when scope lookup starts.
        When: ``cancel_pending_deliveries_for_user`` cancels the delivery while
            ``should_skip_send`` awaits before ``admit_and_charge_apns_delivery``.
        Then: Atomic admission refuses ``not_queued``, logs at INFO, never calls
            ``apns.send``, and leaves the row ``cancelled_scope`` with ``attempt_count == 0``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        async def _deactivate_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            await repo.cancel_pending_deliveries_for_user(
                user,
                transition_at=_ts(1),
                session_id="admin-deact",
                sequence_id=99,
            )
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(
            side_effect=_deactivate_during_scope
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        info_logs: list[str] = []
        handler_id = logger.add(info_logs.append, level="INFO")
        try:
            await sidecar._attempt_on_queued_row(row, _ts(1))
        finally:
            logger.remove(handler_id)

        apns.send.assert_not_awaited()
        assert any("no longer queued at admission time" in msg for msg in info_logs)
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "cancelled_scope"
        assert final_row["error_reason"] == "user_deactivated"
        assert final_row["attempt_count"] == 0

    @pytest.mark.asyncio
    async def test_repository_exception_during_atomic_admission_leaves_row_queued_uncharged(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A repository error during atomic admission logs a warning and preserves queue state.

        Given: A queued APNs delivery at ``attempt_count == 1`` with ``next_attempt_at=_ts(2)``.
        When: ``admit_and_charge_apns_delivery`` raises a transient exception.
        Then: The sidecar logs a warning, returns without raising or sending, and leaves
            the row ``queued`` with unchanged ``attempt_count`` and ``next_attempt_at``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=1,
                next_attempt_at=_ts(2),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(3))
        monkeypatch.setattr(
            repo,
            "admit_and_charge_apns_delivery",
            AsyncMock(side_effect=RuntimeError("pg serialization failure")),
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        warnings: list[str] = []
        info_logs: list[str] = []
        info_id = logger.add(info_logs.append, level="INFO")
        handler_id = logger.add(warnings.append, level="WARNING")
        try:
            await sidecar._attempt_on_queued_row(row, _ts(3))
        finally:
            logger.remove(info_id)
            logger.remove(handler_id)

        apns.send.assert_not_awaited()
        assert any("queued APNs admission failed" in msg for msg in warnings)
        assert not any("serialized out" in msg for msg in info_logs)
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "queued"
        assert final_row["attempt_count"] == 1
        assert final_row["next_attempt_at"] == _ts(2)

    @pytest.mark.asyncio
    async def test_atomic_admission_uses_refreshed_device_token_and_env(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Device token/env refreshed before atomic admission is used on the APNs send.

        Given: A queued APNs delivery targeting an active sandbox device with token ``a*64``.
        When: The device's active SCD2 row is refreshed with token ``b*64`` and env ``prod``
            during ``should_skip_send`` before ``admit_and_charge_apns_delivery`` runs.
        Then: ``apns.send`` is awaited once with ``device_token='b'*64`` and ``env='prod'``
            and the delivery transitions to ``sent``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user, device_token="a" * 64, env="sandbox")
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))

        async def _refresh_device_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            async with repo.session() as s:
                existing = (
                    await s.execute(
                        select(NotificationDevice).where(
                            NotificationDevice.public_id == device_pid,
                            NotificationDevice.known_to == KNOWN_TO_MAX,
                        )
                    )
                ).scalar_one()
                existing.known_to = _ts(1)
                await s.flush()
                s.add(
                    NotificationDevice(
                        public_id=device_pid,
                        session_id="refresh",
                        sequence_id=2,
                        timestamp=_ts(1),
                        known_to=KNOWN_TO_MAX,
                        user_public_id=user,
                        device_token="b" * 64,
                        provider="apns",
                        device_id=existing.device_id,
                        platform=existing.platform,
                        env="prod",
                        previews_mode=existing.previews_mode,
                        registered_at=existing.registered_at,
                        token_status="active",
                    )
                )
                await s.commit()
            return False

        sidecar._scope_revalidator = MagicMock()
        sidecar._scope_revalidator.should_skip_send = AsyncMock(
            side_effect=_refresh_device_during_scope
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        apns.send.assert_awaited_once()
        assert apns.send.await_args is not None
        assert apns.send.await_args.kwargs["device_token"] == "b" * 64
        assert apns.send.await_args.kwargs["env"] == "prod"
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "sent"

    @pytest.mark.asyncio
    async def test_live_fanout_path_keeps_using_bump_attempt_unchanged(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Live fan-out continues using ``begin_delivery_attempt`` without atomic queued admission.

        Given: A registered active user, APNs device, and matching rule.
        When: ``_dispatch`` runs ``_persist_and_fanout_row`` on a live event.
        Then: ``begin_delivery_attempt`` is awaited once, ``admit_and_charge_apns_delivery``
            is never awaited, ``apns.send`` is awaited once, and status becomes ``sent``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        await _seed_device(repo, user)
        reg = RuleRegistry()
        reg.register(_SingleRowRule(user_public_id=user, topic_prefix="live."))
        sidecar, apns = _make_sidecar(repo, registry=reg, clock=lambda: _ts(1))
        bump_spy = AsyncMock(wraps=repo.begin_delivery_attempt)
        atomic_spy = AsyncMock(side_effect=AssertionError("unexpected atomic queued admission"))
        monkeypatch.setattr(repo, "begin_delivery_attempt", bump_spy)
        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", atomic_spy)

        await sidecar._dispatch("live.order_fill", b"{}", _ts(1))

        bump_spy.assert_awaited_once()
        atomic_spy.assert_not_awaited()
        apns.send.assert_awaited_once()
        assert await repo.count_deliveries_by_status() == {"sent": 1}

    @pytest.mark.asyncio
    async def test_fcm_queued_row_leaves_apns_atomic_admission_untouched(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Queued FCM rows stay isolated from APNs atomic admission.

        Given: A queued ``provider='fcm'`` delivery row and a sidecar without Android configured.
        When: ``_attempt_on_queued_row`` processes the row.
        Then: Neither ``admit_and_charge_apns_delivery`` nor ``apns.send`` is awaited
            and the FCM row stays ``queued``.
        """
        fcm_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id="evt-fcm",
                device_public_id="dev-fcm",
                user_public_id="user-fcm",
                status="queued",
                provider="fcm",
                configuration_id="cfg-1",
                binding_id="bind-1",
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
        atomic_spy = AsyncMock(side_effect=AssertionError("unexpected APNs admission for FCM"))
        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", atomic_spy)
        row = await repo.get_delivery_by_public_id(fcm_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        atomic_spy.assert_not_awaited()
        apns.send.assert_not_awaited()
        after = await repo.get_delivery_by_public_id(fcm_pid)
        assert after is not None and after["status"] == "queued"

    def test_is_pg_serialization_failure_classifies_sqlstate_pgcode_and_type(self) -> None:
        """Pure classifier detects 40001 via sqlstate, pgcode, or SerializationError name.

        Given: Exceptions covering non-DBAPI errors, ``orig=None``, ``sqlstate='40001'``,
            ``pgcode='40001'``, ``SerializationError``, and another SQLSTATE ``55P03``.
        When: ``_is_pg_serialization_failure`` classifies each exception.
        Then: Only the PostgreSQL serialization failures return ``True``.
        """

        class _SqlstateError(Exception):
            def __init__(self, code: str) -> None:
                super().__init__(code)
                self.sqlstate = code

        class _PgcodeError(Exception):
            def __init__(self, code: str) -> None:
                super().__init__(code)
                self.pgcode = code

        class SerializationError(Exception):
            pass

        assert _is_pg_serialization_failure(RuntimeError("boom")) is False
        assert _is_pg_serialization_failure(DBAPIError("SELECT 1", {}, None)) is False
        assert (
            _is_pg_serialization_failure(DBAPIError("UPDATE", {}, _SqlstateError("40001"))) is True
        )
        assert _is_pg_serialization_failure(DBAPIError("UPDATE", {}, _PgcodeError("40001"))) is True
        assert (
            _is_pg_serialization_failure(
                DBAPIError("UPDATE", {}, SerializationError("concurrent update"))
            )
            is True
        )
        assert (
            _is_pg_serialization_failure(DBAPIError("UPDATE", {}, _SqlstateError("55P03"))) is False
        )

    @pytest.mark.asyncio
    async def test_pg_serialization_failure_during_atomic_admission_logs_info_and_leaves_row_queued(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Forced SQLSTATE 40001 during atomic admission logs INFO only and preserves queue state.

        Given: A queued APNs delivery at ``attempt_count == 1`` with ``next_attempt_at=_ts(2)``.
        When: ``admit_and_charge_apns_delivery`` raises a ``DBAPIError`` whose ``orig``
            carries ``sqlstate='40001'``.
        Then: The sidecar logs at INFO (zero WARNING or ERROR records), skips network
            outage backoff and ``apns.send``, and leaves the row ``queued`` with
            ``attempt_count == 1`` and ``next_attempt_at == _ts(2)``.
        """

        class _Sqlstate40001Error(Exception):
            sqlstate = "40001"

        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=1,
                next_attempt_at=_ts(2),
                expires_at=_ts(60),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(3))
        monkeypatch.setattr(
            repo,
            "admit_and_charge_apns_delivery",
            AsyncMock(
                side_effect=DBAPIError("UPDATE alert_deliveries", {}, _Sqlstate40001Error("40001"))
            ),
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        info_logs: list[str] = []
        warning_or_error_logs: list[str] = []
        info_id = logger.add(info_logs.append, level="INFO")
        warn_id = logger.add(warning_or_error_logs.append, level="WARNING")
        try:
            await sidecar._attempt_on_queued_row(row, _ts(3))
        finally:
            logger.remove(info_id)
            logger.remove(warn_id)

        apns.send.assert_not_awaited()
        assert any("serialized out" in msg for msg in info_logs)
        assert warning_or_error_logs == []
        assert sidecar._outage_windows == {}
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "queued"
        assert final_row["attempt_count"] == 1
        assert final_row["next_attempt_at"] == _ts(2)

    @pytest.mark.asyncio
    async def test_sidecar_passes_synchronous_predicate_called_once_to_atomic_admission(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Sidecar passes a pure synchronous ``admits`` callback invoked once in the repository.

        Given: A queued APNs delivery with an active device and eligible preferences.
        When: ``_attempt_on_queued_row`` invokes ``admit_and_charge_apns_delivery``.
        Then: ``inspect.iscoroutinefunction(request.admits)`` is ``False``, the callback
            executes synchronously once with an ``ApnsAdmissionContext`` returning a ``bool``
            (never awaitable), and the push sends once.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
        original_admit = repo.admit_and_charge_apns_delivery
        predicate_calls: list[tuple[ApnsAdmissionContext, bool]] = []

        async def _inspect_sync_predicate(request: ApnsAdmissionRequest) -> ApnsAdmissionResult:
            assert inspect.iscoroutinefunction(request.admits) is False
            original_predicate = request.admits

            def _recording_predicate(ctx: ApnsAdmissionContext) -> bool:
                admitted = original_predicate(ctx)
                assert inspect.isawaitable(admitted) is False
                predicate_calls.append((ctx, admitted))
                return admitted

            wrapped = ApnsAdmissionRequest(
                delivery_public_id=request.delivery_public_id,
                user_public_id=request.user_public_id,
                device_public_id=request.device_public_id,
                transition_at=request.transition_at,
                session_id=request.session_id,
                sequence_id=request.sequence_id,
                admits=_recording_predicate,
            )
            return await original_admit(wrapped)

        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", _inspect_sync_predicate)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(1))

        assert len(predicate_calls) == 1
        recorded_ctx, recorded_result = predicate_calls[0]
        assert recorded_ctx["device"] is not None
        assert recorded_ctx["device"]["public_id"] == device_pid
        assert recorded_result is True
        apns.send.assert_awaited_once()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None and final_row["status"] == "sent"

    @pytest.mark.asyncio
    async def test_post_snapshot_opt_out_allows_at_most_one_push_then_cancels_next_attempt(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An opt-out committed after snapshot allows at most one push before cancelling.

        Given: A queued APNs delivery initially admitted by routing preferences.
        When: The repository switches off the device alert preference immediately after
            returning an admitted charge for attempt 1 (simulating a post-snapshot
            opt-out), the first attempt sends with a retryable failure leaving the row
            queued, and the sidecar runs the next queued attempt.
        Then: Attempt 1 sends and charges once, attempt 2 sees the committed opt-out
            and refuses ``routing_suppressed``, the sidecar cancels the row as
            ``cancelled_scope`` (``routing_suppressed``), and no second send or charge
            occurs.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        now = _ts(1)
        retryable = ApnsSendResult(
            status_code=500, status="server_error", apns_id="", description=""
        )
        sidecar, apns = _make_sidecar(repo, send_result=retryable, clock=lambda: now)
        original_admit = repo.admit_and_charge_apns_delivery
        outcomes: list[ApnsAdmissionResult] = []

        async def _admit_then_commit_opt_out(
            request: ApnsAdmissionRequest,
        ) -> ApnsAdmissionResult:
            outcome = await original_admit(request)
            outcomes.append(outcome)
            if len(outcomes) == 1:
                await repo.upsert_device_alert_pref(
                    DeviceAlertPrefUpsertRow(
                        session_id="post-snapshot-opt-out",
                        sequence_id=10,
                        timestamp=now,
                        device_public_id=device_pid,
                        alert_type="order_fill_full",
                        enabled=False,
                    )
                )
            return outcome

        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", _admit_then_commit_opt_out)
        first_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert first_row is not None

        await sidecar._attempt_on_queued_row(first_row, now)

        apns.send.assert_awaited_once()
        queued_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert queued_row is not None
        assert queued_row["status"] == "queued"
        assert queued_row["attempt_count"] == 1

        now = _ts(2)
        await sidecar._attempt_on_queued_row(queued_row, now)

        assert len(outcomes) == 2
        assert isinstance(outcomes[0], ApnsAdmissionCharge)
        assert outcomes[0].attempt == 1
        assert isinstance(outcomes[1], ApnsAdmissionRefusal)
        assert outcomes[1].refusal == "routing_suppressed"
        assert outcomes[1].attempt_count == 1
        assert isinstance(outcomes[1].version_id, int)
        apns.send.assert_awaited_once()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "cancelled_scope"
        assert final_row["error_reason"] == "routing_suppressed"
        assert final_row["attempt_count"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal_kind", ["device_inactive", "routing_suppressed"])
    async def test_stale_refusal_attempt_count_mismatch_leaves_newer_attempt_untouched(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, refusal_kind: str
    ) -> None:
        """A stale admission refusal does not close a newer queued attempt charged in between.

        Given: A queued APNs delivery at ``attempt_count == 0`` whose admission returns
            ``ApnsAdmissionRefusal(refusal=refusal_kind, attempt_count=0, version_id=...)``.
        When: Before the sidecar persists its terminal refusal write, a competing worker
            charges attempt 1 via ``begin_delivery_attempt``.
        Then: The conditional refusal write returns ``False``, logs an INFO message noting
            the superseded attempt without raising, never calls ``apns.send``, leaves
            worker B's attempt queued at ``attempt_count == 1``, and allows worker B's
            later send outcome to be recorded.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        if refusal_kind == "device_inactive":
            await repo.deactivate_notification_device_scd2(
                device_pid,
                reason="user_unregistered",
                timestamp=_ts(1),
                session_id="deact",
                sequence_id=5,
            )
        else:
            await repo.upsert_device_alert_pref(
                DeviceAlertPrefUpsertRow(
                    session_id="opt-out",
                    sequence_id=5,
                    timestamp=_ts(1),
                    device_public_id=device_pid,
                    alert_type="order_fill_full",
                    enabled=False,
                )
            )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(2))
        original_admit = repo.admit_and_charge_apns_delivery

        async def _admit_then_rival_charge(
            request: ApnsAdmissionRequest,
        ) -> ApnsAdmissionResult:
            outcome = await original_admit(request)
            assert isinstance(outcome, ApnsAdmissionRefusal)
            assert outcome.refusal == refusal_kind
            assert outcome.attempt_count == 0
            assert isinstance(outcome.version_id, int)
            charged = await repo.begin_delivery_attempt(
                delivery_pid,
                transition_at=_ts(2),
                session_id="worker-b",
                sequence_id=20,
            )
            assert charged == 1
            return outcome

        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", _admit_then_rival_charge)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        info_logs: list[str] = []
        info_id = logger.add(info_logs.append, level="INFO")
        try:
            await sidecar._attempt_on_queued_row(row, _ts(2))
        finally:
            logger.remove(info_id)

        apns.send.assert_not_awaited()
        assert any(
            f"delivery={delivery_pid}" in msg
            and "refusal for attempt 0 version" in msg
            and "superseded by a newer attempt" in msg
            for msg in info_logs
        )
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "queued"
        assert final_row["attempt_count"] == 1
        assert final_row["error_reason"] is None
        await repo.mark_delivery_sent(
            delivery_pid,
            apns_id="apns-worker-b",
            transition_at=_ts(3),
            session_id="worker-b",
            sequence_id=21,
        )
        sent_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert sent_row is not None
        assert sent_row["status"] == "sent"
        assert sent_row["apns_id"] == "apns-worker-b"
        assert sent_row["attempt_count"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "refusal_kind", ["device_inactive", "routing_suppressed", "not_queued"]
    )
    async def test_matching_refusal_transitions_terminal_and_not_queued_writes_nothing(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, refusal_kind: str
    ) -> None:
        """Matching refusal transitions terminal at observed count; ``not_queued`` writes nothing.

        Given: A queued APNs delivery at ``attempt_count == 1``.
        When: Atomic admission refuses ``device_inactive`` or ``routing_suppressed`` at
            matching count ``1``, or refuses ``not_queued`` after concurrent cancellation.
        Then: Matching refusals transition to ``unregistered`` or ``cancelled_scope``,
            while ``not_queued`` performs zero terminal repository writes.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=1,
                next_attempt_at=_ts(1),
                created_at=_ts(0),
            )
        )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(2))
        unreg_spy = AsyncMock(wraps=repo.mark_delivery_unregistered)
        unreg_attempt_spy = AsyncMock(wraps=repo.mark_delivery_unregistered_at_attempt)
        cancel_spy = AsyncMock(wraps=repo.mark_delivery_cancelled)
        cancel_attempt_spy = AsyncMock(wraps=repo.mark_delivery_cancelled_at_attempt)
        monkeypatch.setattr(repo, "mark_delivery_unregistered", unreg_spy)
        monkeypatch.setattr(repo, "mark_delivery_unregistered_at_attempt", unreg_attempt_spy)
        monkeypatch.setattr(repo, "mark_delivery_cancelled", cancel_spy)
        monkeypatch.setattr(repo, "mark_delivery_cancelled_at_attempt", cancel_attempt_spy)

        if refusal_kind == "device_inactive":
            await repo.deactivate_notification_device_scd2(
                device_pid,
                reason="user_unregistered",
                timestamp=_ts(1),
                session_id="deact",
                sequence_id=5,
            )
        elif refusal_kind == "routing_suppressed":
            await repo.upsert_device_alert_pref(
                DeviceAlertPrefUpsertRow(
                    session_id="opt-out",
                    sequence_id=5,
                    timestamp=_ts(1),
                    device_public_id=device_pid,
                    alert_type="order_fill_full",
                    enabled=False,
                )
            )
        else:
            await repo.mark_delivery_cancelled(
                delivery_pid,
                reason="admin",
                transition_at=_ts(1),
                session_id="admin",
                sequence_id=5,
            )
            cancel_spy.reset_mock()

        queued_row: AlertDeliveryRow = {
            "public_id": delivery_pid,
            "session_id": "seed",
            "sequence_id": 2,
            "timestamp": _ts(0),
            "known_to": KNOWN_TO_MAX,
            "alert_event_public_id": event["public_id"],
            "device_public_id": device_pid,
            "user_public_id": user,
            "operator_public_id": None,
            "wallet_public_id": None,
            "status": "queued",
            "attempt_count": 1,
            "last_attempt_at": None,
            "next_attempt_at": _ts(1),
            "provider": "apns",
            "apns_id": None,
            "error_reason": None,
            "created_at": _ts(0),
        }

        await sidecar._attempt_on_queued_row(queued_row, _ts(2))

        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        if refusal_kind == "device_inactive":
            assert final_row["status"] == "unregistered"
            unreg_attempt_spy.assert_awaited_once()
            unreg_spy.assert_not_awaited()
        elif refusal_kind == "routing_suppressed":
            assert final_row["status"] == "cancelled_scope"
            assert final_row["error_reason"] == "routing_suppressed"
            cancel_attempt_spy.assert_awaited_once()
            cancel_spy.assert_not_awaited()
        else:
            assert final_row["status"] == "cancelled_scope"
            unreg_attempt_spy.assert_not_awaited()
            unreg_spy.assert_not_awaited()
            cancel_spy.assert_not_awaited()
            cancel_attempt_spy.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_scope_check_clock_advance_expires_before_charge_without_increment(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A clock advance across the scope check expires the row uncharged at original count.

        Given: A queued APNs delivery at ``attempt_count == 1`` with ``expires_at == _ts(5)``
            and a clock initially returning ``_ts(4)``.
        When: ``ScopeRevalidator.should_skip_send`` advances the clock to ``_ts(6)`` before
            returning ``False``.
        Then: The pre-charge deadline check resamples the fresh clock, never invokes
            ``admit_and_charge_apns_delivery`` or ``apns.send``, and expires the delivery
            with its original ``attempt_count == 1`` and ``timestamp == _ts(6)``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=2,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                attempt_count=1,
                expires_at=_ts(5),
                created_at=_ts(0),
            )
        )
        current_now = _ts(4)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_now)
        admit_spy = AsyncMock(wraps=repo.admit_and_charge_apns_delivery)
        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", admit_spy)

        async def _advance_clock_during_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            nonlocal current_now
            current_now = _ts(6)
            return False

        monkeypatch.setattr(
            sidecar._scope_revalidator, "should_skip_send", _advance_clock_during_scope
        )
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None

        await sidecar._attempt_on_queued_row(row, _ts(4))

        admit_spy.assert_not_awaited()
        apns.send.assert_not_awaited()
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["error_reason"] == "expired during outage"
        assert final_row["attempt_count"] == 1
        assert final_row["timestamp"] == _ts(6)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal_kind", ["device_inactive", "routing_suppressed"])
    async def test_stale_refusal_same_attempt_count_schedule_rewrite_leaves_successor_untouched(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, refusal_kind: str
    ) -> None:
        """A schedule rewrite at the same ``attempt_count`` leaves the rewritten row queued.

        Given: A queued APNs delivery at ``attempt_count == 0`` whose admission refuses
            with ``refusal_kind`` and the initial SCD2 version ``id``.
        When: Before the sidecar writes its guarded terminal refusal, another worker
            rewrites the delivery's retry schedule via ``update_delivery_retry_schedule``
            (leaving ``attempt_count == 0`` unchanged but advancing the SCD2 row ``id``).
        Then: The guarded terminal write refuses with ``False``, logs at INFO, sends no
            APNs request, and preserves the rewritten queued row and schedule.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await _seed_queued_delivery(
            repo,
            event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
        )
        if refusal_kind == "device_inactive":
            await repo.deactivate_notification_device_scd2(
                device_pid,
                reason="user_unregistered",
                timestamp=_ts(1),
                session_id="deact",
                sequence_id=5,
            )
        else:
            await repo.upsert_device_alert_pref(
                DeviceAlertPrefUpsertRow(
                    session_id="opt-out",
                    sequence_id=5,
                    timestamp=_ts(1),
                    device_public_id=device_pid,
                    alert_type="order_fill_full",
                    enabled=False,
                )
            )
        sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(2))
        original_admit = repo.admit_and_charge_apns_delivery

        async def _admit_then_rewrite_schedule(
            request: ApnsAdmissionRequest,
        ) -> ApnsAdmissionResult:
            outcome = await original_admit(request)
            rewritten = await repo.update_delivery_retry_schedule(
                delivery_pid,
                attempt_count=0,
                next_attempt_at=_ts(5),
                error_reason="schedule_rewrite",
                transition_at=_ts(2),
                session_id="worker-b",
                sequence_id=20,
            )
            assert rewritten is True
            return outcome

        monkeypatch.setattr(repo, "admit_and_charge_apns_delivery", _admit_then_rewrite_schedule)
        row = await repo.get_delivery_by_public_id(delivery_pid)
        assert row is not None
        info_logs: list[str] = []
        info_id = logger.add(info_logs.append, level="INFO")
        try:
            await sidecar._attempt_on_queued_row(row, _ts(2))
        finally:
            logger.remove(info_id)

        apns.send.assert_not_awaited()
        assert any(
            f"delivery={delivery_pid}" in msg
            and "superseded by a newer attempt or delivery version; leaving it untouched" in msg
            for msg in info_logs
        )
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "queued"
        assert final_row["attempt_count"] == 0
        assert final_row["next_attempt_at"] == _ts(5)
        assert final_row["error_reason"] == "schedule_rewrite"

    @pytest.mark.asyncio
    async def test_malformed_guarded_refusal_without_version_raises_value_error(
        self, repo: SQLAlchemyRepository
    ) -> None:
        """Guarded refusal handling rejects missing version identity so None cannot bypass it.

        Given: A malformed ``ApnsAdmissionRefusal`` for ``device_inactive`` missing
            ``version_id`` or ``attempt_count``.
        When: ``_handle_queued_admission_refusal`` processes the refusal.
        Then: ``ValueError`` is raised before any repository write is attempted.
        """
        sidecar, _ = _make_sidecar(repo, clock=lambda: _ts(1))
        with pytest.raises(ValueError, match="requires version_id and attempt_count"):
            await sidecar._handle_queued_admission_refusal(
                "del-missing-version",
                ApnsAdmissionRefusal(refusal="device_inactive"),
            )

    @pytest.mark.asyncio
    async def test_live_fanout_scope_check_clock_advance_bumps_before_expiring_without_send(
        self, repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Live fan-out keeps pre-bump deadline at initial clock, bumps, then expires before send.

        Given: A queued APNs delivery expiring at ``_ts(5)`` dispatched via the live
            fan-out path (``_attempt_once``) with clock initially at ``_ts(4)``.
        When: The initial ``should_skip_send`` advances the clock to ``_ts(6)`` and
            returns ``False``.
        Then: The live path preserves its pre-change order (charges via
            ``begin_delivery_attempt`` first, then expires before ``apns.send`` using
            fresh ``_ts(6)``) leaving ``status == 'failed'`` and ``attempt_count == 1``.
        """
        user = "019dbb34-f439-77bd-afa8-ee5321d60307"
        await _seed_user(repo, user)
        device_pid = await _seed_device(repo, user)
        event = await _seed_alert_event(repo, user)
        delivery_pid = await repo.insert_alert_delivery(
            AlertDeliveryInsertRow(
                session_id="seed",
                sequence_id=1,
                timestamp=_ts(0),
                alert_event_public_id=event["public_id"],
                device_public_id=device_pid,
                user_public_id=user,
                status="queued",
                expires_at=_ts(5),
                created_at=_ts(0),
            )
        )
        device = (await repo.list_active_notification_devices_for_user(user))[0]
        current_now = _ts(4)
        sidecar, apns = _make_sidecar(repo, clock=lambda: current_now)
        call_order: list[str] = []
        original_bump = repo.begin_delivery_attempt
        original_fail = repo.mark_delivery_failed

        async def _advance_on_first_scope(
            _event: AlertEventRow, _repo: Repository, _now: datetime
        ) -> bool:
            nonlocal current_now
            call_order.append("scope")
            if len(call_order) == 1:
                current_now = _ts(6)
            return False

        async def _record_bump(
            public_id: str, *, transition_at: datetime, session_id: str, sequence_id: int
        ) -> int | None:
            call_order.append("bump")
            return await original_bump(
                public_id,
                transition_at=transition_at,
                session_id=session_id,
                sequence_id=sequence_id,
            )

        async def _record_fail(
            public_id: str,
            error_reason: str,
            *,
            transition_at: datetime,
            session_id: str,
            sequence_id: int,
        ) -> None:
            call_order.append("fail")
            await original_fail(
                public_id,
                error_reason,
                transition_at=transition_at,
                session_id=session_id,
                sequence_id=sequence_id,
            )

        monkeypatch.setattr(sidecar._scope_revalidator, "should_skip_send", _advance_on_first_scope)
        monkeypatch.setattr(repo, "begin_delivery_attempt", _record_bump)
        monkeypatch.setattr(repo, "mark_delivery_failed", _record_fail)

        await sidecar._attempt_once(delivery_pid, device, event, _ts(4))

        apns.send.assert_not_awaited()
        assert call_order == ["scope", "bump", "scope", "fail"]
        final_row = await repo.get_delivery_by_public_id(delivery_pid)
        assert final_row is not None
        assert final_row["status"] == "failed"
        assert final_row["error_reason"] == "expired during outage"
        assert final_row["attempt_count"] == 1
        assert final_row["timestamp"] == _ts(6)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "key"),
    [
        ("live_halt_latched", "live_halt.crash"),
        ("critical_system_error", "live_wallet_credential.crash"),
        ("order_unknown", "live_wallet_fill.crash"),
        ("drift", "drift.crash"),
    ],
)
async def test_crash_after_safety_alert_commit_leaves_queued_delivery(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, kind: str, key: str
) -> None:
    """A crash at the first publish must leave a durable push for the restart drain.

    Given: A safety page has an eligible device.
    When: Publishing fails and a duplicate page arrives.
    Then: One committed delivery remains ready for the outbox drain.
    """
    user = "019dbb34-f439-77bd-afa8-ee5321d60307"
    await _seed_user(repo, user)
    await _seed_device(repo, user)
    sidecar, apns = _make_sidecar(repo)
    row = AlertEventInsertRow(
        user_public_id=user,
        alert_type=kind,
        priority="high",
        is_safety_critical=True,
        title="Stop",
        body="Stop",
        dedup_key=key,
    )
    monkeypatch.setattr(
        sidecar, "_publish_alert_event_frame", AsyncMock(side_effect=RuntimeError("crash"))
    )
    with pytest.raises(RuntimeError, match="crash"):
        await sidecar._persist_and_fanout_row(row, _ts())
    await sidecar._persist_and_fanout_row(row, _ts(1))
    queued = await repo.list_queued_deliveries_all()
    assert len(queued) == 1
    assert queued[0]["user_public_id"] == user
    apns.send.assert_not_awaited()
    restarted, provider = _make_sidecar(repo, clock=lambda: _ts(2))
    await restarted._drain_outbox(_ts(2))
    provider.send.assert_awaited_once()
    assert not await repo.list_queued_deliveries_all()


async def _seed_overlapping_apns_attempts(
    repo: SQLAlchemyRepository,
) -> tuple[AlertDeliveryRow, NotificationDeviceRow, AlertEventRow]:
    """Provide one delivery to both the live fan-out and the retry loop."""
    user = "019dbb34-f439-77bd-afa8-ee5321d60307"
    await _seed_user(repo, user)
    device_pid = await _seed_device(repo, user)
    device = (await repo.list_active_notification_devices_for_user(user))[0]
    event = await _seed_alert_event(repo, user)
    await _seed_queued_delivery(
        repo, event_public_id=event["public_id"], device_public_id=device_pid, user_public_id=user
    )
    (row,) = await repo.list_deliveries_ready_for_retry(_ts(1))
    return row, device, event


@pytest.mark.asyncio
@pytest.mark.parametrize("queued_first", [False, True], ids=["live-first", "retry-first"])
@pytest.mark.parametrize("cancel_first", [False, True], ids=["timeout", "cancel"])
async def test_live_and_retry_share_one_in_flight_delivery(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    queued_first: bool,
    cancel_first: bool,
) -> None:
    """Overlapping live and queued attempts charge once and leave retries possible.

    Given a delivery visible to both live fan-out and the retry loop,
    when one path competes during scope validation and again during the APNs call,
    then only the first attempt is charged. After timeout or cancellation a due
    retry uses the original APNs ID.
    """
    row, device, event = await _seed_overlapping_apns_attempts(repo)
    pid = row["public_id"]
    sidecar, apns = _make_sidecar(repo, clock=lambda: _ts(1))
    checking, resume_check = asyncio.Event(), asyncio.Event()
    sending, finish_send = asyncio.Event(), asyncio.Event()

    async def attempt(*, queued: bool) -> None:
        """Enter the same delivery through either dispatch path."""
        if queued:
            await sidecar._attempt_on_queued_row(row, _ts(1))
        else:
            await sidecar._attempt_once(pid, device, event, _ts(1))

    async def pause_scope(*_args: object) -> bool:
        """Hold the owner at the first await before either path can charge."""
        assert not checking.is_set() or resume_check.is_set()
        checking.set()
        await resume_check.wait()
        return False

    async def pause_send(**_kwargs: object) -> ApnsSendResult:
        """Stay in flight until the test cancels the owner or triggers a timeout."""
        assert not sending.is_set()
        sending.set()
        await finish_send.wait()
        raise TimeoutError("APNs timeout")

    scope = AsyncMock(side_effect=pause_scope)
    monkeypatch.setattr(sidecar._scope_revalidator, "should_skip_send", scope)
    apns.send.side_effect = pause_send
    async with asyncio.timeout(10), asyncio.TaskGroup() as group:
        owner = group.create_task(attempt(queued=queued_first))
        await checking.wait()
        await attempt(queued=not queued_first)
        scope.assert_awaited_once()
        resume_check.set()
        await sending.wait()
        await attempt(queued=not queued_first)
        apns.send.assert_awaited_once()
        if cancel_first:
            owner.cancel()
        else:
            finish_send.set()

    assert owner.cancelled() is cancel_first
    (due,) = await repo.list_deliveries_ready_for_retry(_ts(2))
    assert due["attempt_count"] == 1
    assert due["next_attempt_at"] == (None if cancel_first else _ts(1) + timedelta(seconds=30))
    apns.send.side_effect = None
    _pin_clock(sidecar, _ts(2))
    await sidecar._attempt_on_queued_row(due, _ts(2))
    final = await repo.get_delivery_by_public_id(pid)
    assert final is not None and final["status"] == "sent" and final["attempt_count"] == 2
    ids = [call.kwargs["options"].notification_id for call in apns.send.await_args_list]
    assert ids == [_apns_notification_id(pid)] * 2


@pytest.mark.asyncio
async def test_apns_resend_carries_same_notification_id_across_retry_and_restart(
    repo: SQLAlchemyRepository,
) -> None:
    """A retried delivery reuses the same deterministic ``apns-id`` across restarts.

    Given: Two queued APNs deliveries for the same user where the first
        delivery fails with a retryable network exception on its initial
        attempt and is later drained by a fresh ``NotifySidecar`` instance.
    When: The first sidecar attempts delivery 1, a restarted sidecar drains
        the outbox after backoff elapses, and delivery 2 is also sent.
    Then: Both attempts for delivery 1 pass the exact same canonical UUIDv5
        ``notification_id`` to ``apns.send``, while delivery 2 passes a
        different canonical UUIDv5 ``notification_id``.
    """
    user = "019dbb34-f439-77bd-afa8-ee5321d60307"
    await _seed_user(repo, user)
    device_pid = await _seed_device(repo, user)
    event = await _seed_alert_event(repo, user)

    first_delivery_pid = await repo.insert_alert_delivery(
        AlertDeliveryInsertRow(
            session_id="t",
            sequence_id=1,
            timestamp=_ts(0),
            alert_event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
            status="queued",
            expires_at=_ts(3600),
            created_at=_ts(0),
        )
    )
    second_delivery_pid = await repo.insert_alert_delivery(
        AlertDeliveryInsertRow(
            session_id="t",
            sequence_id=2,
            timestamp=_ts(0),
            alert_event_public_id=event["public_id"],
            device_public_id=device_pid,
            user_public_id=user,
            status="queued",
            expires_at=_ts(3600),
            created_at=_ts(0),
        )
    )

    first_row = await repo.get_delivery_by_public_id(first_delivery_pid)
    assert first_row is not None
    initial_sidecar, initial_apns = _make_sidecar(
        repo,
        send_result=MaxAttemptsExceeded(),
        clock=lambda: _ts(1),
    )
    await initial_sidecar._attempt_on_queued_row(first_row, _ts(1))
    initial_apns.send.assert_awaited_once()
    first_options = initial_apns.send.await_args.kwargs["options"]
    first_attempt_id = first_options.notification_id
    assert isinstance(first_attempt_id, str)
    assert first_attempt_id == _apns_notification_id(first_delivery_pid)
    parsed_first = UUID(first_attempt_id)
    assert parsed_first.version == 5
    assert str(parsed_first) == first_attempt_id

    restarted_sidecar, restarted_apns = _make_sidecar(repo, clock=lambda: _ts(1200))
    await restarted_sidecar._drain_outbox(_ts(1200))
    assert restarted_apns.send.await_count == 2
    sent_ids = [
        call.kwargs["options"].notification_id for call in restarted_apns.send.await_args_list
    ]
    second_expected_id = _apns_notification_id(second_delivery_pid)
    assert second_expected_id != first_attempt_id
    assert set(sent_ids) == {first_attempt_id, second_expected_id}
    parsed_second = UUID(second_expected_id)
    assert parsed_second.version == 5
    assert str(parsed_second) == second_expected_id
