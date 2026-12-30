"""Tests for the informational Kraken Spot new-listing alert rule and wire schema."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError
from sqlalchemy import select

from snapper.application.notify.apns_client import ApnsClientPool
from snapper.application.notify.apns_client import ApnsSendResult
from snapper.application.notify.rules.base import RuleRegistry
from snapper.application.notify.rules.kraken_spot_listing import (
    KRAKEN_SPOT_LISTING_ALERTS_SETTING_KEY,
)
from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_LISTING_DEDUP_PREFIX
from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_NEW_LISTING_TOPIC
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotListingRule
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotNewListingPage
from snapper.application.notify.rules.kraken_spot_listing import ListingCohort
from snapper.application.notify.rules.kraken_spot_listing import MarketCapStatus
from snapper.application.notify.rules.kraken_spot_listing import kraken_spot_listing_dedup_key
from snapper.application.notify.rules.kraken_spot_listing import (
    parse_kraken_spot_listing_alerts_config,
)
from snapper.application.notify.rules.registry_factory import load_default_registry
from snapper.application.notify.sidecar import NotifySidecar
from snapper.auth.domain.roles import UserRole
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiDelegate
from snapper.data.models import AlertDelivery
from snapper.data.models import AlertEvent
from snapper.data.models import Setting
from snapper.data.models import User
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import DeviceAlertPrefUpsertRow
from snapper.data.repository_types import NotificationDeviceUpsertRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber


def _sample_page(
    *,
    canonical_base: str = "NEWCOIN",
    pairs: tuple[str, ...] | None = None,
    market_cap_status: MarketCapStatus = "unknown",
    market_cap: tuple[float | None, datetime | None, str | None] = (None, None, None),
    cohort: ListingCohort = "broad",
) -> KrakenSpotNewListingPage:
    """Build a valid synthetic new-listing bus notice for unit tests."""
    observed = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    tradable = datetime(2026, 12, 28, 12, 1, tzinfo=UTC)
    cap_usd, cap_at, cap_source = market_cap
    return KrakenSpotNewListingPage(
        public_id="01975a8b-3c7d-7000-8000-000000000001",
        timestamp=tradable,
        session_id="01975a8b-3c7d-7000-8000-000000000002",
        sequence_id=1,
        canonical_base=canonical_base,
        exchange_base=canonical_base,
        pairs=pairs if pairs is not None else (f"{canonical_base}/USD",),
        first_observed_at=observed,
        first_tradable_at=tradable,
        feed_subscribed_at=datetime(2026, 12, 28, 12, 1, 2, tzinfo=UTC),
        first_trade_at=datetime(2026, 12, 28, 12, 1, 15, tzinfo=UTC),
        market_cap_usd=cap_usd,
        market_cap_observed_at=cap_at,
        market_cap_source=cap_source,
        market_cap_status=market_cap_status,
        cohort=cohort,
    )


async def _seed_user(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    role: UserRole,
    is_active: bool = True,
    register_ai_delegate: bool = False,
) -> None:
    """Seed one user row with an optional AI delegate marker."""
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    async with repo.session() as session:
        session.add(
            User(
                public_id=public_id,
                username=f"user_{public_id}",
                email=f"{public_id}@example.test",
                password_hash="x",
                role=role.value,
                is_active=is_active,
                created_at=now,
                session_id="test",
                sequence_id=1,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
            )
        )
        if register_ai_delegate:
            session.add(
                AiDelegate(
                    public_id=f"del-{public_id}",
                    user_public_id=public_id,
                    created_at=now,
                    updated_at=now,
                )
            )
        await session.commit()


async def _attach_low_priority_device(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
) -> None:
    """Register one active APNs device allowing low-priority system-error alerts."""
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    device_pid = await repo.upsert_notification_device(
        NotificationDeviceUpsertRow(
            user_public_id=public_id,
            device_token=f"token-{public_id}",
            device_id=f"ios-{public_id}",
            env="sandbox",
            registered_at=now,
            session_id="test",
            sequence_id=1,
            timestamp=now,
        )
    )
    await repo.upsert_device_alert_pref(
        DeviceAlertPrefUpsertRow(
            device_public_id=device_pid,
            alert_type="critical_system_error",
            operator_public_id=None,
            wallet_public_id=None,
            enabled=True,
            min_priority="low",
            quiet_hours_start_min=None,
            quiet_hours_end_min=None,
            timezone="UTC",
            mute_until=None,
            session_id="test",
            sequence_id=2,
            timestamp=now,
        )
    )


async def _seed_listing_setting(
    repo: SQLAlchemyRepository,
    *,
    value: str,
    is_encrypted: bool = False,
) -> None:
    """Insert one active ``kraken_spot_listing_alerts_config`` setting row."""
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    async with repo.session() as session:
        session.add(
            Setting(
                public_id=f"setting-{abs(hash(value)) % 100000}",
                key=KRAKEN_SPOT_LISTING_ALERTS_SETTING_KEY,
                value=value,
                category="notifications",
                description="Kraken Spot listing alerts opt-in",
                is_encrypted=is_encrypted,
                updated_by="owner-1",
                session_id="test",
                sequence_id=1,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()


def _build_sidecar(
    repo: SQLAlchemyRepository,
    *,
    now: datetime,
) -> tuple[NotifySidecar, AsyncMock, AsyncMock]:
    """Wire a real ``NotifySidecar`` over ``repo`` with deterministic clock and mock outputs."""
    apns = MagicMock(spec=ApnsClientPool)
    apns.send = AsyncMock(
        return_value=ApnsSendResult(
            status_code=200,
            status="success",
            apns_id="apns-1",
            description="",
        )
    )
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = SequenceTracker()
    publisher.send = AsyncMock()
    sidecar = NotifySidecar(
        subscriber=MagicMock(spec=ValidatedSubscriber),
        repo=repo,
        apns=apns,
        apns_topic="ie.klatt.snapper.test",
        tracker=SequenceTracker(),
        publisher=publisher,
        registry=load_default_registry(),
    )
    sidecar._clock = lambda: now
    return sidecar, apns.send, publisher.send


def test_page_rejects_fabricated_or_incomplete_market_cap_provenance() -> None:
    """Reject notices that violate circulating market-cap provenance or cohort rules.

    Given: Invalid combinations of market-cap status, value, timestamp, source,
        asset identity, and low-cap cohort membership.
    When: ``KrakenSpotNewListingPage`` validates each payload.
    Then: Validation raises ``ValidationError`` for every invalid combination.
    """
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    with pytest.raises(ValidationError):
        _sample_page(canonical_base="   ")
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="matched", market_cap=(None, None, None))
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="matched", market_cap=(-10.0, None, None))
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="matched", market_cap=(10_000_000.0, None, None))
    with pytest.raises(ValidationError):
        _sample_page(
            market_cap_status="matched",
            market_cap=(10_000_000.0, now, "   "),
        )
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="unknown", market_cap=(10_000_000.0, None, None))
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="ambiguous", market_cap=(None, None, "catalog"))
    with pytest.raises(ValidationError):
        _sample_page(market_cap_status="unknown", cohort="low_cap")


def test_config_parser_fails_closed_and_dedup_key_clamps_long_asset_names() -> None:
    """Fail closed on absent/malformed config and clamp oversized keys deterministically.

    Given: Absent, malformed, non-object, disabled, invalid-recipient, and valid
        opt-in config JSON values plus short and oversized asset tickers.
    When: ``parse_kraken_spot_listing_alerts_config`` and
        ``kraken_spot_listing_dedup_key`` parse and format them.
    Then: Only explicit boolean ``enabled=True`` with valid string recipient lists
        enables delivery, and dedup keys remain deterministically bounded to 200 chars.
    """
    assert parse_kraken_spot_listing_alerts_config(None).enabled is False
    assert parse_kraken_spot_listing_alerts_config("").enabled is False
    assert parse_kraken_spot_listing_alerts_config("{not-json").enabled is False
    assert parse_kraken_spot_listing_alerts_config("[]").enabled is False
    assert parse_kraken_spot_listing_alerts_config('{"enabled": "yes"}').enabled is False
    assert parse_kraken_spot_listing_alerts_config('{"enabled": false}').enabled is False
    assert (
        parse_kraken_spot_listing_alerts_config(
            '{"enabled": true, "recipient_user_public_ids": "owner-1"}'
        ).enabled
        is False
    )
    assert (
        parse_kraken_spot_listing_alerts_config(
            '{"enabled": true, "recipient_user_public_ids": ["   "]}'
        ).enabled
        is False
    )

    assert not parse_kraken_spot_listing_alerts_config(
        '{"enabled": true, "recipient_user_ids": ["unknown-key"]}'
    ).enabled
    enabled_all = parse_kraken_spot_listing_alerts_config('{"enabled": true}')
    assert enabled_all.enabled is True
    assert enabled_all.recipient_user_public_ids == ()

    enabled_subset = parse_kraken_spot_listing_alerts_config(
        '{"enabled": true, "recipient_user_public_ids": [" owner-1 ", "owner-1", "owner-2"]}'
    )
    assert enabled_subset.enabled is True
    assert enabled_subset.recipient_user_public_ids == ("owner-1", "owner-2")

    short_key = kraken_spot_listing_dedup_key("newcoin")
    assert short_key == f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}NEWCOIN"
    long_asset = "A" * 240
    clamped = kraken_spot_listing_dedup_key(long_asset)
    assert len(clamped) == 128
    assert clamped.startswith(KRAKEN_SPOT_LISTING_DEDUP_PREFIX)
    assert clamped == kraken_spot_listing_dedup_key(long_asset)


@pytest.mark.asyncio
async def test_rule_emits_low_priority_owner_alert_and_deduplicates_after_restart() -> None:
    """Emit one low-priority non-safety alert per opted-in human owner and suppress repeats.

    Given: Two active human owners where one already received the alert prior to
        restart, plus one AI delegate excluded even if holding owner permission,
        and matched, unknown, encrypted-setting, and disabled-setting cases.
    When: ``KrakenSpotListingRule.evaluate`` processes the bus notices.
    Then: Disabled or encrypted settings return ``[]``, only the unnotified human
        owner receives a bounded low-priority non-safety row, and bad topics/payloads
        or empty owner sets yield empty lists.
    """
    rule = KrakenSpotListingRule()
    now = datetime(2026, 12, 28, 12, 2, tzinfo=UTC)
    repo = MagicMock(spec=Repository)
    repo.get_active_setting_value = AsyncMock(return_value=('{"enabled": true}', False))
    repo.list_users_with_permission = AsyncMock(
        return_value=["owner-2", "owner-1", "delegate-owner"]
    )
    repo.get_ai_delegate_by_user_public_id = AsyncMock(
        side_effect=lambda uid: {"public_id": "del-1"} if uid == "delegate-owner" else None
    )
    repo.list_alert_events_with_dedup_key = AsyncMock(
        side_effect=[[{"public_id": "prior-alert"}], []]
    )
    matched_page = _sample_page(
        canonical_base="TINY",
        market_cap_status="matched",
        market_cap=(
            15_000_000.0,
            datetime(2026, 12, 28, 11, 55, tzinfo=UTC),
            "coingecko_circulating",
        ),
        cohort="low_cap",
    )

    rows = await rule.evaluate(
        KRAKEN_SPOT_NEW_LISTING_TOPIC,
        matched_page.model_dump_json().encode("utf-8"),
        repo,
        now,
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["user_public_id"] == "owner-2"
    assert row["priority"] == "low"
    assert row["is_safety_critical"] is False
    assert row["dedup_key"] == f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}TINY"
    assert "$15,000,000 USD" in row["body"]
    assert "coingecko_circulating" in row["body"]
    assert row["payload"] is not None
    assert row["payload"]["informational_only"] is True
    assert row["payload"]["cohort"] == "low_cap"

    unknown_page = _sample_page(canonical_base="MYSTERY", market_cap_status="unknown")
    repo.list_users_with_permission = AsyncMock(return_value=["owner-1"])
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
    for _ in range(12):
        assert (
            await rule.evaluate(
                KRAKEN_SPOT_NEW_LISTING_TOPIC,
                unknown_page.model_dump_json().encode("utf-8"),
                repo,
                now + timedelta(minutes=4),
            )
            == []
        )
    now += timedelta(minutes=5)
    unknown_rows = await rule.evaluate(
        KRAKEN_SPOT_NEW_LISTING_TOPIC,
        unknown_page.model_dump_json().encode("utf-8"),
        repo,
        now,
    )
    assert len(unknown_rows) == 1
    assert "market cap unknown" in unknown_rows[0]["body"]
    assert unknown_rows[0]["payload"] is not None
    assert unknown_rows[0]["payload"]["market_cap_usd"] is None

    now += timedelta(minutes=5)
    assert await rule.evaluate("bus.other_topic", b"{}", repo, now) == []
    assert await rule.evaluate(KRAKEN_SPOT_NEW_LISTING_TOPIC, b"not-json", repo, now) == []

    repo.get_active_setting_value = AsyncMock(return_value=None)
    assert (
        await rule.evaluate(
            KRAKEN_SPOT_NEW_LISTING_TOPIC,
            unknown_page.model_dump_json().encode("utf-8"),
            repo,
            now,
        )
        == []
    )
    repo.get_active_setting_value = AsyncMock(return_value=('{"enabled": true}', True))
    assert (
        await rule.evaluate(
            KRAKEN_SPOT_NEW_LISTING_TOPIC,
            unknown_page.model_dump_json().encode("utf-8"),
            repo,
            now,
        )
        == []
    )
    repo.get_active_setting_value = AsyncMock(return_value=('{"enabled": true}', False))
    repo.list_users_with_permission = AsyncMock(return_value=[])
    assert (
        await rule.evaluate(
            KRAKEN_SPOT_NEW_LISTING_TOPIC,
            unknown_page.model_dump_json().encode("utf-8"),
            repo,
            now,
        )
        == []
    )


@pytest.mark.asyncio
async def test_sidecar_uses_atomic_dedup_insert_for_kraken_spot_listing_alerts() -> None:
    """Use atomic ``insert_alert_event_if_dedup_absent`` for Kraken Spot listing dedup keys.

    Given: A ``NotifySidecar`` persisting one informational alert row carrying
        ``KRAKEN_SPOT_LISTING_DEDUP_PREFIX``.
    When: ``_insert_alert_event`` runs for that row.
    Then: The sidecar calls ``insert_alert_event_if_dedup_absent`` instead of
        non-atomic ``insert_alert_event``, suppressing concurrent duplicates.
    """
    now = datetime(2026, 12, 28, 12, 5, tzinfo=UTC)
    repo = MagicMock(spec=Repository)
    repo.get_active_setting_value = AsyncMock(return_value=('{"enabled": true}', False))
    repo.list_users_with_permission = AsyncMock(return_value=["owner-1"])
    repo.get_ai_delegate_by_user_public_id = AsyncMock(return_value=None)
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
    repo.list_active_notification_devices_for_user = AsyncMock(return_value=[])
    repo.insert_alert_event_if_dedup_absent = AsyncMock(return_value=None)
    repo.insert_alert_event = AsyncMock()

    rule = KrakenSpotListingRule()
    page = _sample_page(canonical_base="ATOMIC")
    (row,) = await rule.evaluate(
        KRAKEN_SPOT_NEW_LISTING_TOPIC,
        page.model_dump_json().encode("utf-8"),
        repo,
        now,
    )

    sidecar = NotifySidecar(
        subscriber=MagicMock(spec=ValidatedSubscriber),
        repo=repo,
        apns=MagicMock(spec=ApnsClientPool),
        apns_topic="test.invalid",
        tracker=SequenceTracker(),
        publisher=MagicMock(spec=MessagePublisher),
        registry=RuleRegistry(),
    )
    persisted = await sidecar._insert_alert_event(row, now)

    assert persisted is None
    repo.insert_alert_event_if_dedup_absent.assert_awaited_once()
    repo.insert_alert_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_sidecar_default_off_suppresses_all_rows_and_pushes_with_real_repo(
    tmp_path: Path,
) -> None:
    """Keep listing alerts completely off by default even with system-error prefs enabled.

    Given: A real SQLite ``SQLAlchemyRepository`` containing an active human owner
        and a viewer who both enabled low-priority ``critical_system_error`` pushes,
        with no ``kraken_spot_listing_alerts_config`` setting (and then an explicit
        ``enabled=False`` setting in a second DB).
    When: ``NotifySidecar._dispatch`` processes a valid ``KrakenSpotNewListingPage``.
    Then: Zero ``alert_events``, zero ``alert_deliveries``, zero WS frames, and
        zero APNs sends occur.
    """
    now = datetime(2026, 12, 28, 12, 10, tzinfo=UTC)
    payload = _sample_page(canonical_base="SILENT").model_dump_json().encode("utf-8")

    for idx, setting_value in enumerate((None, json.dumps({"enabled": False}))):
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / f'off_{idx}.db'}")
        await repo.create_all()
        try:
            await _seed_user(repo, public_id="owner-1", role=UserRole.ADMIN)
            await _attach_low_priority_device(repo, public_id="owner-1")
            await _seed_user(repo, public_id="viewer-1", role=UserRole.VIEWER)
            await _attach_low_priority_device(repo, public_id="viewer-1")
            if setting_value is not None:
                await _seed_listing_setting(repo, value=setting_value)
            sidecar, apns_send, ws_send = _build_sidecar(repo, now=now)

            await sidecar._dispatch(KRAKEN_SPOT_NEW_LISTING_TOPIC, payload, now)

            async with repo.session() as session:
                events = (await session.execute(select(AlertEvent))).scalars().all()
                deliveries = (await session.execute(select(AlertDelivery))).scalars().all()
            assert events == []
            assert deliveries == []
            apns_send.assert_not_awaited()
            ws_send.assert_not_awaited()
        finally:
            await repo.engine.dispose()


@pytest.mark.asyncio
async def test_sidecar_owner_opt_in_excludes_viewers_operators_reviewers_and_delegates(
    tmp_path: Path,
) -> None:
    """Deliver opted-in listing alerts strictly to active human owners through the sidecar.

    Given: A real SQLite ``SQLAlchemyRepository`` with two active human owners, an
        inactive admin, a viewer, an operator, an AI reviewer, and a mis-roled AI
        delegate, plus ``kraken_spot_listing_alerts_config`` enabled (all owners,
        and in a second DB narrowed to one owner plus ignored non-owner IDs).
    When: ``NotifySidecar._dispatch`` handles a valid ``KrakenSpotNewListingPage``.
    Then: Only active human owners (and only those in the optional allowlist) receive
        ``alert_events`` rows and push deliveries; viewers, operators, reviewers,
        delegates, and inactive admins receive zero rows and zero deliveries.
    """
    now = datetime(2026, 12, 28, 12, 12, tzinfo=UTC)
    payload = _sample_page(canonical_base="OWNERONLY").model_dump_json().encode("utf-8")

    configs = (
        (json.dumps({"enabled": True}), {"owner-1", "owner-2"}),
        (
            json.dumps(
                {
                    "enabled": True,
                    "recipient_user_public_ids": ["owner-1", "viewer-1", "delegate-admin"],
                }
            ),
            {"owner-1"},
        ),
    )
    for idx, (setting_json, expected_users) in enumerate(configs):
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / f'optin_{idx}.db'}")
        await repo.create_all()
        try:
            await _seed_user(repo, public_id="owner-1", role=UserRole.ADMIN)
            await _attach_low_priority_device(repo, public_id="owner-1")
            await _seed_user(repo, public_id="owner-2", role=UserRole.ADMIN)
            await _attach_low_priority_device(repo, public_id="owner-2")
            await _seed_user(
                repo,
                public_id="inactive-admin",
                role=UserRole.ADMIN,
                is_active=False,
            )
            await _attach_low_priority_device(repo, public_id="inactive-admin")
            await _seed_user(repo, public_id="viewer-1", role=UserRole.VIEWER)
            await _attach_low_priority_device(repo, public_id="viewer-1")
            await _seed_user(repo, public_id="operator-1", role=UserRole.OPERATOR)
            await _attach_low_priority_device(repo, public_id="operator-1")
            await _seed_user(repo, public_id="reviewer-1", role=UserRole.AI_REVIEWER)
            await _seed_user(
                repo,
                public_id="delegate-admin",
                role=UserRole.ADMIN,
                register_ai_delegate=True,
            )
            await _attach_low_priority_device(repo, public_id="delegate-admin")
            await _seed_listing_setting(repo, value=setting_json)
            sidecar, apns_send, ws_send = _build_sidecar(repo, now=now)

            await sidecar._dispatch(KRAKEN_SPOT_NEW_LISTING_TOPIC, payload, now)

            async with repo.session() as session:
                events = (await session.execute(select(AlertEvent))).scalars().all()
                deliveries = (await session.execute(select(AlertDelivery))).scalars().all()
            assert {e.user_public_id for e in events} == expected_users
            assert all(e.priority == "low" and not e.is_safety_critical for e in events)
            assert {d.user_public_id for d in deliveries} == expected_users
            assert apns_send.await_count == len(expected_users)
            assert ws_send.await_count == len(expected_users)
        finally:
            await repo.engine.dispose()


@pytest.mark.asyncio
async def test_sidecar_restart_duplicate_delivery_and_column_bounds_with_real_repo(
    tmp_path: Path,
) -> None:
    """Deduplicate replays across sidecar restarts and bound long notices to DB columns.

    Given: A real SQLite ``SQLAlchemyRepository`` with an opted-in active human owner
        and a valid-shaped listing notice whose raw title, body, thread key, and dedup
        key all exceed ``alert_events`` column limits.
    When: Two sequential ``NotifySidecar`` instances dispatch the same notice bytes
        and a concurrent duplicate ``_insert_alert_event`` attempts the same row.
    Then: Exactly one ``AlertEvent`` row is persisted with every column within its
        schema length bound, and both the post-restart replay and concurrent duplicate
        insert produce zero additional rows or deliveries.
    """
    now = datetime(2026, 12, 28, 12, 15, tzinfo=UTC)
    long_base = "L" * 240
    long_pairs = tuple(f"{long_base}/Q{i:02d}" for i in range(12))
    long_page = _sample_page(
        canonical_base=long_base,
        pairs=long_pairs,
        market_cap_status="matched",
        market_cap=(
            25_000_000.0,
            datetime(2026, 12, 28, 12, 14, tzinfo=UTC),
            "catalog_provider_" * 12,
        ),
        cohort="low_cap",
    )
    payload = long_page.model_dump_json().encode("utf-8")

    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'restart_dedup.db'}")
    await repo.create_all()
    try:
        await _seed_user(repo, public_id="owner-1", role=UserRole.ADMIN)
        await _attach_low_priority_device(repo, public_id="owner-1")
        await _seed_listing_setting(repo, value=json.dumps({"enabled": True}))

        sidecar_first, apns_first, ws_first = _build_sidecar(repo, now=now)
        await sidecar_first._dispatch(KRAKEN_SPOT_NEW_LISTING_TOPIC, payload, now)

        async with repo.session() as session:
            rows_after_first = (await session.execute(select(AlertEvent))).scalars().all()
        assert len(rows_after_first) == 1
        stored = rows_after_first[0]
        assert len(stored.title) == 160
        assert stored.title.endswith("...")
        assert len(stored.body) == 500
        assert stored.body.endswith("...")
        assert stored.dedup_key is not None and len(stored.dedup_key) == 128
        assert stored.thread_key is not None and len(stored.thread_key) == 64
        assert apns_first.await_count == 1
        assert ws_first.await_count == 1

        sidecar_restarted, apns_restarted, ws_restarted = _build_sidecar(repo, now=now)
        await sidecar_restarted._dispatch(KRAKEN_SPOT_NEW_LISTING_TOPIC, payload, now)

        duplicate_insert = await sidecar_restarted._insert_alert_event(
            {
                "user_public_id": "owner-1",
                "operator_public_id": None,
                "wallet_public_id": None,
                "alert_type": stored.alert_type,
                "priority": stored.priority,
                "is_safety_critical": False,
                "title": stored.title,
                "body": stored.body,
                "payload": stored.payload,
                "dedup_key": stored.dedup_key,
                "thread_key": stored.thread_key,
                "source_topic": KRAKEN_SPOT_NEW_LISTING_TOPIC,
            },
            now,
        )
        assert duplicate_insert is None

        async with repo.session() as session:
            rows_after_replay = (await session.execute(select(AlertEvent))).scalars().all()
        assert len(rows_after_replay) == 1
        apns_restarted.assert_not_awaited()
        ws_restarted.assert_not_awaited()
    finally:
        await repo.engine.dispose()
