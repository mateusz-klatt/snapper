"""Tests for the informational Kraken Spot new-listing alert rule and wire schema."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from snapper.application.notify.apns_client import ApnsClientPool
from snapper.application.notify.rules.base import RuleRegistry
from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_LISTING_DEDUP_PREFIX
from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_NEW_LISTING_TOPIC
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotListingRule
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotNewListingPage
from snapper.application.notify.rules.kraken_spot_listing import ListingCohort
from snapper.application.notify.rules.kraken_spot_listing import MarketCapStatus
from snapper.application.notify.rules.kraken_spot_listing import kraken_spot_listing_dedup_key
from snapper.application.notify.sidecar import NotifySidecar
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber


def _sample_page(
    *,
    canonical_base: str = "NEWCOIN",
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
        pairs=(f"{canonical_base}/USD",),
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


def test_dedup_key_clamps_long_asset_names_deterministically() -> None:
    """Keep dedup keys within the 200-character ``alert_events`` column bound.

    Given: Both a normal base asset ticker and an artificially oversized ticker.
    When: ``kraken_spot_listing_dedup_key`` formats each key.
    Then: Short tickers use the direct prefix and oversized tickers hash deterministically
        within 200 characters.
    """
    short_key = kraken_spot_listing_dedup_key("newcoin")
    assert short_key == f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}NEWCOIN"
    long_asset = "A" * 240
    clamped = kraken_spot_listing_dedup_key(long_asset)
    assert len(clamped) == 200
    assert clamped.startswith(KRAKEN_SPOT_LISTING_DEDUP_PREFIX)
    assert clamped == kraken_spot_listing_dedup_key(long_asset)


@pytest.mark.asyncio
async def test_rule_emits_low_priority_informational_alert_and_deduplicates_after_restart() -> None:
    """Emit one low-priority non-safety alert per observer and suppress repeats.

    Given: Two system observers where one has already received the asset's alert
        prior to a restart and one has not, plus matched and unknown market-cap notices.
    When: ``KrakenSpotListingRule.evaluate`` processes the bus notices.
    Then: Only the unnotified observer receives a low-priority non-safety row carrying
        structured timestamps and market-cap provenance, and bad topics/payloads/empty
        observer lists yield empty lists.
    """
    rule = KrakenSpotListingRule()
    now = datetime(2026, 12, 28, 12, 2, tzinfo=UTC)
    repo = MagicMock(spec=Repository)
    repo.list_users_with_permission = AsyncMock(return_value=["user-2", "user-1"])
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
    assert row["user_public_id"] == "user-2"
    assert row["priority"] == "low"
    assert row["is_safety_critical"] is False
    assert row["dedup_key"] == f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}TINY"
    assert "$15,000,000 USD" in row["body"]
    assert "coingecko_circulating" in row["body"]
    assert row["payload"] is not None
    assert row["payload"]["informational_only"] is True
    assert row["payload"]["cohort"] == "low_cap"

    unknown_page = _sample_page(canonical_base="MYSTERY", market_cap_status="unknown")
    repo.list_users_with_permission = AsyncMock(return_value=["user-1"])
    repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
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

    assert await rule.evaluate("bus.other_topic", b"{}", repo, now) == []
    assert await rule.evaluate(KRAKEN_SPOT_NEW_LISTING_TOPIC, b"not-json", repo, now) == []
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
    repo.list_users_with_permission = AsyncMock(return_value=["user-1"])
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
