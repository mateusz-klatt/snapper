"""Informational alert rule for newly tradable Kraken Spot crypto assets.

Emits a single low-priority, non-safety-critical informational alert per
canonical Kraken Spot crypto base asset on ``bus.kraken_spot_new_listing``.
Market-capitalization metadata is carried only when an unambiguous point-in-time
circulating market-cap match was verified; unknown or ambiguous values stay
explicitly unknown and are never inferred from price or turnover.
"""

import hashlib
import math
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import Literal

from loguru import logger
from pydantic import ValidationError
from pydantic import model_validator

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

KRAKEN_SPOT_NEW_LISTING_TOPIC: Final[str] = "bus.kraken_spot_new_listing"
KRAKEN_SPOT_LISTING_DEDUP_PREFIX: Final[str] = "kraken_spot_listing#"
_DEDUP_EPOCH: Final[datetime] = datetime(2020, 1, 1, tzinfo=UTC)
_MAX_DEDUP_KEY_LENGTH: Final[int] = 200

MarketCapStatus = Literal["matched", "unknown", "ambiguous"]
ListingCohort = Literal["low_cap", "broad"]


class KrakenSpotNewListingPage(StrictDataSchema[Literal["kraken_spot_new_listing"]]):
    """Internal bus notice emitted once when a new Kraken Spot crypto asset is tradable.

    Attributes:
        canonical_base: Canonical normalized crypto base asset code.
        exchange_base: Venue base asset code reported by Kraken.
        pairs: Tradable crypto Spot pair symbols observed for the asset.
        first_observed_at: UTC timestamp when the asset first appeared in any state.
        first_tradable_at: UTC timestamp when the asset first reached online status.
        feed_subscribed_at: UTC timestamp of actual feed subscription ack, if any.
        first_trade_at: UTC timestamp of the first observed trade print, if any.
        market_cap_usd: Point-in-time circulating market cap in USD when matched.
        market_cap_observed_at: UTC timestamp of the matched market-cap observation.
        market_cap_source: Provenance identifier for the matched market cap.
        market_cap_status: ``"matched"``, ``"unknown"``, or ``"ambiguous"``.
        cohort: ``"low_cap"`` (only allowed when matched) or ``"broad"``.
    """

    type: Literal["kraken_spot_new_listing"] = "kraken_spot_new_listing"
    canonical_base: str
    exchange_base: str
    pairs: tuple[str, ...]
    first_observed_at: datetime
    first_tradable_at: datetime
    feed_subscribed_at: datetime | None = None
    first_trade_at: datetime | None = None
    market_cap_usd: float | None = None
    market_cap_observed_at: datetime | None = None
    market_cap_source: str | None = None
    market_cap_status: MarketCapStatus = "unknown"
    cohort: ListingCohort = "broad"

    @model_validator(mode="after")
    def _validate_provenance(self) -> KrakenSpotNewListingPage:
        """Enforce strict market-cap provenance and non-empty asset identity."""
        if not self.canonical_base.strip() or not self.pairs:
            raise ValueError("canonical_base and at least one pair are required")
        if self.market_cap_status == "matched":
            self._validate_matched_market_cap()
            return self
        self._validate_unmatched_market_cap()
        return self

    def _validate_matched_market_cap(self) -> None:
        """Ensure matched market-cap notices carry finite positive value and provenance."""
        cap = self.market_cap_usd
        if cap is None or not math.isfinite(cap) or cap <= 0.0:
            raise ValueError("matched market_cap_usd must be finite and positive")
        if self.market_cap_observed_at is None:
            raise ValueError("matched market cap requires market_cap_observed_at")
        if not self.market_cap_source or not self.market_cap_source.strip():
            raise ValueError("matched market cap requires non-empty market_cap_source")

    def _validate_unmatched_market_cap(self) -> None:
        """Ensure unknown/ambiguous market-cap notices never carry fabricated values."""
        if (
            self.market_cap_usd is not None
            or self.market_cap_observed_at is not None
            or self.market_cap_source is not None
        ):
            raise ValueError("unknown or ambiguous market cap must omit value, time, and source")
        if self.cohort == "low_cap":
            raise ValueError("low_cap cohort requires an unambiguous matched market cap")


def kraken_spot_listing_dedup_key(canonical_base: str) -> str:
    """Build the durable dedup key for one canonical Kraken Spot crypto base asset.

    Args:
        canonical_base: Canonical normalized crypto base asset ticker.

    Returns:
        Deterministic dedup key clamped to 200 characters.
    """
    raw = f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}{canonical_base.strip().upper()}"
    if len(raw) <= _MAX_DEDUP_KEY_LENGTH:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    head_len = _MAX_DEDUP_KEY_LENGTH - len(digest) - 1
    return f"{raw[:head_len]}:{digest}"


def _format_market_cap_clause(page: KrakenSpotNewListingPage) -> str:
    """Render circulating market-cap details or an explicit unknown/ambiguous marker."""
    if page.market_cap_status != "matched":
        return f"market cap {page.market_cap_status}"
    assert page.market_cap_usd is not None
    assert page.market_cap_observed_at is not None
    assert page.market_cap_source is not None
    return (
        f"market cap ${page.market_cap_usd:,.0f} USD "
        f"(source={page.market_cap_source}, at {page.market_cap_observed_at.isoformat()})"
    )


def _format_body(page: KrakenSpotNewListingPage) -> str:
    """Render a concise informational alert body with zero execution side effects."""
    pairs_text = ", ".join(page.pairs)
    cap_clause = _format_market_cap_clause(page)
    return (
        f"New Kraken Spot crypto asset {page.canonical_base} tradable on {pairs_text} "
        f"at {page.first_tradable_at.isoformat()} ({cap_clause}; cohort={page.cohort})."
    )


def _build_payload(page: KrakenSpotNewListingPage) -> JsonObject:
    """Construct the structured JSON payload persisted on ``alert_events``."""
    pairs_json: list[JsonValue] = list(page.pairs)
    return {
        "deep_link_path": "/system",
        "exchange": "kraken",
        "market_type": "crypto_spot",
        "canonical_base": page.canonical_base,
        "exchange_base": page.exchange_base,
        "pairs": pairs_json,
        "first_observed_at": page.first_observed_at.isoformat(),
        "first_tradable_at": page.first_tradable_at.isoformat(),
        "feed_subscribed_at": (
            page.feed_subscribed_at.isoformat() if page.feed_subscribed_at is not None else None
        ),
        "first_trade_at": (
            page.first_trade_at.isoformat() if page.first_trade_at is not None else None
        ),
        "market_cap_usd": page.market_cap_usd,
        "market_cap_observed_at": (
            page.market_cap_observed_at.isoformat()
            if page.market_cap_observed_at is not None
            else None
        ),
        "market_cap_source": page.market_cap_source,
        "market_cap_status": page.market_cap_status,
        "cohort": page.cohort,
        "informational_only": True,
        "body_suppressed": False,
    }


class KrakenSpotListingRule(AlertRule):
    """Emit one low-priority informational alert per newly tradable Kraken Spot crypto asset."""

    alert_type = "critical_system_error"
    subscribe_topic_prefixes = (KRAKEN_SPOT_NEW_LISTING_TOPIC,)
    priority = "low"
    is_safety_critical = False
    thread_key_prefix = "snapper.kraken_spot_listing"
    suppression_window_seconds = 0

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Evaluate a new-listing notice into one deduplicated row per system observer.

        Args:
            topic: ZMQ topic on which the notice arrived.
            payload: Raw JSON bytes of :class:`KrakenSpotNewListingPage`.
            repo: Repository for recipient lookup and durable deduplication.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            List of ``AlertEventInsertRow`` entries for observers who have not yet
            received an alert for this canonical base asset.
        """
        if topic != KRAKEN_SPOT_NEW_LISTING_TOPIC:
            return []
        try:
            page = KrakenSpotNewListingPage.model_validate_json(payload)
        except ValidationError:
            return []
        recipients = sorted(
            await repo.list_users_with_permission(Permission.READ_SYSTEM_STATUS.value)
        )
        if not recipients:
            logger.info(
                "kraken_spot_new_listing: no observers configured (asset={asset})",
                asset=page.canonical_base,
            )
            return []
        dedup_key = kraken_spot_listing_dedup_key(page.canonical_base)
        details = _build_payload(page)
        title = f"Kraken Spot new crypto asset: {page.canonical_base}"
        body = _format_body(page)
        rows: list[AlertEventInsertRow] = []
        for user_id in recipients:
            if await check_dedup_since(
                repo=repo,
                user_public_id=user_id,
                dedup_key=dedup_key,
                since=_DEDUP_EPOCH,
            ):
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user_id,
                    operator_public_id=None,
                    wallet_public_id=None,
                    alert_type=self.alert_type,
                    priority=self.priority,
                    is_safety_critical=self.is_safety_critical,
                    title=title,
                    body=body,
                    payload=details,
                    dedup_key=dedup_key,
                    thread_key=f"{self.thread_key_prefix}.{page.canonical_base}",
                    source_topic=topic,
                )
            )
        return rows
