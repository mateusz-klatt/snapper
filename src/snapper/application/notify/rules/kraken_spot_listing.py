"""Informational alert rule for newly tradable Kraken Spot crypto assets.

Emits a single low-priority, non-safety-critical informational alert per
canonical Kraken Spot crypto base asset on ``bus.kraken_spot_new_listing``.
Delivery is **off by default** until explicitly enabled via the
``kraken_spot_listing_alerts_config`` setting, and recipients are restricted to
active human owners (holders of ``HUMAN_OWNER_PERMISSIONS``, excluding viewers,
auditors, operators, AI researchers, AI reviewers, and AI delegates).

Market-capitalization metadata is carried only when an unambiguous point-in-time
circulating market-cap match was verified; unknown or ambiguous values stay
explicitly unknown and are never inferred from price or turnover.
"""

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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
KRAKEN_SPOT_LISTING_ALERTS_SETTING_KEY: Final[str] = "kraken_spot_listing_alerts_config"
_DEDUP_EPOCH: Final[datetime] = datetime(2020, 1, 1, tzinfo=UTC)

_MAX_TITLE_LENGTH: Final[int] = 160
_MAX_BODY_LENGTH: Final[int] = 500
_MAX_DEDUP_KEY_LENGTH: Final[int] = 128
_MAX_THREAD_KEY_LENGTH: Final[int] = 64

MarketCapStatus = Literal["matched", "unknown", "ambiguous"]
ListingCohort = Literal["low_cap", "broad"]


@dataclass(frozen=True, slots=True)
class KrakenSpotListingAlertsConfig:
    """Explicit opt-in configuration for Kraken Spot new-listing informational alerts.

    Attributes:
        enabled: Must be explicitly ``True`` to persist and deliver alerts;
            defaults to ``False`` (fail-closed).
        recipient_user_public_ids: Optional subset of human-owner user public
            IDs. When empty and ``enabled`` is ``True``, all active human owners
            receive the informational alert. Non-owner IDs are always ignored.
    """

    enabled: bool = False
    recipient_user_public_ids: tuple[str, ...] = ()


_DISABLED_ALERTS_CONFIG: Final[KrakenSpotListingAlertsConfig] = KrakenSpotListingAlertsConfig()


def parse_kraken_spot_listing_alerts_config(raw: str | None) -> KrakenSpotListingAlertsConfig:
    """Decode the off-by-default ``kraken_spot_listing_alerts_config`` JSON setting.

    Args:
        raw: JSON string retrieved from the active settings row, or ``None``.

    Returns:
        Parsed :class:`KrakenSpotListingAlertsConfig`, failing closed to
        ``enabled=False`` whenever the setting is absent or malformed.
    """
    if not raw:
        return _DISABLED_ALERTS_CONFIG
    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError:
        logger.warning("kraken_spot_listing_alerts_config: malformed JSON; staying disabled")
        return _DISABLED_ALERTS_CONFIG
    if not isinstance(decoded, dict) or decoded.keys() - {"enabled", "recipient_user_public_ids"}:
        return _DISABLED_ALERTS_CONFIG
    enabled = decoded.get("enabled")
    if not isinstance(enabled, bool) or not enabled:
        return _DISABLED_ALERTS_CONFIG
    raw_recipients = decoded.get("recipient_user_public_ids", [])
    if not isinstance(raw_recipients, list) or not all(
        isinstance(item, str) and item.strip() for item in raw_recipients
    ):
        logger.warning(
            "kraken_spot_listing_alerts_config: invalid recipient_user_public_ids; staying disabled"
        )
        return _DISABLED_ALERTS_CONFIG
    deduped = tuple(dict.fromkeys(item.strip() for item in raw_recipients))
    return KrakenSpotListingAlertsConfig(enabled=True, recipient_user_public_ids=deduped)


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


def _bound_key(raw: str, max_length: int) -> str:
    """Deterministically clamp a key string to ``max_length`` using a SHA-256 suffix."""
    if len(raw) <= max_length:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    head_len = max_length - len(digest) - 1
    return f"{raw[:head_len]}:{digest}"


def _bound_text(text: str, max_length: int) -> str:
    """Clamp rendered human-readable alert text to the stored column width."""
    if len(text) <= max_length:
        return text
    return f"{text[: max_length - 3]}..."


def kraken_spot_listing_dedup_key(canonical_base: str) -> str:
    """Build the durable dedup key for one canonical Kraken Spot crypto base asset.

    Args:
        canonical_base: Canonical normalized crypto base asset ticker.

    Returns:
        Deterministic dedup key clamped to 128 characters (wire + DB bound).
    """
    raw = f"{KRAKEN_SPOT_LISTING_DEDUP_PREFIX}{canonical_base.strip().upper()}"
    return _bound_key(raw, _MAX_DEDUP_KEY_LENGTH)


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


def _format_title(page: KrakenSpotNewListingPage) -> str:
    """Render a bounded alert title fitting both ``AlertEventData`` (160) and DB (200)."""
    return _bound_text(f"Kraken Spot new crypto asset: {page.canonical_base}", _MAX_TITLE_LENGTH)


def _format_body(page: KrakenSpotNewListingPage) -> str:
    """Render a bounded informational alert body fitting both DB (500) and wire (512)."""
    pairs_text = ", ".join(page.pairs)
    cap_clause = _format_market_cap_clause(page)
    raw = (
        f"New Kraken Spot crypto asset {page.canonical_base} tradable on {pairs_text} "
        f"at {page.first_tradable_at.isoformat()} ({cap_clause}; cohort={page.cohort})."
    )
    return _bound_text(raw, _MAX_BODY_LENGTH)


def _format_thread_key(prefix: str, canonical_base: str) -> str:
    """Render a bounded thread key fitting both ``AlertEventData`` (64) and DB (100)."""
    return _bound_key(f"{prefix}.{canonical_base.strip().upper()}", _MAX_THREAD_KEY_LENGTH)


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


async def _resolve_active_human_owners(
    repo: Repository,
    config: KrakenSpotListingAlertsConfig,
) -> list[str]:
    """Resolve active human owners only, excluding viewers, operators, and AI delegates."""
    owner_ids = sorted(await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value))
    allowlist = set(config.recipient_user_public_ids)
    resolved: list[str] = []
    for user_id in owner_ids:
        if allowlist and user_id not in allowlist:
            continue
        if await repo.get_ai_delegate_by_user_public_id(user_id) is not None:
            continue
        resolved.append(user_id)
    return resolved


class KrakenSpotListingRule(AlertRule):
    """Emit one off-by-default, owner-only informational alert per new Kraken Spot crypto asset."""

    alert_type = "critical_system_error"
    subscribe_topic_prefixes = (KRAKEN_SPOT_NEW_LISTING_TOPIC,)
    priority = "low"
    is_safety_critical = False
    thread_key_prefix = "snapper.kraken_spot_listing"
    suppression_window_seconds = 0

    def __init__(self) -> None:
        """Set up the listing-specific burst limit for this sidecar instance."""
        self._next_notice_at = _DEDUP_EPOCH

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Evaluate a new-listing notice when explicitly enabled for active human owners.

        Args:
            topic: ZMQ topic on which the notice arrived.
            payload: Raw JSON bytes of :class:`KrakenSpotNewListingPage`.
            repo: Repository for opt-in setting lookup, owner resolution, and dedup.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            List of column-bounded ``AlertEventInsertRow`` entries for opted-in
            active human owners who have not yet received an alert for this asset.
        """
        if topic != KRAKEN_SPOT_NEW_LISTING_TOPIC:
            return []
        try:
            page = KrakenSpotNewListingPage.model_validate_json(payload)
        except ValidationError:
            return []
        setting = await repo.get_active_setting_value(KRAKEN_SPOT_LISTING_ALERTS_SETTING_KEY)
        raw_config = setting[0] if setting is not None and not setting[1] else None
        config = parse_kraken_spot_listing_alerts_config(raw_config)
        if not config.enabled or now < self._next_notice_at:
            return []
        recipients = await _resolve_active_human_owners(repo, config)
        if not recipients:
            logger.info(
                "kraken_spot_new_listing: no eligible human owners (asset={asset})",
                asset=page.canonical_base,
            )
            return []
        dedup_key = kraken_spot_listing_dedup_key(page.canonical_base)
        details = _build_payload(page)
        title = _format_title(page)
        body = _format_body(page)
        thread_key = _format_thread_key(self.thread_key_prefix, page.canonical_base)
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
                    thread_key=thread_key,
                    source_topic=topic,
                )
            )
        if rows:
            self._next_notice_at = now + timedelta(minutes=5)
        return rows
