"""Alert rule for live strategy entries skipped because a candle arrived too late.

When a live candle finishes past a strategy's maximum entry age (or carries an
unverified close age), the strategy lets closes and position reductions through,
flattens flips, and suppresses only the opening or position-increasing part.
Unlike periodic heartbeats — which carry a single degradation code and enforce
an hourly reopen floor — each skipped-entry notice is published directly on
``bus.strategy_late_candle_entry`` and deduplicated per strategy, instrument
set, and candle window so back-to-back late entries and multi-problem episodes
never hide an alert.
"""

import hashlib
from datetime import datetime
from typing import Final
from typing import Literal

from loguru import logger
from pydantic import ValidationError

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

LATE_CANDLE_ENTRY_SKIPPED_TOPIC: Final[str] = "bus.strategy_late_candle_entry"
LATE_CANDLE_DEDUP_PREFIX: Final[str] = "late_candle_entry"
_MAX_DEDUP_KEY_LENGTH: Final[int] = 200
_SUPPRESSION_WINDOW_SECONDS: Final[int] = 300


class LateCandleEntrySkippedPage(StrictDataSchema[Literal["late_candle_entry_skipped"]]):
    """Internal bus notice emitted when a live strategy skips an entry on a late bar.

    Attributes:
        strategy_name: Strategy instance that suppressed the entry.
        wallet_public_id: Configured wallet identity, or empty when unscoped.
        exchange: Target execution exchange.
        instruments: Instruments whose opening or increasing targets were suppressed.
        timeframe: Triggering candle timeframe.
        candle_open_at: Triggering candle open timestamp.
        age_seconds: Seconds elapsed after candle close, or ``None`` when unverified.
        max_age_seconds: Configured maximum candle close age in seconds.
    """

    type: Literal["late_candle_entry_skipped"] = "late_candle_entry_skipped"
    strategy_name: str
    wallet_public_id: str = ""
    exchange: str
    instruments: tuple[str, ...]
    timeframe: str
    candle_open_at: datetime
    age_seconds: float | None = None
    max_age_seconds: float


def _bound_dedup_key(raw_key: str) -> str:
    """Clamp ``raw_key`` to the 200-character ``alert_events.dedup_key`` column bound."""
    if len(raw_key) <= _MAX_DEDUP_KEY_LENGTH:
        return raw_key
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:16]
    head_len = _MAX_DEDUP_KEY_LENGTH - len(digest) - 1
    return f"{raw_key[:head_len]}:{digest}"


def _dedup_key(page: LateCandleEntrySkippedPage) -> str:
    """Build a per-window dedup key so distinct late bars or instruments never mask each other."""
    joined = ",".join(sorted(dict.fromkeys(page.instruments)))
    raw = (
        f"{LATE_CANDLE_DEDUP_PREFIX}#{page.strategy_name}."
        f"{joined}.{int(page.candle_open_at.timestamp())}"
    )
    return _bound_dedup_key(raw)


def _body(page: LateCandleEntrySkippedPage) -> str:
    """Format the human-readable alert body describing the skipped live entry."""
    targets = ", ".join(page.instruments) if page.instruments else page.exchange
    age_desc = (
        f"closed {page.age_seconds:.0f} s ago"
        if page.age_seconds is not None
        else "unverified candle close age"
    )
    return (
        f"Strategy {page.strategy_name} skipped live entry for {targets} on "
        f"{page.exchange} {page.timeframe} bar {page.candle_open_at.isoformat()} "
        f"({age_desc}, limit {page.max_age_seconds:.0f} s)."
    )


async def _resolve_recipients(
    page: LateCandleEntrySkippedPage,
    repo: Repository,
    now: datetime,
) -> dict[str, str | None]:
    """Resolve system observers and any wallet owners for ``page``."""
    observers = await repo.list_users_with_permission(Permission.READ_SYSTEM_STATUS.value)
    recipients: dict[str, str | None] = dict.fromkeys(observers)
    if page.wallet_public_id:
        recipients |= await resolve_portfolio_drift_recipient_operators(
            repo=repo,
            wallet_public_id=page.wallet_public_id,
            now=now,
        )
    if not recipients:
        logger.info(
            "late_candle_entry_skipped: no recipients found (strategy={strategy})",
            strategy=page.strategy_name,
        )
    return recipients


class LateCandleEntrySkippedRule(AlertRule):
    """Notify wallet owners and system observers whenever a late candle skips a live entry."""

    alert_type = "critical_system_error"
    subscribe_topic_prefixes = (LATE_CANDLE_ENTRY_SKIPPED_TOPIC,)
    priority = "high"
    is_safety_critical = False
    thread_key_prefix = "snapper.strategy"
    suppression_window_seconds = _SUPPRESSION_WINDOW_SECONDS

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Evaluate a late-candle skipped-entry notice into per-recipient alert rows.

        Args:
            topic: ZMQ topic on which the frame arrived.
            payload: Raw JSON bytes of the bus message.
            repo: Repository for recipient lookup and deduplication.
            now: Evaluation timestamp threaded from the sidecar.

        Returns:
            One ``AlertEventInsertRow`` per non-deduplicated recipient.
        """
        try:
            page = LateCandleEntrySkippedPage.model_validate_json(payload)
        except ValidationError:
            return []
        recipients = await _resolve_recipients(page, repo, now)
        if not recipients:
            return []
        dedup_key = _dedup_key(page)
        instruments_json: list[JsonValue] = list(page.instruments)
        details: JsonObject = {
            "deep_link_path": "/system",
            "strategy_name": page.strategy_name,
            "exchange": page.exchange,
            "instruments": instruments_json,
            "timeframe": page.timeframe,
            "candle_open_at": page.candle_open_at.isoformat(),
            "age_seconds": page.age_seconds,
            "max_age_seconds": page.max_age_seconds,
            "body_suppressed": False,
        }
        wallet_id = page.wallet_public_id or None
        rows: list[AlertEventInsertRow] = []
        for user_id, operator_id in sorted(recipients.items()):
            already_sent = await check_dedup_window(
                repo=repo,
                user_public_id=user_id,
                dedup_key=dedup_key,
                window_seconds=self.suppression_window_seconds,
                now=now,
            )
            if already_sent:
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user_id,
                    operator_public_id=operator_id,
                    wallet_public_id=wallet_id,
                    alert_type=self.alert_type,
                    priority=self.priority,
                    is_safety_critical=self.is_safety_critical,
                    title=f"Late candle entry skipped: {page.strategy_name}",
                    body=_body(page),
                    payload=details,
                    dedup_key=dedup_key,
                    thread_key=f"{self.thread_key_prefix}.{page.strategy_name}",
                    source_topic=topic,
                )
            )
        return rows
