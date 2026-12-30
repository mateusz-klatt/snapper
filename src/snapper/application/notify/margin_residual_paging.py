"""Page wallet owners and halt resetters when a below-minimum margin close is blocked.

When a Kraken Spot margin position falls below the venue's minimum order size
and Snapper either refuses ``volume="0"`` because safety invariants are unmet
(ambiguous ownership, multiple positions, stale snapshot, outstanding exits)
or Kraken rejects the closing order, the residual must never become a silent
dead end. This module provides:

- Scope-aware, safety-critical alert rows delivered through the notify sidecar
  addressed to wallet owners and live-halt resetters (without unscoped payload
  keys that would drop non-resetter wallet owners during send-time revalidation).
- A durable ``Control`` scanner (:class:`MarginResidualPagingScanner`) that
  delivers reservation-time and dropped-bus incidents keyed by the immutable
  ``Control.public_id`` so distinct incidents on the same pair/reason never
  suppress each other while bus and scanner paths deduplicate cleanly.
"""

import asyncio
import contextlib
import json
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Literal

from loguru import logger
from sqlalchemy import select

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.trade.margin_residual_close import MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE
from snapper.auth.domain.permissions import Permission
from snapper.core.types import TradeSideEnum
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.models import Control
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

MARGIN_RESIDUAL_INCIDENT_TOPIC: Final[str] = "bus.margin_residual_incident"
MARGIN_RESIDUAL_SCAN_INTERVAL_SECONDS: Final[float] = 60.0
_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
_MAX_TITLE_LEN: Final[int] = 160
_MAX_BODY_LEN: Final[int] = 500
_MAX_DEDUP_LEN: Final[int] = 128
_MAX_THREAD_LEN: Final[int] = 64

type _PersistAlertRow = Callable[[AlertEventInsertRow, datetime], Awaitable[bool]]


class MarginResidualIncidentPage(StrictDataSchema[Literal["margin_residual_incident"]]):
    """Internal safety notice for an unclosable below-minimum margin residual.

    Attributes:
        wallet_public_id: Live wallet holding the affected margin position.
        exchange: Execution venue (``kraken``).
        instrument: Native trading pair (e.g. ``BTC-EUR``).
        side: Requested closing side (``buy`` for short close, ``sell`` for long close).
        requested_quantity: Exact decimal text of the remaining exposure.
        reason: Stable refusal or venue-rejection code.
        detail: Concise explanation of why safe automatic reduction was unavailable.
        client_order_id: Client order ID if a command was created before refusal/rejection.
        control_public_id: Stable ``Control.public_id`` of the durable incident audit row.
    """

    type: Literal["margin_residual_incident"] = "margin_residual_incident"
    wallet_public_id: str
    exchange: str
    instrument: str
    side: TradeSideEnum
    requested_quantity: str
    reason: str
    detail: str
    client_order_id: str | None = None
    control_public_id: str | None = None


@dataclass(frozen=True, slots=True)
class _StoredResidualIncident:
    """Decoded durable ``Control`` incident row ready for recipient paging."""

    control_public_id: str
    recorded_at: datetime
    page: MarginResidualIncidentPage


def _bounded(text: str, limit: int) -> str:
    """Clamp alert text cleanly to wire schema bounds."""
    if len(text) <= limit:
        return text
    return f"{text[: limit - 3]}..."


async def build_margin_residual_incident_alert_rows(
    repo: Repository, page: MarginResidualIncidentPage, now: datetime
) -> list[AlertEventInsertRow]:
    """Address one below-minimum margin close incident to owners and halt resetters.

    Args:
        repo: Repository resolving authorized recipients.
        page: Incident payload emitted by wallet admission, executor, or durable scanner.
        now: Reference timestamp for active wallet ownership.

    Returns:
        One safety-critical alert row per recipient, bounded to ``AlertEventData``
        wire limits, scope-revalidatable for wallet owners without ``RESET_LIVE_HALT``,
        and deduplicated by ``control_public_id`` when persisted.
    """
    wallet = page.wallet_public_id
    wallet_short = compute_wallet_short(wallet)
    venue = page.exchange.replace("_", " ").title()
    direction = "short" if page.side == TradeSideEnum.BUY else "long"
    resetters = await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
    owners = await resolve_portfolio_drift_recipient_operators(
        repo=repo, wallet_public_id=wallet, now=now
    )
    title = _bounded(
        f"{venue} below-minimum margin {direction} close blocked ({page.instrument})",
        _MAX_TITLE_LEN,
    )
    order_clause = f" Order {page.client_order_id}." if page.client_order_id else ""
    body = _bounded(
        f"Cannot safely close {page.requested_quantity} {page.instrument} margin {direction} "
        f"on wallet {wallet_short} ({page.reason}): {page.detail}.{order_clause} "
        "Resolve blocking orders/positions and retry, or close on Kraken and reconcile with "
        "audit trail.",
        _MAX_BODY_LEN,
    )
    if page.control_public_id:
        dedup_key = _bounded(
            f"{LIVE_WALLET_PAGE_PREFIX}margin_residual.{page.control_public_id}",
            _MAX_DEDUP_LEN,
        )
    else:
        suffix = page.client_order_id or f"{page.reason}.{int(now.timestamp())}"
        dedup_key = _bounded(
            f"{LIVE_WALLET_PAGE_PREFIX}margin_residual.{wallet_short}.{page.instrument}.{suffix}",
            _MAX_DEDUP_LEN,
        )
    thread_key = _bounded(
        f"snapper.margin_residual.{wallet_short}.{page.instrument}",
        _MAX_THREAD_LEN,
    )
    return [
        AlertEventInsertRow(
            user_public_id=user,
            alert_type="order_unknown",
            priority="high",
            is_safety_critical=True,
            title=title,
            body=body,
            payload={
                "deep_link_path": "/portfolio/accounts",
                "live_wallet_public_id": wallet,
                "instrument": page.instrument,
                "incident_reason": page.reason,
                "control_public_id": page.control_public_id,
                "client_order_id": page.client_order_id,
                "body_suppressed": False,
            },
            dedup_key=dedup_key,
            thread_key=thread_key,
            source_topic=MARGIN_RESIDUAL_INCIDENT_TOPIC,
        )
        for user in sorted({*resetters, *owners})
    ]


def _decode_control_incident(row: Control) -> _StoredResidualIncident | None:
    """Decode one durable ``Control`` audit row into a typed incident page."""
    if not row.payload:
        return None
    try:
        decoded = json.loads(row.payload)
    except ValueError:
        return None
    if not isinstance(decoded, dict):
        return None
    recorded = (
        row.timestamp if row.timestamp.tzinfo is not None else row.timestamp.replace(tzinfo=UTC)
    )
    try:
        page = MarginResidualIncidentPage(
            sequence_id=row.sequence_id,
            public_id=row.public_id,
            timestamp=recorded,
            session_id=row.session_id,
            wallet_public_id=str(decoded["wallet_public_id"]),
            exchange=str(decoded["exchange"]),
            instrument=str(decoded["instrument"]),
            side=TradeSideEnum(str(decoded["side"])),
            requested_quantity=str(decoded["requested_quantity"]),
            reason=str(decoded["reason"]),
            detail=str(decoded["detail"]),
            client_order_id=(
                None if decoded.get("client_order_id") is None else str(decoded["client_order_id"])
            ),
            control_public_id=row.public_id,
        )
    except (KeyError, ValueError):
        return None
    return _StoredResidualIncident(
        control_public_id=row.public_id,
        recorded_at=recorded,
        page=page,
    )


async def _load_recent_residual_incidents(
    repo: Repository,
    cutoff: datetime,
    exclude_ids: AbstractSet[str],
) -> list[_StoredResidualIncident]:
    """Load recent durable margin-residual ``Control`` rows not yet paged in memory."""
    predicates = [
        where_current_revision(Control.known_to),
        Control.message_type == MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE,
        Control.timestamp >= cutoff,
    ]
    if exclude_ids:
        predicates.append(Control.public_id.notin_(sorted(exclude_ids)))
    stmt = select(Control).where(*predicates).order_by(Control.timestamp.asc(), Control.id.asc())
    async with repo.session() as session:
        rows = list(await session.scalars(stmt))
    incidents: list[_StoredResidualIncident] = []
    for row in rows:
        item = _decode_control_incident(row)
        if item is None:
            logger.warning(
                "margin_residual_paging: skipped malformed incident control {}", row.public_id
            )
            continue
        incidents.append(item)
    return incidents


class MarginResidualPagingScanner:
    """Durable fallback scanner paging reservation-time and dropped margin-residual incidents."""

    def __init__(
        self,
        *,
        repo: Repository,
        emit_alert_row: _PersistAlertRow,
        interval_seconds: float = MARGIN_RESIDUAL_SCAN_INTERVAL_SECONDS,
    ) -> None:
        """Wire the scanner to the sidecar's persistence and delivery sink.

        Args:
            repo: Repository for ``Control``, recipient, and dedup reads.
            emit_alert_row: Notify sidecar sink confirming durable alert persistence.
            interval_seconds: Pause between scans.
        """
        self._repo = repo
        self._emit_alert_row = emit_alert_row
        self._interval_seconds = interval_seconds
        self._loop_task: asyncio.Task[None] | None = None
        self._paged_incidents: dict[str, datetime] = {}

    async def start(self) -> None:
        """Start the background scan loop, scanning immediately on startup."""
        self._loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Cancel and await the background scan loop when running."""
        task, self._loop_task = self._loop_task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _loop(self) -> None:
        """Scan until cancelled, containing every failed pass."""
        while True:
            try:
                await self.run_once()
            except Exception as exc:
                logger.error(
                    "margin_residual_paging: scan failed, will retry: {}", type(exc).__name__
                )
            await asyncio.sleep(self._interval_seconds)

    async def run_once(self, now: datetime | None = None) -> None:
        """Page recipients for each recent durable residual incident lacking a stored alert.

        Args:
            now: Optional reference timestamp override for deterministic tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        cutoff = reference - _PAGING_HORIZON
        self._paged_incidents = {
            cid: ts for cid, ts in self._paged_incidents.items() if ts >= cutoff
        }
        incidents = await _load_recent_residual_incidents(
            self._repo, cutoff, self._paged_incidents.keys()
        )
        for item in incidents:
            await self._process_incident(item, reference)

    async def _process_incident(self, item: _StoredResidualIncident, reference: datetime) -> None:
        """Resolve recipients and emit deduplicated alerts for one durable incident."""
        rows = await build_margin_residual_incident_alert_rows(self._repo, item.page, reference)
        if not rows:
            return
        delivered = [await self._send(item, row, reference) for row in rows]
        if all(delivered):
            self._paged_incidents[item.control_public_id] = item.recorded_at

    async def _send(
        self, item: _StoredResidualIncident, row: AlertEventInsertRow, now: datetime
    ) -> bool:
        """Emit one alert unless already stored for this ``Control.public_id``."""
        try:
            if not await check_dedup_since(
                repo=self._repo,
                user_public_id=row["user_public_id"],
                dedup_key=row["dedup_key"] or "",
                since=item.recorded_at,
            ):
                return await self._emit_alert_row(row, now)
            return True
        except Exception:
            logger.exception(
                "margin_residual_paging: recipient {} failed, will retry", row["user_public_id"]
            )
            return False
