"""Durable paging for live protective plans that ended without a child order.

The plan service publishes one non-blocking bus frame when a live bracket or
trailing-stop plan ends before emitting a child order. If the notifier is
restarting or drops that frame, the owner would not learn that protection
ended. This scanner reads failed live protective plans directly from the
database using the same ``dedup_key`` as ``StrategyCloseRefusedRule`` so the
bus fast path and this durable scan never page twice.
"""

import asyncio
import contextlib
from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger
from sqlalchemy import func
from sqlalchemy import select

from snapper.application.notify.live_loss_paging import AlertRowEmitter
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.notify.rules.rejection_audience import REFUSED_REDUCTION_KEY_PREFIX
from snapper.application.notify.rules.rejection_audience import bound_dedup_key
from snapper.application.plans.settlement import extract_plan_child_ids
from snapper.auth.domain.permissions import Permission
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.data.models import ExecutionPlan
from snapper.data.models import where_current_revision
from snapper.data.protective_plan_recovery import PROTECTIVE_PLAN_TYPES
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

STOP_ENDED_SCAN_INTERVAL_SECONDS: Final[float] = 60.0
"""Pause between durable scans for failed live protective plans.

The bus notice stays the immediate path; this fallback scan recovers drops
without polling the database tightly.
"""

STOP_ENDED_KEY_PREFIX: Final[str] = f"{REFUSED_REDUCTION_KEY_PREFIX}.stop_ended."
"""Shared dedup prefix for bus and durable alerts about ended live stops."""

_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
"""Age after which an ended stop plan is history and no longer worth a page."""


@dataclass(frozen=True, slots=True)
class _EndedStop:
    """Safe alert metadata for one failed live protective plan."""

    plan_public_id: str
    wallet_public_id: str
    exchange: str
    instrument: str
    plan_type: str
    since: datetime
    ended_at: datetime
    dedup_key: str

    def row(self, user_id: str, operator_id: str | None) -> AlertEventInsertRow:
        """Address this ended-stop notice to one recipient without DB error text.

        Args:
            user_id: Recipient user public ID.
            operator_id: Matching operator public ID when routed through ownership.

        Returns:
            Insert-ready alert event row sharing ``StrategyCloseRefusedRule`` metadata.
        """
        label = self.plan_type.replace("_", " ")
        return AlertEventInsertRow(
            user_public_id=user_id,
            operator_public_id=operator_id,
            wallet_public_id=self.wallet_public_id,
            alert_type="order_rejected",
            priority="high",
            is_safety_critical=True,
            title="Stop ended",
            body=(
                f"The {label} plan for {self.instrument} on {self.exchange} has ended without "
                "closing the position. Check the position and the plan log, then set a new stop "
                "or close it by hand."
            ),
            payload={
                "reason": "plan_failed",
                "plan_public_id": self.plan_public_id,
                "body_suppressed": False,
                "title_loc_key": "alerts.title.strategy_stop_ended",
                "body_loc_key": "alerts.body.strategy_stop_ended_durable",
                "body_loc_args": [label, self.instrument, self.exchange],
            },
            dedup_key=self.dedup_key,
            thread_key=f"snapper.strategy.{self.wallet_public_id}",
            source_topic=None,
        )


def _to_ended_stop(plan: ExecutionPlan) -> _EndedStop | None:
    """Convert a failed plan row when it has no emitted child order IDs."""
    if not isinstance(plan.params, Mapping):
        raise TypeError(f"ExecutionPlan.params must be a mapping, got {type(plan.params).__name__}")
    if extract_plan_child_ids(plan.params):
        return None
    instrument = str(plan.params.get("native_instrument") or plan.instrument_public_id)
    dedup_key = bound_dedup_key(
        f"{STOP_ENDED_KEY_PREFIX}{plan.wallet_public_id}.{plan.exchange}"
        f".{instrument}.{plan.public_id}"
    )
    return _EndedStop(
        plan_public_id=plan.public_id,
        wallet_public_id=plan.wallet_public_id,
        exchange=plan.exchange,
        instrument=instrument,
        plan_type=plan.plan_type,
        since=plan.created_at,
        ended_at=plan.completed_at or plan.timestamp,
        dedup_key=dedup_key,
    )


async def _load_ended_stops(
    repo: Repository,
    cutoff: datetime,
    exclude_plan_ids: AbstractSet[str],
) -> list[_EndedStop]:
    """Load recent failed live protective plans not yet handled in memory."""
    ended_at = func.coalesce(ExecutionPlan.completed_at, ExecutionPlan.timestamp)
    predicates = [
        where_current_revision(ExecutionPlan.known_to),
        ExecutionPlan.mode == ExecutionModeEnum.LIVE,
        ExecutionPlan.status == ExecutionPlanStatusEnum.FAILED,
        ExecutionPlan.plan_type.in_(PROTECTIVE_PLAN_TYPES),
        ended_at >= cutoff,
    ]
    if exclude_plan_ids:
        predicates.append(ExecutionPlan.public_id.notin_(sorted(exclude_plan_ids)))
    stmt = select(ExecutionPlan).where(*predicates).order_by(ended_at.asc(), ExecutionPlan.id.asc())
    async with repo.session() as session:
        rows = list(await session.scalars(stmt))
    items: list[_EndedStop] = []
    for row in rows:
        try:
            item = _to_ended_stop(row)
        except Exception as exc:
            logger.error(
                "stop_ended_paging: skipped malformed ended stop {}: {}",
                row.public_id,
                type(exc).__name__,
            )
            continue
        if item is not None:
            items.append(item)
    return items


class StopEndedPagingScanner:
    """Page wallet owners when a live protective plan ends without emitting a close."""

    def __init__(
        self,
        *,
        repo: Repository,
        emit_alert_row: AlertRowEmitter,
        interval_seconds: float = STOP_ENDED_SCAN_INTERVAL_SECONDS,
    ) -> None:
        """Wire the scanner to the sidecar's persistence and delivery path.

        Args:
            repo: Repository for plan, recipient and dedup reads.
            emit_alert_row: Notify sidecar persistence and fanout sink.
            interval_seconds: Pause between scans.
        """
        self._repo = repo
        self._emit_alert_row = emit_alert_row
        self._interval_seconds = interval_seconds
        self._loop_task: asyncio.Task[None] | None = None
        self._paged_plans: dict[str, datetime] = {}
        self._no_recipient_logged: dict[str, datetime] = {}

    async def start(self) -> None:
        """Start the background scan loop, scanning once right away."""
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
                logger.error("stop_ended_paging: scan failed, will retry: {}", type(exc).__name__)
            await asyncio.sleep(self._interval_seconds)

    def _prune_caches(self, cutoff: datetime) -> None:
        """Drop cached plan IDs whose horizon has expired so memory stays bounded."""
        self._paged_plans = {
            pid: ended for pid, ended in self._paged_plans.items() if ended >= cutoff
        }
        self._no_recipient_logged = {
            pid: ended for pid, ended in self._no_recipient_logged.items() if ended >= cutoff
        }

    async def run_once(self, now: datetime | None = None) -> None:
        """Page recipients for each recent failed live stop without a stored alert.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        cutoff = reference - _PAGING_HORIZON
        self._prune_caches(cutoff)
        stops = await _load_ended_stops(self._repo, cutoff, self._paged_plans.keys())
        for stop in stops:
            try:
                await self._process_stop(stop, reference)
            except Exception as exc:
                logger.error(
                    "stop_ended_paging: failed processing ended stop {}: {}",
                    stop.plan_public_id,
                    type(exc).__name__,
                )

    async def _process_stop(self, stop: _EndedStop, reference: datetime) -> None:
        """Resolve recipients and emit alerts for one ended stop."""
        recipients = await self._recipients(stop, reference)
        if not recipients:
            if stop.plan_public_id not in self._no_recipient_logged:
                logger.critical(
                    "stop_ended_paging: nobody to page about ended plan {}",
                    stop.plan_public_id,
                )
                self._no_recipient_logged[stop.plan_public_id] = stop.ended_at
            return
        self._no_recipient_logged.pop(stop.plan_public_id, None)
        results = [
            await self._send(stop, stop.row(user, operator), reference)
            for user, operator in sorted(recipients.items())
        ]
        if all(results):
            self._paged_plans[stop.plan_public_id] = stop.ended_at

    async def _recipients(self, stop: _EndedStop, now: datetime) -> Mapping[str, str | None]:
        """Resolve wallet owners, falling back to active system observers."""
        owners = await resolve_portfolio_drift_recipient_operators(
            repo=self._repo, wallet_public_id=stop.wallet_public_id, now=now
        )
        if owners:
            return owners
        observers = await self._repo.list_users_with_permission(Permission.READ_SYSTEM_STATUS.value)
        return dict.fromkeys(observers)

    async def _send(self, stop: _EndedStop, row: AlertEventInsertRow, now: datetime) -> bool:
        """Emit one alert unless already stored since the plan was created."""
        try:
            if not await check_dedup_since(
                repo=self._repo,
                user_public_id=row["user_public_id"],
                dedup_key=stop.dedup_key,
                since=stop.since,
            ):
                await self._emit_alert_row(row, now)
            return True
        except Exception:
            logger.exception(
                "stop_ended_paging: recipient {} failed, will retry", row["user_public_id"]
            )
            return False
