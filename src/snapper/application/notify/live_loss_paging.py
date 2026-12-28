"""Durable paging for account outages and unconfirmed account funding.

The scanner reads stored rows, so it pages whoever wrote them and a restart
loses nothing. Each recipient gets one page per outage and one per ledger
entry. A confirmed loss needs no page here: it latches the live halt, and the
``live_halt_latched`` alert covers every latch.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.live_halt_paging import resolve_live_halt_recipients
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.core.json_types import JsonObject
from snapper.data.live_loss_store import alertable_funding
from snapper.data.live_loss_store import alertable_outages
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossOutage
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

LIVE_LOSS_SCAN_INTERVAL_SECONDS: Final[float] = 5.0
_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
"""Age after which an outage is history and no longer worth a page."""

type AlertRowEmitter = Callable[[AlertEventInsertRow, datetime], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class _Page:
    """One thing the admins must know, before it is addressed to anybody.

    ``evidence_id`` names the stored reading or ledger entry. It alone groups the
    notifications, because Apple allows 64 bytes for that key.
    """

    key: str
    evidence_id: str
    since: datetime
    title: str
    body: str
    payload: JsonObject

    def row(self, user_id: str, operator_id: str | None) -> AlertEventInsertRow:
        """Address the page to one recipient."""
        dedup_key = f"{LIVE_WALLET_PAGE_PREFIX}loss.{self.key}"
        return AlertEventInsertRow(
            user_public_id=user_id,
            operator_public_id=operator_id,
            wallet_public_id=None,
            alert_type="critical_system_error",
            priority="high",
            is_safety_critical=True,
            title=self.title,
            body=self.body,
            payload={**self.payload, "body_suppressed": False},
            dedup_key=dedup_key,
            thread_key=f"snapper.live_loss.{self.evidence_id}",
            source_topic=None,
        )


def _outage_page(outage: LiveLossOutage) -> _Page:
    """Describe one outage."""
    return _Page(
        f"outage.{outage.budget_id}.{outage.sample_id}",
        outage.sample_id,
        outage.recorded_at,
        "Live account equity unknown",
        (
            f"Wallet {outage.wallet_id} has no valid equity sample for 2 minutes. New exposure is "
            "blocked. After 15 minutes live trading stops if the account may hold exposure."
        ),
        {
            "live_wallet_public_id": outage.wallet_id,
            "sample_id": outage.sample_id,
            "title_loc_key": "alerts.title.live_loss_equity_unknown",
            "body_loc_key": "alerts.body.live_loss_equity_unknown",
            "body_loc_args": [outage.wallet_id],
        },
    )


def _funding_page(entry: LiveLossFunding) -> _Page:
    """Describe one ledger entry that waits for an admin."""
    return _Page(
        f"funding.{entry.account_id}.{entry.ledger_id}",
        entry.ledger_id,
        entry.detected_at,
        "Live account funding needs confirmation",
        (
            f"Kraken ledger entry {entry.ledger_id} ({entry.entry_type}) moved {entry.amount} "
            f"{entry.asset}. New exposure is blocked until an admin confirms its EUR amount. "
            "After 15 minutes live trading stops if the account may hold exposure."
        ),
        {
            "live_wallet_public_id": entry.wallet_id,
            "ledger_id": entry.ledger_id,
            "title_loc_key": "alerts.title.live_loss_funding_unconfirmed",
            "body_loc_key": "alerts.body.live_loss_funding_unconfirmed",
            "body_loc_args": [
                entry.ledger_id,
                entry.entry_type,
                str(entry.amount),
                entry.asset,
            ],
        },
    )


class LiveLossPagingScanner:
    """Page everybody who may reset the live halt or owns a live wallet."""

    def __init__(
        self,
        *,
        repo: Repository,
        emit_alert_row: AlertRowEmitter,
        interval_seconds: float = LIVE_LOSS_SCAN_INTERVAL_SECONDS,
    ) -> None:
        """Wire the scanner to the sidecar's persistence and delivery path.

        Args:
            repo: Repository for evidence, recipient and dedup reads.
            emit_alert_row: Notify sidecar persistence and fanout sink.
            interval_seconds: Pause between two scans.
        """
        self._repo = repo
        self._emit_alert_row = emit_alert_row
        self._interval_seconds = interval_seconds
        self._loop_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start the scan loop, which scans once right away."""
        self._loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Cancel and await the scan loop when it exists."""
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
                logger.error("live_loss_paging: scan failed, will retry: {}", type(exc).__name__)
            await asyncio.sleep(self._interval_seconds)

    async def run_once(self, now: datetime | None = None) -> None:
        """Page every recipient that has no page for an outage or an entry yet.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        async with self._repo.session() as session:
            pages = [
                *map(_outage_page, await alertable_outages(session, reference - _PAGING_HORIZON)),
                *map(_funding_page, await alertable_funding(session)),
            ]
        if not pages:
            return
        recipients = await resolve_live_halt_recipients(self._repo, reference)
        if not recipients:
            logger.critical("live_loss_paging: nobody to page about the live account")
        for page in pages:
            for user, operator in sorted(recipients.items()):
                await self._send(page, page.row(user, operator), reference)

    async def _send(self, page: _Page, row: AlertEventInsertRow, now: datetime) -> None:
        """Emit one page unless it exists, keeping other recipients independent."""
        try:
            if not await check_dedup_since(
                repo=self._repo,
                user_public_id=row["user_public_id"],
                dedup_key=str(row["dedup_key"]),
                since=page.since,
            ):
                await self._emit_alert_row(row, now)
        except Exception:
            logger.exception(
                "live_loss_paging: recipient {} failed, will retry", row["user_public_id"]
            )
