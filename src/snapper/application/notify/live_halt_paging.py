"""Durable owner paging for every live halt latch.

The scanner reads the latch history instead of a bus event, so it pages for a
stop from any source: REST, the CLI or an automatic trigger that calls
``latch_live_halt``. The stop never waits for it. A failed page is logged and
the next scan tries again.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.auth.domain.permissions import Permission
from snapper.core.types import ExchangeEnum
from snapper.data.live_halt_store import LatchedEpisode
from snapper.data.live_halt_store import latched_episodes
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

LIVE_HALT_ALERT_TYPE: Final[str] = "live_halt_latched"
LIVE_HALT_SCAN_INTERVAL_SECONDS: Final[float] = 5.0
_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
"""Age after which a released episode is history and no longer worth a page."""

type AlertRowEmitter = Callable[[AlertEventInsertRow, datetime], Awaitable[None]]


async def resolve_live_halt_recipients(repo: Repository, now: datetime) -> dict[str, str | None]:
    """Map each user to page to an owning operator, when one exists.

    The recipients are the owners of every active live wallet, as for a
    portfolio drift page, and every user who may reset the halt.

    Args:
        repo: Repository for credentials, scope grants and users.
        now: Reference time for active ownership.

    Returns:
        Mapping from user public id to operator public id or None.
    """
    recipients: dict[str, str | None] = {}
    wallets = {
        row["wallet_public_id"]
        for row in await repo.list_active_wallet_credentials(now)
        if row["exchange"] != ExchangeEnum.PAPER
    }
    for wallet in sorted(wallets):
        owners = await resolve_portfolio_drift_recipient_operators(
            repo=repo, wallet_public_id=wallet, now=now
        )
        for user, operator in owners.items():
            recipients.setdefault(user, operator)
    for user in await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value):
        recipients.setdefault(user, None)
    return recipients


def build_live_halt_alert_row(
    episode: LatchedEpisode, user_public_id: str, operator_public_id: str | None
) -> AlertEventInsertRow:
    """Build the safety-critical page for one recipient of one episode.

    Args:
        episode: Latched episode.
        user_public_id: Recipient.
        operator_public_id: Owning operator of the recipient, when known.

    Returns:
        The alert row for the normal persistence and delivery path.
    """
    return AlertEventInsertRow(
        user_public_id=user_public_id,
        operator_public_id=operator_public_id,
        wallet_public_id=None,
        alert_type=LIVE_HALT_ALERT_TYPE,
        priority="high",
        is_safety_critical=True,
        title="Live trading stopped",
        body=(
            f"The live halt was latched: {episode.reason}. Working live orders are being "
            "cancelled. Positions stay open and may have lost their protective orders."
        ),
        payload={
            "episode_id": episode.episode_id,
            "reason": episode.reason,
            "actor_kind": episode.actor_kind,
            "actor": episode.actor,
            "latched_at": episode.latched_at.isoformat(),
            "body_suppressed": False,
        },
        dedup_key=f"live_halt.{episode.episode_id}",
        thread_key=f"snapper.live_halt.{episode.episode_id}",
        source_topic=None,
    )


class LiveHaltPagingScanner:
    """Page every recipient once per latched episode."""

    def __init__(
        self,
        *,
        repo: Repository,
        emit_alert_row: AlertRowEmitter,
        interval_seconds: float = LIVE_HALT_SCAN_INTERVAL_SECONDS,
    ) -> None:
        """Wire the scanner to the sidecar's persistence and delivery path.

        Args:
            repo: Repository for latch, recipient and dedup reads.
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
                logger.error(
                    "live_halt_paging: scan failed, retrying on the next tick: {}",
                    type(exc).__name__,
                )
            await asyncio.sleep(self._interval_seconds)

    async def run_once(self, now: datetime | None = None) -> None:
        """Page every recipient that has no page for a latched episode yet.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        async with self._repo.session() as session:
            episodes = await latched_episodes(session, reference - _PAGING_HORIZON)
        if not episodes:
            return
        recipients = await resolve_live_halt_recipients(self._repo, reference)
        if not recipients:
            logger.critical("live_halt_paging: nobody to page for the latched live halt")
        for episode in episodes:
            for user, operator in sorted(recipients.items()):
                await self._page(build_live_halt_alert_row(episode, user, operator), reference)

    async def _page(self, row: AlertEventInsertRow, now: datetime) -> None:
        """Emit one page unless it exists, keeping other recipients independent."""
        try:
            latched_at = datetime.fromisoformat(str((row["payload"] or {})["latched_at"]))
            if not await check_dedup_since(
                repo=self._repo,
                user_public_id=row["user_public_id"],
                dedup_key=str(row["dedup_key"]),
                since=latched_at,
            ):
                await self._emit_alert_row(row, now)
        except Exception:
            logger.exception(
                "live_halt_paging: recipient {} failed, retrying on the next tick",
                row["user_public_id"],
            )
