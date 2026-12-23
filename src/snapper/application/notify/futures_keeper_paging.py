"""Page about futures positions that the futures target keeper should have closed by now.

The loop of the keeper may be the very thing that failed. So this scanner runs in the
notifier and uses nothing but the stored records. The first page goes out 15 minutes after
the end of a live round. Another one follows every 15 minutes, until the records say that
nothing is left.

The stored pages are the only memory, so a restart neither loses nor repeats a page.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.live_halt_paging import AlertRowEmitter
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.auth.domain.permissions import Permission
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

FUTURES_KEEPER_SCAN_INTERVAL_SECONDS: Final[float] = 60.0
"""Pause between two scans. An alarm that is due after 15 minutes needs no faster one."""

PAGE_SPACING: Final[timedelta] = timedelta(minutes=15)
"""Shortest time between two pages about one round, and length of a slot.

The slots are counted from the end of the round, and each has room for one page.
"""


def _dedup_key(item: KeeperRound, slot: int) -> str:
    """Name the page of one slot.

    The sidecar stores a key with this prefix only once, even when two notifiers send it at
    the same time. A key without the slot would therefore never page again. For the same
    prefix the sidecar checks before a late delivery whether the recipient may still see the
    wallet.
    """
    return f"{LIVE_WALLET_PAGE_PREFIX}keeper.{item.first.client_order_id}.{slot}"


def _page(
    item: KeeperRound, slot: int, user_id: str, operator_id: str | None
) -> AlertEventInsertRow:
    """Tell one recipient which position may still be open and what to do about it.

    The title and the body have no localization keys, because the localized text of this
    alert type is about heartbeats.
    """
    order = item.first
    wallet = order.scope.wallet_public_id
    direction = "long" if item.side == TradeSideEnum.BUY else "short"
    return AlertEventInsertRow(
        user_public_id=user_id,
        operator_public_id=operator_id,
        wallet_public_id=None,
        alert_type="critical_system_error",
        priority="high",
        is_safety_critical=True,
        title="Futures position may still be open",
        body=(
            f"{order.scope.instrument} {direction}, up to {item.possible:f}, should have been "
            f"closed at {item.ends_at.astimezone(UTC):%Y-%m-%d %H:%M} UTC, but no record says "
            f"that it was. Look at the Kraken account of wallet {wallet} and close the position "
            "there if it is still open. This alarm repeats until the futures target keeper has "
            "recorded the end."
        ),
        payload={"live_wallet_public_id": wallet, "body_suppressed": False},
        dedup_key=_dedup_key(item, slot),
        thread_key=f"snapper.futures_keeper.{order.client_order_id}",
        source_topic=None,
    )


class FuturesKeeperPagingScanner:
    """Page everybody who owns the wallet of an overdue round or may reset the live halt."""

    def __init__(self, repo: Repository, emit_alert_row: AlertRowEmitter) -> None:
        """Wire the scanner to the sidecar's persistence and delivery path.

        Args:
            repo: Repository for record, recipient and dedup reads.
            emit_alert_row: Notify sidecar persistence and fanout sink.
        """
        self._repo = repo
        self._emit_alert_row = emit_alert_row
        self._loop_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start the scan loop, which scans once right away."""
        self._loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Cancel the scan loop, if there is one, and wait for its end."""
        if self._loop_task is not None:
            self._loop_task.cancel()
            await asyncio.wait([self._loop_task])

    async def _loop(self) -> None:
        """Scan until cancelled, containing every failed pass."""
        while True:
            try:
                await self.run_once()
            except Exception as exc:
                logger.error(
                    "futures_keeper_paging: scan failed, will retry: {}", type(exc).__name__
                )
            await asyncio.sleep(FUTURES_KEEPER_SCAN_INTERVAL_SECONDS)

    async def run_once(self, now: datetime | None = None) -> None:
        """Page about every live round that is overdue.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        records = await load_records(self._repo, "live")
        for scope_records in records.values():
            for item in read_rounds(scope_records):
                if item.is_overdue(reference):
                    await self._page_round(item, reference)

    async def _page_round(self, item: KeeperRound, now: datetime) -> None:
        """Page the owners of the wallet and everyone who may reset the live halt."""
        wallet = item.first.scope.wallet_public_id
        resetters = await self._repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
        owners = await resolve_portfolio_drift_recipient_operators(
            repo=self._repo, wallet_public_id=wallet, now=now
        )
        recipients: dict[str, str | None] = dict.fromkeys(resetters) | owners
        if not recipients:
            logger.critical("futures_keeper_paging: nobody to page about an open futures position")
        for user, operator in sorted(recipients.items()):
            await self._send(item, user, operator, now)

    async def _send(
        self, item: KeeperRound, user_id: str, operator_id: str | None, now: datetime
    ) -> None:
        """Send the page of this slot, keeping other recipients independent.

        Nothing is sent if there was a page in the last 15 minutes. It can only belong to this
        slot or to the one before.
        """
        slot = (now - item.ends_at) // PAGE_SPACING
        try:
            for number in (slot, slot - 1):
                if await check_dedup_since(
                    repo=self._repo,
                    user_public_id=user_id,
                    dedup_key=_dedup_key(item, number),
                    since=now - PAGE_SPACING,
                ):
                    return
            await self._emit_alert_row(_page(item, slot, user_id, operator_id), now)
        except Exception:
            logger.exception("futures_keeper_paging: recipient {} failed, will retry", user_id)
