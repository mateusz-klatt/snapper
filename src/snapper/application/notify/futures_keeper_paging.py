"""Page about overdue futures positions and durable futures loss guard events.

The loop of the keeper may be the very thing that failed. So this scanner runs in the
notifier and uses nothing but the stored records. The first page goes out 15 minutes after
the end of a live round. Another one follows every 15 minutes, until the records say that
nothing is left. A loss trip, outside position or overdue unreadable risk episode gets one
page per recipient when eligible. Trip pages repeat while a round remains open.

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
from snapper.data.futures_keeper_loss_store import KeeperLossNotice
from snapper.data.futures_keeper_loss_store import list_keeper_loss_notices
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

FUTURES_KEEPER_SCAN_INTERVAL_SECONDS: Final[float] = 15.0
"""Maximum polling delay before a newly persisted loss trip can be paged."""

LOSS_PAGE_SPACING: Final[timedelta] = timedelta(minutes=5)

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


def _loss_notice_page(
    notice: KeeperLossNotice, user_id: str, operator_id: str | None, slot: int = 0
) -> AlertEventInsertRow:
    """Build a safety-critical page scoped to one durable loss guard event."""
    wallet = notice.wallet_public_id
    title, body = _loss_notice_text(notice)
    key = _loss_notice_key(notice, slot)
    return AlertEventInsertRow(
        user_public_id=user_id,
        operator_public_id=operator_id,
        wallet_public_id=None,
        alert_type="critical_system_error",
        priority="high",
        is_safety_critical=True,
        title=title,
        body=body,
        payload={"live_wallet_public_id": wallet, "body_suppressed": False},
        dedup_key=key,
        thread_key=f"snapper.futures_keeper.loss.{wallet}",
        source_topic=None,
    )


def _loss_notice_key(notice: KeeperLossNotice, slot: int) -> str:
    """Name one durable episode, mode and repeat slot."""
    kind = notice.kind if notice.round_public_id is None else f"round.{notice.round_public_id}"
    return f"{LIVE_WALLET_PAGE_PREFIX}keeper.loss.{kind}.{notice.wallet_public_id}.{notice.mode}.{notice.since.isoformat()}.{slot}"


def _loss_notice_text(notice: KeeperLossNotice) -> tuple[str, str]:
    """Describe the action appropriate to the durable evidence."""
    if notice.kind == "trip":
        return (
            "Futures keeper loss limit reached",
            (
                f"New {notice.mode} keeper openings are blocked. Check the Kraken account for open "
                "positions. This page repeats every five minutes while a position may still be open."
            ),
        )
    if notice.kind == "account":
        return (
            "Futures keeper account identity changed",
            (
                f"New {notice.mode} keeper openings are blocked. Check which Kraken account and "
                "environment the executor is using."
            ),
        )
    if notice.kind == "foreign_position":
        return (
            "Futures position opened outside the keeper",
            (
                "A position opened outside the keeper makes the combined futures loss unknown. "
                "The keeper blocks new live openings while this exposure is unresolved. "
                "Check the Kraken Futures wallet for positions opened by hand."
            ),
        )
    if notice.kind == "round":
        return (
            "Futures keeper round result is unknown",
            (
                f"Round {notice.round_public_id} is finished with missing P&L. Check the trade history "
                "and audit the missing result if needed."
            ),
        )
    return (
        "Futures keeper risk is unknown",
        (
            f"New {notice.mode} keeper openings are blocked while the combined result is unknown. "
            "Check the Kraken account and keeper status."
        ),
    )


class FuturesKeeperPagingScanner:
    """Page wallet owners and live halt resetters about overdue positions and loss guard events."""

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
        """Page about overdue live rounds and durable loss guard events.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        records = await load_records(self._repo, "live")
        notices = await list_keeper_loss_notices(self._repo, reference)
        played = (
            await load_records(self._repo, "dry_run")
            if any(notice.mode == "dry_run" and notice.kind == "trip" for notice in notices)
            else {}
        )
        rounds = {scope: read_rounds(rows) for scope, rows in (records | played).items()}
        open_scopes = {
            (scope.wallet_public_id, scope.mode)
            for scope, scope_rounds in rounds.items()
            if any(not item.is_over for item in scope_rounds)
        }
        for notice in notices:
            repeating = (
                notice.kind == "trip" and (notice.wallet_public_id, notice.mode) in open_scopes
            )
            await self._page_loss_notice(notice, reference, repeating=repeating)
        for scope in records:
            for item in rounds[scope]:
                if item.is_overdue(reference):
                    await self._page_round(item, reference)

    async def _recipients(self, wallet: str, now: datetime) -> dict[str, str | None]:
        """Resolve existing authorization for one wallet-scoped futures page."""
        resetters = await self._repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
        owners = await resolve_portfolio_drift_recipient_operators(
            repo=self._repo, wallet_public_id=wallet, now=now
        )
        return dict.fromkeys(resetters) | owners

    async def _page_round(self, item: KeeperRound, now: datetime) -> None:
        """Page the owners of the wallet and everyone who may reset the live halt."""
        wallet = item.first.scope.wallet_public_id
        recipients = await self._recipients(wallet, now)
        if not recipients:
            logger.critical("futures_keeper_paging: nobody to page about an open futures position")
        for user, operator in sorted(recipients.items()):
            await self._send(item, user, operator, now)

    async def _page_loss_notice(
        self, notice: KeeperLossNotice, now: datetime, *, repeating: bool
    ) -> None:
        """Page each authorized recipient once, including across notifier restarts."""
        recipients = await self._recipients(notice.wallet_public_id, now)
        if not recipients:
            logger.critical("futures_keeper_paging: nobody to page about a futures loss notice")
        for user, operator in sorted(recipients.items()):
            try:
                await self._send_loss_notice(notice, user, operator, now, repeating=repeating)
            except Exception:
                logger.exception("futures_keeper_paging: recipient {} failed, will retry", user)

    async def _send_loss_notice(
        self,
        notice: KeeperLossNotice,
        user: str,
        operator: str | None,
        now: datetime,
        *,
        repeating: bool,
    ) -> None:
        """Send the first page or the next eligible repeat without duplicates across restarts."""
        first_key = _loss_notice_key(notice, 0)
        first_sent = await check_dedup_since(
            repo=self._repo, user_public_id=user, dedup_key=first_key, since=notice.since
        )
        if not first_sent:
            await self._emit_alert_row(_loss_notice_page(notice, user, operator), now)
            return
        if not repeating:
            return
        slot = (now - notice.since) // LOSS_PAGE_SPACING
        for number in {slot, slot - 1, 0}:
            if await check_dedup_since(
                repo=self._repo,
                user_public_id=user,
                dedup_key=_loss_notice_key(notice, number),
                since=now - LOSS_PAGE_SPACING + timedelta(microseconds=1),
            ):
                return
        await self._emit_alert_row(_loss_notice_page(notice, user, operator, slot), now)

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
