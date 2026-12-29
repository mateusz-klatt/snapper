"""Durable owner paging for every live halt latch.

The scanner reads the latch history instead of a bus event, so it pages for a
stop from any source: REST, the CLI or an automatic trigger that calls
``latch_live_halt``. The stop never waits for it. A failed page is logged and
the next scan tries again.
"""

import asyncio
import contextlib
import time
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltRevokedKeptOrder
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.application.trade.live_halt_protection import read_kept_halt_orders
from snapper.application.trade.live_halt_protection import read_revoked_kept_halt_orders
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import ExchangeEnum
from snapper.data.live_halt_store import ContradictedOrder
from snapper.data.live_halt_store import LatchedEpisode
from snapper.data.live_halt_store import contradicted_orders
from snapper.data.live_halt_store import latched_episodes
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

LIVE_HALT_ALERT_TYPE: Final[str] = "live_halt_latched"
LIVE_HALT_SCAN_INTERVAL_SECONDS: Final[float] = 5.0
_FOLLOW_UP_DEADLINE: Final = timedelta(minutes=5)
_PROTECTION_DETAIL_TIMEOUT_SECONDS: Final[float] = 5.0
"""Time budget for the active stop, and separately for all released stops in one scan."""
_MAX_STOPS_PER_BUDGET_SLICE: Final[int] = 5
"""Maximum released stops dividing the released budget before rotation carries to the next scan."""
_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
"""Age after which a released episode or settled reservation is history."""
_ORDER_DEDUP_SINCE: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)
"""Use the order's lifetime for evidence that can reappear after any latch."""
_NEVER_READ: Final[datetime] = datetime.min.replace(tzinfo=UTC)
"""Sort sentinel placing stops whose details have never been read ahead of read ones."""
_ALERT_BODY_MAX_CHARS: Final[int] = 500
"""Match ``alert_events.body`` (``String(500)``), stricter than ``AlertEventData`` (512)."""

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
    episode: LatchedEpisode,
    user_public_id: str,
    operator_public_id: str | None,
    protection: HaltProtection | None = None,
    *,
    kept_orders: tuple[HaltKeptOrder, ...] | None = None,
) -> AlertEventInsertRow:
    """Build the safety-critical page for one recipient of one episode.

    Args:
        episode: Latched episode.
        user_public_id: Recipient.
        operator_public_id: Owning operator of the recipient, when known.
        protection: Details available for the follow-up page.
        kept_orders: Working orders intentionally kept during this halt episode, or
            None when they could not be read.

    Returns:
        The alert row for the normal persistence and delivery path.
    """
    details = _protection_payload(protection or HaltProtection("pending"), kept_orders=kept_orders)
    follow_up = protection is not None
    if protection is not None:
        body, loc_fields = _protection_content(protection, kept_orders=kept_orders)
    else:
        body = (
            "The live halt was latched. Working live orders are being cancelled. "
            "Protective cancel outcomes are pending. Open positions are unknown."
        )
        loc_fields = {
            "title_loc_key": "alerts.title.live_trading_stopped",
            "body_loc_key": "alerts.body.live_trading_stopped",
        }
    return AlertEventInsertRow(
        user_public_id=user_public_id,
        operator_public_id=operator_public_id,
        wallet_public_id=None,
        alert_type=LIVE_HALT_ALERT_TYPE,
        priority="high",
        is_safety_critical=True,
        title="Live halt protection update" if follow_up else "Live trading stopped",
        body=body,
        payload={
            "episode_id": episode.episode_id,
            "latched_at": episode.latched_at.isoformat(),
            "body_suppressed": False,
            **details,
            **loc_fields,
        },
        dedup_key=_dedup_key(episode, follow_up=follow_up),
        thread_key=f"snapper.live_halt.{episode.episode_id}",
        source_topic=None,
    )


def build_revoked_kept_order_alert_row(
    episode: LatchedEpisode,
    order: HaltRevokedKeptOrder,
    user_public_id: str,
    operator_public_id: str | None,
) -> AlertEventInsertRow:
    """Build a safety-critical page when the stop decides to cancel a kept order.

    The decision alone triggers the page. The venue may not have answered yet or
    may have refused the cancel, so the text claims no cancellation.

    Args:
        episode: Halt episode whose decision changed from keep to cancel.
        order: Previously kept order whose latest decision is ``cancel``.
        user_public_id: Recipient owning the order's wallet or able to reset.
        operator_public_id: Owning operator of the recipient, when known.

    Returns:
        The alert row for the normal persistence and delivery path.
    """
    order_id = order.client_order_id or order.exchange_order_id
    modifier = " reduce-only" if order.reduce_only else ""
    body_loc_key = (
        "alerts.body.live_halt_kept_reduce_only_cancelled"
        if order.reduce_only
        else "alerts.body.live_halt_kept_order_cancelled"
    )
    return AlertEventInsertRow(
        user_public_id=user_public_id,
        operator_public_id=operator_public_id,
        wallet_public_id=None,
        alert_type=LIVE_HALT_ALERT_TYPE,
        priority="high",
        is_safety_critical=True,
        title="Live halt no longer keeps an order",
        body=_cap_alert_body(
            f"The live halt decided to cancel the previously kept reducing order "
            f"{order.instrument} {order.order_type}{modifier} ({order_id}): {order.reason}. "
            "This does not confirm the cancellation. "
            "Check the order at the venue before replacing protection."
        ),
        payload={
            "episode_id": episode.episode_id,
            "live_wallet_public_id": order.wallet_public_id,
            "client_order_id": order.client_order_id,
            "exchange_order_id": order.exchange_order_id,
            "instrument": order.instrument,
            "reason_code": order.reason,
            "body_suppressed": False,
            "title_loc_key": "alerts.title.live_halt_kept_order_cancelled",
            "body_loc_key": body_loc_key,
            "body_loc_args": [
                order.instrument,
                order.order_type,
                str(order_id),
                order.reason,
            ],
        },
        dedup_key=f"live_halt.kept_cancelled.{episode.episode_id}.{order.command_public_id}",
        thread_key=f"snapper.live_halt.{episode.episode_id}",
        source_topic=None,
    )


def build_contradicted_order_alert_row(
    order: ContradictedOrder,
    user_public_id: str,
    operator_public_id: str | None,
) -> AlertEventInsertRow:
    """Build the safety-critical page for an order whose fills contradict Kraken.

    Args:
        order: The contradicted order.
        user_public_id: Recipient, an owner of the order's wallet or a resetter.
        operator_public_id: Owning operator of the recipient, when known.

    Returns:
        The alert row for the normal persistence and delivery path.
    """
    if order.reported.is_finite():
        cumulative = "" if order.stated is None else f" The recorded cumulative is {order.stated}."
        report = (
            f"Kraken reported {order.reported} executed for order {order.client_order_id}, "
            f"but its fill events show {order.shown}.{cumulative}"
        )
        body_loc_args: list[JsonValue] = [
            str(order.reported),
            order.client_order_id,
            str(order.shown),
        ]
        if order.stated is None:
            body_loc_key = "alerts.body.live_wallet_exits_held_back"
        else:
            body_loc_key = "alerts.body.live_wallet_exits_held_back_stated"
            body_loc_args.append(str(order.stated))
    else:
        report = f"Order {order.client_order_id} has an unusable terminal execution total."
        body_loc_key = "alerts.body.live_wallet_exits_held_back_unusable"
        body_loc_args = [order.client_order_id]
    return AlertEventInsertRow(
        user_public_id=user_public_id,
        operator_public_id=operator_public_id,
        wallet_public_id=None,
        alert_type=LIVE_HALT_ALERT_TYPE,
        priority="high",
        is_safety_critical=True,
        title="Live wallet exits held back",
        body=_cap_alert_body(
            f"{report} It keeps its full claim, and exits "
            "of its asset larger than the rest wait until the record is reconciled."
        ),
        payload={
            "client_order_id": order.client_order_id,
            "live_wallet_public_id": order.wallet_public_id,
            "reported": str(order.reported),
            "stated": None if order.stated is None else str(order.stated),
            "shown": str(order.shown),
            "severity": "ERROR",
            "body_suppressed": False,
            "title_loc_key": "alerts.title.live_wallet_exits_held_back",
            "body_loc_key": body_loc_key,
            "body_loc_args": body_loc_args,
        },
        dedup_key=f"live_halt.contradicted.{order.wallet_public_id}.{order.client_order_id}",
        thread_key=f"snapper.order.{order.client_order_id}",
        source_topic=None,
    )


def _dedup_key(episode: LatchedEpisode, *, follow_up: bool) -> str:
    """Keep the original page key and use one distinct key for the detail page."""
    suffix = ".protection" if follow_up else ""
    return f"live_halt.{episode.episode_id}{suffix}"


def _protection_payload(
    protection: HaltProtection,
    *,
    kept_orders: tuple[HaltKeptOrder, ...] | None = None,
) -> JsonObject:
    """Encode the details without turning unknown evidence into empty lists."""
    orders = protection.cancelled_protective_orders
    positions = protection.open_positions
    order_rows: list[JsonValue] | None = (
        None if orders is None else [asdict(order) for order in orders]
    )
    position_rows: list[JsonValue] | None = (
        None if positions is None else [asdict(position) for position in positions]
    )
    payload: JsonObject = {
        "protective_cancels_state": protection.protective_cancels_state,
        "cancelled_protective_orders": order_rows,
        "open_positions": position_rows,
    }
    if kept_orders is not None:
        payload["kept_orders"] = [asdict(order) for order in kept_orders]
    return payload


def _cap_alert_body(body: str, limit: int = _ALERT_BODY_MAX_CHARS) -> str:
    """Truncate alert body text to fit ``alert_events.body`` and ``AlertEventData``."""
    if len(body) <= limit:
        return body
    return f"{body[: limit - 1].rstrip()}…"


def _format_capped_items(items: tuple[str, ...], limit: int) -> str:
    """Join non-empty ``items`` within ``limit`` chars, appending a remainder count."""
    kept: list[str] = []
    used = 0
    for idx, item in enumerate(items):
        remaining = len(items) - idx - 1
        suffix = f" (+{remaining} more)" if remaining else ""
        added = (2 if kept else 0) + len(item)
        if used + added + len(suffix) > limit:
            prefix = f"{', '.join(kept)} " if kept else ""
            return f"{prefix}(+{len(items) - idx} more)"
        kept.append(item)
        used += added
    return ", ".join(kept)


def _orders_clause(orders: str, state: str, *, has_orders: bool) -> str:
    """Format the cancelled-orders clause for one protection update body."""
    if not has_orders:
        clause = "none confirmed" if state == "known" else state
    elif state != "known":
        clause = f"{orders} (other outcomes {state})"
    else:
        clause = orders
    if state != "known":
        clause += ". Venue inventory or final cancel outcomes remain unknown"
    return clause


def _render_protection_summary(
    orders_clause: str,
    positions: str,
    kept: str | None,
) -> str:
    """Format the live halt protection summary string from pre-rendered sections."""
    summary = f"Cancelled protective orders: {orders_clause}. Open positions: {positions}."
    if kept is not None:
        summary += f" Kept reducing orders: {kept}."
    return summary


def _protection_loc_payload(
    orders: str | None,
    positions: str,
    kept: str | None,
    state: str,
) -> JsonObject:
    """Build localization keys and positional arguments for a halt protection page."""
    if state == "known":
        base = "alerts.body.live_halt_protection_known"
        args: list[JsonValue] = [orders if orders is not None else "none confirmed", positions]
    elif orders is None:
        base = "alerts.body.live_halt_protection_incomplete"
        args = [state, positions]
    else:
        base = "alerts.body.live_halt_protection_partial"
        args = [orders, state, positions]
    if kept is not None:
        base = f"{base}_kept"
        args.append(kept)
    return {
        "title_loc_key": "alerts.title.live_halt_protection_update",
        "body_loc_key": base,
        "body_loc_args": args,
    }


def _protection_content(
    protection: HaltProtection,
    *,
    kept_orders: tuple[HaltKeptOrder, ...] | None = None,
) -> tuple[str, JsonObject]:
    """Summarize confirmed cancels, kept reducing orders and projected positions.

    Details that could not be read are named as unknown. That includes kept orders of None.
    """
    order_items = tuple(
        f"{order.instrument} {order.order_type}"
        f"{' reduce-only' if order.reduce_only else ''}"
        f" ({order.client_order_id or order.exchange_order_id})"
        for order in protection.cancelled_protective_orders or ()
    )
    position_items = tuple(
        f"{position.instrument} {position.side} {position.quantity:g}"
        for position in protection.open_positions or ()
    )
    kept_items = tuple(
        f"{order.instrument} {order.side} {order.quantity:g} {order.order_type}"
        f"{' reduce-only' if order.reduce_only else ''}"
        f" ({order.client_order_id or order.exchange_order_id})"
        for order in kept_orders or ()
    )
    state = protection.protective_cancels_state
    has_orders = bool(order_items)
    empty_positions = "unknown" if protection.open_positions is None else "none"
    empty_kept = "unknown" if kept_orders is None else None
    orders_full = ", ".join(order_items)
    positions_full = ", ".join(position_items) or empty_positions
    kept_full = ", ".join(kept_items) or empty_kept
    full = _render_protection_summary(
        _orders_clause(orders_full, state, has_orders=has_orders),
        positions_full,
        kept_full,
    )
    if len(full) <= _ALERT_BODY_MAX_CHARS:
        return (
            full,
            _protection_loc_payload(
                orders_full if has_orders else None,
                positions_full,
                kept_full,
                state,
            ),
        )
    fixed = _render_protection_summary(
        _orders_clause("", state, has_orders=has_orders),
        "" if position_items else empty_positions,
        "" if kept_items else empty_kept,
    )
    sections = [
        (name, items)
        for name, items in (
            ("orders", order_items),
            ("positions", position_items),
            ("kept", kept_items),
        )
        if items
    ]
    sections.sort(key=lambda pair: len(", ".join(pair[1])))
    remaining = max(0, _ALERT_BODY_MAX_CHARS - len(fixed))
    rendered: dict[str, str] = {}
    for idx, (name, items) in enumerate(sections):
        share = remaining // (len(sections) - idx)
        text = _format_capped_items(items, share)
        rendered[name] = text
        remaining = max(0, remaining - len(text))
    capped_orders = rendered.get("orders", "")
    capped_positions = rendered.get("positions", empty_positions)
    capped_kept = rendered.get("kept", empty_kept)
    return (
        _cap_alert_body(
            _render_protection_summary(
                _orders_clause(capped_orders, state, has_orders=has_orders),
                capped_positions,
                capped_kept,
            )
        ),
        _protection_loc_payload(
            capped_orders if has_orders else None,
            capped_positions,
            capped_kept,
            state,
        ),
    )


def _protection_body(
    protection: HaltProtection,
    *,
    kept_orders: tuple[HaltKeptOrder, ...] | None = None,
) -> str:
    """Return the English fallback protection summary string."""
    body, _ = _protection_content(protection, kept_orders=kept_orders)
    return body


def _protected_wallets(
    protection: HaltProtection,
    kept_orders: tuple[HaltKeptOrder, ...] | None = None,
) -> set[str]:
    """List the wallets whose data a protection page shows."""
    wallets = {row.wallet_public_id for row in protection.open_positions or ()}
    wallets.update(
        row.wallet_public_id
        for row in protection.cancelled_protective_orders or ()
        if row.wallet_public_id is not None
    )
    wallets.update(
        row.wallet_public_id for row in kept_orders or () if row.wallet_public_id is not None
    )
    return wallets


def _scoped_kept_orders(
    kept_orders: tuple[HaltKeptOrder, ...] | None, wallets: set[str]
) -> tuple[HaltKeptOrder, ...] | None:
    """Keep only kept orders visible to an owner of ``wallets``."""
    if kept_orders is None:
        return None
    return tuple(row for row in kept_orders if row.wallet_public_id in wallets)


def _unresolved(protection: HaltProtection) -> bool:
    """Tell whether what could be read leaves the outcome of a cancel open."""
    if isinstance(protection, IncompleteHaltProtection):
        return protection.unresolved_cancels
    return protection.protective_cancels_state != "known"


def _keep_apart_from_details(row: AlertEventInsertRow) -> None:
    """Give a page about a gap its own keys.

    With the dedup key of the detail page, it would keep the details from ever going out. A
    phone replaces a notification by a later one with the same thread key, so a late retry
    of this page would hide the details.
    """
    row["dedup_key"] = f"{row['dedup_key']}_gap"
    row["thread_key"] = f"{row['thread_key']}.gap"


def _has_rows(protection: HaltProtection, kept_orders: tuple[HaltKeptOrder, ...] | None) -> bool:
    """Tell whether there is an order or a position to show."""
    return bool(protection.cancelled_protective_orders or protection.open_positions or kept_orders)


async def _wallet_recipients(
    repo: Repository, wallets: set[str], now: datetime
) -> dict[str, set[str]]:
    """Resolve wallet ownership before showing any wallet data to a recipient."""
    return {
        wallet: set(
            await resolve_portfolio_drift_recipient_operators(
                repo=repo, wallet_public_id=wallet, now=now
            )
        )
        for wallet in sorted(wallets)
    }


def _scoped_protection(protection: HaltProtection, wallets: set[str]) -> HaltProtection:
    """Keep only details visible to an owner of these wallets."""
    orders = protection.cancelled_protective_orders
    positions = protection.open_positions
    return HaltProtection(
        protection.protective_cancels_state,
        None if orders is None else tuple(row for row in orders if row.wallet_public_id in wallets),
        (
            None
            if positions is None
            else tuple(row for row in positions if row.wallet_public_id in wallets)
        ),
    )


def _is_task_cancelling() -> bool:
    """Return True only when the running asyncio task itself is being cancelled."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


async def _bounded_read[T](
    coro: Awaitable[T],
    *,
    timeout_seconds: float,
    fallback: T,
    episode_id: str,
    label: str,
) -> T:
    """Run one read within ``timeout_seconds``, treating read-only failures as missing.

    Re-raises ``CancelledError`` only when the scanner's own task is being
    cancelled; a read cancelled on its own counts as missing for that stop.

    Args:
        coro: Read coroutine to await.
        timeout_seconds: Timeout limit in seconds.
        fallback: Missing sentinel returned on timeout, isolated cancel, or error.
        episode_id: Halt episode identifier for error logs.
        label: Short description of the read for error logs.

    Returns:
        The read result, or ``fallback`` when the read times out, cancels on
        its own, or fails.
    """
    try:
        async with asyncio.timeout(timeout_seconds):
            return await coro
    except asyncio.CancelledError:
        if _is_task_cancelling():
            raise
        logger.error(
            "live_halt_paging: {} read for {} cancelled, continuing pass",
            label,
            episode_id,
        )
        return fallback
    except Exception as exc:
        logger.error(
            "live_halt_paging: {} read for {} failed ({}), continuing pass",
            label,
            episode_id,
            type(exc).__name__,
        )
        return fallback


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
        self._unreadable_since: dict[str, datetime] = {}
        self._last_detail_read_at: dict[str, datetime] = {}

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
        recipients = await resolve_live_halt_recipients(self._repo, reference) if episodes else {}
        if episodes and not recipients:
            logger.critical("live_halt_paging: nobody to page for the latched live halt")
        for episode in episodes:
            for user, operator in sorted(recipients.items()):
                await self._page(
                    build_live_halt_alert_row(episode, user, operator),
                    reference,
                    episode.latched_at,
                )
        await self._page_contradicted(reference)
        if recipients:
            await self._follow_up(episodes, recipients, reference)

    async def _follow_up(
        self, episodes: list[LatchedEpisode], recipients: dict[str, str | None], now: datetime
    ) -> None:
        """Report what each stop has left: active stop first in full, then released stops.

        The active stop always runs first and completely with its full five-second
        detail budget (details, protection alerts, and revoked-kept alerts), never
        waiting behind released-stop lookups or reads. Released stops then share a
        separate budget of their own, least-recently-read first, with a per-stop
        limit covering both sent-page lookups and detail reads. The released-stop
        turn order lives in memory and starts again after every process restart.
        Only the reads count for the active stop: a slow look at sent pages must
        not keep details from recipients.
        """
        active_episodes = [ep for ep in episodes if ep.active]
        released_episodes = sorted(
            (ep for ep in episodes if not ep.active),
            key=lambda ep: self._last_detail_read_at.get(ep.episode_id, _NEVER_READ),
        )
        for episode in active_episodes:
            await self._follow_up_active(episode, recipients, now)
        await self._follow_up_released(released_episodes, recipients, now)

    async def _follow_up_active(
        self, episode: LatchedEpisode, recipients: dict[str, str | None], now: datetime
    ) -> None:
        """Handle one active stop completely with its full detail budget."""
        if await self._protection_page_needed(episode, recipients):
            details = await self._read_details(episode, _PROTECTION_DETAIL_TIMEOUT_SECONDS)
            await self._run_stop_step(
                episode.episode_id,
                "protection paging",
                self._page_protection(episode, recipients, now, details),
            )
        await self._run_stop_step(
            episode.episode_id,
            "revoked kept orders",
            self._page_revoked_kept_orders(episode, now),
        )

    async def _follow_up_released(
        self,
        released_episodes: list[LatchedEpisode],
        recipients: dict[str, str | None],
        now: datetime,
    ) -> None:
        """Handle released stops under their own rotating budget after the active stop."""
        remaining = _PROTECTION_DETAIL_TIMEOUT_SECONDS
        min_slice = _PROTECTION_DETAIL_TIMEOUT_SECONDS / _MAX_STOPS_PER_BUDGET_SLICE
        for idx, episode in enumerate(released_episodes):
            if remaining > 0.0:
                left = len(released_episodes) - idx
                budget = min(remaining, max(remaining / left, min_slice))
                self._last_detail_read_at[episode.episode_id] = now
                started = time.monotonic()
                needed = await _bounded_read(
                    self._protection_page_needed(episode, recipients),
                    timeout_seconds=budget,
                    fallback=False,
                    episode_id=episode.episode_id,
                    label="sent-page lookup",
                )
                elapsed_lookup = time.monotonic() - started
                remaining -= elapsed_lookup
                read_budget = budget - elapsed_lookup
                if needed and read_budget > 0.0:
                    read_started = time.monotonic()
                    details = await self._read_details(episode, read_budget)
                    remaining -= time.monotonic() - read_started
                    await self._run_stop_step(
                        episode.episode_id,
                        "protection paging",
                        self._page_protection(episode, recipients, now, details),
                    )
            await self._run_stop_step(
                episode.episode_id,
                "revoked kept orders",
                self._page_revoked_kept_orders(episode, now),
            )

    @staticmethod
    async def _run_stop_step(episode_id: str, step: str, action: Awaitable[None]) -> None:
        """Contain per-stop follow-up errors so one stop cannot abort the pass."""
        try:
            await action
        except Exception as exc:
            logger.error(
                "live_halt_paging: {} for {} failed ({}), continuing pass",
                step,
                episode_id,
                type(exc).__name__,
            )

    async def _page_contradicted(self, now: datetime) -> None:
        """Page once per contradicted order, only to its wallet's owners and to resetters."""
        async with self._repo.session() as session:
            contradicted = await contradicted_orders(session, since=now - _PAGING_HORIZON)
        if not contradicted:
            return
        wallets = sorted({order.wallet_public_id for order in contradicted})
        owners = {
            wallet: await resolve_portfolio_drift_recipient_operators(
                repo=self._repo, wallet_public_id=wallet, now=now
            )
            for wallet in wallets
        }
        resetters: dict[str, str | None] = dict.fromkeys(await self._resetters())
        for order in contradicted:
            for user, operator in sorted((resetters | owners[order.wallet_public_id]).items()):
                row = build_contradicted_order_alert_row(order, user, operator)
                await self._page(row, now, _ORDER_DEDUP_SINCE)

    async def _resetters(self) -> set[str]:
        """List the users who may reset the latch and therefore see every wallet."""
        return set(await self._repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value))

    async def _protection_page_needed(
        self, episode: LatchedEpisode, recipients: dict[str, str | None]
    ) -> bool:
        """Return True when at least one recipient still lacks this episode's protection page."""
        dedup_key = _dedup_key(episode, follow_up=True)
        for user in sorted(recipients):
            try:
                already_sent = await check_dedup_since(
                    repo=self._repo,
                    user_public_id=user,
                    dedup_key=dedup_key,
                    since=episode.latched_at,
                )
            except Exception:
                return True
            if not already_sent:
                return True
        return False

    async def _read_details(
        self, episode: LatchedEpisode, timeout_seconds: float
    ) -> tuple[HaltProtection, tuple[HaltKeptOrder, ...] | None]:
        """Read what the stop has done to orders, and what is still open.

        Contains per-read timeouts and unexpected session failures so one failing
        stop cannot end the pass for the remaining stops.
        """
        try:
            async with self._repo.session() as session:
                protection, kept_orders = await asyncio.gather(
                    _bounded_read(
                        read_halt_protection(
                            session,
                            episode.episode_id,
                            episode.latched_at,
                            active=episode.active,
                            detail_timeout_seconds=timeout_seconds,
                        ),
                        timeout_seconds=timeout_seconds,
                        fallback=IncompleteHaltProtection(),
                        episode_id=episode.episode_id,
                        label="protection",
                    ),
                    _bounded_read(
                        read_kept_halt_orders(
                            session,
                            episode.episode_id,
                            detail_timeout_seconds=timeout_seconds,
                        ),
                        timeout_seconds=timeout_seconds,
                        fallback=None,
                        episode_id=episode.episode_id,
                        label="kept orders",
                    ),
                )
            return protection, kept_orders
        except Exception as exc:
            logger.error(
                "live_halt_paging: detail session for {} failed ({}), continuing pass",
                episode.episode_id,
                type(exc).__name__,
            )
            return IncompleteHaltProtection(), None

    async def _page_protection(
        self,
        episode: LatchedEpisode,
        recipients: dict[str, str | None],
        now: datetime,
        details: tuple[HaltProtection, tuple[HaltKeptOrder, ...] | None],
    ) -> None:
        """Send one page with all details, and before that one about a gap in them.

        A complete read that finds nothing to report sends no page, also after a gap.
        A pure read gap on a released stop also stays silent (``gap and episode.active``):
        whoever released the stop has already reviewed Kraken, so a gap in Snapper's
        own read afterwards gives them nothing to act on unless an open cancel or
        confirmed order/position was found. What was read during a stop is only
        reported during the stop: the reads see current orders and positions, which
        may be new ones after a release. The next scan then reads what a released
        stop has left.
        """
        protection, kept_orders = details
        gap = isinstance(protection, IncompleteHaltProtection) or kept_orders is None
        if not self._details_due(episode, protection, now, gap=gap):
            return
        concerns_all = _unresolved(protection) or (gap and episode.active)
        if not (concerns_all or _has_rows(protection, kept_orders)):
            return
        owners = await _wallet_recipients(
            self._repo, _protected_wallets(protection, kept_orders), now
        )
        resetters = await self._resetters()
        for user, operator in sorted(recipients.items()):
            if user in resetters:
                visible = protection
                visible_kept = kept_orders
            else:
                allowed = {wallet for wallet, users in owners.items() if user in users}
                visible = _scoped_protection(protection, allowed)
                visible_kept = _scoped_kept_orders(kept_orders, allowed)
            if concerns_all or _has_rows(visible, visible_kept):
                row = build_live_halt_alert_row(
                    episode, user, operator, visible, kept_orders=visible_kept
                )
                if gap:
                    _keep_apart_from_details(row)
                await self._page(
                    row,
                    now,
                    episode.latched_at,
                    during=episode if episode.active else None,
                    superseded_by=(_dedup_key(episode, follow_up=True),) if gap else (),
                )

    def _details_due(
        self, episode: LatchedEpisode, protection: HaltProtection, now: datetime, *, gap: bool
    ) -> bool:
        """Tell whether it is time to report these details.

        A cancel that is read but not final yet waits until five minutes after the stop, and
        no failed read delays that. A failed read says nothing about the orders, and the
        next scan reads again. So everything else in a report with a gap waits until nothing
        complete could be read for five minutes in a row.
        """
        overdue = now >= episode.latched_at + _FOLLOW_UP_DEADLINE
        open_cancel = _unresolved(protection)
        if not gap:
            self._unreadable_since.pop(episode.episode_id, None)
            return overdue or not open_cancel
        since = self._unreadable_since.setdefault(episode.episode_id, now)
        return (overdue and open_cancel) or now >= since + _FOLLOW_UP_DEADLINE

    async def _still_active(self, episode: LatchedEpisode) -> bool:
        """Read the latch again, because a release may have come since the scan began."""
        async with self._repo.session() as session:
            episodes = await latched_episodes(session, episode.latched_at)
        return any(row.active and row.episode_id == episode.episode_id for row in episodes)

    async def _page_revoked_kept_orders(self, episode: LatchedEpisode, now: datetime) -> None:
        """Page wallet owners and resetters once a kept order is to be cancelled."""
        async with self._repo.session() as session:
            revoked = await read_revoked_kept_halt_orders(session, episode.episode_id)
        if not revoked:
            return
        wallets = sorted({order.wallet_public_id for order in revoked})
        owners = {
            wallet: await resolve_portfolio_drift_recipient_operators(
                repo=self._repo, wallet_public_id=wallet, now=now
            )
            for wallet in wallets
        }
        resetters: dict[str, str | None] = dict.fromkeys(await self._resetters())
        for order in revoked:
            for user, operator in sorted((resetters | owners[order.wallet_public_id]).items()):
                row = build_revoked_kept_order_alert_row(episode, order, user, operator)
                await self._page(row, now, episode.latched_at)

    async def _page(
        self,
        row: AlertEventInsertRow,
        now: datetime,
        since: datetime,
        *,
        during: LatchedEpisode | None = None,
        superseded_by: tuple[str, ...] = (),
    ) -> None:
        """Emit one page unless it exists, keeping other recipients independent.

        ``superseded_by`` holds the dedup keys of pages that say more. Nobody who has one of
        them gets this page. If the lookup of a page fails, the recipient waits for the next
        scan.

        ``during`` names a stop whose release makes the page wrong. Its latch is the last
        thing that is read before the page goes out.
        """
        try:
            for dedup_key in (str(row["dedup_key"]), *superseded_by):
                if await check_dedup_since(
                    repo=self._repo,
                    user_public_id=row["user_public_id"],
                    dedup_key=dedup_key,
                    since=since,
                ):
                    return
            if during is None or await self._still_active(during):
                await self._emit_alert_row(row, now)
        except Exception:
            logger.exception(
                "live_halt_paging: recipient {} failed, retrying on the next tick",
                row["user_public_id"],
            )
