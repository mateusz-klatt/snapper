"""Durable owner paging for every live halt latch.

The scanner reads the latch history instead of a bus event, so it pages for a
stop from any source: REST, the CLI or an automatic trigger that calls
``latch_live_halt``. The stop never waits for it. A failed page is logged and
the next scan tries again.
"""

import asyncio
import contextlib
import json
import time
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import asdict
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from hashlib import sha256
from typing import Final

from loguru import logger
from sqlalchemy import select

from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.application.trade.live_halt_protection import HaltRevokedKeptOrder
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_protection import read_confirmed_halt_cancel_keys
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
from snapper.data.models import AlertEvent
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

LIVE_HALT_ALERT_TYPE: Final[str] = "live_halt_latched"
LIVE_HALT_SCAN_INTERVAL_SECONDS: Final[float] = 5.0
_FOLLOW_UP_DEADLINE: Final = timedelta(minutes=5)
_PROTECTION_DETAIL_TIMEOUT_SECONDS: Final[float] = 5.0
"""Total monotonic time budget for all protection-detail reads in one scan pass."""
_RELEASED_RESERVE_TIMEOUT_SECONDS: Final[float] = 1.0
"""Shared reserve budget for released stops when the active stop exhausts the main budget."""
_PAGING_HORIZON: Final[timedelta] = timedelta(days=7)
"""Age after which a released episode or settled reservation is history."""
_ORDER_DEDUP_SINCE: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)
"""Use the order's lifetime for evidence that can reappear after any latch."""
_ALERT_BODY_MAX_CHARS: Final[int] = 500
"""Match ``alert_events.body`` (``String(500)``), stricter than ``AlertEventData`` (512)."""

type AlertRowEmitter = Callable[[AlertEventInsertRow, datetime], Awaitable[None]]
type _CancelKey = tuple[str, str, str]


@dataclass(slots=True)
class _SentProtection:
    """Summary pages already stored for one recipient of a stop."""

    final: bool
    cancels: set[_CancelKey]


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


def _cancel_key(wallet: object, exchange: object, order: object) -> _CancelKey | None:
    """Use a complete, stable native identity for a confirmed cancel."""
    if isinstance(wallet, str) and isinstance(exchange, str) and isinstance(order, str):
        return (wallet, exchange, order) if wallet and exchange and order else None
    return None


def _reported_cancels(payload: JsonObject | None) -> set[_CancelKey]:
    """Extract exact cancel identities already included in a stored summary."""
    rows = (payload or {}).get("cancelled_protective_orders")
    if not isinstance(rows, list):
        return set()
    reported: set[_CancelKey] = set()
    for row in rows:
        if isinstance(row, dict):
            key = _cancel_key(
                row.get("wallet_public_id"), row.get("exchange"), row.get("exchange_order_id")
            )
            if key is not None:
                reported.add(key)
    return reported


def _late_cancel_page(
    episode: LatchedEpisode,
    recipient: tuple[str, str | None],
    order: HaltProtectiveCancel,
    key: _CancelKey,
    protection: HaltProtection,
) -> AlertEventInsertRow:
    """Give an additional confirmed cancel its own stable page and thread."""
    token = _late_cancel_token(episode, key)
    user, operator = recipient
    row = build_live_halt_alert_row(
        episode, user, operator, HaltProtection(protection.protective_cancels_state, (order,))
    )
    row["wallet_public_id"] = key[0]
    row["dedup_key"] = f"live_halt.{episode.episode_id}.late_cancel.{token}"
    row["thread_key"] = f"snapper.live_halt.late.{token[:40]}"
    return row


def _late_cancel_token(episode: LatchedEpisode, key: _CancelKey) -> str:
    """Keep the persisted key stable when checking a confirmation before reading details."""
    return sha256(json.dumps((episode.episode_id, *key)).encode()).hexdigest()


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
    """Give a provisional protection page its own keys.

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
        self._last_detail_read_seq: dict[str, int] = {}
        self._released_full_read_due: set[str] = set()
        self._detail_read_seq = 0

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
        if recipients:
            await self._page_initial(episodes, recipients, reference)
        await self._page_contradicted(reference)
        if recipients:
            await self._follow_up(episodes, recipients, reference)

    async def _page_initial(
        self, episodes: list[LatchedEpisode], recipients: dict[str, str | None], now: datetime
    ) -> None:
        """Read existing first pages in one query and deliver the missing ones."""
        latched_at = {
            _dedup_key(episode, follow_up=False): episode.latched_at for episode in episodes
        }
        statement = select(
            AlertEvent.user_public_id, AlertEvent.dedup_key, AlertEvent.timestamp
        ).where(
            AlertEvent.user_public_id.in_(tuple(recipients)),
            AlertEvent.dedup_key.in_(tuple(latched_at)),
            AlertEvent.timestamp >= min(latched_at.values()),
            where_current_revision(AlertEvent.known_to),
        )
        try:
            async with self._repo.session() as session:
                rows = (await session.execute(statement)).all()
        except Exception as exc:
            logger.warning(
                "live_halt_paging: initial page lookup failed, retrying on the next tick: {}",
                type(exc).__name__,
            )
            return
        sent = {
            (user, str(key)) for user, key, timestamp in rows if timestamp >= latched_at[str(key)]
        }
        ordered_recipients = sorted(recipients.items())
        for episode in episodes:
            key = _dedup_key(episode, follow_up=False)
            page_at = max(now, episode.latched_at)
            for user, operator in ordered_recipients:
                if (user, key) not in sent:
                    await self._page(
                        build_live_halt_alert_row(episode, user, operator), page_at, None
                    )

    async def _follow_up(
        self, episodes: list[LatchedEpisode], recipients: dict[str, str | None], now: datetime
    ) -> None:
        """Report what each stop has left, with one time budget for all detail reads.

        The active stop runs first, followed by released stops with a full read
        due and then the remaining released stops. Each group rotates longest
        unread first. When the active stop uses up the main budget, released stops
        still share a one-second reserve in the same scan. Only the reads count.
        """
        live_ids = {ep.episode_id for ep in episodes}
        self._released_full_read_due.intersection_update(live_ids)
        self._last_detail_read_seq = {
            ep_id: seq for ep_id, seq in self._last_detail_read_seq.items() if ep_id in live_ids
        }
        remaining = _PROTECTION_DETAIL_TIMEOUT_SECONDS
        active_read = False
        released_started = False
        for episode in sorted(
            episodes,
            key=lambda ep: (
                not ep.active,
                ep.episode_id not in self._released_full_read_due,
                self._last_detail_read_seq.get(ep.episode_id, 0),
            ),
        ):
            if not episode.active and not released_started:
                released_started = True
                if active_read and remaining <= 0.0:
                    remaining = min(
                        _RELEASED_RESERVE_TIMEOUT_SECONDS,
                        _PROTECTION_DETAIL_TIMEOUT_SECONDS,
                    )
            sent = await self._sent_protection(episode, recipients) if remaining > 0.0 else {}
            needs_summary = remaining > 0.0 and await self._protection_page_needed(
                episode, recipients, sent
            )
            if sent or needs_summary:
                if episode.active:
                    active_read = True
                started = time.monotonic()
                try:
                    details = await self._read_follow_up(
                        episode, sent, needs_summary, now, remaining
                    )
                finally:
                    self._detail_read_seq += 1
                    self._last_detail_read_seq[episode.episode_id] = self._detail_read_seq
                remaining -= time.monotonic() - started
                if details is not None:
                    if needs_summary:
                        await self._page_protection(episode, recipients, now, details)
                    await self._page_late_cancels(episode, recipients, now, details, sent)
            await self._page_revoked_kept_orders(episode, now)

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
        self,
        episode: LatchedEpisode,
        recipients: dict[str, str | None],
        sent: dict[str, _SentProtection],
    ) -> bool:
        """Return True when at least one recipient still lacks this episode's protection page."""
        dedup_key = _dedup_key(episode, follow_up=True)
        for user in sorted(recipients):
            if user in sent and sent[user].final:
                continue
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
        """Read what the stop has done to orders, and what is still open."""
        async with self._repo.session() as session:
            protection, kept_orders = await asyncio.gather(
                read_halt_protection(
                    session,
                    episode.episode_id,
                    episode.latched_at,
                    active=episode.active,
                    detail_timeout_seconds=timeout_seconds,
                ),
                read_kept_halt_orders(
                    session,
                    episode.episode_id,
                    detail_timeout_seconds=timeout_seconds,
                ),
            )
        return protection, kept_orders

    async def _read_follow_up(
        self,
        episode: LatchedEpisode,
        sent: dict[str, _SentProtection],
        needs_summary: bool,
        now: datetime,
        timeout_seconds: float,
    ) -> tuple[HaltProtection, tuple[HaltKeptOrder, ...] | None] | None:
        """Read settled stops after a positive or failed confirmation probe.

        Give the full read its own turn, so a slow probe cannot repeatedly leave
        too little of the shared budget to read the confirmed cancellation.
        """
        if episode.active or needs_summary or episode.episode_id in self._released_full_read_due:
            self._released_full_read_due.discard(episode.episode_id)
            return await self._read_details(episode, timeout_seconds)
        try:
            async with asyncio.timeout(timeout_seconds):
                needed = await self._released_cancel_page_needed(episode, sent, now)
        except Exception as exc:
            logger.warning(
                "live_halt_paging: could not check for new confirmations: {}", type(exc).__name__
            )
            needed = True
        if needed:
            self._released_full_read_due.add(episode.episode_id)
        return None

    async def _released_cancel_page_needed(
        self, episode: LatchedEpisode, sent: dict[str, _SentProtection], now: datetime
    ) -> bool:
        """Find confirmations still visible and unreported to at least one recipient."""
        async with self._repo.session() as session:
            confirmations = await read_confirmed_halt_cancel_keys(session, episode.episode_id)
            keys = {
                key
                for identity in confirmations
                if (key := _cancel_key(*identity)) is not None
                and any(key not in earlier.cancels for earlier in sent.values())
            }
            if not keys:
                return False
            late_keys = {
                key: f"live_halt.{episode.episode_id}.late_cancel.{_late_cancel_token(episode, key)}"
                for key in keys
            }
            rows = await session.execute(
                select(AlertEvent.user_public_id, AlertEvent.dedup_key).where(
                    AlertEvent.user_public_id.in_(tuple(sent)),
                    AlertEvent.dedup_key.in_(tuple(late_keys.values())),
                    AlertEvent.timestamp >= episode.latched_at,
                    where_current_revision(AlertEvent.known_to),
                )
            )
            existing = {(user, dedup_key) for user, dedup_key in rows}
        waiting = {
            (user, key)
            for user, earlier in sent.items()
            for key, dedup_key in late_keys.items()
            if key not in earlier.cancels and (user, dedup_key) not in existing
        }
        if not waiting:
            return False
        owners = await _wallet_recipients(self._repo, {key[0] for _, key in waiting}, now)
        resetters = await self._resetters()
        return any(user in resetters or user in owners[key[0]] for user, key in waiting)

    async def _sent_protection(
        self, episode: LatchedEpisode, recipients: dict[str, str | None]
    ) -> dict[str, _SentProtection]:
        """Read the final and provisional summaries without reopening their dedup keys."""
        final_key = _dedup_key(episode, follow_up=True)
        statement = select(
            AlertEvent.user_public_id, AlertEvent.dedup_key, AlertEvent.payload
        ).where(
            AlertEvent.user_public_id.in_(tuple(recipients)),
            AlertEvent.dedup_key.in_((final_key, f"{final_key}_gap")),
            AlertEvent.timestamp >= episode.latched_at,
            where_current_revision(AlertEvent.known_to),
        )
        try:
            async with self._repo.session() as session:
                rows = (await session.execute(statement)).all()
        except Exception as exc:
            logger.warning(
                "live_halt_paging: could not read previous protection pages: {}", type(exc).__name__
            )
            return {}
        sent: dict[str, _SentProtection] = {}
        for user, dedup_key, payload in rows:
            earlier = sent.setdefault(user, _SentProtection(False, set()))
            earlier.final |= dedup_key == final_key
            earlier.cancels.update(_reported_cancels(payload))
        return sent

    async def _page_late_cancels(
        self,
        episode: LatchedEpisode,
        recipients: dict[str, str | None],
        now: datetime,
        details: tuple[HaltProtection, tuple[HaltKeptOrder, ...] | None],
        sent: dict[str, _SentProtection],
    ) -> None:
        """Send new durable confirmations even when a summary already used its key."""
        protection, kept = details
        if not sent or not protection.cancelled_protective_orders:
            return
        complete = (
            not isinstance(protection, IncompleteHaltProtection)
            and protection.protective_cancels_state == "known"
            and kept is not None
        )
        candidates = [
            (key, order)
            for order in protection.cancelled_protective_orders
            if (key := _cancel_key(order.wallet_public_id, order.exchange, order.exchange_order_id))
            is not None
        ]
        if not candidates:
            return
        owners = await _wallet_recipients(self._repo, {key[0] for key, _ in candidates}, now)
        resetters = await self._resetters()
        for user, earlier in sent.items():
            if complete and not earlier.final:
                continue
            for key, order in candidates:
                if key in earlier.cancels or (user not in resetters and user not in owners[key[0]]):
                    continue
                row = _late_cancel_page(episode, (user, recipients[user]), order, key, protection)
                await self._page(row, now, episode.latched_at)

    async def _page_protection(
        self,
        episode: LatchedEpisode,
        recipients: dict[str, str | None],
        now: datetime,
        details: tuple[HaltProtection, tuple[HaltKeptOrder, ...] | None],
    ) -> None:
        """Send one page with settled details and an earlier one if they are incomplete.

        A complete read that finds nothing to report sends no page, also after a gap. What
        was read during a stop is only reported during the stop: the reads see current
        orders and positions, which may be new ones after a release. The next scan then
        reads what a released stop has left.
        """
        protection, kept_orders = details
        gap = isinstance(protection, IncompleteHaltProtection) or kept_orders is None
        if not self._details_due(episode, protection, now, gap=gap):
            return
        unresolved = _unresolved(protection)
        provisional = gap or unresolved
        concerns_all = unresolved or (gap and episode.active)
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
                if provisional:
                    _keep_apart_from_details(row)
                await self._page(
                    row,
                    now,
                    episode.latched_at,
                    during=episode if episode.active else None,
                    superseded_by=(_dedup_key(episode, follow_up=True),) if provisional else (),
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
        since: datetime | None,
        *,
        during: LatchedEpisode | None = None,
        superseded_by: tuple[str, ...] = (),
    ) -> None:
        """Emit one page unless it exists, keeping other recipients independent.

        When ``since`` is None, the first-page batch has already checked dedup. Otherwise,
        ``superseded_by`` holds the dedup keys of pages that say more. Nobody who has one of
        them gets this page. If the lookup of a page fails, the recipient waits for the next scan.

        ``during`` names a stop whose release makes the page wrong. Its latch is the last
        thing that is read before the page goes out.
        """
        try:
            if since is not None:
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
