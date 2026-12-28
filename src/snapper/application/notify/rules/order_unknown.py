"""``order_unknown`` rule — fires on every ``orders.events.*.unknown`` event."""

from dataclasses import dataclass
from datetime import datetime

from loguru import logger

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import ORDER_STATUS_REASON_ROW_CONFLICT
from snapper.core.types import ORDER_STATUS_REASON_VENUE_LOOKUP
from snapper.core.types import OrderEventEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message


@dataclass(frozen=True, slots=True)
class _UnknownAlertContent:
    """Rendered alert fields shared across recipients of one unknown event."""

    dedup_key: str
    thread_key: str
    title: str
    body: str
    payload: JsonObject


class OrderUnknownRule(AlertRule):
    """Safety-critical ambiguous-order alert — submit or cancel state is UNRESOLVED.

    An ``unknown`` event means a venue mutation failed ambiguously:

    - Submit (``OrderData``): the order MAY exist on the exchange; the
      executor parked the command pending venue verification and the
      engine holds its in-flight guard. The operator must NOT assume a
      flat position.
    - Cancel (``OrderEventData``): cancellation could not be confirmed by
      venue read-back; the order MAY still be open on the exchange and
      the executor retains correlation. The operator must NOT assume the
      order is cancelled.

    Strategy-originated orders carry no ``user_public_id``; dropping the
    alert for them would silence exactly the orders that have NO human
    watching, so those fan out to every admin holding
    ``read:system_status`` (same recipient set as
    ``CriticalSystemErrorRule``).
    """

    alert_type = "order_unknown"
    subscribe_topic_prefixes = ("orders.events.",)
    priority = "high"
    is_safety_critical = True
    thread_key_prefix = "snapper.order"
    suppression_window_seconds = 300

    _PERMISSION_FOR_FAN_OUT = "read:system_status"

    async def _resolve_recipients(
        self,
        data: OrderData | OrderEventData,
        repo: Repository,
    ) -> list[str]:
        """Return the user scope or admin fan-out set for an unknown event."""
        if data.user_public_id:
            return [data.user_public_id]
        recipients = await repo.list_users_with_permission(self._PERMISSION_FOR_FAN_OUT)
        if not recipients:
            logger.warning(
                "order_unknown: strategy order with no user scope and no admins "
                "hold read:system_status — alert dropped (client_order_id={coid})",
                coid=data.client_order_id,
            )
        return recipients

    def _build_content(
        self,
        data: OrderData | OrderEventData,
    ) -> _UnknownAlertContent | None:
        """Build alert text, payload, and keys for a submit or cancel unknown event.

        Returns ``None`` if the payload status/event contradicts the
        ``.unknown`` topic suffix, and while the executor still looks for
        the order at the venue. If it doesn't find out, a second event follows. Cancel unknowns use a dedicated
        ``order_unknown.cancel.<order_ref>`` dedup key and row conflicts use
        ``order_unknown.row_conflict.<client_order_id>`` so an earlier
        ambiguous-submit page within the 300s window cannot suppress either.
        """
        if isinstance(data, OrderData):
            if (
                data.status != OrderEventEnum.UNKNOWN
                or data.reason == ORDER_STATUS_REASON_VENUE_LOOKUP
            ):
                return None
            if data.reason == ORDER_STATUS_REASON_ROW_CONFLICT:
                return self._row_conflict_content(data)
            reason_text = data.reason or data.error or "ambiguous venue response"
            body_args: list[JsonValue] = [
                data.side.upper(),
                str(data.size),
                data.instrument,
                reason_text,
            ]
            body = (
                f"{body_args[0]} {body_args[1]} {body_args[2]} state UNKNOWN: {body_args[3]}"
                f" — venue verification pending, do not assume the position is closed"
            )
            return _UnknownAlertContent(
                dedup_key=f"order_unknown.{data.client_order_id}",
                thread_key=f"{self.thread_key_prefix}.{data.client_order_id}",
                title="Order state unknown",
                body=body,
                payload={
                    "deep_link_path": f"/orders/{data.client_order_id}",
                    "client_order_id": data.client_order_id,
                    "reason": data.reason,
                    "error": data.error,
                    "body_suppressed": False,
                    "title_loc_key": "alerts.title.order_unknown",
                    "body_loc_key": "alerts.body.order_unknown_unresolved",
                    "body_loc_args": body_args,
                },
            )
        if data.event != OrderEventEnum.UNKNOWN:
            return None
        order_ref = data.client_order_id or data.exchange_order_id
        reason_text = data.reason or "ambiguous venue response"
        cancel_args: list[JsonValue] = [
            data.instrument,
            data.exchange_order_id,
            reason_text,
        ]
        body = (
            f"Cancel {data.instrument} ({data.exchange_order_id}) state UNKNOWN: {reason_text}"
            f" — venue verification pending, do not assume the order is cancelled"
        )
        return _UnknownAlertContent(
            dedup_key=f"order_unknown.cancel.{order_ref}",
            thread_key=f"{self.thread_key_prefix}.{order_ref}",
            title="Order cancel state unknown",
            body=body,
            payload={
                "deep_link_path": f"/orders/{order_ref}",
                "client_order_id": data.client_order_id,
                "exchange_order_id": data.exchange_order_id,
                "reason": data.reason,
                "error": None,
                "body_suppressed": False,
                "title_loc_key": "alerts.title.order_cancel_unknown",
                "body_loc_key": "alerts.body.order_cancel_unknown",
                "body_loc_args": cancel_args,
            },
        )

    def _row_conflict_content(self, data: OrderData) -> _UnknownAlertContent:
        """Say that the exchange has an order that contradicts our own record."""
        conflict_args: list[JsonValue] = [
            data.side.upper(),
            str(data.size),
            data.instrument,
            data.exchange,
        ]
        return _UnknownAlertContent(
            dedup_key=f"order_unknown.row_conflict.{data.client_order_id}",
            thread_key=f"{self.thread_key_prefix}.{data.client_order_id}",
            title="Order needs a manual check",
            body=(
                f"{data.side.upper()} {data.size} {data.instrument}: {data.exchange} has this "
                f"order, but Snapper's own record contradicts it, so Snapper doesn't manage "
                f"it. Check the order at the exchange."
            ),
            payload={
                "deep_link_path": f"/orders/{data.client_order_id}",
                "client_order_id": data.client_order_id,
                "reason": data.reason,
                "error": data.error,
                "body_suppressed": False,
                "title_loc_key": "alerts.title.order_manual_check",
                "body_loc_key": "alerts.body.order_manual_check",
                "body_loc_args": conflict_args,
            },
        )

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Return one row per ``unknown`` event with a dedup window.

        The 300s suppression window exists because the recon loop or
        retried cancel handling may re-emit an unresolved status; one
        page per order and mutation kind per window is enough — the
        alert clears semantically when a terminal resolution event
        arrives.

        Args:
            topic: ZMQ topic string the event arrived on.
            payload: Raw JSON payload bytes.
            repo: Repository handle for dedup-window lookups.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            One ``AlertEventInsertRow`` per recipient (the order's user,
            or the admin fan-out set for strategy orders); empty list
            for malformed payloads, non-``unknown`` topics, mismatched
            event payloads, dedup hits, or an empty recipient set.
        """
        if not topic.endswith(".unknown"):
            return []
        try:
            data = parse_message(payload.decode("utf-8"))
        except (UnicodeDecodeError, MessageParseError):
            return []
        if not isinstance(data, OrderData | OrderEventData):
            return []
        content = self._build_content(data)
        if content is None:
            return []
        recipients = await self._resolve_recipients(data, repo)
        if not recipients:
            return []
        rows: list[AlertEventInsertRow] = []
        for recipient in recipients:
            if await check_dedup_window(
                repo=repo,
                user_public_id=recipient,
                dedup_key=content.dedup_key,
                window_seconds=self.suppression_window_seconds,
                now=now,
            ):
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=recipient,
                    operator_public_id=data.operator_public_id,
                    wallet_public_id=data.wallet_public_id or None,
                    alert_type=self.alert_type,
                    priority=self.priority,
                    is_safety_critical=self.is_safety_critical,
                    title=content.title,
                    body=content.body,
                    payload=dict(content.payload),
                    dedup_key=content.dedup_key,
                    thread_key=content.thread_key,
                    source_topic=topic,
                )
            )
        return rows
