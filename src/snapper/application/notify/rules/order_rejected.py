"""``order_rejected`` rule — fires on every ``orders.events.*.rejected`` event."""

from datetime import datetime

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.margin_warning import is_margin_related_rejection
from snapper.application.notify.rules.rejection_audience import resolve_rejection_audience
from snapper.core.json_types import JsonValue
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message


class OrderRejectedRule(AlertRule):
    """Safety-critical rejection alert — user wanted a trade, it didn't happen.

    Skips margin-related rejections so ``MarginWarningRule`` is the
    sole alert source for that subset (avoids two pushes for the
    same event). The shared predicate
    ``is_margin_related_rejection`` lives in
    ``rules/margin_warning.py`` to keep the partition explicit.

    An order without a user pages its wallet's owners when it could only
    reduce a live position, see :mod:`.rejection_audience`.
    """

    alert_type = "order_rejected"
    subscribe_topic_prefixes = ("orders.events.",)
    priority = "high"
    is_safety_critical = True
    thread_key_prefix = "snapper.order"
    suppression_window_seconds = 0

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Return one row per recipient of a ``rejected`` event.

        Args:
            topic: ZMQ topic string the event arrived on.
            payload: Raw JSON payload bytes.
            repo: Repository handle for dedup-window lookups.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            One ``AlertEventInsertRow`` per recipient. Empty list for
            malformed payloads, non-``rejected`` topics, orders nobody
            needs to hear about, or dedup hits.
        """
        if not topic.endswith(".rejected"):
            return []
        try:
            data = parse_message(payload.decode("utf-8"))
        except (UnicodeDecodeError, MessageParseError):
            return []
        if not isinstance(data, OrderData):
            return []
        if is_margin_related_rejection(data.reason, data.error):
            return []
        audience = await resolve_rejection_audience(
            data,
            repo,
            now,
            alert_type=self.alert_type,
            window_seconds=self.suppression_window_seconds,
        )
        reason_text = data.reason or data.error or "unknown reason"
        body_args: list[JsonValue] = [
            data.side.upper(),
            str(data.size),
            data.instrument,
            reason_text,
        ]
        body = f"{body_args[0]} {body_args[1]} {body_args[2]} rejected: {body_args[3]}"
        return [
            AlertEventInsertRow(
                user_public_id=user,
                operator_public_id=operator,
                wallet_public_id=data.wallet_public_id or None,
                alert_type=self.alert_type,
                priority=self.priority,
                is_safety_critical=self.is_safety_critical,
                title="Order rejected",
                body=body,
                payload={
                    "deep_link_path": f"/orders/{data.client_order_id}",
                    "client_order_id": data.client_order_id,
                    "reason": data.reason,
                    "error": data.error,
                    "body_suppressed": False,
                    "title_loc_key": "alerts.title.order_rejected",
                    "body_loc_key": "alerts.body.order_rejected",
                    "body_loc_args": body_args,
                },
                dedup_key=audience.dedup_key,
                thread_key=f"{self.thread_key_prefix}.{data.client_order_id}",
                source_topic=topic,
            )
            for user, operator in audience.operators.items()
        ]
