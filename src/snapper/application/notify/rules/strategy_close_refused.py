"""Alert for a live strategy close that was refused before an order existed.

The coordinator can refuse a signal while it routes, sizes or admits it. No
order is stored then, so there is no ``rejected`` event. It publishes this
internal notice instead.
"""

from datetime import datetime
from typing import Final
from typing import Literal

from pydantic import ValidationError

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.rejection_audience import RefusedReduction
from snapper.application.notify.rules.rejection_audience import resolve_reduction_audience
from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

STRATEGY_CLOSE_REFUSED_TOPIC: Final[str] = "bus.strategy_close_refused"

CLOSE_NOT_SENT: Final[str] = "not-sent"
"""Reason of a close for which the engine returned no order and no code."""

_TEMPORARY_REASONS: Final[frozenset[str]] = LIVE_HALT_RETRYABLE_CODES | {CLOSE_NOT_SENT}
"""Refusals that a later attempt may overcome."""


class StrategyCloseRefusedPage(StrictDataSchema[Literal["strategy_close_refused"]]):
    """Internal notice of a live close that the coordinator refused.

    Attributes:
        strategy_name: Strategy that asked for the close.
        wallet_public_id: Wallet that holds the position.
        exchange: Execution venue.
        instrument: Instrument symbol.
        reason: Short refusal code without database details.
    """

    type: Literal["strategy_close_refused"] = "strategy_close_refused"
    strategy_name: str
    wallet_public_id: str
    exchange: str
    instrument: str
    reason: str


class StrategyCloseRefusedRule(AlertRule):
    """Tell the wallet's owners that a strategy could not close a live position.

    A final refusal shares the recipients and the 15-minute spacing with a
    close that the executor refused, so one stuck position does not page twice.
    A refusal that may still be retried is spaced on its own.
    """

    alert_type = "order_rejected"
    subscribe_topic_prefixes = (STRATEGY_CLOSE_REFUSED_TOPIC,)
    priority = "high"
    is_safety_critical = True
    thread_key_prefix = "snapper.strategy"
    suppression_window_seconds = 900

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Return one row per recipient of a refused close.

        Args:
            topic: ZMQ topic string the notice arrived on.
            payload: Raw JSON payload bytes.
            repo: Repository for recipients and earlier alerts.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            One ``AlertEventInsertRow`` per recipient. Empty list for a
            malformed notice or when everyone was notified recently.
        """
        try:
            page = StrategyCloseRefusedPage.model_validate_json(payload)
        except ValidationError:
            return []
        audience = await resolve_reduction_audience(
            RefusedReduction(
                page.wallet_public_id,
                page.exchange,
                page.instrument,
                temporary=page.reason in _TEMPORARY_REASONS,
            ),
            repo,
            now,
        )
        return [
            AlertEventInsertRow(
                user_public_id=user,
                operator_public_id=operator,
                wallet_public_id=page.wallet_public_id,
                alert_type=self.alert_type,
                priority=self.priority,
                is_safety_critical=self.is_safety_critical,
                title="Strategy close refused",
                body=(
                    f"{page.strategy_name} could not close {page.instrument} on {page.exchange}: "
                    f"{page.reason}. The position may still be open."
                ),
                payload={"reason": page.reason, "body_suppressed": False},
                dedup_key=audience.dedup_key,
                thread_key=f"{self.thread_key_prefix}.{page.wallet_public_id}",
                source_topic=topic,
            )
            for user, operator in audience.operators.items()
        ]
