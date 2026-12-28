"""Alert for a live close that was refused before an order existed.

The coordinator can refuse a signal while it routes, sizes or admits it, and a
bracket or trailing-stop plan can end before its close is stored. There is no
order then, so there is no ``rejected`` event. This internal notice is published
instead.
"""

from datetime import datetime
from typing import Final
from typing import Literal

from pydantic import ValidationError

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.rejection_audience import RefusedReduction
from snapper.application.notify.rules.rejection_audience import resolve_reduction_audience
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.order_resolution_admission import EXIT_RETRYABLE_CODES
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

STRATEGY_CLOSE_REFUSED_TOPIC: Final[str] = "bus.strategy_close_refused"

CLOSE_NOT_SENT: Final[str] = "not-sent"
"""Reason of a close for which the engine returned no order and no code."""

_TEMPORARY_REASONS: Final[frozenset[str]] = EXIT_RETRYABLE_CODES | {CLOSE_NOT_SENT}
"""Refusals that a later attempt may overcome."""


StopState = Literal["waiting", "ended"]
"""What became of a stop whose close was refused."""


class StrategyCloseRefusedPage(StrictDataSchema[Literal["strategy_close_refused"]]):
    """Internal notice of a live close that was refused.

    Attributes:
        strategy_name: Strategy or type of plan that asked for the close.
        wallet_public_id: Wallet that holds the position.
        exchange: Execution venue.
        instrument: Instrument symbol.
        reason: Short refusal code without database details.
        paired_leg: Set when the close compensates one leg of a broken pair:
            ``waiting`` while it is retried, ``manual`` once only an operator
            can close it.
        stop: Set when the close belongs to a bracket or trailing-stop plan:
            ``waiting`` while a limit refuses it and the plan tries again,
            ``ended`` once the plan is over and nothing closes the position.
        plan_public_id: That plan, or an empty string.
    """

    type: Literal["strategy_close_refused"] = "strategy_close_refused"
    strategy_name: str
    wallet_public_id: str
    exchange: str
    instrument: str
    reason: str
    paired_leg: Literal["waiting", "manual"] | None = None
    stop: StopState | None = None
    plan_public_id: str = ""


def _is_temporary(page: StrategyCloseRefusedPage) -> bool:
    """Return whether a later attempt may still close the position."""
    if page.paired_leg is not None:
        return page.paired_leg == "waiting"
    return page.reason in _TEMPORARY_REASONS


def _stop_body(page: StrategyCloseRefusedPage, place: str) -> str:
    """Say which kind of stop didn't close, why, and what the owner can do."""
    plan = f"The {page.strategy_name.replace('_', ' ')} plan for {place}"
    if page.stop == "waiting":
        return (
            f"{plan} can't close the position yet: {page.reason}. "
            "Snapper tries again while the price is beyond the stop. "
            "Check the position and the limits, or close it by hand."
        )
    return (
        f"{plan} has ended without closing the position: {page.reason}. "
        "Check the position, then set a new stop or close it by hand."
    )


def _body(page: StrategyCloseRefusedPage) -> str:
    """Describe the open position and who still tries to close it."""
    place = f"{page.instrument} on {page.exchange}"
    if page.paired_leg == "waiting":
        return (
            f"{page.strategy_name} cannot close one leg of a broken pair yet, {place}: "
            f"{page.reason}. The leg is open and unhedged. Snapper is still trying."
        )
    if page.paired_leg == "manual":
        return (
            f"{page.strategy_name} stopped trying to close one leg of a broken pair, {place}: "
            f"{page.reason}. The leg is open and unhedged. An operator must close it."
        )
    if page.stop is not None:
        return _stop_body(page, place)
    return (
        f"{page.strategy_name} could not close {place}: "
        f"{page.reason}. The position may still be open."
    )


def _loc_fields(page: StrategyCloseRefusedPage) -> JsonObject:
    """Return localization keys and positional arguments for one refused close."""
    if page.paired_leg == "waiting":
        return {
            "title_loc_key": "alerts.title.strategy_close_refused",
            "body_loc_key": "alerts.body.strategy_close_pair_waiting",
            "body_loc_args": [page.strategy_name, page.instrument, page.exchange, page.reason],
        }
    if page.paired_leg == "manual":
        return {
            "title_loc_key": "alerts.title.strategy_close_refused",
            "body_loc_key": "alerts.body.strategy_close_pair_manual",
            "body_loc_args": [page.strategy_name, page.instrument, page.exchange, page.reason],
        }
    if page.stop is not None:
        stop_args: list[JsonValue] = [
            page.strategy_name.replace("_", " "),
            page.instrument,
            page.exchange,
            page.reason,
        ]
        if page.stop == "waiting":
            return {
                "title_loc_key": "alerts.title.strategy_stop_waiting",
                "body_loc_key": "alerts.body.strategy_stop_waiting",
                "body_loc_args": stop_args,
            }
        return {
            "title_loc_key": "alerts.title.strategy_stop_ended",
            "body_loc_key": "alerts.body.strategy_stop_ended",
            "body_loc_args": stop_args,
        }
    return {
        "title_loc_key": "alerts.title.strategy_close_refused",
        "body_loc_key": "alerts.body.strategy_close_refused",
        "body_loc_args": [page.strategy_name, page.instrument, page.exchange, page.reason],
    }


class StrategyCloseRefusedRule(AlertRule):
    """Tell the wallet's owners that a live position could not be closed.

    A final refusal shares the recipients and the 15-minute spacing with a
    close that the executor refused, so one stuck position does not page twice.
    A refusal that may still be retried is spaced on its own. A stop that waits
    or ended is spaced for each plan, so one stop never hides another one.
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
                temporary=_is_temporary(page),
                paired=page.paired_leg is not None,
                stop=page.stop,
                plan_public_id=page.plan_public_id,
                reason=page.reason,
            ),
            repo,
            now,
        )
        details: JsonObject = {
            "reason": page.reason,
            "body_suppressed": False,
            **_loc_fields(page),
        }
        if page.plan_public_id:
            details["plan_public_id"] = page.plan_public_id
        return [
            AlertEventInsertRow(
                user_public_id=user,
                operator_public_id=operator,
                wallet_public_id=page.wallet_public_id,
                alert_type=self.alert_type,
                priority=self.priority,
                is_safety_critical=self.is_safety_critical,
                title="Strategy close refused" if page.stop is None else f"Stop {page.stop}",
                body=_body(page),
                payload=details,
                dedup_key=audience.dedup_key,
                thread_key=f"{self.thread_key_prefix}.{page.wallet_public_id}",
                source_topic=topic,
            )
            for user, operator in audience.operators.items()
        ]
