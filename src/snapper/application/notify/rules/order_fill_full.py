"""``order_fill_full`` rule — fires when an execution completes in full."""

import math
from datetime import datetime
from decimal import Decimal

from loguru import logger

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import FULL_FILL_COMMAND_PREFIX
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.core.json_types import JsonValue
from snapper.core.numeric import covers_fill_quantity
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.data.repository import FillAlertScope
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message


def _normalized_non_empty(value: str | None) -> str | None:
    """Trim whitespace and normalize blank strings to ``None``.

    Args:
        value: Optional identifier string.

    Returns:
        Trimmed non-empty string, or ``None`` when absent or blank.
    """
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _execution_quote(data: ExecutionData, refs: list[InstrumentSymbolRefRow]) -> str | None:
    """Require an unambiguous historical currency pair covering the execution.

    Args:
        data: Execution identifying the venue, symbol and event time.
        refs: Instrument reference history known when the alert is evaluated.

    Returns:
        The verified quote unit, or ``None`` when history has currency-leg
        revisions or no reference covers this execution. Knowledge-time
        revisions cannot prove whether a currency change was a correction.
    """
    pairs = {(ref["base_currency"], ref["quote_currency"]) for ref in refs}
    if len(pairs) != 1:
        return None
    for ref in refs:
        if (
            ref["native_symbol"] == data.instrument
            and ref["instrument_exchange"] == data.exchange
            and ref["valid_from"] <= data.executed_at < ref["valid_to"]
        ):
            return ref["quote_currency"]
    return None


async def _quoted_price(data: ExecutionData, repo: Repository, now: datetime) -> str:
    """Preserve execution precision and append only an authoritative quote unit.

    Args:
        data: Execution carrying the venue's native symbol and price.
        repo: Repository used to resolve the instrument's quote metadata.
        now: Knowledge horizon for checking all known currency-leg revisions.

    Returns:
        The unrounded decimal price with its known quote currency, or the
        plain price when the instrument or quote metadata is unavailable.
    """
    price = format(Decimal(str(data.price)), "f")
    if data.executed_at.utcoffset() is None:
        return price
    instrument_id = await repo.get_instrument_public_id_by_symbol(
        data.instrument, data.exchange, data.executed_at
    )
    if instrument_id is None:
        return price
    refs = await repo.get_instrument_symbol_refs([instrument_id], now)
    quote = _execution_quote(data, refs)
    return f"{price} {quote}" if quote else price


def _command_matches_fill(
    data: ExecutionData,
    command: TradeCommandRow,
    expected_user: str | None,
) -> tuple[str, str] | None:
    """Verify command provenance, venue order ID, and full quantity coverage.

    When ``expected_user`` is present, matches ``master`` semantics directly.
    When ``expected_user`` is ``None`` (post-restart recovered fill), requires
    an explicit author, a non-empty matching ``exchange_order_id``, and a known
    execution mode.

    Args:
        data: Terminal execution event.
        command: Candidate active CREATE/SUBMIT trade command row.
        expected_user: Event author when present, or ``None`` to adopt the
            proven command author for post-restart recovered orders.

    Returns:
        ``(command_public_id, user_public_id)`` when every scope field and the
        requested quantity match, otherwise ``None``.
    """
    if expected_user is not None:
        if command["user_public_id"] != expected_user:
            return None
        resolved_user = expected_user
    else:
        command_user = _normalized_non_empty(command["user_public_id"])
        if command_user is None:
            return None
        resolved_user = command_user
    if (
        command["client_order_id"],
        command["exchange"],
        command["instrument"],
        command["side"],
        command["wallet_public_id"],
        command["operator_public_id"],
    ) != (
        data.client_order_id,
        data.exchange,
        data.instrument,
        data.side,
        data.wallet_public_id,
        data.operator_public_id,
    ):
        return None
    if not _venue_order_and_mode_match(data, command, require_strict=expected_user is None):
        return None
    requested = abs(command["quantity"])
    if (
        math.isfinite(requested)
        and requested > 0
        and math.isfinite(data.size)
        and covers_fill_quantity(data.size, requested)
    ):
        return command["public_id"], resolved_user
    return None


def _venue_order_and_mode_match(
    data: ExecutionData,
    command: TradeCommandRow,
    *,
    require_strict: bool,
) -> bool:
    """Validate venue order ID and execution mode matching between fill and command.

    Args:
        data: Terminal execution event.
        command: Candidate active CREATE/SUBMIT trade command row.
        require_strict: ``True`` for user-less fills (requires matching non-empty
            ``exchange_order_id`` and known mode); ``False`` for authored fills
            (matches ``master`` semantics).

    Returns:
        ``True`` when venue order ID and mode checks pass.
    """
    if not require_strict:
        return command["exchange_order_id"] in (None, data.exchange_order_id)
    event_ex_id = _normalized_non_empty(data.exchange_order_id)
    cmd_ex_id = _normalized_non_empty(command["exchange_order_id"])
    if event_ex_id is None or cmd_ex_id != event_ex_id:
        return False
    mode = command.get("mode")
    if mode not in (ExecutionModeEnum.LIVE.value, ExecutionModeEnum.PAPER.value):
        return False
    return data.exchange != ExchangeEnum.PAPER or mode == ExecutionModeEnum.PAPER.value


async def _filled_command_and_user(
    data: ExecutionData,
    repo: Repository,
) -> tuple[str, str] | None:
    """Verify completion and resolve the alert recipient from the stored CREATE command.

    A venue can close a partly filled order. When ``data.user_public_id`` is
    present, executes the exact single-lookup ``master`` path. When absent
    (after an executor restart), performs one non-blocking lookup requiring a
    wallet scope, a non-empty matching ``exchange_order_id``, and a proven
    matching execution mode.

    Args:
        data: Terminal execution event.
        repo: Repository of durable commands.

    Returns:
        ``(command_public_id, user_public_id)`` when proven complete and
        unambiguously attributable to a user, otherwise ``None``.
    """
    expected_user = (
        data.user_public_id if _normalized_non_empty(data.user_public_id) is not None else None
    )
    if expected_user is None:
        event_ex_id = _normalized_non_empty(data.exchange_order_id)
        if _normalized_non_empty(data.wallet_public_id) is None or event_ex_id is None:
            return None
        scope = FillAlertScope(
            wallet_public_id=data.wallet_public_id,
            operator_public_id=data.operator_public_id,
            user_public_id=None,
            instrument=data.instrument,
            side=data.side,
            exchange_order_id=event_ex_id,
        )
    else:
        scope = FillAlertScope(
            wallet_public_id=data.wallet_public_id,
            operator_public_id=data.operator_public_id,
            user_public_id=expected_user,
            instrument=data.instrument,
            side=data.side,
            exchange_order_id=data.exchange_order_id,
        )
    command = await repo.get_active_create_command_by_client_order_id(
        data.client_order_id,
        data.exchange,
        fill_alert_scope=scope,
    )
    return None if command is None else _command_matches_fill(data, command, expected_user)


class OrderFillFullRule(AlertRule):
    """Notify the original author only when the full requested quantity is confirmed.

    The sidecar claims one alert per recipient and durable command ID.
    Venue updates can repeat a terminal status and different commands may
    share a client order ID. When an execution arrives without
    ``user_public_id`` (for example after an executor restart), the rule
    attributes the alert from the durable CREATE command rather than looking it
    up inside the executor.
    """

    alert_type = "order_fill_full"
    subscribe_topic_prefixes = ("orders.events.",)
    priority = "medium"
    is_safety_critical = False
    thread_key_prefix = "snapper.order"
    suppression_window_seconds = 0

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Return one row on final fill; empty on partial / non-execution topic.

        Args:
            topic: ZMQ topic string the event arrived on.
            payload: Raw JSON payload bytes.
            repo: Repository for original terms, deduplication and quote metadata.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            Exactly one ``AlertEventInsertRow`` on a final-fill
            ``.executed`` event; empty list for partials, non-executed
            topics, malformed payloads, unattributable user scope, or a hit
            in the dedup window.
        """
        if not topic.endswith(".executed"):
            return []
        try:
            data = parse_message(payload.decode("utf-8"))
        except UnicodeDecodeError, MessageParseError:
            return []
        if not isinstance(data, ExecutionData):
            return []
        if data.status != FillStatusEnum.FILLED:
            return []
        resolved = await _filled_command_and_user(data, repo)
        if resolved is None:
            if not _normalized_non_empty(data.user_public_id):
                logger.info(
                    "order_fill_full: dropping alert — ExecutionData has no attributable"
                    " user_public_id (client_order_id={coid})",
                    coid=data.client_order_id,
                )
            return []
        command_id, user_public_id = resolved
        dedup_key = f"{FULL_FILL_COMMAND_PREFIX}{command_id}"
        if await check_dedup_window(
            repo=repo,
            user_public_id=user_public_id,
            dedup_key=dedup_key,
            window_seconds=self.suppression_window_seconds,
            now=now,
        ):
            return []
        title = "Order filled"
        body_args: list[JsonValue] = [
            data.side.upper(),
            str(abs(data.size)),
            data.instrument,
            await _quoted_price(data, repo, now),
            data.exchange,
        ]
        body = f"{body_args[0]} {body_args[1]} {body_args[2]} @ {body_args[3]} filled on {body_args[4]}"
        row = AlertEventInsertRow(
            user_public_id=user_public_id,
            operator_public_id=data.operator_public_id,
            wallet_public_id=data.wallet_public_id or None,
            alert_type=self.alert_type,
            priority=self.priority,
            is_safety_critical=self.is_safety_critical,
            title=title,
            body=body,
            payload={
                "deep_link_path": f"/orders/{data.client_order_id}",
                "client_order_id": data.client_order_id,
                "exchange_order_id": data.exchange_order_id,
                "body_suppressed": False,
                "title_loc_key": "alerts.title.order_fill_full",
                "body_loc_key": "alerts.body.order_fill_full_quoted",
                "body_loc_args": body_args,
            },
            dedup_key=dedup_key,
            thread_key=f"{self.thread_key_prefix}.{data.client_order_id}",
            source_topic=topic,
        )
        return [row]
