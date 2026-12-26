"""Choose who hears about a rejected order.

A rejection normally goes to the order's user. Orders from strategies have
none. Nobody watches those orders, so a refused one that could only reduce a
live position goes to the owners of its wallet: the position may still be open.
Refused entries and paper orders without a user stay silent.
"""

import hashlib
from dataclasses import dataclass
from datetime import datetime
from typing import Final
from typing import Literal

from loguru import logger

from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import REFUSED_REDUCTION_WINDOW_SECONDS
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.auth.domain.permissions import Permission
from snapper.core.live_wallet_risk import is_settlement_currency_base
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.messaging.schemas.data import OrderData

REFUSED_REDUCTION_KEY_PREFIX: Final[str] = "refused_reduction"
"""Start of the key that all alerts about one refused close share."""

_MAX_DEDUP_KEY_LENGTH: Final[int] = 200
_DEDUP_KEY_DIGEST_LENGTH: Final[int] = 16


@dataclass(frozen=True, slots=True)
class RejectionAudience:
    """Recipients of one rejection.

    Attributes:
        dedup_key: Key that later rejections of the same kind share.
        operators: Operator, or None, for each user to notify.
    """

    dedup_key: str
    operators: dict[str, str | None]


@dataclass(frozen=True, slots=True)
class RefusedReduction:
    """Position whose reduction was refused.

    Attributes:
        wallet_public_id: Wallet that holds it, or an empty string.
        exchange: Execution venue.
        instrument: Instrument symbol.
        temporary: Whether the close may still be retried. Such a refusal has a
            window of its own, so it never hides a final one.
        paired: Whether the position is one leg of a broken pair. Its alerts
            have windows of their own, so a rejected order never hides them.
        stop: What became of a stop of the position, if its close was refused.
        plan_public_id: Plan of that stop, or an empty string. Each plan and state
            has a window of its own, so one stop never hides what became of
            another one.
        reason: Refusal code, used to give waiting-stop reasons separate dedup
            windows so a second refusal is never suppressed for 15 minutes.
    """

    wallet_public_id: str
    exchange: str
    instrument: str
    temporary: bool = False
    paired: bool = False
    stop: Literal["waiting", "ended"] | None = None
    plan_public_id: str = ""
    reason: str = ""


def _is_live_reduction(data: OrderData) -> bool:
    """Return whether the order's terms allow it to be a live reduction."""
    if data.exchange == ExchangeEnum.PAPER or data.mode != ExecutionModeEnum.LIVE:
        return False
    if may_only_reduce(
        LiveHaltOrder(
            exchange=data.exchange,
            wallet_public_id=data.wallet_public_id,
            side=data.side,
            quantity=data.size,
            native_instrument=data.instrument,
            leverage=data.leverage,
            reduce_only=data.reduce_only,
        )
    ):
        return True
    return (
        data.exchange == ExchangeEnum.KRAKEN
        and data.leverage is None
        and data.side == TradeSideEnum.BUY
        and is_settlement_currency_base(data.instrument)
    )


async def _wallet_audience(
    position: RefusedReduction, repo: Repository, now: datetime
) -> dict[str, str | None]:
    """Return the wallet's owners, or every system observer when it has none."""
    owners: dict[str, str | None] = {}
    if position.wallet_public_id:
        owners.update(
            await resolve_portfolio_drift_recipient_operators(
                repo=repo, wallet_public_id=position.wallet_public_id, now=now
            )
        )
    if owners:
        return owners
    observers = await repo.list_users_with_permission(Permission.READ_SYSTEM_STATUS.value)
    if not observers:
        logger.error("Refused live reduction has nobody to notify: {}", position)
    return dict.fromkeys(observers)


def bound_dedup_key(key: str) -> str:
    """Keep dedup keys within AlertEvent.dedup_key String(200) without collapsing distinct keys.

    Args:
        key: Unbounded candidate dedup key.

    Returns:
        Original key when it fits, or a truncated prefix plus a 16-hex SHA-256 digest.
    """
    if len(key) <= _MAX_DEDUP_KEY_LENGTH:
        return key
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:_DEDUP_KEY_DIGEST_LENGTH]
    prefix_len = _MAX_DEDUP_KEY_LENGTH - _DEDUP_KEY_DIGEST_LENGTH - 1
    return f"{key[:prefix_len]}.{digest}"


def waiting_stop_dedup_key(
    *,
    wallet_public_id: str,
    exchange: str,
    instrument: str,
    plan_public_id: str,
    reason: str,
) -> str:
    """Build the bounded dedup key shared by ``stop_waiting`` owner and admin alerts.

    Args:
        wallet_public_id: Wallet holding the position.
        exchange: Execution exchange.
        instrument: Native instrument symbol or public ID fallback.
        plan_public_id: Waiting protective plan public ID.
        reason: Refusal code.

    Returns:
        Bounded dedup key matching ``resolve_reduction_audience`` for ``stop="waiting"``.
    """
    parts = [
        REFUSED_REDUCTION_KEY_PREFIX,
        "stop_waiting",
        wallet_public_id,
        exchange,
        instrument,
    ]
    parts.extend(part for part in (plan_public_id, reason) if part)
    return bound_dedup_key(".".join(parts))


async def resolve_reduction_audience(
    position: RefusedReduction, repo: Repository, now: datetime
) -> RejectionAudience:
    """Find the users to notify that a live position was not reduced.

    Args:
        position: Position that stays open.
        repo: Repository for wallet owners, users and earlier alerts.
        now: Entry-boundary timestamp threaded from the sidecar.

    Returns:
        The wallet's owners, or the system observers when it has none, without
        users who got an alert of the same kind (temporary, final, waiting stop
        or ended stop) about this position and plan in the last 15 minutes.
    """
    if position.stop == "waiting" and not position.paired:
        key = waiting_stop_dedup_key(
            wallet_public_id=position.wallet_public_id,
            exchange=position.exchange,
            instrument=position.instrument,
            plan_public_id=position.plan_public_id,
            reason=position.reason,
        )
    else:
        kind = "temporary" if position.temporary else "final"
        if position.stop is not None:
            kind = f"stop_{position.stop}"
        parts = [
            REFUSED_REDUCTION_KEY_PREFIX,
            f"paired_{kind}" if position.paired else kind,
            position.wallet_public_id,
            position.exchange,
            position.instrument,
        ]
        if position.plan_public_id:
            parts.append(position.plan_public_id)
        key = bound_dedup_key(".".join(parts))
    candidates = await _wallet_audience(position, repo, now)
    return await _without_notified(key, candidates, repo, now, REFUSED_REDUCTION_WINDOW_SECONDS)


async def _without_notified(
    key: str,
    candidates: dict[str, str | None],
    repo: Repository,
    now: datetime,
    window_seconds: int,
) -> RejectionAudience:
    """Drop the users who already got an alert with this key in the window."""
    operators = {
        user: operator
        for user, operator in candidates.items()
        if not await check_dedup_window(
            repo=repo,
            user_public_id=user,
            dedup_key=key,
            window_seconds=window_seconds,
            now=now,
        )
    }
    return RejectionAudience(key, operators)


async def resolve_rejection_audience(
    data: OrderData,
    repo: Repository,
    now: datetime,
    *,
    alert_type: str,
    window_seconds: int,
) -> RejectionAudience:
    """Find the users to notify about a rejected order.

    Args:
        data: Rejected order.
        repo: Repository for wallet owners, users and earlier alerts.
        now: Entry-boundary timestamp threaded from the sidecar.
        alert_type: Alert type of the calling rule, the prefix of the key.
        window_seconds: The rule's suppression window for an order with a user.

    Returns:
        The audience without users who already got this alert in the window.
    """
    if data.user_public_id:
        return await _without_notified(
            f"{alert_type}.{data.client_order_id}",
            {data.user_public_id: data.operator_public_id},
            repo,
            now,
            window_seconds,
        )
    if _is_live_reduction(data):
        return await resolve_reduction_audience(
            RefusedReduction(data.wallet_public_id, data.exchange, data.instrument), repo, now
        )
    logger.info(
        "{}: no alert for an order without a user (client_order_id={})",
        alert_type,
        data.client_order_id,
    )
    return RejectionAudience("", {})
