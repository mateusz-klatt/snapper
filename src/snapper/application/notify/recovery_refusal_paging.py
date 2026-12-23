"""Page the owners when the trader refuses orders until a restart.

At its start the trader checks every stored position against a replay. After a
contradiction it refuses orders until the next start, and a fill without an
owner closes a market in the same way. Only its log said so. The trader repeats
this notice for as long as it refuses, because the notifier starts later and a
bus frame can be lost. Each user gets one page per start and cause.
"""

from datetime import datetime
from typing import Final
from typing import Literal
from uuid import UUID
from uuid import uuid5

from snapper.api.schemas.base import StrictBody
from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.live_halt_paging import resolve_live_halt_recipients
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.auth.domain.permissions import Permission
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

RECOVERY_REFUSAL_TOPIC: Final[str] = "bus.recovery_refusal"
RECOVERY_REFUSAL_PAGE_PREFIX: Final[str] = "recovery_refusal."

_UNVERIFIED: Final = ("could not verify its recorded positions", "verify them")
_UNASSIGNED: Final = ("could not assign a fill to a position", "assign it")


class RecoveryRefusal(StrictBody):
    """What the trader refuses, and why.

    Attributes:
        market: The one refused market, or None when every order is refused.
        wallet_public_id: Wallet of a market that failed recovery, when it is known.
        unowned_fill: True when a fill without an owner closed the market for all wallets.
    """

    market: str | None = None
    wallet_public_id: str | None = None
    unowned_fill: bool = False


class RecoveryRefusalPage(StrictDataSchema[Literal["recovery_refusal"]]):
    """Internal notice of one refusal that lasts until a restart."""

    type: Literal["recovery_refusal"] = "recovery_refusal"
    refusal: RecoveryRefusal


async def _recipients(
    repo: Repository, refusal: RecoveryRefusal, now: datetime
) -> dict[str, str | None]:
    """Name the owners of each wallet that is refused, and the live-halt resetters."""
    if refusal.market is None or refusal.unowned_fill:
        return await resolve_live_halt_recipients(repo, now)
    users = await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
    recipients: dict[str, str | None] = dict.fromkeys(users)
    if refusal.wallet_public_id:
        recipients |= await resolve_portfolio_drift_recipient_operators(
            repo=repo, wallet_public_id=refusal.wallet_public_id, now=now
        )
    return recipients


async def build_recovery_refusal_alert_rows(
    repo: Repository, page: RecoveryRefusalPage, now: datetime
) -> list[AlertEventInsertRow]:
    """Address one refusal to everybody who may have to act on it.

    Args:
        repo: Repository that resolves the recipients.
        page: Notice from the trader.
        now: Reference time for active ownership.

    Returns:
        One row per recipient. The sidecar stores each of them only once.
    """
    refusal = page.refusal
    page_id = uuid5(UUID(page.session_id), refusal.model_dump_json())
    problem, remedy = _UNASSIGNED if refusal.unowned_fill else _UNVERIFIED
    orders = "orders for one market" if refusal.market else "all orders"
    scope = f"for {refusal.market}" if refusal.market else "in all wallets"
    return [
        AlertEventInsertRow(
            user_public_id=user,
            operator_public_id=operator,
            wallet_public_id=refusal.wallet_public_id,
            alert_type="critical_system_error",
            priority="high",
            is_safety_critical=True,
            title=f"Trader refuses {orders}",
            body=(
                f"The trader {problem}. It refuses new orders, closes and fired stops {scope}"
                f" until a restart can {remedy}. Cancels still work."
                " The trader log names the cause."
            ),
            payload={
                "deep_link_path": "/system",
                "market": refusal.market,
                "body_suppressed": False,
            },
            dedup_key=f"{RECOVERY_REFUSAL_PAGE_PREFIX}{page_id}",
            thread_key=f"snapper.recovery.{page_id}",
            source_topic=RECOVERY_REFUSAL_TOPIC,
        )
        for user, operator in sorted((await _recipients(repo, refusal, now)).items())
    ]
