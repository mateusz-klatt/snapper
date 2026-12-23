"""Page the owners when recovery leaves the trader refusing orders.

At its start the trader checks every stored position against a replay. After a
contradiction it refuses orders until a restart, and only its log said so. It
repeats this notice for as long as it refuses, because the notifier starts later
and a bus frame can be lost. Each user gets one page per start and cause.
"""

from datetime import datetime
from typing import Final
from typing import Literal
from uuid import UUID
from uuid import uuid5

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


class RecoveryRefusalPage(StrictDataSchema[Literal["recovery_refusal"]]):
    """Internal notice of orders that the trader refuses until a restart.

    Attributes:
        market: The one refused market, or None when every order is refused.
        wallet_public_id: Wallet that trades this market, when it is known.
    """

    type: Literal["recovery_refusal"] = "recovery_refusal"
    market: str | None = None
    wallet_public_id: str | None = None


async def _recipients(
    repo: Repository, page: RecoveryRefusalPage, now: datetime
) -> dict[str, str | None]:
    """Show a market only to the owners of its wallet and to live-halt resetters."""
    if page.market is None:
        return await resolve_live_halt_recipients(repo, now)
    users = await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
    recipients: dict[str, str | None] = dict.fromkeys(users)
    if page.wallet_public_id:
        recipients |= await resolve_portfolio_drift_recipient_operators(
            repo=repo, wallet_public_id=page.wallet_public_id, now=now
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
    scope = "in all wallets" if page.market is None else f"for {page.market}"
    page_id = uuid5(UUID(page.session_id), scope)
    return [
        AlertEventInsertRow(
            user_public_id=user,
            operator_public_id=operator,
            wallet_public_id=None,
            alert_type="critical_system_error",
            priority="high",
            is_safety_critical=True,
            title=f"Trader refuses {'all' if page.market is None else 'one market\'s'} orders",
            body=(
                "The trader could not verify its recorded positions. Until a restart can, it"
                f" refuses new orders, closes and fired stops {scope}. Cancels still work."
                " The trader log names the cause."
            ),
            payload={
                "deep_link_path": "/system",
                "market": page.market,
                "live_wallet_public_id": page.wallet_public_id,
                "body_suppressed": False,
            },
            dedup_key=f"{RECOVERY_REFUSAL_PAGE_PREFIX}{page_id}",
            thread_key=f"snapper.recovery.{page_id}",
            source_topic=RECOVERY_REFUSAL_TOPIC,
        )
        for user, operator in sorted((await _recipients(repo, page, now)).items())
    ]
