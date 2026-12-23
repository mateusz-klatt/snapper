"""Page the owners when a live fill matches no order and is dropped.

The executor keeps a report without an order for a few seconds and then drops
it. If it was a trade, the venue's balance has changed and Snapper's position
has not. Only the executor's log said so. The executor looks the fill up
before it reports it, and it repeats the notice, because the notifier may start
later and a bus frame can be lost. Each user gets one page per venue order.
"""

from datetime import datetime
from typing import Final
from typing import Literal

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.auth.domain.permissions import Permission
from snapper.core.types import TradeSideEnum
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

UNMATCHED_FILL_TOPIC: Final[str] = "bus.unmatched_fill"


class UnmatchedFillPage(StrictDataSchema[Literal["unmatched_fill"]]):
    """Internal notice of the dropped fills of one venue order.

    Attributes:
        wallet_public_id: Live wallet of the executor that got the report.
        exchange: Venue that filled the order.
        exchange_order_id: The venue's ID of the order.
        instrument: Traded pair.
        side: Direction of the fills.
        quantity: Sum of the dropped fills in plain decimal notation.
    """

    type: Literal["unmatched_fill"] = "unmatched_fill"
    wallet_public_id: str
    exchange: str
    exchange_order_id: str
    instrument: str
    side: TradeSideEnum
    quantity: str


async def build_unmatched_fill_alert_rows(
    repo: Repository, page: UnmatchedFillPage, now: datetime
) -> list[AlertEventInsertRow]:
    """Address one dropped fill to the wallet's owners and the live-halt resetters.

    The key starts with the prefix of the live wallet pages. So the sidecar
    stores one alert per user and checks the ownership again before a late push.

    Args:
        repo: Repository that resolves the recipients.
        page: Notice from the executor.
        now: Reference time for active ownership.

    Returns:
        One row per recipient.
    """
    wallet, order = page.wallet_public_id, page.exchange_order_id
    venue = page.exchange.replace("_", " ").title()
    traded = "bought" if page.side == TradeSideEnum.BUY else "sold"
    resetters = await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
    owners = await resolve_portfolio_drift_recipient_operators(
        repo=repo, wallet_public_id=wallet, now=now
    )
    return [
        AlertEventInsertRow(
            user_public_id=user,
            alert_type="order_unknown",
            priority="high",
            is_safety_critical=True,
            title=f"{venue} filled an unknown order",
            body=(
                f"{venue} {traded} {page.quantity} {page.instrument} in order {order} (wallet"
                f" {compute_wallet_short(wallet)}). Snapper can't match this order, so its"
                " position does not contain the fill. That is expected if somebody traded"
                f" directly on {venue}. If not, compare the position with {venue}: an order that"
                " Snapper reported as rejected may have been filled. Later fills of this order"
                " send no new alert."
            ),
            payload={
                "deep_link_path": "/portfolio/accounts",
                "live_wallet_public_id": wallet,
                "exchange_order_id": order,
                "body_suppressed": False,
            },
            dedup_key=f"{LIVE_WALLET_PAGE_PREFIX}unmatched_fill.{wallet}.{order}",
            thread_key=f"snapper.order.{order}",
            source_topic=UNMATCHED_FILL_TOPIC,
        )
        for user in sorted({*resetters, *owners})
    ]
