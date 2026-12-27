"""Page wallet owners and halt resetters about live wallet fills that do not close.

One pair of agreeing account snapshots closes one filled order. An order that
waits much longer keeps its capacity and may need ``live-wallet-release``. The
page starts from the durable terminal report, so a restart cannot lose it, and
each user receives it once per order.
"""

from datetime import UTC
from datetime import datetime
from typing import Literal

from pydantic import SerializerFunctionWrapHandler
from pydantic import model_serializer

from snapper.api.schemas.base import StrictDataSchema
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import STALLED_FILL_AFTER
from snapper.data.live_wallet_fills import StalledWalletFill
from snapper.data.live_wallet_fills import stalled_wallet_fills
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import AlertType

LIVE_WALLET_SAFETY_TOPIC = "bus.live_wallet_safety"
LIVE_WALLET_PAGE_PREFIX = "live_wallet_"


class LiveWalletSafetyPage(StrictDataSchema[Literal["live_wallet_safety"]]):
    """Internal notice of a stale credential, or of one order that needs its owner.

    With an order ID and without ``unsent``, the Kraken ID of that order could
    not be stored. With ``unsent``, the order never left Snapper and its
    reservation could not be closed.

    The executor and notify run in different containers. A notify from before
    ``unsent`` existed refuses any unknown field. So the field is only on the
    wire when it is set. The two older notices keep their exact form, and an old
    notify drops the new one with a warning instead of sending the wrong text.
    The executor repeats the notice, so an updated notify still gets it.
    """

    type: Literal["live_wallet_safety"] = "live_wallet_safety"
    wallet_public_id: str
    revision: str
    client_order_id: str | None = None
    unsent: bool = False

    @model_serializer(mode="wrap")
    def _without_unset_flag(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        """Leave ``unsent`` off the wire unless it is set."""
        document: dict[str, object] = handler(self)
        if not self.unsent:
            del document["unsent"]
        return document


async def build_wallet_safety_alert_rows(
    repo: Repository, notice: LiveWalletSafetyPage
) -> list[AlertEventInsertRow]:
    """Page current wallet owners and halt resetters through safety-critical fanout.

    Args:
        repo: Repository that resolves recipients by permission.
        notice: Safety evidence from the running Kraken executor.

    Returns:
        One candidate alert per authorized recipient.
    """
    wallet = notice.wallet_public_id
    client_id = notice.client_order_id
    payload: JsonObject = {"live_wallet_public_id": wallet, "body_suppressed": False}
    if client_id is None:
        title = "Kraken wallet credential changed"
        body = f"Restart the Kraken executor for wallet {wallet} before it can trade or settle."
        dedup_key = f"{LIVE_WALLET_PAGE_PREFIX}credential.{wallet}.{notice.revision}"
        alert_type: AlertType = "critical_system_error"
        payload |= {
            "title_loc_key": "alerts.title.live_wallet_credential_changed",
            "body_loc_key": "alerts.body.live_wallet_credential_changed",
            "body_loc_args": [wallet],
        }
    elif notice.unsent:
        title = "Unsent Kraken order still blocks wallet room"
        body = (
            f"Order {client_id} was never sent to Kraken, but for more than 10 minutes Snapper"
            " could not end it. Its share of the wallet stays blocked. Check the Kraken"
            " executor log for this order and restart the executor. If that does not help,"
            " free the order with live-wallet-release."
        )
        dedup_key = f"{LIVE_WALLET_PAGE_PREFIX}unsent.{client_id}"
        alert_type = "order_unknown"
        payload |= {
            "client_order_id": client_id,
            "deep_link_path": f"/orders/{client_id}",
            "title_loc_key": "alerts.title.live_wallet_unsent_order",
            "body_loc_key": "alerts.body.live_wallet_unsent_order",
            "body_loc_args": [client_id],
        }
    else:
        title = "Kraken order ID could not be stored"
        body = (
            f"Kraken accepted order {client_id}, but Snapper could not store its Kraken order ID."
        )
        dedup_key = f"{LIVE_WALLET_PAGE_PREFIX}order_id.{client_id}"
        alert_type = "order_unknown"
        payload |= {
            "client_order_id": client_id,
            "deep_link_path": f"/orders/{client_id}",
            "title_loc_key": "alerts.title.live_wallet_order_id_unstored",
            "body_loc_key": "alerts.body.live_wallet_order_id_unstored",
            "body_loc_args": [client_id],
        }
    resetters = set(await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value))
    owners = await resolve_portfolio_drift_recipient_operators(
        repo=repo, wallet_public_id=wallet, now=datetime.now(UTC)
    )
    return [
        AlertEventInsertRow(
            user_public_id=user_id,
            alert_type=alert_type,
            priority="high",
            is_safety_critical=True,
            title=title,
            body=body,
            payload=payload,
            dedup_key=dedup_key,
            source_topic=LIVE_WALLET_SAFETY_TOPIC,
        )
        for user_id in sorted(resetters | set(owners))
    ]


async def build_stalled_fill_alert_rows(
    repo: Repository, now: datetime
) -> list[AlertEventInsertRow]:
    """Build the missing pages for every filled order that waited too long.

    Args:
        repo: Repository for the reservation and recipient reads.
        now: Entry-boundary timestamp of the scan.

    Returns:
        One candidate per recipient and stalled order. The sidecar claims each identity.
    """
    async with repo.session() as session:
        stalled = await stalled_wallet_fills(session, now - STALLED_FILL_AFTER)
    if not stalled:
        return []
    resetters = set(await repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value))
    owners = {
        wallet: set(
            await resolve_portfolio_drift_recipient_operators(
                repo=repo, wallet_public_id=wallet, now=now
            )
        )
        for wallet in sorted({fill.wallet_id for fill in stalled})
    }
    return [
        _stalled_fill_alert(fill, user)
        for fill in stalled
        for user in sorted(resetters | owners[fill.wallet_id])
    ]


def _stalled_fill_alert(fill: StalledWalletFill, user: str) -> AlertEventInsertRow:
    """Build the scoped page for one authorized recipient."""
    return AlertEventInsertRow(
        user_public_id=user,
        operator_public_id=None,
        wallet_public_id=None,
        alert_type="order_unknown",
        priority="high",
        is_safety_critical=True,
        title="Live wallet order not settled",
        body=(
            f"Kraken reported {fill.instrument} order {fill.client_id} as filled"
            " more than 10 minutes ago. It still uses live wallet capacity."
        ),
        payload={
            "deep_link_path": f"/orders/{fill.client_id}",
            "client_order_id": fill.client_id,
            "live_wallet_public_id": fill.wallet_id,
            "reported_at": fill.reported_at.isoformat(),
            "body_suppressed": False,
            "title_loc_key": "alerts.title.live_wallet_order_not_settled",
            "body_loc_key": "alerts.body.live_wallet_order_not_settled",
            "body_loc_args": [fill.instrument, fill.client_id],
        },
        dedup_key=f"{LIVE_WALLET_PAGE_PREFIX}fill.{fill.client_id}",
        thread_key=f"snapper.order.{fill.client_id}",
        source_topic=None,
    )
