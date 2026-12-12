"""Page administrators about filled live wallet orders that do not close.

One pair of agreeing account snapshots closes one filled order. An order that
waits much longer keeps its capacity and may need ``live-wallet-release``. The
page starts from the durable terminal report, so a restart cannot lose it, and
each user receives it once per order.
"""

from datetime import datetime

from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.core.live_wallet_risk import STALLED_FILL_AFTER
from snapper.data.live_wallet_fills import stalled_wallet_fills
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow

_PERMISSION_FOR_FAN_OUT = "read:system_status"


async def build_stalled_fill_alert_rows(
    repo: Repository, now: datetime
) -> list[AlertEventInsertRow]:
    """Build the missing pages for every filled order that waited too long.

    Args:
        repo: Repository for the reservation, recipient and dedup reads.
        now: Entry-boundary timestamp of the scan.

    Returns:
        One row per administrator and stalled order that was not paged yet.
    """
    async with repo.session() as session:
        stalled = await stalled_wallet_fills(session, now - STALLED_FILL_AFTER)
    if not stalled:
        return []
    recipients = await repo.list_users_with_permission(_PERMISSION_FOR_FAN_OUT)
    rows: list[AlertEventInsertRow] = []
    for fill in stalled:
        dedup_key = f"live_wallet_fill.{fill.client_id}"
        for user_id in recipients:
            if await check_dedup_since(
                repo=repo, user_public_id=user_id, dedup_key=dedup_key, since=fill.reported_at
            ):
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user_id,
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
                    },
                    dedup_key=dedup_key,
                    thread_key=f"snapper.order.{fill.client_id}",
                    source_topic=None,
                )
            )
    return rows
