"""Veto of the live loss halt on resetting any live halt.

A reset is refused while the account still shows a loss at the limit, or while
nobody can see the account. Only an anchor of the account that a live wallet
trades on now counts, so a wallet that moved to another Kraken account, or was
removed, cannot keep the halt set forever.
"""

from datetime import UTC
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_loss_risk import LIVE_LOSS_LIMIT_REACHED
from snapper.core.live_loss_risk import LIVE_LOSS_SAMPLE_STALE
from snapper.core.live_loss_risk import outage_stage
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import open_anchors
from snapper.data.live_wallet_store import live_kraken_wallet_ids


async def live_loss_reset_refusal(session: AsyncSession) -> tuple[str, str] | None:
    """Check every current anchor before a halt is reset.

    Args:
        session: Transaction that holds the live halt writer lock.

    Returns:
        A stable code and an explanation, or None when the reset may proceed.
    """
    now = datetime.now(UTC)
    anchors = await open_anchors(session)
    active = set(await live_kraken_wallet_ids(session)) if anchors else set()
    for anchor in anchors:
        store = LiveLossStore(session, anchor.wallet_id)
        newest = await store.newest_sample()
        moved = newest is not None and newest.account_id != anchor.account_id
        if moved or anchor.wallet_id not in active:
            continue
        position = await store.position(anchor)
        loss = position.loss
        if position.sample is None or loss is None or outage_stage(position.seen_at, now) != "none":
            return (
                LIVE_LOSS_SAMPLE_STALE,
                "No valid equity sample from the last 2 minutes. Restore the Kraken executor first",
            )
        if loss >= position.limit:
            return (
                LIVE_LOSS_LIMIT_REACHED,
                f"The loss of {loss:.2f} EUR still reaches the {position.limit:.2f} EUR limit",
            )
    return None
