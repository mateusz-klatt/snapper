"""Veto of the live loss halt on resetting any live halt.

A reset is refused while the account still shows a loss at the limit, while
nobody can see the account, or until a valid sample below the limit resolves a
breach or possible loss. The watch would otherwise latch again on that
unresolved deadline at once. After a successful owner review, the same
transaction closes budgets whose wallet left the account. The old loss
stays in history and the reset records the closure. A replacement wallet
needs a fresh seal while trading is still halted.

A wallet that is still live but whose newest sample names another account
keeps its budget open. That sample can come from a key that was replaced by
mistake, and closing the budget would let a later seal grant a second limit.
The reset refuses until the owner names the budget's anchor ID, or until the
wallet samples its own account again.
"""

from collections.abc import Collection
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.json_types import JsonObject
from snapper.core.live_loss_risk import LIVE_LOSS_BUDGET_DISPLACED
from snapper.core.live_loss_risk import LIVE_LOSS_LIMIT_REACHED
from snapper.core.live_loss_risk import LIVE_LOSS_RELEASE_INVALID
from snapper.core.live_loss_risk import LIVE_LOSS_SAMPLE_STALE
from snapper.core.live_loss_risk import outage_stage
from snapper.data.live_loss_store import AnchorPartition
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import StoreClock
from snapper.data.models import LiveLossAnchor


def reset_release_refusal(
    partition: AnchorPartition, release: Collection[str]
) -> tuple[str, str] | None:
    """Refuse a reset that would keep a displaced budget unreviewed or close the wrong one.

    Args:
        partition: Open budgets, split with the anchor IDs the owner named.
        release: Anchor IDs the owner named in the reset request.

    Returns:
        A stable code and an explanation, or None when the named budgets may close.
    """
    if partition.displaced:
        named = ", ".join(anchor.anchor_id for anchor in partition.displaced)
        return (
            LIVE_LOSS_BUDGET_DISPLACED,
            (
                f"A live wallet's newest sample names another Kraken account, so budget {named} "
                "stays open. Restore the wallet's key and wait for a sample, or name the anchor "
                "ID to close the budget"
            ),
        )
    closable = {anchor.anchor_id for anchor in partition.orphaned}
    if unknown := sorted(set(release) - closable):
        return (
            LIVE_LOSS_RELEASE_INVALID,
            f"Anchor {', '.join(unknown)} is not a budget this reset may close",
        )
    return None


async def live_loss_reset_refusal(
    session: AsyncSession, current: Sequence[LiveLossAnchor]
) -> tuple[str, str] | None:
    """Check every current anchor before a halt is reset.

    Args:
        session: Transaction that holds the live halt writer lock.
        current: Budgets whose wallets still guard their Kraken accounts.

    Returns:
        A stable code and an explanation, or None when the reset may proceed.
    """
    now = datetime.now(UTC)
    for anchor in current:
        store = LiveLossStore(session, anchor.wallet_id)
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
        if position.unresolved_since is not None:
            return (
                LIVE_LOSS_LIMIT_REACHED,
                "A possible loss at the limit is unresolved. Wait for a valid sample below it",
            )
    return None


async def close_orphan_loss_budgets(
    session: AsyncSession,
    orphaned: Sequence[LiveLossAnchor],
    current: Sequence[LiveLossAnchor],
    clock: StoreClock,
) -> list[JsonObject]:
    """Close orphaned budgets and return their evidence for the reset audit.

    Pending funding belongs to the account. Preserve it for any current budget.
    Snapshot losses before closing any entries in case older data contains
    several orphaned budgets for the same account.

    Args:
        session: Transaction that holds the live halt writer lock.
        orphaned: Open anchors whose wallets no longer guard the account.
        current: Open anchors that still guard their accounts.
        clock: Reset time and provenance.

    Returns:
        One audit document per closed budget.
    """
    positions = [
        await LiveLossStore(session, anchor.wallet_id).position(anchor) for anchor in orphaned
    ]
    accounted = {anchor.account_id for anchor in current}
    closed: list[JsonObject] = []
    for position in positions:
        anchor = position.anchor
        store = LiveLossStore(session, anchor.wallet_id)
        loss = position.loss
        pending = () if anchor.account_id in accounted else position.pending
        await store.close_orphan_budget(anchor, pending, clock)
        accounted.add(anchor.account_id)
        closed.append(
            {
                "wallet_public_id": anchor.wallet_id,
                "account_id": anchor.account_id,
                "anchor_id": anchor.anchor_id,
                "loss_eur": None if loss is None else str(loss),
                "ledger_ids": [row.ledger_id for row in pending],
            }
        )
    return closed
