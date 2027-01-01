"""Admission side of the live loss halt, and its veto on a halt reset.

A live Kraken order that can add exposure passes only with a sealed anchor for
its wallet and account, a fresh valid sample below the limit, no breaching
sample in the last minute and no unconfirmed funding. The check runs when the
wallet reservation is written and again inside the send claim, so an old
``enabled`` trading mode cannot bypass it.

A proven reduction passes before any of this is read. Cancels never get here.
"""

from datetime import UTC
from datetime import datetime

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_halt_admission import proves_reduction
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_loss_risk import LIVE_LOSS_ANCHOR_MISSING
from snapper.core.live_loss_risk import LIVE_LOSS_FUNDING_UNCONFIRMED
from snapper.core.live_loss_risk import LIVE_LOSS_LIMIT_REACHED
from snapper.core.live_loss_risk import LIVE_LOSS_SAMPLE_STALE
from snapper.core.live_loss_risk import LIVE_LOSS_STATE_UNAVAILABLE
from snapper.core.live_loss_risk import outage_stage
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import LossPosition


async def require_live_loss_admission(
    session: AsyncSession, order: LiveHaltOrder, account_id: str
) -> None:
    """Refuse an order that may add exposure while the loss rules do not allow it.

    Args:
        session: Transaction that admits or claims the order.
        order: Exact order terms, with the wallet that would place it.
        account_id: Kraken account the wallet's last snapshot came from.

    Raises:
        LiveSubmitRefusalError: With a ``live_loss_*`` code, or with the
            retryable ``live_halt_reduction_unproven`` for an order that may be
            a reduction but is not proven to be one yet.
    """
    reducing = may_only_reduce(order)
    if reducing and await proves_reduction(session, order):
        return
    refusal = await live_loss_refusal(session, order, account_id)
    if refusal is None:
        return
    logger.warning("Live loss halt refused {} {}: {}", order.side, order.quantity, refusal)
    raise LiveSubmitRefusalError(LIVE_HALT_REDUCTION_UNPROVEN if reducing else refusal)


async def live_loss_refusal(
    session: AsyncSession, order: LiveHaltOrder, account_id: str
) -> str | None:
    """Read whether the loss rules forbid new exposure for this order's wallet now.

    Unreadable loss state counts as a refusal, so a caller never treats it as clear.

    Args:
        session: Transaction that admits or claims the order.
        order: Order whose wallet is checked.
        account_id: Kraken account the wallet's last snapshot came from.

    Returns:
        The ``live_loss_*`` refusal code, or None when exposure may be added.
    """
    try:
        return await _refusal(
            LiveLossStore(session, str(order.wallet_public_id)), account_id, datetime.now(UTC)
        )
    except Exception as exc:
        logger.error("Live loss state unreadable, refusing live order: {}", type(exc).__name__)
        return LIVE_LOSS_STATE_UNAVAILABLE


async def _refusal(store: LiveLossStore, account_id: str, now: datetime) -> str | None:
    """Load the account's position and return the first reason to refuse."""
    anchor = await store.anchor(account_id)
    if anchor is None:
        return LIVE_LOSS_ANCHOR_MISSING
    return exposure_block(await store.position(anchor), now)


def exposure_block(position: LossPosition, now: datetime) -> str | None:
    """Decide whether an anchored account may add exposure now.

    Args:
        position: Where the account stands.
        now: Evaluation time.

    Returns:
        The refusal code, or None.
    """
    if position.funding_for_review(now):
        return LIVE_LOSS_FUNDING_UNCONFIRMED
    if position.recent_breach(now):
        return LIVE_LOSS_LIMIT_REACHED
    loss = position.loss
    if loss is None or outage_stage(position.seen_at, now) != "none":
        return LIVE_LOSS_SAMPLE_STALE
    if position.unresolved_since is not None or loss >= position.limit:
        return LIVE_LOSS_LIMIT_REACHED
    return None
