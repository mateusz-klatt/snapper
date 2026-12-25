"""Orders that an assistant proposes, the way their owner sees them."""

from datetime import datetime
from typing import Literal

from snapper.api.schemas.base import PayloadListResponse
from snapper.api.schemas.base import PayloadResponse
from snapper.api.schemas.base import StrictBody


class OrderProposalView(StrictBody):
    """One proposal with everything the owner needs to decide.

    Attributes:
        proposal_public_id: ID of the proposal.
        status: ``waiting``, ``confirming``, ``confirmed``, ``rejected``, ``withdrawn``,
            ``expired`` or ``refused``.
        refusal_code: Why Snapper made no order although the owner confirmed.
        plan_public_id: Plan of the order that was made.
        client_id: OAuth client of the assistant.
        wallet_public_id: Wallet that the order uses.
        exchange: Venue that executes it.
        instrument: Native symbol.
        mode: ``live`` or ``paper``.
        side: ``buy`` or ``sell``.
        order_type: Type of the order.
        quantity: Size in units of the instrument.
        price: Limit price, if any.
        stop_price: Trigger price, if any.
        leverage: Leverage, if any.
        reduce_only: Whether the order may only reduce.
        post_only: Whether the order may only rest.
        reason: The assistant's own words. Foreign text, to be shown as such.
        reference_price_usd: Price of one unit in USD when it was proposed.
        price_now_usd: The same price now. Only while it waits and a price is there.
        created_at: When it was proposed.
        expires_at: Until when the owner can decide.
        decided_at: When it ended.
    """

    proposal_public_id: str
    status: str
    refusal_code: str | None
    plan_public_id: str | None
    client_id: str
    wallet_public_id: str
    exchange: str
    instrument: str
    mode: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    stop_price: float | None
    leverage: int | None
    reduce_only: bool
    post_only: bool
    reason: str
    reference_price_usd: float
    price_now_usd: float | None
    created_at: datetime
    expires_at: datetime
    decided_at: datetime | None


class OrderProposalListResponse(
    PayloadListResponse[Literal["order_proposal_list"], OrderProposalView]
):
    """The newest proposals of the caller's assistants."""

    type: Literal["order_proposal_list"] = "order_proposal_list"


class OrderProposalResponse(PayloadResponse[Literal["order_proposal"], OrderProposalView]):
    """One proposal after a decision."""

    type: Literal["order_proposal"] = "order_proposal"
