"""Response of the read for orders that were not placed at a venue."""

from datetime import datetime
from typing import Literal

from snapper.api.schemas.base import PayloadListResponse
from snapper.api.schemas.base import StrictBody


class UnplacedOrder(StrictBody):
    """One order that was refused or expired before a venue accepted it.

    Attributes:
        command_public_id: ID of the order command.
        client_order_id: Client-side order ID.
        wallet_public_id: Wallet of the order.
        exchange: Venue the order was meant for.
        mode: Execution mode (``live`` or ``paper``).
        instrument: Instrument in Snapper's spelling.
        side: ``buy`` or ``sell``.
        order_type: Type of the order.
        quantity: Ordered quantity.
        price: Limit price, if any.
        reduce_only: Whether the order could only close a position.
        status: ``rejected`` (by the venue or by Snapper), ``expired`` or ``failed``.
        reason: Stored reason in English, or ``None`` when none was stored.
        created_at: When the order was given.
        ended_at: When it ended, if that was stored.
    """

    command_public_id: str
    client_order_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    instrument: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    reduce_only: bool
    status: str
    reason: str | None
    created_at: datetime
    ended_at: datetime | None


class UnplacedOrderListResponse(PayloadListResponse[Literal["unplaced_order_list"], UnplacedOrder]):
    """List of orders that were not placed, newest first."""

    type: Literal["unplaced_order_list"] = "unplaced_order_list"
