"""Read the orders that ended before a venue gave them an ID.

The ``orders`` table gets a row only after the venue has accepted an order. An
order that Snapper never sent, or that the venue refused, exists only as a
command, with the reason in ``last_error``. This read makes those visible.
"""

from collections.abc import Collection
from datetime import datetime
from typing import TypedDict

from sqlalchemy import and_
from sqlalchemy import select

from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository
from snapper.data.repository import where_active_now
from snapper.data.repository import where_open_version

_UNPLACED_STATUSES = (
    TradeCommandStatusEnum.REJECTED,
    TradeCommandStatusEnum.EXPIRED,
    TradeCommandStatusEnum.FAILED,
)
_ORDER_COMMAND_TYPES = ("create", "submit")


class UnplacedOrderRow(TypedDict):
    """One order that never got a row in ``orders``."""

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


async def list_unplaced_orders(
    repository: Repository,
    wallet_public_ids: Collection[str] | None,
    since: datetime,
    limit: int,
) -> list[UnplacedOrderRow]:
    """Return the newest orders that ended without a row in ``orders``.

    The state is the one of this moment, so an order that the reconciliation
    finds at the venue later leaves the list.

    Args:
        repository: Source of the database session.
        wallet_public_ids: Readable wallets, or None for all of them.
        since: Orders created before this time are left out.
        limit: Maximum number of orders.

    Returns:
        The orders, newest first.
    """
    placed = (
        select(Order.id)
        .where(
            and_(
                Order.client_order_id == TradeCommand.client_order_id,
                Order.wallet_public_id == TradeCommand.wallet_public_id,
                Order.mode == TradeCommand.mode,
                *where_active_now(Order),
            )
        )
        .exists()
    )
    query = (
        select(TradeCommand)
        .where(
            TradeCommand.status.in_(_UNPLACED_STATUSES),
            TradeCommand.command_type.in_(_ORDER_COMMAND_TYPES),
            TradeCommand.origin == "live",
            TradeCommand.created_at >= since,
            where_open_version(TradeCommand),
            ~placed,
        )
        .order_by(TradeCommand.created_at.desc(), TradeCommand.id.desc())
        .limit(limit)
    )
    if wallet_public_ids is not None:
        query = query.where(TradeCommand.wallet_public_id.in_(wallet_public_ids))
    async with repository.session() as session:
        commands = await session.scalars(query)
        return [
            UnplacedOrderRow(
                command_public_id=command.public_id,
                client_order_id=command.client_order_id,
                wallet_public_id=command.wallet_public_id,
                exchange=command.exchange,
                mode=command.mode,
                instrument=command.instrument,
                side=command.side,
                order_type=command.order_type,
                quantity=command.quantity,
                price=command.price,
                reduce_only=command.reduce_only,
                status=command.status,
                reason=command.last_error,
                created_at=command.created_at,
                ended_at=command.terminal_at,
            )
            for command in commands
        ]
