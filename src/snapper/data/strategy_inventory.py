"""Derive what one AI-reviewed strategy still holds from recorded fills.

A wallet position carries no owner, so its size alone never proves that a
strategy opened it. The proof here is durable and survives a restart: a buy
fill belongs to a strategy when its order came from a trade command approved
by one of that strategy's AI reviews.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import TradeSideEnum
from snapper.data.models import AiReview
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.repository import where_active


@dataclass(frozen=True, slots=True)
class StrategyInventoryScope:
    """Identify the fills that can belong to one strategy.

    Attributes:
        strategy_public_id: Strategy identity stamped on its AI reviews.
        wallet_public_id: Full wallet identity.
        exchange: Venue of the traded instrument.
        instrument: Native symbol of the traded instrument.
    """

    strategy_public_id: str
    wallet_public_id: str
    exchange: str
    instrument: str


def open_owned_quantity(fills: Iterable[tuple[str, Decimal, bool]]) -> Decimal:
    """Fold fills in booking order into the strategy's open quantity.

    Every sell on the instrument counts against the strategy, whoever sent
    it, so the result can fall short of what is owned but never exceed it.

    Args:
        fills: Side, unsigned size and whether the strategy opened it.

    Returns:
        The quantity bought by the strategy and not sold since.
    """
    owned = Decimal(0)
    for side, size, is_own in fills:
        if side == TradeSideEnum.SELL:
            owned = max(Decimal(0), owned - size)
        elif is_own:
            owned += size
    return owned


async def load_open_owned_quantity(
    session: AsyncSession, scope: StrategyInventoryScope, as_of: datetime
) -> Decimal:
    """Read the strategy's open quantity from live, non-annulled fills.

    Args:
        session: Open database session.
        scope: Strategy, wallet and instrument.
        as_of: Read horizon for the order rows.

    Returns:
        The recorded open quantity, zero without any proven entry.
    """
    instruments = (
        select(Instrument.public_id)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .where(Instrument.exchange == scope.exchange, Symbol.native_symbol == scope.instrument)
    )
    is_own = (
        exists()
        .where(
            TradeCommand.client_order_id == Order.client_order_id,
            TradeCommand.wallet_public_id == scope.wallet_public_id,
            TradeCommand.mode == "live",
            AiReview.public_id == TradeCommand.ai_review_public_id,
            AiReview.strategy_public_id == scope.strategy_public_id,
        )
        .correlate(Order)
    )
    annulled = exists().where(ExecutionAnnulment.target_execution_public_id == Execution.public_id)
    result = await session.execute(
        select(Execution.side, Execution.size, Execution.size_decimal, is_own)
        .join(Order, Order.public_id == Execution.order_public_id)
        .where(
            Execution.wallet_public_id == scope.wallet_public_id,
            Execution.exchange == scope.exchange,
            Execution.mode == "live",
            *where_active(Order, as_of),
            Order.instrument_public_id.in_(instruments),
            ~annulled,
        )
        .order_by(Execution.scope_sequence)
    )
    return open_owned_quantity(
        (side, Decimal(exact if exact is not None else str(size)), own)
        for side, size, exact, own in result
    )
