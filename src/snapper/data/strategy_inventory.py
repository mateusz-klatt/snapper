"""Derive what one AI-reviewed strategy still holds from recorded fills.

A wallet position carries no owner, so its size alone never proves that a
strategy opened it. The proof here is durable and survives a restart: a buy
fill belongs to a strategy when its order came from a trade command approved
by one of that strategy's AI reviews.

Coins are interchangeable, so everything that takes the same asset out of the
wallet counts against the strategy: sells on any pair of that asset, buys on
pairs quoted in it, and fees charged in it.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import exists
from sqlalchemy import or_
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


@dataclass(frozen=True, slots=True)
class AssetFill:
    """One fill on a pair that contains the held asset.

    Attributes:
        side: Fill side.
        size: Unsigned size in the pair's base asset.
        counter: Unsigned amount in the pair's quote asset.
        fee: Fee charged in the held asset, zero for any other fee asset.
        is_base: Whether the held asset is the base, not the quote, of the pair.
        is_own: Whether the strategy ordered the fill.
    """

    side: str
    size: Decimal
    counter: Decimal
    fee: Decimal
    is_base: bool
    is_own: bool

    @property
    def change(self) -> Decimal:
        """Return the signed change of the held asset, fee included."""
        received = (self.side == TradeSideEnum.BUY) == self.is_base
        amount = self.size if self.is_base else self.counter
        return (amount if received else -amount) - self.fee


def open_owned_quantity(fills: Iterable[AssetFill]) -> Decimal:
    """Fold fills in booking order into the strategy's open quantity.

    Every outflow of the asset counts against the strategy, whoever caused
    it, while only its own buys add to it. The result can therefore fall
    short of what is owned but not exceed it.

    Args:
        fills: Every fill that moved the held asset, oldest first.

    Returns:
        The quantity received by the strategy that has not left since.
    """
    owned = Decimal(0)
    for fill in fills:
        change = fill.change
        if change < 0 or fill.is_own:
            owned = max(Decimal(0), owned + change)
    return owned


def _exact(value: str | None, fallback: float) -> Decimal:
    """Prefer the recorded decimal text over its float mirror.

    Args:
        value: Decimal text, absent on rows without exact amounts.
        fallback: The float mirror.

    Returns:
        The amount.
    """
    return Decimal(str(fallback) if value is None else value)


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

    Raises:
        sqlalchemy.exc.NoResultFound: The traded instrument is not registered.
    """
    asset = (
        await session.execute(
            select(Symbol.base)
            .join(Instrument, Instrument.symbol_public_id == Symbol.public_id)
            .where(
                Instrument.exchange == scope.exchange,
                Symbol.native_symbol == scope.instrument,
            )
            .limit(1)
        )
    ).scalar_one()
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
        select(Execution, Symbol.base, Symbol.native_symbol, is_own)
        .join(Order, Order.public_id == Execution.order_public_id)
        .join(Instrument, Instrument.public_id == Order.instrument_public_id)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .where(
            Execution.wallet_public_id == scope.wallet_public_id,
            Execution.exchange == scope.exchange,
            Execution.mode == "live",
            *where_active(Order, as_of),
            or_(Symbol.base == asset, Symbol.quote == asset),
            ~annulled,
        )
        .order_by(Execution.scope_sequence)
    )
    return open_owned_quantity(
        AssetFill(
            side=row.side,
            size=_exact(row.size_decimal, row.size),
            counter=_exact(row.counter_amount_decimal, row.price * row.size),
            fee=_exact(row.fee_decimal, row.fee) if row.fee_asset == asset else Decimal(0),
            is_base=base == asset,
            is_own=own and native_symbol == scope.instrument,
        )
        for row, base, native_symbol, own in result
    )
