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
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256

from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import Subquery

from snapper.core.types import TradeSideEnum
from snapper.data.cancel_target_repair_reads import OPEN_COMMAND_TYPES
from snapper.data.cancel_target_repair_reads import TERMINAL_COMMAND_STATUSES
from snapper.data.models import AiReview
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.repository import where_active
from snapper.data.repository import where_current_revision

INVENTORY_CLOCK_SKEW = timedelta(minutes=1)
"""Read horizon slack, so a row stamped by a fast clock is not missed."""


DUST_FRACTION = Decimal("0.01")
"""Relative tolerance for wallet balances and differences in ownership."""


READ_TIMEOUT_SECONDS = 10.0
"""Longest wait for one database read before it counts as unavailable."""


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

    @property
    def heartbeat_key(self) -> str:
        """Distinguish two guards with the same runtime name.

        Returns:
            Stable scope fingerprint without wallet identifiers on the public bus.
        """
        identity = (
            self.strategy_public_id.lower(),
            self.wallet_public_id.lower(),
            self.exchange,
            self.instrument,
        )
        return sha256("\0".join(identity).encode()).hexdigest()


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


def _rank_versions(model: type[Instrument] | type[Symbol]) -> Subquery:
    """Rank catalog versions newest first, including closed rows.

    Args:
        model: The catalog model to rank.

    Returns:
        Catalog rows with a version rank within each public identity.
    """
    rank = func.row_number().over(
        partition_by=model.public_id, order_by=(model.timestamp.desc(), model.id.desc())
    )
    return select(model, rank.label("version_rank")).subquery()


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
    instrument_versions = _rank_versions(Instrument)
    symbol_versions = _rank_versions(Symbol)
    instrument = aliased(Instrument, instrument_versions)
    symbol = aliased(Symbol, symbol_versions)
    latest_versions = (
        instrument_versions.c.version_rank == 1,
        symbol_versions.c.version_rank == 1,
    )
    asset = (
        await session.execute(
            select(symbol.base)
            .join(instrument, instrument.symbol_public_id == symbol.public_id)
            .where(
                *latest_versions,
                instrument.exchange == scope.exchange,
                symbol.native_symbol == scope.instrument,
            )
            .order_by(symbol.timestamp.desc(), symbol.id.desc())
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
        select(Execution, symbol.base, symbol.native_symbol, is_own)
        .join(Order, Order.public_id == Execution.order_public_id)
        .join(instrument, instrument.public_id == Order.instrument_public_id)
        .join(symbol, symbol.public_id == instrument.symbol_public_id)
        .where(
            *latest_versions,
            Execution.wallet_public_id == scope.wallet_public_id,
            Execution.exchange == scope.exchange,
            Execution.mode == "live",
            *where_active(Order, as_of),
            or_(symbol.base == asset, symbol.quote == asset),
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


async def load_working_strategy_orders(
    session: AsyncSession, scope: StrategyInventoryScope, strategy_name: str
) -> list[str]:
    """Find outstanding entries and exits, including commands awaiting an order.

    Reviewed buys carry the seeded identity. Rule-based exits instead cite
    their original strategy signal. A working venue order remains evidence
    even if its command projection has already moved on.

    Args:
        session: Open database session.
        scope: Original strategy wallet and traded pair.
        strategy_name: Runtime signal name for exits without an AI review.

    Returns:
        Distinct client order identifiers for the audit record.
    """
    reviewed = exists().where(
        AiReview.public_id == TradeCommand.ai_review_public_id,
        AiReview.strategy_public_id == scope.strategy_public_id,
    )
    signalled = exists().where(
        Signal.public_id == TradeCommand.signal_public_id,
        Signal.wallet_public_id == scope.wallet_public_id,
        Signal.strategy_name == strategy_name,
    )
    working = exists().where(
        Order.client_order_id == TradeCommand.client_order_id,
        Order.wallet_public_id == scope.wallet_public_id,
        Order.mode == "live",
        where_current_revision(Order.known_to),
        Order.status.in_(("open", "pending", "pending_new", "new", "partially_filled")),
    )
    result = await session.scalars(
        select(TradeCommand.client_order_id)
        .distinct()
        .where(
            TradeCommand.wallet_public_id == scope.wallet_public_id,
            TradeCommand.exchange == scope.exchange,
            TradeCommand.instrument == scope.instrument,
            TradeCommand.mode == "live",
            where_current_revision(TradeCommand.known_to),
            TradeCommand.command_type.in_(OPEN_COMMAND_TYPES),
            or_(reviewed, TradeCommand.ai_review_public_id.is_(None) & signalled),
            or_(working, TradeCommand.status.not_in(TERMINAL_COMMAND_STATUSES)),
        )
    )
    return sorted(result)
