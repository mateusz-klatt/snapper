"""Derive what one strategy still holds from recorded fills.

A wallet position carries no owner, so its size alone never proves that a
strategy opened it. The proof here is durable and survives a restart: a buy
fill belongs to a strategy when its order came from a trade command approved
by one of that strategy's AI reviews, or, for a strategy without reviews, from a
trade command that executed one of its stored signals.

Coins are interchangeable, so everything that takes the same asset out of the
wallet counts against the strategy: sells on any pair of that asset, buys on
pairs quoted in it, and fees charged in it.
"""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from itertools import batched
from itertools import groupby

from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import Subquery

from snapper.application.portfolio.fill_booking import fill_window
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import AiReview
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import where_active
from snapper.infrastructure.exchanges.contracts import is_usable_venue_order_id


@dataclass(frozen=True, slots=True)
class StrategyInventoryScope:
    """Identify the fills that can belong to one strategy.

    Attributes:
        strategy_public_id: Strategy identity stamped on its AI reviews, or None
            for a strategy without reviews.
        wallet_public_id: Full wallet identity.
        exchange: Venue of the traded instrument.
        instrument: Native symbol of the traded instrument.
        strategy_name: Name stored on the signals of a strategy without reviews.
        require_reviewed_entry: For a reviewed wallet close, count only approved
            entries dispatched by the strategy on the same wallet and instrument.
    """

    strategy_public_id: str | None
    wallet_public_id: str
    exchange: str
    instrument: str
    strategy_name: str | None = None
    require_reviewed_entry: bool = False

    def __post_init__(self) -> None:
        """Require exactly one proof of ownership.

        Raises:
            ValueError: Both identities are given, or neither is.
        """
        if bool(self.strategy_public_id) == bool(self.strategy_name):
            raise ValueError("Scope needs either a reviewed strategy ID or a strategy name")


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
    """Fold fills in the supplied order into the strategy's open quantity.

    Every outflow of the asset counts against the strategy, whoever caused
    it, while only its own buys add to it. The result can therefore fall
    short of what is owned but not exceed it.

    Args:
        fills: Every fill that moved the held asset, in execution or fallback booking order.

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


@dataclass(frozen=True, slots=True)
class _RecordedFill:
    """Pair a movement of the held asset with its persisted execution."""

    execution: Execution
    order: Order
    instrument: str
    movement: AssetFill

    def witness_time(self, witness: VenueEvent) -> datetime | None:
        """Return the venue's exact time if the witness describes this entire fill."""
        execution = self.execution
        if (
            self.order.wallet_public_id != execution.wallet_public_id
            or self.order.mode != execution.mode
            or self.order.side != execution.side
            or not is_usable_venue_order_id(self.order.client_order_id)
            or not is_usable_venue_order_id(self.order.exchange_order_id)
            or witness.client_order_id != self.order.client_order_id
            or witness.exchange_order_id != self.order.exchange_order_id
            or witness.instrument != self.instrument
            or witness.side != execution.side
            or (witness.exec_id, witness.trade_id) != (execution.exec_id, execution.trade_id)
            or not any(
                is_usable_venue_order_id(alias) for alias in (witness.exec_id, witness.trade_id)
            )
        ):
            return None
        amounts = (
            (witness.fill_size, _exact(execution.size_decimal, execution.size)),
            (witness.fill_price, _exact(execution.price_decimal, execution.price)),
            (witness.fee, _exact(execution.fee_decimal, execution.fee)),
        )
        if witness.fee_asset != execution.fee_asset or any(
            observed is None or Decimal(str(observed)) != recorded for observed, recorded in amounts
        ):
            return None
        window = fill_window(
            witness.client_order_id,
            (witness.exec_id, witness.trade_id),
            witness.payload_json,
            witness.venue_timestamp,
        )
        return window.earliest if window.earliest == window.latest else None


async def _witnessed_times(
    session: AsyncSession, fills: list[_RecordedFill], as_of: datetime
) -> dict[int, set[datetime | None]]:
    """Read candidate witnesses in the executions' own wallet and order scope.

    Keep contradictory candidates so they prevent reordering. Batch the
    execution IDs to stay below both database drivers' parameter limits.
    """
    times: dict[int, set[datetime | None]] = defaultdict(set)
    for batch in batched(fills, 500, strict=False):
        by_id = {fill.execution.id: fill for fill in batch}
        candidates = await session.execute(
            select(Execution.id, VenueEvent)
            .join(Order, Order.public_id == Execution.order_public_id)
            .join(
                VenueEvent,
                and_(
                    VenueEvent.client_order_id == Order.client_order_id,
                    VenueEvent.wallet_public_id == Execution.wallet_public_id,
                    VenueEvent.exchange == Execution.exchange,
                    VenueEvent.mode == Execution.mode,
                    or_(
                        VenueEvent.exec_id == Execution.exec_id,
                        VenueEvent.trade_id == Execution.trade_id,
                    ),
                ),
            )
            .where(
                Execution.id.in_(by_id),
                *where_active(Order, as_of),
                *where_active(VenueEvent, as_of),
                VenueEvent.event_type == "fill_observed",
                VenueEvent.received_at <= as_of,
            )
        )
        for execution_id, witness in candidates:
            times[execution_id].add(by_id[execution_id].witness_time(witness))
    return times


async def _venue_ordered_movements(
    session: AsyncSession, fills: list[_RecordedFill], as_of: datetime
) -> list[AssetFill]:
    """Use Kraken venue order only where every relevant movement is proven.

    Credits and debits tied at one venue time may change the clipped running
    balance. All uncertainty keeps the established booking order.
    """
    relevant = [
        fill
        for fill in fills
        if fill.movement.change < 0 or (fill.movement.is_own and fill.movement.change > 0)
    ]
    fallback = [fill.movement for fill in relevant]
    if len({fill.change > 0 for fill in fallback}) < 2:
        return fallback
    times = await _witnessed_times(session, relevant, as_of)
    ordered: list[tuple[datetime, AssetFill]] = []
    for fill in relevant:
        witnessed = times.get(fill.execution.id, set())
        if len(witnessed) != 1:
            return fallback
        moment = next(iter(witnessed))
        if moment is None:
            return fallback
        ordered.append((moment, fill.movement))
    ordered.sort(key=lambda item: item[0])
    for _, tied in groupby(ordered, key=lambda item: item[0]):
        if len({fill.change > 0 for _, fill in tied}) > 1:
            return fallback
    return [fill for _, fill in ordered]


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


def _ownership_proof(scope: StrategyInventoryScope) -> ColumnElement[bool]:
    """Select what links a trade command to the strategy in the scope.

    Args:
        scope: Strategy, wallet and instrument.

    Returns:
        A condition on the command and on its review or its stored signal. The
        signal must name the instrument of the order itself.
    """
    if scope.strategy_name is None:
        review = and_(
            AiReview.public_id == TradeCommand.ai_review_public_id,
            AiReview.strategy_public_id == scope.strategy_public_id,
        )
        if not scope.require_reviewed_entry:
            return review
        return and_(
            review,
            TradeCommand.source_surface == "strategy",
            TradeCommand.signal_public_id.is_not(None),
            TradeCommand.exchange == scope.exchange,
            TradeCommand.instrument == scope.instrument,
            AiReview.wallet_public_id == scope.wallet_public_id,
            AiReview.instrument_public_id == Order.instrument_public_id,
            AiReview.status == "resolved_approved",
            AiReview.decision == "approve",
        )
    return and_(
        TradeCommand.source_surface == "strategy",
        TradeCommand.exchange == scope.exchange,
        TradeCommand.instrument == scope.instrument,
        Signal.public_id == TradeCommand.signal_public_id,
        Signal.wallet_public_id == scope.wallet_public_id,
        Signal.strategy_name == scope.strategy_name,
        Signal.instrument_public_id == Order.instrument_public_id,
    )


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
            _ownership_proof(scope),
        )
        .correlate(Order)
    )
    annulled = exists().where(ExecutionAnnulment.target_execution_public_id == Execution.public_id)
    result = await session.execute(
        select(Execution, Order, symbol.base, symbol.native_symbol, is_own)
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
    fills = [
        _RecordedFill(
            row,
            order,
            native_symbol,
            AssetFill(
                side=row.side,
                size=_exact(row.size_decimal, row.size),
                counter=_exact(row.counter_amount_decimal, row.price * row.size),
                fee=_exact(row.fee_decimal, row.fee) if row.fee_asset == asset else Decimal(0),
                is_base=base == asset,
                is_own=own and native_symbol == scope.instrument,
            ),
        )
        for row, order, base, native_symbol, own in result
    ]
    if scope.exchange == ExchangeEnum.KRAKEN:
        return open_owned_quantity(await _venue_ordered_movements(session, fills, as_of))
    return open_owned_quantity(fill.movement for fill in fills)
