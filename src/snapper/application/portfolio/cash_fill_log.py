"""Chronological fold of Kraken Spot cash fills that arrive out of order.

A cash sale never opens a short, so the part that exceeds the inventory is
dropped. That makes the position depend on the order of the fills. A lost
private stream can deliver them in another order than the venue executed them,
and a fold in arrival order then shows a position the venue doesn't hold.

:class:`CashFillLog` keeps the newest cash fills of a shard in venue order. Each
one has the range of time in which it was executed, which is a single moment for
a native execution. Two fills have a proven order when their ranges don't
overlap. A purchase and a sale without a proven order are refused, because the
quantity, the entry price or the result may depend on it. So are sales without a
proven order when only some of them had inventory to sell.
"""

import math
from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from itertools import combinations
from typing import Final

from snapper.application.portfolio.average_cost import PoolFillOutcome
from snapper.application.portfolio.average_cost import apply_fill
from snapper.application.portfolio.average_cost import classify_transition
from snapper.application.portfolio.fill_booking import FLAT_POSITION_TOLERANCE
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import FillWindow
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import clamp_signed_quantity
from snapper.core.types import ExchangeEnum

CASH_FILL_LOG_LIMIT: Final[int] = 64
"""Newest fills that can still be reordered. An older arrival is refused."""


class UnprovenFillOrderError(AmbiguousSpotFinancingError):
    """Raised when the position depends on a fill order that isn't proven."""


@dataclass(frozen=True)
class CashFillTerms:
    """One fill as the log sees it.

    Attributes:
        exchange: Immutable execution venue identity.
        spot_financing: Durable financing classification of the fill.
        signed_quantity: Booked signed quantity before clamping at flat.
        price: Execution price in the quote currency.
        window: Time range in which the venue executed the whole fill.
        order_id: Id of the order that the fill belongs to, if known.
    """

    exchange: str
    spot_financing: SpotFillFinancing | None
    signed_quantity: float
    price: float
    window: FillWindow
    order_id: str | None = None

    @property
    def is_purchase(self) -> bool:
        """Return whether the fill adds inventory.

        Returns:
            True for a purchase.
        """
        return self.signed_quantity > 0.0

    @property
    def venue_order(self) -> tuple[datetime, datetime, float]:
        """Return the sort key that puts fills in venue order.

        One order can fill at several prices at the same moment. A sale then
        takes the highest bid first.

        Returns:
            Start and end of the window, then the falling price.
        """
        return self.window.earliest, self.window.latest, -self.price


@dataclass(frozen=True)
class CashPosition:
    """Result of folding cash fills in one order.

    Attributes:
        quantity: Held base quantity.
        entry_price: Average entry price, or ``None`` when flat.
        realized_pnl: Price result of the folded sales, without fees.
    """

    quantity: float = 0.0
    entry_price: float | None = None
    realized_pnl: float = 0.0


@dataclass(frozen=True)
class CashFillLog:
    """Newest cash fills of one shard in venue order.

    Attributes:
        base: Position before the first kept fill.
        fills: Kept fills in venue order.
        closed: Latest time of what is already folded into the base, or ``None``
            when that is nothing.
        position: Fold of the base and all kept fills, or ``None`` when the log
            doesn't know the position it belongs to.
    """

    base: CashPosition = field(default_factory=CashPosition)
    fills: tuple[CashFillTerms, ...] = ()
    closed: datetime | None = None
    position: CashPosition | None = field(default_factory=CashPosition)


UNKNOWN_CASH_FILL_LOG: Final[CashFillLog] = CashFillLog(
    closed=datetime.min.replace(tzinfo=UTC), position=None
)
"""Log of a restored position whose fills haven't been read."""


@dataclass(frozen=True)
class PlacedCashFill:
    """Where a fill belongs and what that changes.

    Attributes:
        log: Log after the fill.
        position: Recomputed position when an older fill was put at its place.
            ``None`` means that the caller books the fill the usual way.
        realized_pnl: Change of the price result caused by the recomputation.
    """

    log: CashFillLog
    position: CashPosition | None = None
    realized_pnl: float = 0.0


def _book(position: CashPosition, fill: CashFillTerms) -> CashPosition:
    """Fold one cash fill into a position."""
    effective = clamp_signed_quantity(position.quantity, fill.signed_quantity, allow_short=False)
    outcome = apply_fill(
        position.quantity, position.entry_price, effective, abs(effective), fill.price
    )
    return CashPosition(
        outcome.position_qty, outcome.entry_price, position.realized_pnl + outcome.realized_delta
    )


def _closed_after(log: CashFillLog, *fills: CashFillTerms) -> datetime | None:
    """Return the latest time of the base and the given fills."""
    times = [fill.window.latest for fill in fills]
    return max(times if log.closed is None else [log.closed, *times], default=None)


def _bounded(log: CashFillLog) -> CashFillLog:
    """Fold the oldest fill into the base when the log is full."""
    if len(log.fills) <= CASH_FILL_LOG_LIMIT:
        return log
    oldest = log.fills[0]
    return CashFillLog(
        _book(log.base, oldest), log.fills[1:], _closed_after(log, oldest), log.position
    )


def _continues_base(log: CashFillLog, fill: CashFillTerms) -> bool:
    """Return whether a fill belongs behind the folded fills although it has their time.

    An order can fill in more parts at one moment than the log keeps. Purchases
    give the same position in any order. A sale must follow the kept parts of its
    own order, because it may otherwise belong before one that is already folded.
    """
    first = log.fills[0]
    moment = fill.window
    if first.window != moment or not moment.earliest == moment.latest == log.closed:
        return False
    return fill.is_purchase or (
        fill.order_id is not None
        and fill.order_id == first.order_id
        and fill.venue_order >= first.venue_order
    )


def _require_proven_place(log: CashFillLog, fill: CashFillTerms) -> None:
    """Refuse a fill that may be older than the base or trade places with another side."""
    if (
        log.closed is not None
        and fill.window.earliest <= log.closed
        and not _continues_base(log, fill)
    ):
        raise UnprovenFillOrderError("Cash fill may be older than the fills that can be reordered")
    if any(
        kept.is_purchase != fill.is_purchase and kept.window.overlaps(fill.window)
        for kept in log.fills
    ):
        raise UnprovenFillOrderError("Order of a cash purchase and a cash sale isn't proven")


def _result_depends_on_order(inventory: float, sales: Sequence[CashFillTerms]) -> bool:
    """Return whether unordered sales compete for less inventory than they sold."""
    sold = -math.fsum(sale.signed_quantity for sale in sales)
    if inventory < FLAT_POSITION_TOLERANCE or sold - inventory < FLAT_POSITION_TOLERANCE:
        return False
    return any(
        first.window.overlaps(second.window)
        and not (
            first.order_id is not None
            and first.order_id == second.order_id
            and first.window == second.window
            and first.window.earliest == first.window.latest
        )
        for first, second in combinations(sales, 2)
    )


def _fold(base: CashPosition, fills: Sequence[CashFillTerms]) -> CashPosition:
    """Fold fills in venue order, refusing a result that depends on an unproven one."""
    position = base
    inventory = base.quantity
    sales: list[CashFillTerms] = []
    for fill in fills:
        if fill.is_purchase:
            sales.clear()
        position = _book(position, fill)
        if fill.is_purchase:
            inventory = position.quantity
            continue
        sales.append(fill)
        if _result_depends_on_order(inventory, sales):
            raise UnprovenFillOrderError("Order of cash sales above the inventory isn't proven")
    return position


def _start_log(log: CashFillLog, held: CashPosition, fill: CashFillTerms) -> PlacedCashFill:
    """Start again from the held position, because the log doesn't explain it."""
    closed = _closed_after(log, *log.fills)
    start = fill.window.earliest
    if closed is not None and start <= closed:
        raise UnprovenFillOrderError("Cash fill may be older than a position with unknown fills")
    before = None if closed is None else max(closed, start - timedelta(microseconds=1))
    return PlacedCashFill(CashFillLog(held, (fill,), before, _fold(held, (fill,))))


def outcome_of_recomputed_position(old_qty: float, position: CashPosition) -> PoolFillOutcome:
    """Describe a recomputed position like the result of one fill.

    Args:
        old_qty: Held quantity before the recomputation.
        position: Recomputed position.

    Returns:
        The new quantity and entry price with the lifecycle change they cause.
    """
    transition = classify_transition(old_qty, position.quantity)
    return PoolFillOutcome(
        position_qty=position.quantity,
        entry_price=position.entry_price,
        realized_delta=0.0,
        closed_qty=0.0,
        added_qty=0.0,
        transition=transition,
        opened_new_side=transition == "open",
    )


def place_cash_fill(
    log: CashFillLog, quantity: float, entry_price: float | None, fill: CashFillTerms
) -> PlacedCashFill:
    """Put a fill at its place in venue order.

    Only fills that are proven to be Kraken Spot cash are kept. Any other Kraken
    fill ends the log, and other venues don't use it.

    Args:
        log: Log of the shard.
        quantity: Held quantity that the fill meets.
        entry_price: Average entry price of the held quantity.
        fill: Terms of the new fill.

    Returns:
        The new log, with a recomputed position when the fill is an older one.

    Raises:
        UnprovenFillOrderError: If the result depends on an unproven order.
    """
    if fill.exchange != ExchangeEnum.KRAKEN:
        return PlacedCashFill(log)
    if fill.spot_financing != "spot":
        closed = _closed_after(log, *log.fills, fill)
        return PlacedCashFill(CashFillLog(closed=closed, position=None))
    position = log.position
    if position is None or not math.isclose(
        position.quantity, quantity, rel_tol=1e-9, abs_tol=FLAT_POSITION_TOLERANCE
    ):
        return _start_log(log, CashPosition(quantity, entry_price), fill)
    _require_proven_place(log, fill)
    index = bisect_right(log.fills, fill.venue_order, key=lambda kept: kept.venue_order)
    fills = (*log.fills[:index], fill, *log.fills[index:])
    moved = _fold(log.base, fills)
    placed = _bounded(CashFillLog(log.base, fills, log.closed, moved))
    if index == len(log.fills):
        return PlacedCashFill(placed)
    return PlacedCashFill(placed, moved, moved.realized_pnl - position.realized_pnl)
