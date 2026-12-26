"""Chronological fold of Kraken Spot cash fills that arrive out of order.

A cash sale never opens a short, so the part that exceeds the inventory is
dropped. That makes the position depend on the order of the fills. A lost
private stream can deliver them in another order than the venue executed them,
and a fold in arrival order then shows a position the venue doesn't hold.

:class:`CashFillLog` keeps the newest cash fills of a shard. A fill that is newer
than all of them is booked the usual way. An older one is put at its place and
the position is computed again in venue order. If the place isn't proven and
matters, the fill is refused and the shard is held.
"""

import math
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from typing import Final

from snapper.application.portfolio.average_cost import PoolFillOutcome
from snapper.application.portfolio.average_cost import apply_fill
from snapper.application.portfolio.average_cost import classify_transition
from snapper.application.portfolio.fill_booking import FLAT_POSITION_TOLERANCE
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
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
        executed_at: Proven venue time of the whole fill, or ``None``.
    """

    exchange: str
    spot_financing: SpotFillFinancing | None
    signed_quantity: float
    price: float
    executed_at: datetime | None


@dataclass(frozen=True)
class CashPosition:
    """Result of folding cash fills in one order.

    Attributes:
        quantity: Held base quantity.
        entry_price: Average entry price, or ``None`` when flat.
        realized_pnl: Price result of the folded sales, without fees.
        excess: True once a sale exceeded the inventory.
        undated_excess: True once such a sale had no proven time.
    """

    quantity: float = 0.0
    entry_price: float | None = None
    realized_pnl: float = 0.0
    excess: bool = False
    undated_excess: bool = False


@dataclass(frozen=True)
class CashFillLog:
    """Newest cash fills of one shard in venue order.

    Attributes:
        base: Position before the first kept fill.
        fills: Kept fills. One without a proven time stays where it arrived.
        since: Newest proven time that is already folded into the base.
        position: Fold of the base and all kept fills, or ``None`` when the log
            doesn't know the position it belongs to.
    """

    base: CashPosition = field(default_factory=CashPosition)
    fills: tuple[CashFillTerms, ...] = ()
    since: datetime | None = None
    position: CashPosition | None = field(default_factory=CashPosition)

    @property
    def newest(self) -> datetime | None:
        """Return the newest proven time in the log.

        Returns:
            The time of the newest dated fill, or ``since`` without one.
        """
        dated = [fill.executed_at for fill in self.fills if fill.executed_at is not None]
        return dated[-1] if dated else self.since


UNKNOWN_CASH_FILL_LOG: Final[CashFillLog] = CashFillLog(position=None)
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


def _later(first: datetime | None, second: datetime | None) -> datetime | None:
    """Return the later of two optional times."""
    if first is None or second is None:
        return first or second
    return max(first, second)


def _book(position: CashPosition, fill: CashFillTerms) -> CashPosition:
    """Fold one cash fill into a position."""
    effective = clamp_signed_quantity(position.quantity, fill.signed_quantity, allow_short=False)
    outcome = apply_fill(
        position.quantity, position.entry_price, effective, abs(effective), fill.price
    )
    excess = effective - fill.signed_quantity >= FLAT_POSITION_TOLERANCE
    return CashPosition(
        outcome.position_qty,
        outcome.entry_price,
        position.realized_pnl + outcome.realized_delta,
        position.excess or excess,
        position.undated_excess or (excess and fill.executed_at is None),
    )


def _bounded(log: CashFillLog) -> CashFillLog:
    """Fold the oldest fill into the base when the log is full."""
    if len(log.fills) <= CASH_FILL_LOG_LIMIT:
        return log
    oldest = log.fills[0]
    return CashFillLog(
        _book(log.base, oldest),
        log.fills[1:],
        _later(log.since, oldest.executed_at),
        log.position,
    )


def _require_provable_order(log: CashFillLog, position: CashPosition, fill: CashFillTerms) -> None:
    """Refuse a fill whose missing time, or that of a booked one, may change the result."""
    purchased = fill.signed_quantity > 0.0 or log.base.quantity > 0.0
    purchased = purchased or any(kept.signed_quantity > 0.0 for kept in log.fills)
    if fill.executed_at is None and position.excess and purchased:
        raise UnprovenFillOrderError(
            "Cash fill without a proven time follows a sale that exceeded the inventory"
        )
    if fill.signed_quantity > 0.0 and position.undated_excess:
        raise UnprovenFillOrderError(
            "Cash purchase follows a sale without a proven time that exceeded the inventory"
        )
    if (
        fill.executed_at is not None
        and (position.excess or fill.executed_at != log.newest)
        and any(
            kept.executed_at == fill.executed_at
            and (kept.signed_quantity > 0.0) != (fill.signed_quantity > 0.0)
            for kept in log.fills
        )
    ):
        raise UnprovenFillOrderError("Cash purchase and sale have the same venue time")


def _place_of_older_fill(log: CashFillLog, executed_at: datetime) -> int:
    """Return the index of an older fill, refusing one that has no provable place."""
    if log.since is not None and executed_at <= log.since:
        raise UnprovenFillOrderError("Cash fill is older than the fills that can be reordered")
    if any(kept.executed_at is None for kept in log.fills):
        raise UnprovenFillOrderError("Older cash fill meets a booked fill without a proven time")
    return sum(
        kept.executed_at is not None and kept.executed_at <= executed_at for kept in log.fills
    )


def _start_log(
    log: CashFillLog, held: CashPosition, fill: CashFillTerms, newest: datetime | None
) -> PlacedCashFill:
    """Start again from the held position, because the log doesn't explain it."""
    if fill.executed_at is not None and newest is not None and fill.executed_at < newest:
        raise UnprovenFillOrderError("Older cash fill meets a position with unknown fills")
    base = _book(held, fill)
    return PlacedCashFill(
        CashFillLog(base=base, since=_later(log.newest, fill.executed_at), position=base)
    )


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
    newest = log.newest
    if fill.spot_financing != "spot":
        return PlacedCashFill(CashFillLog(since=_later(newest, fill.executed_at), position=None))
    position = log.position
    if position is None or not math.isclose(
        position.quantity, quantity, rel_tol=1e-9, abs_tol=FLAT_POSITION_TOLERANCE
    ):
        return _start_log(log, CashPosition(quantity, entry_price), fill, newest)
    _require_provable_order(log, position, fill)
    if fill.executed_at is None or newest is None or fill.executed_at >= newest:
        booked = CashFillLog(log.base, (*log.fills, fill), log.since, _book(position, fill))
        return PlacedCashFill(_bounded(booked))
    index = _place_of_older_fill(log, fill.executed_at)
    fills = (*log.fills[:index], fill, *log.fills[index:])
    moved = log.base
    for kept in fills:
        moved = _book(moved, kept)
    return PlacedCashFill(
        _bounded(CashFillLog(log.base, fills, log.since, moved)),
        moved,
        moved.realized_pnl - position.realized_pnl,
    )
