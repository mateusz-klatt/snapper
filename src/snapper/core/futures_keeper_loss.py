"""Mark the keeper's own futures result across a wallet and mode."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final

from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import TAKER_FEE
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import confirmed_keeper_rounds
from snapper.core.futures_target_keeper import fresh_keeper_timestamp
from snapper.core.types import TradeSideEnum

_ZERO: Final = Decimal(0)


@dataclass(frozen=True, slots=True)
class KeeperLossLeg:
    """Records and fresh venue position for one contract in the keeper's scope."""

    rounds: Sequence[KeeperRound]
    position: KeeperPosition | None


def marked_keeper_result(legs: Sequence[KeeperLossLeg], now: datetime) -> Decimal | None:
    """Sum realized and marked P&L across all supplied contracts in USD.

    Realized P&L includes the recorded or estimated execution fees exactly
    once, including fees already paid for held rounds. Remaining inventory
    also includes the estimated taker fee to close. Funding is excluded
    until venue settlement records are available.

    Args:
        legs: One look per contract in the same wallet and mode.
        now: Time at which the joint look is evaluated.

    Returns:
        Result in USD, or None when the combined position, realized history,
        or a mark for remaining inventory cannot be established.
    """
    if not legs:
        return None
    total = _ZERO
    for leg in legs:
        result = _marked_leg(leg, now)
        if result is None:
            return None
        total += result
    return total


def _marked_leg(leg: KeeperLossLeg, now: datetime) -> Decimal | None:
    """Mark one contract only after reconciling its own size to the venue."""
    position = leg.position
    if position is None:
        return None
    held = confirmed_keeper_rounds(leg.rounds, position, now)
    if held is None or any(_recent_unknown_result(item, now) for item in leg.rounds):
        return None
    realized = sum((item.result_usd for item in leg.rounds), _ZERO)
    if not held:
        return realized
    mark = _read_fresh_mark(position, now)
    if mark is None:
        return None
    return realized + sum((_remaining_result(item, mark) for item in held), _ZERO)


def _recent_unknown_result(item: KeeperRound, now: datetime) -> bool:
    """Recognize recent finished rounds whose realized fills remain incomplete."""
    finished_at = item.finished_at
    return (
        finished_at is not None
        and item.has_unknown_result
        and (finished_at.utcoffset() is None or now - finished_at < NEWS_TIME)
    )


def _read_fresh_mark(position: KeeperPosition, now: datetime) -> Decimal | None:
    """Read the venue mark without taking any last-trade fallback."""
    mark, mark_at = position.mark_price, position.mark_at
    if mark is None or not mark.is_finite() or mark <= _ZERO:
        return None
    if mark_at is None or not fresh_keeper_timestamp(mark_at, now, MAX_PRICE_AGE):
        return None
    return mark


def _remaining_result(item: KeeperRound, mark: Decimal) -> Decimal:
    """Mark proven remaining inventory from its opening cost and closing fee."""
    opened = sum((state.executed for state in item.openings), _ZERO)
    paid = sum((state.value_usd for state in item.openings), _ZERO)
    gain = (mark - paid / opened) * item.held
    signed_gain = gain if item.side == TradeSideEnum.BUY else -gain
    return signed_gain - item.held * mark * TAKER_FEE
