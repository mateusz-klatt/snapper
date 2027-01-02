"""Value the keeper's own futures result across a wallet and mode, excluding funding."""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal

from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import STEADY_LOOKS
from snapper.core.futures_target_keeper import TAKER_FEE
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import confirmed_keeper_rounds
from snapper.core.futures_target_keeper import current_keeper_position
from snapper.core.futures_target_keeper import fresh_keeper_timestamp
from snapper.core.futures_target_keeper import keeper_position_in_range
from snapper.core.futures_target_keeper import steady_keeper_size
from snapper.core.types import TradeSideEnum

type KeeperLossObstacle = Literal[
    "loss_foreign_position",
    "loss_account_mismatch",
    "loss_limit_reached",
    "loss_result_unknown",
]
"""Codes for what the stored loss guard of a wallet can hold against a new opening."""

FOREIGN_POSITION_CODE: Final = "loss_foreign_position"
FOREIGN_POSITION_REASON: Final = "a futures position was opened outside the keeper"

OWNER_LOSS_EUR: Final = Decimal(10)
OWNER_LOSS_FALLBACK_USD: Final = Decimal(8)
_ZERO: Final = Decimal(0)


@dataclass(frozen=True, slots=True)
class KeeperLossLeg:
    """Records and fresh venue position for one contract in the keeper's scope."""

    rounds: Sequence[KeeperRound]
    position: KeeperPosition | None


def keeper_loss_limit(limits: Sequence[Decimal], usd_per_euro: Decimal | None) -> Decimal:
    """Apply the strictest configured ceiling and the owner's FX-adjusted ceiling.

    Args:
        limits: Configured USD ceilings for the keeper contracts.
        usd_per_euro: Fresh USD per EUR, or None to use the fixed fallback.

    Returns:
        The maximum USD loss allowed for the wallet and mode.
    """
    owner_ceiling = (
        OWNER_LOSS_FALLBACK_USD if usd_per_euro is None else OWNER_LOSS_EUR * usd_per_euro
    )
    return min((*limits, owner_ceiling))


def keeper_foreign_position(
    leg: KeeperLossLeg, now: datetime, *, just_finished: bool = False
) -> bool | None:
    """Distinguish outside exposure from attributable or uncertain positions.

    Args:
        leg: Current venue position and keeper records for one contract.
        now: Time at which the joint look is evaluated.
        just_finished: Whether the keeper finished a round using this same look.

    Returns:
        True for proven outside exposure, False when the position is attributed, or
        None when stale or unresolved evidence cannot open or clear an episode.
    """
    position = leg.position
    if position is None or not current_keeper_position(position, now):
        return None
    if not just_finished:
        steady = steady_keeper_size(leg.rounds, position, now)
        if steady is not None and not keeper_position_in_range(leg.rounds, steady):
            return True
    if position.other_contract_present:
        return True if position.other_contract_repeats >= STEADY_LOOKS else None
    if position.other_contract_unreadable:
        return None
    return False if confirmed_keeper_rounds(leg.rounds, position, now) is not None else None


def marked_keeper_result(
    legs: Sequence[KeeperLossLeg], now: datetime, fallback: Mapping[str, Decimal] | None = None
) -> Decimal | None:
    """Sum execution P&L, paid fees, open P&L and estimated exit fees in USD.

    Args:
        legs: One look per contract in the same wallet and mode.
        now: Time at which the joint look is evaluated.
        fallback: Confirmed last open loss or audited zero for each unknown finished round.

    Returns:
        Total excluding funding, or None when position or P&L evidence is unresolved.
    """
    if not legs:
        return None
    total = _ZERO
    for leg in legs:
        result = _marked_leg(leg, now, fallback or {})
        if result is None:
            return None
        total += result
    return total


def _marked_leg(
    leg: KeeperLossLeg, now: datetime, fallback: Mapping[str, Decimal]
) -> Decimal | None:
    """Mark one contract only after reconciling its own size to the venue."""
    position = leg.position
    if position is None or position.other_contract_present or position.other_contract_unreadable:
        return None
    held = confirmed_keeper_rounds(leg.rounds, position, now)
    realized = settled_keeper_result(leg.rounds, fallback)
    if held is None or realized is None:
        return None
    known_partial = sum((item.result_usd for item in leg.rounds if not item.is_over), _ZERO)
    if not held:
        return realized + known_partial
    mark = _read_fresh_mark(position, now)
    if mark is None:
        return None
    remaining = sum(
        (_open_profit(item, mark) - item.held * mark * TAKER_FEE for item in held), _ZERO
    )
    return realized + known_partial + remaining


def settled_keeper_result(
    rounds: Sequence[KeeperRound], fallback: Mapping[str, Decimal]
) -> Decimal | None:
    """Value finished rounds using evidence or an explicit fallback regardless of age.

    Args:
        rounds: Keeper rounds in the scope.
        fallback: Confirmed last open loss or audited zero for each unknown finished round.

    Returns:
        Net USD after paid fees, or None if a finished result is unresolved.
    """
    total = _ZERO
    for item in rounds:
        if not item.is_over:
            continue
        if not item.has_unknown_result:
            total += item.result_usd
            continue
        last_loss = fallback.get(item.first.client_order_id)
        if last_loss is None:
            return None
        total += last_loss - item.fees_usd
    return total


def keeper_open_losses(leg: KeeperLossLeg, now: datetime) -> dict[str, Decimal]:
    """Capture each attributable round's latest gross loss, before fees.

    Args:
        leg: The current position and reconciled keeper rounds for a contract.
        now: Clock used to validate the position and price.

    Returns:
        Gross marked losses, floored at zero for profitable rounds, by round ID.
    """
    position = leg.position
    if position is None:
        return {}
    held = confirmed_keeper_rounds(leg.rounds, position, now)
    mark = _read_fresh_mark(position, now)
    if not held or mark is None:
        return {}
    return {
        item.first.client_order_id: min(
            _ZERO, item.result_usd + item.fees_usd + _open_profit(item, mark)
        )
        for item in held
    }


def _read_fresh_mark(position: KeeperPosition, now: datetime) -> Decimal | None:
    """Read the venue mark without taking any last-trade fallback."""
    mark, mark_at = position.mark_price, position.mark_at
    if mark is None or not mark.is_finite() or mark <= _ZERO:
        return None
    if mark_at is None or not fresh_keeper_timestamp(mark_at, now, MAX_PRICE_AGE):
        return None
    return mark


def _open_profit(item: KeeperRound, mark: Decimal) -> Decimal:
    """Mark proven remaining inventory from its opening cost."""
    opened = sum((state.executed for state in item.openings), _ZERO)
    paid = sum((state.value_usd for state in item.openings), _ZERO)
    gain = (mark - paid / opened) * item.held
    return gain if item.side == TradeSideEnum.BUY else -gain
