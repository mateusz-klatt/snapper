"""Project closed keeper price P&L without estimating a fill time."""

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import DecimalException
from decimal import Inexact
from decimal import localcontext
from typing import Final

from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperOrderState
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.json_types import JsonObject
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import KeeperRepository
from snapper.data.futures_target_keeper_store import load_wallet_records

_ZERO: Final[Decimal] = Decimal(0)


@dataclass(frozen=True, slots=True)
class _ClosedPrices:
    """The proven price result, execution fee and effective close of one round."""

    closed_at: datetime
    realized_price: Decimal
    execution_fee: Decimal
    estimated_fee: bool


def _native_fills(
    states: tuple[KeeperOrderState, ...],
    events: Mapping[KeeperOrder, Mapping[str, KeeperRecord]],
    counts: Mapping[str, int],
    expected_side: TradeSide,
) -> list[KeeperRecord] | None:
    """Require exact native coverage of all executions attributed to these orders."""
    native: list[KeeperRecord] = []
    for state in states:
        fills = [
            record for event, record in events[state.order].items() if event.startswith(FILL_PREFIX)
        ]
        if any(
            counts[record.event] != 1 or record.side != state.side or record.side != expected_side
            for record in fills
        ):
            return None
        if sum((record.size for record in fills), _ZERO) != state.executed:
            return None
        native.extend(fills)
    return native


def _closed_prices(
    round_: KeeperRound,
    events: Mapping[KeeperOrder, Mapping[str, KeeperRecord]],
    counts: Mapping[str, int],
    since: datetime,
    until: datetime,
) -> _ClosedPrices | None:
    """Project a closed round wholly inside the requested activation period."""
    if round_.finished_at is None or any(
        state.possible != state.executed for state in round_.openings
    ):
        return None
    closing_side = TradeSideEnum.SELL if round_.side == TradeSideEnum.BUY else TradeSideEnum.BUY
    openings = _native_fills(round_.openings, events, counts, round_.side)
    closings = _native_fills(round_.closings, events, counts, closing_side)
    if not openings or not closings:
        return None
    signed_size = sum(
        (
            record.size if record.side == TradeSideEnum.BUY else -record.size
            for record in (*openings, *closings)
        ),
        _ZERO,
    )
    if signed_size != _ZERO:
        return None
    if min(record.happened_at for record in openings) < since:
        return None
    if max(record.happened_at for record in openings) > min(
        record.happened_at for record in closings
    ):
        return None
    closed_at = max(record.happened_at for record in closings)
    if closed_at > until:
        return None
    opening_value = sum((state.value_usd for state in round_.openings), _ZERO)
    closing_value = sum((state.value_usd for state in round_.closings), _ZERO)
    gain = closing_value - opening_value
    return _ClosedPrices(
        closed_at,
        gain if round_.side == TradeSideEnum.BUY else -gain,
        round_.fees_usd,
        any(record.fee is None for record in (*openings, *closings)),
    )


async def read_closed_keeper_pnl(
    repository: KeeperRepository,
    wallet_public_id: str,
    since: datetime,
    until: datetime,
    as_of: datetime,
) -> JsonObject | None:
    """Summarize proven live closed-round price P&L before funding.

    A missing result or an open round contributes no amount. Historical reads
    use only evidence already known at their requested horizon.

    Args:
        repository: Database containing the keeper journal.
        wallet_public_id: One authorized wallet.
        since: First instant of the P&L activation period.
        until: Last instant covered by the wallet sample.
        as_of: Knowledge horizon of the read.

    Returns:
        Dollar-denominated decimal text and fee provenance, or ``None`` if no
        round has sufficient proof to contribute.
    """
    records = await load_wallet_records(
        repository, (wallet_public_id,), (since - timedelta(days=1)).date(), "live", as_of=as_of
    )
    events: dict[KeeperOrder, dict[str, KeeperRecord]] = {}
    for scoped in records.values():
        for record in scoped:
            events.setdefault(record.order, {}).setdefault(record.event, record)
    counts = Counter(
        event for known in events.values() for event in known if event.startswith(FILL_PREFIX)
    )
    try:
        with localcontext() as context:
            context.traps[Inexact] = True
            results = [
                result
                for scoped in records.values()
                for round_ in read_rounds(scoped)
                if (result := _closed_prices(round_, events, counts, since, until)) is not None
            ]
            if not results:
                return None
            realized = sum((result.realized_price for result in results), _ZERO)
            fees = sum((result.execution_fee for result in results), _ZERO)
            trading_result = realized - fees
    except DecimalException:
        return None
    return {
        "currency": "USD",
        "closed_round_count": len(results),
        "last_close_at": max(result.closed_at for result in results).isoformat(),
        "realized_price": format(realized, "f"),
        "execution_fee": format(fees, "f"),
        "result_before_funding": format(trading_result, "f"),
        "fee_source": (
            "estimated" if any(result.estimated_fee for result in results) else "recorded"
        ),
    }
