"""Prove how live Kraken Spot positions are financed for the positions read.

Kraken Spot keeps unleveraged cash holdings and margin positions in separate
venue pools, and the closing instruction differs between them. The only source
of truth is the shard pool financing replay in
:func:`snapper.application.trade.spot_financing_admission.shard_pool_financing_state`,
the same evidence that order admission enforces. Financing is never inferred
from the side or the instrument: a position whose pool is not proven reads as
``unknown``.
"""

from decimal import Decimal

from snapper.application.trade.spot_financing_admission import shard_pool_financing_state
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import PositionFinancing
from snapper.data.repository import Repository
from snapper.messaging.schemas.data import PositionData

__all__ = [
    "financing_from_pool",
    "with_position_financing",
]


def financing_from_pool(
    pool_state: str,
    pool_quantity: Decimal,
    position_quantity: float,
) -> PositionFinancing:
    """Map one resolved shard pool onto the financing of the displayed position.

    A pool proves the position's financing only when the pool and the
    position agree on direction: a cash pool is always a long holding, and a
    margin pool must carry the same sign as the displayed quantity. A flat,
    unknown, or conflicting pool, or any disagreement with the projection,
    stays ``unknown``.

    Args:
        pool_state: Pool state from ``shard_pool_financing_state``.
        pool_quantity: Signed replayed pool quantity.
        position_quantity: Signed quantity of the displayed position.

    Returns:
        ``cash``, ``leverage``, or ``unknown``.
    """
    if pool_state == "spot" and pool_quantity > 0 and position_quantity > 0:
        return "cash"
    if pool_state == "margin" and pool_quantity * Decimal(str(position_quantity)) > 0:
        return "leverage"
    return "unknown"


def _is_provable(item: PositionData) -> bool:
    """Return whether the position is a non-flat live Kraken Spot shard with full identity."""
    return (
        item.exchange == ExchangeEnum.KRAKEN
        and item.mode == ExecutionModeEnum.LIVE
        and item.quantity != 0
        and bool(item.instrument_public_id)
        and bool(item.wallet_public_id)
    )


async def with_position_financing(
    repo: Repository,
    items: list[PositionData],
    current: bool,
) -> list[PositionData]:
    """Set ``financing`` on each live Kraken Spot position of a current read.

    The pool replay reads current revisions only, so a point-in-time read does
    not claim financing and its payloads keep ``unknown``. Positions on other
    venues, paper positions, and flat rows also keep ``unknown``.

    Args:
        repo: Repository whose session runs the pool replay reads.
        items: Position payloads for the response.
        current: Whether the response describes the present state.

    Returns:
        The payloads, in order, with ``financing`` set where it is proven.
    """
    if not current or not any(_is_provable(item) for item in items):
        return items
    resolved: list[PositionData] = []
    async with repo.session() as session:
        for item in items:
            if not _is_provable(item):
                resolved.append(item)
                continue
            state, quantity = await shard_pool_financing_state(
                session, item.wallet_public_id, item.instrument_public_id, item.instrument
            )
            financing = financing_from_pool(state, quantity, item.quantity)
            resolved.append(item.model_copy(update={"financing": financing}))
    return resolved
