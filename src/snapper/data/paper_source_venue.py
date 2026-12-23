"""Find the live venue that a new paper instrument takes its prices from."""

from typing import get_args

from loguru import logger
from sqlalchemy import select

from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketSubscribeExchange
from snapper.data.models import Instrument
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository

_LIVE_VENUES = frozenset(get_args(MarketSubscribeExchange))


async def new_paper_source(repo: Repository, symbol_public_id: str) -> str | None:
    """Name the source venue for a paper instrument that is about to be created.

    A paper instrument has no prices of its own. Without a source its position
    has no mark, its wallet has no P&L, and nobody knows which venue's fee
    applies. Kraken Spot wins if it lists the symbol, as in migration 0080.
    Otherwise exactly one live venue must list it, because anything else would
    be a guess.

    Two processes create paper instruments: a strategy when it stores its first
    signal, and the trader when it handles that signal. Either can be first, so
    both ask here.

    A paper instrument that exists already is left alone, even without a source.
    A source that starts now would split the price history of its older fills,
    and the P&L would no longer trust them. Migration 0080 dated its sources back
    for that reason.

    Args:
        repo: Catalog to read.
        symbol_public_id: Symbol of the paper instrument.

    Returns:
        The venue to record, or None if the paper instrument exists already or no
        single venue fits.
    """
    query = select(Instrument.exchange).where(
        Instrument.symbol_public_id == symbol_public_id,
        where_current_revision(Instrument.known_to),
    )
    async with repo.session() as session:
        venues = set((await session.scalars(query)).all())
    if ExchangeEnum.PAPER in venues:
        return None
    live = sorted(venues & _LIVE_VENUES)
    if ExchangeEnum.KRAKEN in live:
        return ExchangeEnum.KRAKEN
    if len(live) == 1:
        return live[0]
    logger.warning(
        "New paper instrument of symbol {} gets no source venue, live venues that list it: {}",
        symbol_public_id,
        live,
    )
    return None
