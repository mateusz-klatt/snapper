"""Find the live venue that a paper instrument takes its prices from."""

from typing import get_args

from loguru import logger
from sqlalchemy import select

from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketSubscribeExchange
from snapper.data.models import Instrument
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository

_LIVE_VENUES = frozenset(get_args(MarketSubscribeExchange))


async def missing_paper_source(repo: SQLAlchemyRepository, symbol_public_id: str) -> str | None:
    """Name the source venue that a symbol's paper instrument still lacks.

    A paper instrument has no prices of its own. Without a source its position
    has no mark, its wallet has no P&L, and nobody knows which venue's fee
    applies. Kraken Spot wins if it lists the symbol, as in migration 0080.
    Otherwise exactly one live venue must list it, because anything else would
    be a guess.

    Args:
        repo: Catalog to read.
        symbol_public_id: Symbol of the paper instrument.

    Returns:
        The venue to record, or None if the paper instrument already has a
        source or no single venue fits.
    """
    query = select(Instrument.exchange, Instrument.source_exchange).where(
        Instrument.symbol_public_id == symbol_public_id,
        where_current_revision(Instrument.known_to),
    )
    async with repo.session() as session:
        rows = (await session.execute(query)).all()
    if any(source for _, source in rows):
        return None
    venues = sorted({venue for venue, _ in rows} & _LIVE_VENUES)
    if ExchangeEnum.KRAKEN in venues:
        return ExchangeEnum.KRAKEN
    if len(venues) == 1:
        return venues[0]
    logger.warning(
        "Paper instrument of symbol {} gets no source venue, live venues that list it: {}",
        symbol_public_id,
        venues,
    )
    return None
