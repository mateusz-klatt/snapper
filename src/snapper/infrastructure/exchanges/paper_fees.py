"""Resolve paper fees from the current catalog without requiring a pair-shaped symbol."""

import math
from collections.abc import Iterable
from dataclasses import dataclass

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import select

from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown

_PAIR_QUOTES = frozenset(
    {
        "AUD",
        "AUSD",
        "BGN",
        "BTC",
        "CAD",
        "CHF",
        "CNY",
        "CZK",
        "DAI",
        "DKK",
        "ETH",
        "EUR",
        "EURC",
        "EUROP",
        "FIDD",
        "GBP",
        "HKD",
        "HUF",
        "ILS",
        "JPY",
        "NOK",
        "NZD",
        "PLN",
        "PYUSD",
        "RLUSD",
        "RON",
        "SEK",
        "SGD",
        "TRY",
        "USD",
        "USD1",
        "USDC",
        "USDD",
        "USDQ",
        "USDR",
        "USDT",
        "ZAR",
    }
)
"""Known quotes of literal two-leg pairs in underlying_mappings.yaml.

This fallback is intentionally narrower than the catalog. Exchange names
in contract patterns and arbitrary three-letter strings are not currencies.
"""


def _pair_quote(symbol: str) -> str | None:
    """Accept only two-leg pairs with a recognized quote, never arbitrary venue suffixes."""
    base, _, quote = symbol.upper().replace("/", "-").partition("-")
    return quote if base.strip() and quote in _PAIR_QUOTES else None


@dataclass(frozen=True)
class PaperFeeTerms:
    """Catalog facts that decide the fee of one paper symbol.

    Attributes:
        quotes: Quote currencies of the symbol. More than one is a conflict.
        venue: Exchange that the paper instrument stands for, or None if unknown.
    """

    quotes: frozenset[str] = frozenset()
    venue: str | None = None

    def fee(
        self, order: ExchangeOrderSnapshot, price: float, rate: float
    ) -> ExecutionFeeBreakdown | None:
        """Calculate the fee of a filled paper order.

        Args:
            order: Paper order filled in full.
            price: Actual fill price.
            rate: Fraction of paper cash value (amount times price) charged on each fill.

        Returns:
            One fee in quote units, or None if disabled or the fee cannot be valued.
        """
        return self.fee_of(order.symbol, order.amount * price, rate)

    def fee_of(self, symbol: str, value: float, rate: float) -> ExecutionFeeBreakdown | None:
        """Calculate one quote-currency fee, using the pair's name when the catalog has no quote.

        Args:
            symbol: Symbol of the paper order.
            value: Paper cash value of the fill, amount times price.
            rate: Fraction of that value charged on each fill.

        Returns:
            One fee in quote units, or None if disabled or the fee cannot be valued.
        """
        if not rate or len(self.quotes) > 1:
            return None
        currency = next(iter(self.quotes), None) or _pair_quote(symbol)
        amount = value * rate
        if not currency or not math.isfinite(amount):
            return None
        return ExecutionFeeBreakdown(asset=currency, quantity=amount)


def _merge_terms(
    rows: Iterable[tuple[str | None, str | None]], source: MarketDataExchange | None
) -> PaperFeeTerms:
    """Discard blank quotes and keep a venue only when every matching symbol names it."""
    quotes: set[str] = set()
    venues: set[str | None] = set()
    for quote, venue in rows:
        if quote and quote.strip():
            quotes.add(quote.strip().upper())
        venues.add(venue)
    agreed = venues.pop() if len(venues) == 1 else None
    return PaperFeeTerms(frozenset(quotes), source or agreed)


async def _catalog_terms(
    repo: Repository, symbol: str, source: MarketDataExchange | None
) -> PaperFeeTerms:
    """Prefer the native symbol and otherwise merge all current aliases."""
    paper = and_(
        Instrument.symbol_public_id == Symbol.public_id,
        Instrument.exchange == ExchangeEnum.PAPER,
        where_current_revision(Instrument.known_to),
    )
    query = (
        select(Symbol.quote, Instrument.source_exchange)
        .select_from(Symbol)
        .outerjoin(Instrument, paper)
        .where(where_current_revision(Symbol.known_to))
    )
    async with repo.session() as session:
        native = await session.execute(query.where(Symbol.native_symbol == symbol))
        terms = _merge_terms(native, source)
        if terms.quotes:
            return terms
        aliases = query.join(SymbolAlias, SymbolAlias.symbol_public_id == Symbol.public_id).where(
            SymbolAlias.exchange_symbol == symbol,
            where_current_revision(SymbolAlias.known_to),
        )
        if source is not None:
            aliases = aliases.where(SymbolAlias.exchange == source)
        return _merge_terms(await session.execute(aliases), source)


class _FeeCatalog:
    """Share one outage warning across paper symbols in this process."""

    _failed = False

    @classmethod
    async def lookup(
        cls, repo: Repository, symbol: str, source: MarketDataExchange | None
    ) -> PaperFeeTerms:
        """Retry every fill and reset the warning after any successful lookup."""
        try:
            terms = await _catalog_terms(repo, symbol, source)
        except Exception as exc:
            log = logger.debug if cls._failed else logger.warning
            cls._failed = True
            log("Paper fee lookup failed for {}: {}", symbol, exc)
            return PaperFeeTerms(venue=source)
        cls._failed = False
        return terms


async def paper_fee_terms(
    repo: Repository | None, source: MarketDataExchange | None, symbol: str
) -> PaperFeeTerms:
    """Read the quote currency and the venue that decide a symbol's paper fee.

    Args:
        repo: Optional active symbol and alias catalog.
        source: Explicit source venue, if configured. It wins over the catalog.
        symbol: Native symbol or registered wire name of the paper order.

    Returns:
        The catalog's facts, without quotes when there is no catalog or it fails.
    """
    if repo is None:
        return PaperFeeTerms(venue=source)
    return await _FeeCatalog.lookup(repo, symbol, source)
