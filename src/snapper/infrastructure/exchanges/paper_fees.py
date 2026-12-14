"""Resolve paper fees from the current catalog without requiring a pair-shaped symbol."""

import math
from collections.abc import Iterable

from loguru import logger
from sqlalchemy import select

from snapper.core.types import MarketDataExchange
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import Repository
from snapper.data.repository import where_current_revision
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


def _usable_quotes(quotes: Iterable[str | None]) -> set[str]:
    """Discard missing and blank quotes before deciding whether to try another source."""
    return {quote.strip().upper() for quote in quotes if quote and quote.strip()}


async def _catalog_quotes(
    repo: Repository, symbol: str, source: MarketDataExchange | None
) -> set[str]:
    """Prefer the native symbol and otherwise collect quotes for all current aliases."""
    query = select(Symbol.quote).where(where_current_revision(Symbol.known_to))
    async with repo.session() as session:
        native = await session.execute(query.where(Symbol.native_symbol == symbol))
        quotes = _usable_quotes(native.scalars())
        if quotes:
            return quotes
        aliases = query.join(SymbolAlias, SymbolAlias.symbol_public_id == Symbol.public_id).where(
            SymbolAlias.exchange_symbol == symbol,
            where_current_revision(SymbolAlias.known_to),
        )
        if source is not None:
            aliases = aliases.where(SymbolAlias.exchange == source)
        return _usable_quotes((await session.execute(aliases)).scalars())


class _FeeCatalog:
    """Share one outage warning across paper symbols in this process."""

    _failed = False

    @classmethod
    async def lookup(
        cls, repo: Repository, symbol: str, source: MarketDataExchange | None
    ) -> set[str]:
        """Retry every fill and reset the warning after any successful lookup."""
        try:
            quotes = await _catalog_quotes(repo, symbol, source)
        except Exception as exc:
            log = logger.debug if cls._failed else logger.warning
            cls._failed = True
            log("Paper quote lookup failed for {}: {}", symbol, exc)
            return set()
        cls._failed = False
        return quotes


async def paper_fee(
    repo: Repository | None,
    source: MarketDataExchange | None,
    order: ExchangeOrderSnapshot,
    price: float,
    rate: float,
) -> ExecutionFeeBreakdown | None:
    """Calculate one quote-currency fee, falling back to known pairs on catalog failure.

    Args:
        repo: Optional active symbol and alias catalog.
        source: Explicit source venue, if configured.
        order: Paper order filled in full.
        price: Actual fill price.
        rate: Fraction of paper cash value (amount times price) charged on each fill.

    Returns:
        One fee in quote units, or None if disabled or the fee cannot be valued.
    """
    if not rate:
        return None
    quotes: set[str] = set()
    if repo is not None:
        quotes = await _FeeCatalog.lookup(repo, order.symbol, source)
    if len(quotes) > 1:
        return None
    currency = next(iter(quotes), None) or _pair_quote(order.symbol)
    if not currency:
        return None
    amount = order.amount * price * rate
    if not math.isfinite(amount):
        return None
    return ExecutionFeeBreakdown(asset=currency, quantity=amount)
