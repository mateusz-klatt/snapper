"""Resolve paper fees from the current catalog without requiring a pair-shaped symbol."""

import math
from decimal import Decimal

from loguru import logger
from sqlalchemy import select

from snapper.application.portfolio.position_display import PositionContractEvidence
from snapper.application.portfolio.position_display import resolve_position_contract
from snapper.core.contract_valuation import ContractValuation
from snapper.core.contract_valuation import quote_notional
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import Repository
from snapper.data.repository import where_current_revision
from snapper.data.repository_types import InstrumentValuationMetadataRow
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


async def _catalog_identity(
    repo: Repository, symbol: str, source: MarketDataExchange | None
) -> tuple[str | None, str | None]:
    """Prefer a native symbol, then an unambiguous active venue alias.

    A symbol can have a quote before its paper mirror is created. For a wire
    name such as PF_XBTUSD the alias itself identifies the source venue.
    """
    query = (
        select(Symbol.quote, Instrument.public_id)
        .select_from(Symbol)
        .where(where_current_revision(Symbol.known_to))
    )
    active = (Instrument.symbol_public_id == Symbol.public_id) & (
        where_current_revision(Instrument.known_to)
    )
    native = query.outerjoin(
        Instrument, active & (Instrument.exchange == (source or ExchangeEnum.PAPER))
    ).where(Symbol.native_symbol == symbol)
    async with repo.session() as session:
        row = (await session.execute(native)).one_or_none()
        if row is None:
            aliases = (
                query.join(SymbolAlias, SymbolAlias.symbol_public_id == Symbol.public_id)
                .outerjoin(Instrument, active & (Instrument.exchange == SymbolAlias.exchange))
                .where(
                    SymbolAlias.exchange_symbol == symbol,
                    where_current_revision(SymbolAlias.known_to),
                )
                .distinct()
            )
            if source is not None:
                aliases = aliases.where(SymbolAlias.exchange == source)
            row = (await session.execute(aliases)).one_or_none()
    return (row[0], row[1]) if row is not None else (None, None)


def _contract(metadata: InstrumentValuationMetadataRow) -> ContractValuation | None:
    """Use the same explicit multiplier, unit and settlement checks as position valuation."""
    spec = metadata["spec"]
    if spec is None:
        return None
    evidence = PositionContractEvidence(
        exchange=metadata["exchange"],
        base=metadata["base"],
        quote=metadata["quote"],
        contract_size=spec["contract_size"],
        quantity_unit=spec["quantity_unit"],
        native_order_quantity_unit=spec.get("native_order_quantity_unit"),
        payoff_model=spec.get("contract_payoff_model"),
        contract_value_currency=spec.get("contract_value_currency"),
        settlement_currency=spec.get("settlement_currency"),
        instrument_kind=spec["instrument_kind"],
    )
    return resolve_position_contract(evidence).contract


async def _fee_terms(
    repo: Repository, symbol: str, source: MarketDataExchange | None
) -> tuple[str | None, ContractValuation | None]:
    """Keep the symbol quote even when the optional source specification is unavailable."""
    quote, instrument_id = await _catalog_identity(repo, symbol, source)
    if instrument_id is None:
        return quote, None
    try:
        if source is None:
            resolution = await repo.resolve_source_instrument_public_id(instrument_id)
            instrument_id = resolution["valuation_public_id"]
        metadata = await repo.get_active_instrument_valuation_metadata(instrument_id)
        if metadata is not None:
            return metadata["quote"], _contract(metadata)
    except Exception as exc:
        logger.debug("Paper contract metadata unavailable for {}: {}", symbol, exc)
    return quote, None


async def paper_fee(
    repo: Repository | None,
    source: MarketDataExchange | None,
    order: ExchangeOrderSnapshot,
    price: float,
    rate: float,
) -> ExecutionFeeBreakdown | None:
    """Calculate one quote-currency fee, falling back to known pairs on catalog failure.

    Args:
        repo: Optional active symbol and instrument catalog.
        source: Explicit source venue, if configured.
        order: Paper order filled in full.
        price: Actual fill price.
        rate: Fraction of notional charged on each fill.

    Returns:
        One fee in quote units, or None if disabled or the fee cannot be valued.
    """
    if not rate:
        return None
    quote = None
    contract = None
    if repo is not None:
        try:
            quote, contract = await _fee_terms(repo, order.symbol, source)
        except Exception as exc:
            logger.debug("Paper quote lookup failed for {}: {}", order.symbol, exc)
    currency = (quote or "").strip().upper() or _pair_quote(order.symbol)
    if not currency:
        return None
    notional = order.amount * price
    if contract is not None:
        try:
            notional = float(
                quote_notional(contract, Decimal(str(order.amount)), Decimal(str(price)))
            )
        except ValueError:
            return None
    amount = notional * rate
    if not math.isfinite(amount):
        return None
    return ExecutionFeeBreakdown(asset=currency, quantity=amount)
