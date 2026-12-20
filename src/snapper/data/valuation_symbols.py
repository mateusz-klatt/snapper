"""Read which spot pairs are needed to value open positions and wallet balances."""

import json
from collections.abc import Iterable

from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import select

from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountState
from snapper.data.repository import Repository
from snapper.data.repository import where_active_now

_VALUATION_CURRENCY = "USD"


def _held_currencies(balances_json: str) -> list[str]:
    """Name the currencies with a nonzero total, skipping malformed entries.

    This list only schedules candle requests, so one bad entry must not hide
    the others. The valuation itself parses the same payload strictly.

    Args:
        balances_json: Stored balances of one venue account.

    Returns:
        Currency names in stored order, or nothing for an unreadable payload.
    """
    try:
        payload = json.loads(balances_json)
    except ValueError:
        return []
    if not isinstance(payload, list):
        return []
    return [
        entry["currency"]
        for entry in payload
        if isinstance(entry, dict)
        and isinstance(entry.get("currency"), str)
        and isinstance(entry.get("total"), int | float)
        and entry["total"] != 0
    ]


def _conversion_symbols(currencies: Iterable[str]) -> list[str]:
    """Name both orientations of each currency against the valuation currency."""
    return [
        symbol
        for currency in currencies
        if currency != _VALUATION_CURRENCY
        for symbol in (f"{currency}-{_VALUATION_CURRENCY}", f"{_VALUATION_CURRENCY}-{currency}")
    ]


async def list_valuation_symbols(repository: Repository) -> tuple[str, ...]:
    """List candidate Kraken spot symbols that value what the wallets hold.

    A candidate need not exist on the venue: both orientations of a currency
    pair are named, and the caller keeps the ones in its roster. Live accounts
    come before paper ones and positions before balances, so a caller that
    takes only the first few keeps the more important pairs.

    Args:
        repository: Database holding the current positions and account states.

    Returns:
        Distinct native symbols, most important first.
    """
    positions = (
        select(
            Position.mode,
            func.coalesce(Instrument.source_exchange, Instrument.exchange),
            Symbol.native_symbol,
            Symbol.quote,
        )
        .join(
            Instrument,
            and_(
                Instrument.public_id == Position.instrument_public_id,
                *where_active_now(Instrument),
            ),
        )
        .join(
            Symbol,
            and_(Symbol.public_id == Instrument.symbol_public_id, *where_active_now(Symbol)),
        )
        .where(Position.quantity != 0, *where_active_now(Position))
        .order_by(Position.mode, Symbol.native_symbol)
    )
    accounts = (
        select(VenueAccountState.mode, VenueAccountState.balances_json)
        .where(VenueAccountState.balances_json.is_not(None), *where_active_now(VenueAccountState))
        .order_by(VenueAccountState.mode, VenueAccountState.exchange, VenueAccountState.id)
    )
    async with repository.session() as session:
        position_rows = (await session.execute(positions)).all()
        account_rows = (await session.execute(accounts)).all()
    ranked: list[tuple[str, int, list[str]]] = []
    for mode, exchange, native_symbol, quote in position_rows:
        marks = [native_symbol] if exchange == ExchangeEnum.KRAKEN else []
        ranked.append((mode, 0, [*marks, *_conversion_symbols([quote] if quote else [])]))
    for mode, balances_json in account_rows:
        ranked.append((mode, 1, _conversion_symbols(_held_currencies(balances_json or ""))))
    ranked.sort(key=lambda item: item[:2])
    return tuple(dict.fromkeys(symbol for _, _, symbols in ranked for symbol in symbols))
