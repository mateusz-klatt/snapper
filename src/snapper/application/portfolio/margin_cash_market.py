"""Read Kraken's public asset and pair lists from the executor's CCXT cache.

CCXT replaces Kraken's IDs in the market's ``baseId`` and ``quoteId`` fields.
Only the original AssetPairs row in ``info`` still names the posting codes.
An unsupported row stays out of the catalog, so a balance or execution that
needs it will fail the cash comparison.
"""

import re
from collections.abc import Mapping
from typing import TypeGuard

from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.core.json_types import JsonObject
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.infrastructure.symbols.mapper import make_native_symbol

_REST = ("kraken", "rest")
_CCXT = ("kraken", "ccxt")
_BALANCE_CODE = re.compile(r"[^.\s]+(?:\.[^.\s]+)?")
_BALANCE_METADATA = frozenset({"free", "used", "total", "info", "timestamp", "datetime"})


def _code(value: object) -> TypeGuard[str]:
    """Keep identifiers verbatim and refuse empty or padded values."""
    return isinstance(value, str) and bool(value) and value == value.strip()


def _asset(info: object) -> JsonObject | None:
    """Copy the ledger scale from Assets, independent of display and order precision."""
    if not isinstance(info, dict) or info.get("aclass") != "currency":
        return None
    name = info.get("altname")
    decimals = info.get("decimals")
    if (
        not _code(name)
        or not isinstance(decimals, (str, int))
        or not re.fullmatch(r"[0-9]{1,2}", str(decimals))
        or int(decimals) > 62
    ):
        return None
    return {"aclass": info["aclass"], "altname": name, "decimals": decimals}


def _assets(currencies: Mapping[object, object]) -> tuple[JsonObject, dict[str, str]] | None:
    """Index Assets by Kraken ID and retain its observed CCXT code for cross-checks."""
    assets: JsonObject = {}
    codes: dict[str, str] = {}
    for code, currency in currencies.items():
        if not _code(code) or not isinstance(currency, dict) or currency.get("code") != code:
            continue
        raw = currency.get("id")
        if not _code(raw):
            continue
        if raw in codes:
            return None
        codes[raw] = code
        row = _asset(currency.get("info"))
        if row is not None:
            assets[raw] = row
    if not assets:
        return None
    ordered = dict(sorted(assets.items()))
    return ordered, {raw: codes[raw] for raw in ordered}


def _balance_codes(public: object, codes: Mapping[str, str]) -> dict[str, str] | None:
    """Require the same code as CCXT's BalanceEx parser for every listed currency.

    On a cache miss CCXT can construct a ticker from the raw ID. Require both
    indexes to agree first. A collision cannot pass because each expected code
    was a distinct key in the forward index.
    """
    by_id = getattr(public, "currencies_by_id", None)
    normalize = getattr(public, "safe_currency_code", None)
    if not isinstance(by_id, dict) or not callable(normalize):
        return None
    normalized: dict[str, str] = {}
    for raw, expected in codes.items():
        reverse = by_id.get(raw)
        if (
            not isinstance(reverse, dict)
            or reverse.get("id") != raw
            or reverse.get("code") != expected
            or not _BALANCE_CODE.fullmatch(raw)
            or not _BALANCE_CODE.fullmatch(expected)
            or expected in _BALANCE_METADATA
        ):
            return None
        code = normalize(raw)
        if not _code(code) or code != expected:
            return None
        normalized[raw] = code
    return normalized


def _pair(
    market: object, native: str, rest: str, symbol: str, codes: Mapping[str, str]
) -> JsonObject | None:
    """Cross-check a real spot market against its aliases and both raw currency IDs."""
    if (
        not isinstance(market, dict)
        or market.get("id") != rest
        or market.get("symbol") != symbol
        or market.get("type") != "spot"
        or market.get("spot") is not True
        or market.get("contract") is not False
        or ":" in rest
    ):
        return None
    info = market.get("info")
    if (
        not isinstance(info, dict)
        or info.get("aclass_base") != "currency"
        or info.get("aclass_quote") != "currency"
    ):
        return None
    base, quote = info.get("base"), info.get("quote")
    if not _code(base) or not _code(quote) or base not in codes or quote not in codes:
        return None
    if (
        market.get("base") != codes[base]
        or market.get("quote") != codes[quote]
        or symbol != f"{codes[base]}/{codes[quote]}"
        or native != make_native_symbol(codes[base], codes[quote])
    ):
        return None
    return {
        "rest_id": rest,
        **{key: info[key] for key in ("aclass_base", "base", "aclass_quote", "quote")},
    }


def _pairs(markets: Mapping[str, object], codes: Mapping[str, str]) -> JsonObject:
    """Require agreement in both directions for Kraken's REST and CCXT aliases."""
    mapper = SymbolMapperService.get_instance()
    forward, reverse = mapper.forward, mapper.reverse
    classes = mapper.kraken_asset_classes
    pairs: JsonObject = {}
    for native, rest in sorted(forward.get(_REST, {}).items()):
        symbol = forward.get(_CCXT, {}).get(native)
        if (
            not _code(rest)
            or not _code(symbol)
            or classes.get(native) != "currency"
            or reverse.get(_REST, {}).get(rest) != native
            or reverse.get(_CCXT, {}).get(symbol) != native
        ):
            continue
        row = _pair(markets.get(symbol), native, rest, symbol, codes)
        if row is not None:
            pairs[native] = row
    return pairs


def margin_cash_asset_catalog(client: KrakenExchangeClient) -> MarginCashAssetCatalog | None:
    """Take a deterministic copy of the loaded Kraken asset and pair metadata.

    Args:
        client: Executor's connected spot client. The first alias lookup can read
            the database synchronously, so async callers should use a worker thread.

    Returns:
        Raw rows for cash comparison, or None without a usable catalog.
    """
    public = client.get_ccxt_client()
    currencies = getattr(public, "currencies", None)
    markets = getattr(public, "markets", None)
    if (
        getattr(public, "id", None) != "kraken"
        or not isinstance(currencies, dict)
        or not isinstance(markets, dict)
    ):
        return None
    listing = _assets(currencies)
    if listing is None:
        return None
    assets, aliases = listing
    codes = _balance_codes(public, aliases)
    if codes is None:
        return None
    pairs = _pairs(markets, codes)
    if not pairs:
        return None
    return MarginCashAssetCatalog(
        native_assets=assets, native_pairs=pairs, normalized_currency_codes=codes
    )
