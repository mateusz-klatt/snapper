"""Validation and legacy-writer interlocks for exact candle seal scopes."""

import json
from collections.abc import Iterable
from typing import Protocol

from snapper.core.types import ExchangeEnum
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES

CANDLE_EXACT_SEAL_SETTING_KEY: str = "candle_exact_seal_scopes"

_KNOWN_EXCHANGES: frozenset[str] = frozenset(exchange.value for exchange in ExchangeEnum)


class ActiveSettingReader(Protocol):
    """Repository capability required for a fresh exact-scope safety read."""

    async def get_active_setting_value(self, key: str) -> tuple[str, bool] | None:
        """Return one raw active setting value and its encryption marker."""
        ...


def _setting_object(configured: object) -> dict[object, object]:
    """Decode one setting value and require an exchange-keyed object."""
    if isinstance(configured, str):
        try:
            configured = json.loads(configured)
        except json.JSONDecodeError as exc:
            raise ValueError("setting is not valid JSON") from exc
    if not isinstance(configured, dict):
        raise ValueError("setting must be an exchange-keyed object")
    return configured


def _explicit_name(value: object, kind: str) -> str:
    """Return one explicit non-wildcard scope component."""
    if not isinstance(value, str) or not value or value == "*":
        raise ValueError(f"{kind} must be an explicit non-empty string")
    return value


def _scope_timeframes(configured: object, scope: str) -> tuple[str, ...]:
    """Validate one scope's non-empty supported timeframe list."""
    if not isinstance(configured, list) or not configured:
        raise ValueError(f"scope {scope} must contain timeframes")
    resolved: list[str] = []
    for value in configured:
        timeframe = _explicit_name(value, "timeframe")
        if timeframe not in SUPPORTED_SYNTHESIS_TIMEFRAMES:
            raise ValueError(f"unsupported exact candle timeframe: {timeframe}")
        resolved.append(timeframe)
    return tuple(resolved)


def parse_candle_exact_seal_scopes(configured: object) -> frozenset[tuple[str, str, str]]:
    """Validate and flatten exchange/symbol/timeframe exact scopes.

    Args:
        configured: Parsed setting object or its raw JSON representation.

    Returns:
        Explicit exact scope triples. An empty object is the default-off value.

    Raises:
        ValueError: If a present value is malformed, empty, wildcarded, or names
            an unsupported synthesis timeframe.
    """
    resolved: set[tuple[str, str, str]] = set()
    for exchange_value, symbols in _setting_object(configured).items():
        exchange = _explicit_name(exchange_value, "exchange key")
        if exchange not in _KNOWN_EXCHANGES:
            raise ValueError(f"unknown exact candle exchange: {exchange}")
        if not isinstance(symbols, dict) or not symbols:
            raise ValueError(f"exchange {exchange} must contain explicit symbol scopes")
        for symbol_value, timeframes in symbols.items():
            symbol = _explicit_name(symbol_value, "symbol key")
            for timeframe in _scope_timeframes(timeframes, f"{exchange}/{symbol}"):
                resolved.add((exchange, symbol, timeframe))
    return frozenset(resolved)


async def load_candle_exact_seal_scopes(
    reader: ActiveSettingReader,
) -> frozenset[tuple[str, str, str]]:
    """Read the active exact scope setting and fail closed on invalid state.

    Args:
        reader: Repository-like active-setting reader.

    Returns:
        Valid explicit exact scope triples, or empty when the key is absent.

    Raises:
        RuntimeError: If a present active value cannot safely define scopes.
    """
    stored = await reader.get_active_setting_value(CANDLE_EXACT_SEAL_SETTING_KEY)
    if stored is None:
        return frozenset()
    raw_value, is_encrypted = stored
    if is_encrypted:
        raise RuntimeError("exact candle scope setting is unexpectedly encrypted")
    try:
        return parse_candle_exact_seal_scopes(raw_value)
    except ValueError as exc:
        raise RuntimeError(f"invalid exact candle scope setting: {exc}") from exc


def refuse_legacy_backfill_overlap(
    exact_scopes: frozenset[tuple[str, str, str]],
    exchange: str,
    symbol: str,
    timeframes: Iterable[str],
) -> None:
    """Raise before a legacy backfill can write an opted-in exact scope.

    Args:
        exact_scopes: Fresh configured exact scope triples.
        exchange: Backfill source exchange.
        symbol: Backfill native symbol.
        timeframes: Higher timeframes the legacy writer would produce.

    Raises:
        RuntimeError: If at least one requested timeframe overlaps exact scope.
    """
    overlap = sorted(
        timeframe for timeframe in timeframes if (exchange, symbol, timeframe) in exact_scopes
    )
    if overlap:
        raise RuntimeError(
            f"legacy synthesized-candle backfill refuses exact scope overlap: "
            f"exchange={exchange} symbol={symbol} timeframes={overlap}"
        )
