"""Validate closed Kraken Futures Charts 1m candles without inventing missing statistics."""

import math
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime

from snapper.infrastructure.exchanges.kraken_closed_candles import ClosedCandleRequest

_MAX_CHART_CANDLES = 2000
_MINUTE_MS = 60_000


@dataclass(frozen=True, slots=True)
class FuturesClosedCandle:
    """One validated closed 1m bar from the Kraken Futures Charts trade series.

    Kraken Futures Charts reports OHLCV on the minute grid and omits VWAP and
    trade count. A zero-volume minute factually had zero trades; any positive
    volume minute keeps ``trades=None`` and ``vwap=None`` rather than
    fabricating missing statistics.
    """

    symbol: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    interval_begin: datetime
    vwap: float | None = None
    trades: int | None = None
    interval: int = 60
    complete: bool = True


def _finite_number(value: object) -> float:
    """Parse a finite real number while rejecting booleans and non-numeric inputs."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError("Invalid Kraken Futures OHLC numeric field")
    try:
        result = float(value)
    except (ValueError, OverflowError) as error:
        raise ValueError("Invalid Kraken Futures OHLC numeric field") from error
    if not math.isfinite(result):
        raise ValueError("Non-finite Kraken Futures OHLC numeric field")
    return result


def _open_time(raw_time: object) -> datetime:
    """Validate an exact UTC whole-minute epoch-millisecond timestamp."""
    if type(raw_time) is not int or raw_time < 0 or raw_time % _MINUTE_MS:
        raise ValueError("Invalid Kraken Futures OHLC minute timestamp")
    try:
        return datetime.fromtimestamp(raw_time // 1000, UTC)
    except (ValueError, OverflowError, OSError) as error:
        raise ValueError("Invalid Kraken Futures OHLC minute timestamp") from error


def _parse_candle(row: object, symbol: str) -> FuturesClosedCandle:
    """Validate one Kraken Futures Charts candle object."""
    if not isinstance(row, dict):
        raise ValueError("Kraken Futures OHLC entry must be an object")
    required = ("time", "open", "high", "low", "close", "volume")
    if any(field not in row for field in required):
        raise ValueError("Kraken Futures OHLC entry is missing required fields")
    open_at = _open_time(row["time"])
    opening = _finite_number(row["open"])
    high = _finite_number(row["high"])
    low = _finite_number(row["low"])
    close = _finite_number(row["close"])
    volume = _finite_number(row["volume"])
    if low <= 0 or low > min(opening, close) or high < max(opening, close, low):
        raise ValueError("Invalid Kraken Futures OHLC price bounds")
    if volume < 0:
        raise ValueError("Invalid Kraken Futures OHLC volume")
    return FuturesClosedCandle(
        symbol=symbol,
        open=opening,
        high=high,
        low=low,
        close=close,
        volume=volume,
        interval_begin=open_at,
        vwap=None,
        trades=0 if volume == 0.0 else None,
    )


def parse_kraken_futures_closed_candles(
    payload: object, request: ClosedCandleRequest
) -> list[FuturesClosedCandle]:
    """Return bounded, closed Kraken Futures 1m candles inside ``[start, end)``.

    Args:
        payload: Untrusted response dict from ``chartsGetPriceTypeSymbolInterval``.
        request: Frozen product identity, UTC minute window and acquisition clock.

    Returns:
        Strictly ascending closed 1m candles inside ``[request.start, request.end)``.

    Raises:
        ValueError: When the envelope, ordering, timestamp alignment or OHLCV
            geometry is invalid or exceeds the bounded contract.
    """
    if not isinstance(payload, dict) or payload.get("error"):
        raise ValueError("Kraken Futures OHLC request failed or returned an invalid envelope")
    rows = payload.get("candles")
    if not isinstance(rows, list) or len(rows) > _MAX_CHART_CANDLES:
        raise ValueError("Kraken Futures OHLC response exceeds its bounded native contract")
    candles = [_parse_candle(row, request.symbol) for row in rows]
    if any(
        left.interval_begin >= right.interval_begin
        for left, right in zip(candles, candles[1:], strict=False)
    ):
        raise ValueError("Kraken Futures OHLC response contains duplicate or unordered minutes")
    return [candle for candle in candles if request.start <= candle.interval_begin < request.end]
