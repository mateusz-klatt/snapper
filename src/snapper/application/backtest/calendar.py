"""Candle durations and equity-session annualization for backtests."""

import calendar
import re
from datetime import date
from datetime import datetime
from datetime import timedelta
from math import ceil

from snapper.core.market_hours import US_EQUITY_FULL_CLOSURES
from snapper.core.market_hours import is_us_equity_market_closed

_SECONDS_PER_DAY = 86_400
_DAYS_PER_YEAR = 365
_US_EQUITY_SESSION_SECONDS = 390 * 60
_DEFAULT_US_EQUITY_SESSIONS = 252
_CALENDAR_YEARS = frozenset(day.year for day in US_EQUITY_FULL_CLOSURES)
_SECONDS_PER_UNIT = {"m": 60, "h": 3_600, "d": _SECONDS_PER_DAY, "w": 7 * _SECONDS_PER_DAY}


def parse_timeframe(timeframe: str) -> tuple[int, str]:
    """Parse a positive candle interval, including calendar months.

    Args:
        timeframe: Candle interval such as ``1h`` or ``1M``.

    Returns:
        The interval multiplier and unit.

    Raises:
        ValueError: If the interval cannot be parsed.
    """
    match = re.fullmatch(r"([1-9][0-9]*)([mhdwM])", timeframe)
    if match is None:
        raise ValueError(f"unsupported backtest timeframe: {timeframe!r}")
    return int(match[1]), match[2]


def candle_close_time(open_at: datetime, interval: tuple[int, str]) -> datetime:
    """Find when a candle's OHLC data is available for the next order.

    Args:
        open_at: Opening time of the observed candle.
        interval: Parsed candle interval multiplier and unit.

    Returns:
        The close boundary for that candle.
    """
    count, unit = interval
    if unit == "M":
        year, month = divmod(open_at.year * 12 + open_at.month - 1 + count, 12)
        day = min(open_at.day, calendar.monthrange(year, month + 1)[1])
        return open_at.replace(year=year, month=month + 1, day=day)
    return open_at + timedelta(seconds=count * _SECONDS_PER_UNIT[unit])


def _us_equity_sessions(year: int) -> int:
    """Count regular sessions in years covered by the repository holiday calendar."""
    if year not in _CALENDAR_YEARS:
        return _DEFAULT_US_EQUITY_SESSIONS
    start = date(year, 1, 1)
    return sum(
        not is_us_equity_market_closed(start + timedelta(days=offset))
        for offset in range(365 + calendar.isleap(year))
    )


def periods_per_year(timeframe: str, equity_year: int | None = None) -> float:
    """Return annual candle periods for continuous or US regular-session markets.

    Args:
        timeframe: Candle interval (for example 15m, 4h, 1d, 1w, or 1M).
        equity_year: US equity calendar year, or None for a continuous market.

    Returns:
        Expected periods per year. Intraday equities count the final
        partial bar as a whole bar, and weekly and monthly bars follow
        the calendar cadence.
    """
    count, unit = parse_timeframe(timeframe)
    if unit == "M":
        return 12 / count
    seconds = count * _SECONDS_PER_UNIT[unit]
    if equity_year is None or unit == "w":
        return _DAYS_PER_YEAR * _SECONDS_PER_DAY / seconds
    sessions = _us_equity_sessions(equity_year)
    if unit == "d":
        return sessions / count
    return float(sessions * ceil(_US_EQUITY_SESSION_SECONDS / seconds))
