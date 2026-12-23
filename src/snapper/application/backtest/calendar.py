"""Candle durations and equity-session annualization for backtests."""

import calendar
import re
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from math import ceil
from statistics import fmean
from zoneinfo import ZoneInfo

from snapper.core.market_hours import US_EQUITY_FULL_CLOSURES
from snapper.core.market_hours import is_us_equity_market_closed

_SECONDS_PER_DAY = 86_400
_DAYS_PER_YEAR = 365
_NEW_YORK = ZoneInfo("America/New_York")
_US_EQUITY_OPEN = time(9, 30)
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


def _us_equity_session_bars(opening: datetime, seconds: int) -> int:
    """Count the candles that one regular session touches, whole or in part.

    Candles start at fixed UTC times, but New York changes its clocks. A session
    therefore touches two 4h candles in summer and three in winter.
    """
    first = int(opening.timestamp())
    return ceil((first + _US_EQUITY_SESSION_SECONDS) / seconds) - first // seconds


def _mean_us_equity_session_bars(run: tuple[datetime, datetime], seconds: int) -> float:
    """Average the candles per session over the sessions that open during a run.

    A run without a session has no equity candles to annualize. Its days count as
    sessions then, so that the factor stays positive.
    """
    start, end = (moment.astimezone(_NEW_YORK) for moment in run)
    openings = [
        datetime.combine(start.date() + timedelta(days=offset), _US_EQUITY_OPEN, _NEW_YORK)
        for offset in range((end.date() - start.date()).days + 1)
    ]
    sessions = [
        opening
        for opening in openings
        if start <= opening < end and not is_us_equity_market_closed(opening.date())
    ]
    return fmean(_us_equity_session_bars(opening, seconds) for opening in sessions or openings)


def periods_per_year(timeframe: str, equity_run: tuple[datetime, datetime] | None = None) -> float:
    """Return annual candle periods for continuous or US regular-session markets.

    Args:
        timeframe: Candle interval (for example 15m, 4h, 1d, 1w, or 1M).
        equity_run: Start and end of a run on US equities, or None for a
            continuous market.

    Returns:
        Expected periods per year. Equities use the session count of the start
        year. Intraday candles are counted as they lie in the sessions of the
        run, a partial one as a whole candle. Weekly and monthly bars follow
        the calendar cadence.
    """
    count, unit = parse_timeframe(timeframe)
    if unit == "M":
        return 12 / count
    seconds = count * _SECONDS_PER_UNIT[unit]
    if equity_run is None or unit == "w":
        return _DAYS_PER_YEAR * _SECONDS_PER_DAY / seconds
    sessions = _us_equity_sessions(equity_run[0].year)
    if unit == "d":
        return sessions / count
    return sessions * _mean_us_equity_session_bars(equity_run, seconds)
