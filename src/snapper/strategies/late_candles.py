"""Guard live strategies against opening positions on late candles.

Live strategies may still buffer late candles and emit flat (``strength=0.0``)
closing targets unconditionally, while non-flat opening or position-bearing
targets on late live candles are suppressed, logged, and surfaced through the
strategy heartbeat under ``DEGRADED_LATE_CANDLE_ENTRY_SKIPPED`` so the
``critical_system_error`` notification rule alerts operators. Paper mode,
paper inputs, and replay/backtest candles remain untouched.
"""

import logging
import math
import time
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.models import StrategySignal

logger = logging.getLogger(__name__)

DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE: Final[timedelta] = timedelta(minutes=5)
"""Default longest delay after window close that still admits a live entry."""

LATE_ENTRY_REPORT_SECONDS: Final[float] = 300.0
"""Monotonic fallback bound for reporting a skipped live entry in heartbeats."""

_REPORTS_BEFORE_CLEARING: Final[int] = 4
"""Published warning heartbeats required to satisfy the 3-beat alert gate with one drop margin."""

_MAX_AGE_OPTION: Final[str] = "max_live_entry_candle_age_seconds"


def resolve_live_entry_candle_max_age(
    params: Mapping[str, object] | None,
    default: timedelta = DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE,
) -> timedelta:
    """Resolve the per-strategy maximum candle close age for live entries.

    Args:
        params: Strategy configuration parameters mapping.
        default: Class-level default maximum age when unconfigured.

    Returns:
        Validated positive maximum candle age after window close.

    Raises:
        ValueError: When ``max_live_entry_candle_age_seconds`` is boolean,
            non-numeric, non-finite, or not strictly positive.
    """
    raw = (params or {}).get(_MAX_AGE_OPTION)
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        raise ValueError(f"{_MAX_AGE_OPTION} must be a positive finite number")
    value = float(raw)
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{_MAX_AGE_OPTION} must be a positive finite number")
    return timedelta(seconds=value)


def candle_close_age(candle: CandleData, now: datetime) -> timedelta | None:
    """Compute elapsed time since ``candle``'s window closed.

    Args:
        candle: Incoming candle frame.
        now: Current UTC evaluation timestamp.

    Returns:
        Elapsed duration past ``open_at + timeframe``, or ``None`` when the
        timeframe width is unknown or ``open_at`` lacks timezone awareness.
    """
    width_s = window_seconds(candle.timeframe)
    if width_s <= 0 or candle.open_at.utcoffset() is None:
        return None
    window_end = candle.open_at.astimezone(UTC) + timedelta(seconds=width_s)
    return now - window_end


def is_flat_signal(signal: StrategySignal) -> bool:
    """Return whether ``signal`` expresses a flat (closing) target.

    Args:
        signal: Candidate strategy signal.

    Returns:
        True when ``signal.strength`` is zero within floating-point tolerance.
    """
    return math.isclose(signal.strength, 0.0, abs_tol=1e-12)


class LateCandleEntryGuard:
    """Filter live non-flat signals on late candles and track heartbeat alert state."""

    def __init__(self, strategy_name: str, max_age: timedelta) -> None:
        """Initialize the guard without an active skipped-entry episode.

        Args:
            strategy_name: Strategy instance name for log messages.
            max_age: Maximum age past candle close allowed for live entries.
        """
        self._strategy_name = strategy_name
        self._max_age = max_age
        self._reason: str | None = None
        self._reports = 0
        self._recorded_at = 0.0

    @property
    def active_reason(self) -> str | None:
        """Return the active skipped-entry description for strategy heartbeats.

        Returns:
            Human-readable skip description while fewer than
            ``_REPORTS_BEFORE_CLEARING`` warning heartbeats have been published
            and ``LATE_ENTRY_REPORT_SECONDS`` has not elapsed, else ``None``.
        """
        if self._reason is None:
            return None
        if time.monotonic() - self._recorded_at >= LATE_ENTRY_REPORT_SECONDS:
            self.clear()
            return None
        return self._reason

    def clear(self) -> None:
        """Clear any active skipped-entry degradation state."""
        self._reason = None
        self._reports = 0
        self._recorded_at = 0.0

    def mark_reported(self) -> None:
        """Credit one published heartbeat carrying ``late_candle_entry_skipped``."""
        if self._reason is None:
            return
        self._reports += 1
        if self._reports >= _REPORTS_BEFORE_CLEARING:
            self.clear()

    def record_skip(
        self,
        candle: CandleData,
        age: timedelta,
        *,
        limit: timedelta | None = None,
        instruments: tuple[str, ...] = (),
    ) -> str:
        """Record a skipped live entry so subsequent heartbeats alert operators.

        Args:
            candle: Late candle that triggered the skipped entry.
            age: Elapsed duration since the candle window closed.
            limit: Effective maximum age applied to the decision.
            instruments: Target instruments whose entries were skipped.

        Returns:
            Formatted reason stored for heartbeat reporting.
        """
        effective_limit = self._max_age if limit is None else limit
        target = f" for {', '.join(instruments)}" if instruments else ""
        reason = (
            f"skipped live entry{target} on {candle.instrument} {candle.timeframe} bar "
            f"{candle.open_at.isoformat()} "
            f"(closed {age.total_seconds():.0f} s ago, limit {effective_limit.total_seconds():.0f} s)"
        )
        self._reason = reason
        self._reports = 0
        self._recorded_at = time.monotonic()
        return reason

    def is_late_live_candle(
        self,
        *,
        is_live_mode: bool,
        candle: CandleData,
        now: datetime,
    ) -> tuple[bool, timedelta]:
        """Evaluate whether ``candle`` is an overdue live bar for entry decisions.

        Args:
            is_live_mode: True only when the strategy trades on a live venue
                without paper/replay inputs.
            candle: Decoded candle frame.
            now: Current UTC evaluation timestamp.

        Returns:
            ``(True, age)`` when live entries must be refused, else
            ``(False, timedelta())``.
        """
        if not is_live_mode or candle.origin != "live":
            return False, timedelta()
        age = candle_close_age(candle, now)
        if age is None or age <= self._max_age:
            return False, timedelta()
        return True, age

    def filter_signals(
        self,
        signals: list[StrategySignal],
        *,
        is_live_mode: bool,
        candle: CandleData,
        now: datetime,
    ) -> list[StrategySignal]:
        """Keep flat exits unconditionally while suppressing non-flat entries on late live bars.

        Args:
            signals: Normalized strategy signals produced for ``candle``.
            is_live_mode: True when the strategy runs on a live exchange with
                live inputs.
            candle: Decoded candle frame.
            now: Current UTC evaluation timestamp.

        Returns:
            Unchanged signals when on time or non-live; only flat closing
            signals when ``candle`` is late in live mode.
        """
        if not signals:
            return signals
        late, age = self.is_late_live_candle(is_live_mode=is_live_mode, candle=candle, now=now)
        if not late:
            return signals
        kept = [sig for sig in signals if is_flat_signal(sig)]
        skipped = tuple(dict.fromkeys(sig.instrument for sig in signals if not is_flat_signal(sig)))
        if not skipped:
            return kept
        reason = self.record_skip(candle, age, instruments=skipped)
        logger.warning(f"Strategy {self._strategy_name}: {reason}")
        return kept
