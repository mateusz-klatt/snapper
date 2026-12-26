"""Guard live strategies against opening or increasing positions on late candles.

Live strategies still buffer late candles and run ``on_candle``, using the
arrival timestamp captured before the callback so slow callbacks never make an
on-time bar appear late. On a late live bar (including bars with unrecognized
timeframe widths or naive ``open_at`` timestamps, which fail closed):

- Flat (``strength=0.0``) closing targets always pass through unchanged.
- When the present position is known and the standing target is not already
  flat, targets that strictly reduce exposure pass through unchanged, repeats
  of the already-held position are suppressed silently without false alerts,
  position increases are dropped, and opposite-side flips are cut to flat so
  the old position closes while the new entry is suppressed. Once the standing
  target is flat, every non-flat signal is treated as a re-entry and blocked.
- When the present position is unknown, a signal opposite the last standing
  target is cut to flat, a smaller same-side target passes through as a partial
  exit, repeats of the exact standing target are suppressed silently, and other
  non-flat targets are dropped (including when no standing target exists).

Paper mode and replay/backtest candles remain completely untouched.
"""

import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from snapper.core.types import TradeSideEnum
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.models import StrategySignal

logger = logging.getLogger(__name__)

DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE: Final[timedelta] = timedelta(minutes=5)
"""Default longest delay after window close that still admits a live entry."""

POSITION_READ_TIMEOUT_SECONDS: Final[float] = 1.0
"""Upper bound on reading wallet positions when evaluating a late live signal."""

_MAX_AGE_OPTION: Final[str] = "max_live_entry_candle_age_seconds"
_EPSILON: Final[float] = 1e-12


@dataclass(frozen=True, slots=True)
class LateCandleContext:
    """Inputs required to classify signals emitted on a candidate live candle.

    Attributes:
        candle: Incoming candle frame.
        now: Arrival UTC timestamp captured before running ``on_candle``.
        is_live_mode: True when the strategy trades on a live exchange.
        present_positions: Current signed base-asset position per instrument,
            or ``None`` for instruments whose position could not be read.
        standing_targets: Last emitted non-reassertion target per instrument.
    """

    candle: CandleData
    now: datetime
    is_live_mode: bool
    present_positions: Mapping[str, float | None]
    standing_targets: Mapping[str, StrategySignal]


@dataclass(frozen=True, slots=True)
class LateCandleDecision:
    """Filtered signals and skipped-entry metadata for one candle evaluation.

    Attributes:
        signals: Signals safe to emit (closes, reductions, or flattened flips).
        skipped_instruments: Instruments whose opening or increasing half was
            blocked on a late live candle.
        age: Elapsed duration after candle window close, or ``None`` when the
            close age could not be verified.
    """

    signals: list[StrategySignal]
    skipped_instruments: tuple[str, ...]
    age: timedelta | None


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
        now: Arrival UTC timestamp.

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
    return math.isclose(signal.strength, 0.0, abs_tol=_EPSILON)


def signed_signal_target(signal: StrategySignal) -> float:
    """Return the signed target units expressed by ``signal``.

    Args:
        signal: Strategy target signal.

    Returns:
        ``0.0`` when flat, ``+strength`` for ``BUY``, and ``-strength`` for ``SELL``.
    """
    if is_flat_signal(signal):
        return 0.0
    return signal.strength if signal.side == TradeSideEnum.BUY else -signal.strength


def _flatten_flip_signal(signal: StrategySignal) -> StrategySignal:
    """Cut an opposite-side flip signal to a flat closing target."""
    return StrategySignal(
        instrument=signal.instrument,
        side=TradeSideEnum.BUY,
        strength=0.0,
        reason=f"{signal.reason} (late-candle flip flattened)",
        price=signal.price,
        timestamp=signal.timestamp,
    )


def _decide_with_known_position(
    signal: StrategySignal,
    target: float,
    position: float,
    standing: StrategySignal | None,
) -> tuple[StrategySignal | None, bool]:
    """Classify a non-flat ``signal`` against a known signed ``position``."""
    if abs(position) <= _EPSILON or (standing is not None and is_flat_signal(standing)):
        return None, True
    if position * target < 0.0:
        return _flatten_flip_signal(signal), True
    if math.isclose(target, position, abs_tol=_EPSILON):
        return None, False
    if abs(target) < abs(position) - _EPSILON:
        return signal, False
    return None, True


def _decide_with_unknown_position(
    signal: StrategySignal,
    target: float,
    standing: StrategySignal | None,
) -> tuple[StrategySignal | None, bool]:
    """Classify a non-flat ``signal`` when the present position could not be read."""
    previous = signed_signal_target(standing) if standing is not None else 0.0
    if previous * target < 0.0:
        return _flatten_flip_signal(signal), True
    if abs(previous) > _EPSILON and math.isclose(target, previous, abs_tol=_EPSILON):
        return None, False
    if previous * target > 0.0 and abs(target) < abs(previous) - _EPSILON:
        return signal, False
    return None, True


def format_late_entry_reason(
    candle: CandleData,
    age: timedelta | None,
    limit: timedelta,
    instruments: tuple[str, ...],
) -> str:
    """Format a human-readable warning reason for a skipped late-candle entry.

    Args:
        candle: Decoded candle frame that triggered the skip.
        age: Elapsed time since the candle window closed, or ``None`` if unverified.
        limit: Configured maximum candle close age for live entries.
        instruments: Output instruments whose live entry or increase was skipped.

    Returns:
        Formatted summary string suitable for logs and operator notices.
    """
    target = f" for {', '.join(instruments)}" if instruments else ""
    age_text = (
        f"closed {age.total_seconds():.0f} s ago" if age is not None else "unverified close age"
    )
    return (
        f"skipped live entry{target} on {candle.instrument} {candle.timeframe} bar "
        f"{candle.open_at.isoformat()} ({age_text}, limit {limit.total_seconds():.0f} s)"
    )


class LateCandleEntryGuard:
    """Filter live opening/increasing signals on late candles while preserving reductions."""

    def __init__(self, strategy_name: str, max_age: timedelta) -> None:
        """Initialize the guard for one strategy instance.

        Args:
            strategy_name: Strategy instance name for log messages.
            max_age: Maximum age past candle close allowed for live entries.
        """
        self._strategy_name = strategy_name
        self._max_age = max_age

    @property
    def max_age(self) -> timedelta:
        """Return the configured maximum candle close age.

        Returns:
            Maximum elapsed age past candle close allowed for live entries.
        """
        return self._max_age

    def is_late_live_candle(
        self,
        *,
        is_live_mode: bool,
        candle: CandleData,
        now: datetime,
    ) -> tuple[bool, timedelta | None]:
        """Evaluate whether ``candle`` must block new live entries.

        Unknown timeframe widths and naive ``open_at`` values fail closed on
        live candles by returning ``(True, None)``.

        Args:
            is_live_mode: True when the strategy trades on a live exchange.
            candle: Decoded candle frame.
            now: Arrival UTC timestamp captured before ``on_candle``.

        Returns:
            ``(True, age_or_none)`` when live entries must be blocked, else
            ``(False, age)``.
        """
        if not is_live_mode or candle.origin != "live":
            return False, timedelta()
        age = candle_close_age(candle, now)
        if age is None:
            return True, None
        if age <= self._max_age:
            return False, age
        return True, age

    def evaluate(
        self,
        signals: list[StrategySignal],
        context: LateCandleContext,
    ) -> LateCandleDecision:
        """Filter ``signals`` against ``context`` on a candidate late live candle.

        Args:
            signals: Normalized strategy signals produced for ``context.candle``.
            context: Arrival time, mode, present positions, and standing targets.

        Returns:
            Safe signals to emit, skipped-entry instruments, and measured age.
        """
        if not signals or all(is_flat_signal(sig) for sig in signals):
            return LateCandleDecision(list(signals), (), timedelta())
        late, age = self.is_late_live_candle(
            is_live_mode=context.is_live_mode,
            candle=context.candle,
            now=context.now,
        )
        if not late:
            return LateCandleDecision(list(signals), (), age)
        kept: list[StrategySignal] = []
        skipped_list: list[str] = []
        for signal in signals:
            if is_flat_signal(signal):
                kept.append(signal)
                continue
            target = signed_signal_target(signal)
            position = context.present_positions.get(signal.instrument)
            standing = context.standing_targets.get(signal.instrument)
            if position is not None:
                emitted, skipped = _decide_with_known_position(signal, target, position, standing)
            else:
                emitted, skipped = _decide_with_unknown_position(signal, target, standing)
            if emitted is not None:
                kept.append(emitted)
            if skipped:
                skipped_list.append(signal.instrument)
        if len(signals) > 1 and skipped_list:
            kept = [sig for sig in kept if is_flat_signal(sig)]
        skipped_instruments = tuple(dict.fromkeys(skipped_list))
        if skipped_instruments:
            reason = format_late_entry_reason(
                context.candle,
                age,
                self._max_age,
                skipped_instruments,
            )
            logger.warning(f"Strategy {self._strategy_name}: {reason}")
        return LateCandleDecision(kept, skipped_instruments, age)
