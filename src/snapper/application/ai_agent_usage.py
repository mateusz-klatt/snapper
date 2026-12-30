"""Build the AI review and research subscription overview from verified readings."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from itertools import pairwise

from snapper.api.schemas.ai_agent_usage import AiAgentUsageAgentStatus
from snapper.api.schemas.ai_agent_usage import AiAgentUsageHint
from snapper.api.schemas.ai_agent_usage import AiAgentUsageOverview
from snapper.api.schemas.ai_agent_usage import AiAgentUsagePoolStatus
from snapper.api.schemas.ai_agent_usage import AiAgentUsageReading
from snapper.api.schemas.ai_agent_usage import AiAgentUsageWindowReading
from snapper.api.schemas.ai_agent_usage import AiAgentUsageWindowStatus

_FRESHNESS = timedelta(minutes=30)
_FORECAST_HISTORY = timedelta(days=2)
_DEFAULT_WINDOW_MINUTES = (300, 10_080)
type _PoolKey = tuple[str, str, str | None]


@dataclass(frozen=True)
class _Sample:
    """One usage window observed at a known instant."""

    observed_at: datetime
    window: AiAgentUsageWindowReading


def _pool_key(reading: AiAgentUsageReading) -> _PoolKey:
    """Identify a subscription pool without conflating different providers or limits."""
    return reading.provider, reading.limit_id, reading.pool_id


def _window_samples(
    readings: Sequence[AiAgentUsageReading],
) -> dict[int, list[_Sample]]:
    """Collect chronological samples with at most one observation per instant and duration."""
    by_duration: dict[int, dict[datetime, _Sample]] = {}
    for reading in readings:
        for window in reading.windows:
            by_duration.setdefault(window.duration_minutes, {})[reading.observed_at] = _Sample(
                reading.observed_at, window
            )
    return {duration: list(samples.values()) for duration, samples in by_duration.items()}


def _usage_rate(samples: Sequence[_Sample]) -> float | None:
    """Estimate percent per second from observed increases within each reset window."""
    if len(samples) < 2 or samples[-1].observed_at - samples[0].observed_at < _FORECAST_HISTORY:
        return None

    measured_seconds = 0.0
    used_percent = 0.0
    for previous, current in pairwise(samples):
        if previous.window.resets_at != current.window.resets_at:
            continue
        increase = current.window.used_percent - previous.window.used_percent
        if increase < 0:
            continue
        measured_seconds += (current.observed_at - previous.observed_at).total_seconds()
        used_percent += increase
    return used_percent / measured_seconds if measured_seconds > 0 else None


def _forecast(sample: _Sample, history: Sequence[_Sample]) -> float | None:
    """Project usage at reset using valid observations available at the sample's timestamp."""
    eligible = [
        item
        for item in history
        if item.observed_at <= sample.observed_at and item.observed_at < item.window.resets_at
    ]
    rate = _usage_rate(eligible)
    if rate is None:
        return None
    remaining_seconds = (sample.window.resets_at - sample.observed_at).total_seconds()
    return min(100.0, sample.window.used_percent + rate * remaining_seconds)


def _unknown_window(duration: int, observed_at: datetime | None = None) -> AiAgentUsageWindowStatus:
    """Represent unavailable capacity without treating it as unused quota."""
    return AiAgentUsageWindowStatus(
        duration_minutes=duration,
        status="unknown",
        used_percent=None,
        free_percent=None,
        resets_at=None,
        observed_at=observed_at,
        forecast_used_percent=None,
    )


def _window_status(
    duration: int,
    sample: _Sample | None,
    history: Sequence[_Sample],
    now: datetime,
) -> AiAgentUsageWindowStatus:
    """Show an explicit unknown when a window is absent, stale, or awaiting a reset reading."""
    if sample is None:
        return _unknown_window(duration)
    if now - sample.observed_at > _FRESHNESS or now >= sample.window.resets_at:
        return _unknown_window(duration, sample.observed_at)
    return AiAgentUsageWindowStatus(
        duration_minutes=duration,
        status="known",
        used_percent=sample.window.used_percent,
        free_percent=100.0 - sample.window.used_percent,
        resets_at=sample.window.resets_at,
        observed_at=sample.observed_at,
        forecast_used_percent=_forecast(sample, history),
    )


def _pool_windows(
    pool: _PoolKey,
    current: Sequence[AiAgentUsageReading],
    history: Sequence[AiAgentUsageReading],
    now: datetime,
) -> list[AiAgentUsageWindowStatus]:
    """Take the latest available sample per window across the pool's current members."""
    latest_samples = _window_samples(current)
    durations = sorted({*_DEFAULT_WINDOW_MINUTES, *latest_samples})
    if pool[2] is None:
        return [_unknown_window(minutes) for minutes in durations]
    historical_samples = _window_samples(history)
    return [
        _window_status(
            minutes,
            latest_samples[minutes][-1] if minutes in latest_samples else None,
            historical_samples.get(minutes, []),
            now,
        )
        for minutes in durations
    ]


def _pool_hint(windows: Sequence[AiAgentUsageWindowStatus]) -> AiAgentUsageHint:
    """Use the highest supported forecast for an advisory model capacity label."""
    forecasts = [
        window.forecast_used_percent
        for window in windows
        if window.forecast_used_percent is not None
    ]
    if not forecasts:
        return "unknown"
    highest = max(forecasts)
    if highest < 50.0:
        return "room_for_stronger_model"
    if highest <= 90.0:
        return "fits"
    return "choose_lighter_model"


def _agent_status(
    reading: AiAgentUsageReading,
    last_answered_at: datetime | None,
    now: datetime,
) -> AiAgentUsageAgentStatus:
    """Project the current agent metadata and latest server-verified answer time."""
    fresh = now - reading.observed_at <= _FRESHNESS
    return AiAgentUsageAgentStatus(
        role=reading.role,
        agent_public_id=reading.agent_public_id,
        status="known" if fresh else "unknown",
        observed_at=reading.observed_at,
        model=reading.model if fresh else None,
        effort=reading.effort if fresh else None,
        waiting_signals=reading.waiting_signals if fresh else None,
        last_answered_at=last_answered_at,
    )


def _observation_order(reading: AiAgentUsageReading) -> tuple[datetime, int, str]:
    """Order equal-time observations deterministically without depending on repository order."""
    return reading.observed_at, reading.report_public_id.int, reading.agent_public_id


def project_ai_agent_usage(
    readings: Sequence[AiAgentUsageReading], *, now: datetime
) -> AiAgentUsageOverview:
    """Return one subscription status per known pool and show its current member agents.

    Args:
        readings: Report history with verified agent identity and optional answer linkage.
        now: UTC time to evaluate freshness and whether a quota window has reset.

    Returns:
        Read-only model and subscription forecast information grouped by pool.
    """
    eligible = sorted(
        (reading for reading in readings if reading.observed_at <= now),
        key=_observation_order,
    )
    last_answers: dict[str, datetime] = {}
    latest: dict[str, AiAgentUsageReading] = {}
    history: dict[_PoolKey, list[AiAgentUsageReading]] = {}
    for reading in eligible:
        if reading.answer_public_id is not None and reading.answered_at is not None:
            agent = reading.agent_public_id
            last_answers[agent] = max(
                last_answers.get(agent, reading.answered_at), reading.answered_at
            )
        latest[reading.agent_public_id] = reading
        history.setdefault(_pool_key(reading), []).append(reading)

    groups: dict[_PoolKey, list[AiAgentUsageReading]] = {}
    for reading in sorted(latest.values(), key=_observation_order):
        groups.setdefault(_pool_key(reading), []).append(reading)

    pools: list[AiAgentUsagePoolStatus] = []
    for key in sorted(groups, key=lambda group: (group[0], group[1], group[2] or "")):
        provider, limit_id, pool_id = key
        windows = _pool_windows(key, groups[key], history[key], now)
        agents = [
            _agent_status(reading, last_answers.get(reading.agent_public_id), now)
            for reading in sorted(
                groups[key], key=lambda reading: (reading.role, reading.agent_public_id)
            )
        ]
        pools.append(
            AiAgentUsagePoolStatus(
                provider=provider,
                limit_id=limit_id,
                pool_id=pool_id,
                agents=agents,
                windows=windows,
                hint=_pool_hint(windows),
            )
        )
    has_current_usage = any(window.status == "known" for pool in pools for window in pool.windows)
    return AiAgentUsageOverview(
        generated_at=now, status="known" if has_current_usage else "unknown", pools=pools
    )
