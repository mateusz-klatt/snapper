"""How far the candles that a feed builds from live trades are behind.

Such a feed works through a queue. When it can't keep up, its candles stay
correct but come minutes late, and the database hides it: a late row still
carries the arrival time of its data, not the time of the write. The feed's own
heartbeat shows the delay. It names the end of the newest minute the feed has
finished, in ``meta.venue.trade_candles.completed_through``.

The heartbeats are not stored, so the API process listens to them
(:mod:`snapper.application.market_data_watchdog.feed_lag_listener`), and the
market-data watchdog asks for the verdict on every tick:

  * The delay is the heartbeat's ``timestamp`` minus that minute end. Both come
    from the feed's clock, so neither a slow delivery nor a different clock in
    the API process changes it.
  * A feed is behind when every reading was over the threshold for the whole
    duration. It stays behind until it has caught up, which means that every
    reading of a whole minute was at most :data:`CAUGHT_UP_LAG_SECONDS`. In
    between, a delay that wavers around the threshold changes nothing.
  * A restart of the feed, a missing or unusable value, and a gap between two
    heartbeats start the observation again. A feed that builds no candles from
    trades never sends the value.
  * Without a recent heartbeat there is no verdict at all, neither behind nor
    caught up. Reporting a feed that stands still is up to the watchdog's checks
    for silence.

Configuration (env, infra-tier):

  * ``MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS`` — delay over which a feed
    counts as late, default 180, floor 120.
  * ``MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS`` — how long it must be late
    without a break, default 120, floor 60.
"""

import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from enum import StrEnum
from typing import Final
from typing import Protocol
from typing import Self
from typing import runtime_checkable

from snapper.core.json_types import JsonObject
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic

DEFAULT_LAG_THRESHOLD_SECONDS: Final = 180
MIN_LAG_THRESHOLD_SECONDS: Final = 120
"""Threshold floor. The minute end moves only once a minute, and a minute is
finished some seconds after it ends, so a healthy feed shows up to about 80
seconds."""

DEFAULT_LAG_DURATION_SECONDS: Final = 120
MIN_LAG_DURATION_SECONDS: Final = 60
"""Duration floor. The delay grows for a minute and then drops when the next
minute is finished, so a shorter time could see only the top of one step."""

CAUGHT_UP_LAG_SECONDS: Final = MIN_LAG_THRESHOLD_SECONDS
"""Largest delay of a feed that has caught up. It never exceeds the threshold."""

_CAUGHT_UP_DURATION: Final = timedelta(seconds=60)
"""One whole step of the delay, for the same reason as the duration floor."""

MAX_READING_GAP_SECONDS: Final = 60
"""Longest pause between two readings that still belong together, and the age at
which the newest one says nothing any more. A feed sends a heartbeat about every
second, but an overloaded one can pause for longer."""

_LAG_THRESHOLD_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS"
_LAG_DURATION_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS"

ENV_VARS: Final[frozenset[str]] = frozenset({_LAG_THRESHOLD_ENV_VAR, _LAG_DURATION_ENV_VAR})
"""Env vars this module reads; part of the watchdog's own allowlist."""

FEED_HEARTBEAT_PREFIX: Final = heartbeat_topic("feed", "")
"""Topic prefix of all feed heartbeats, ``system.heartbeats.feed.``."""


class FeedLagStatus(StrEnum):
    """What the readings of one feed say about its candles."""

    BEHIND = "behind"
    CAUGHT_UP = "caught_up"


class FeedLagSnapshotStatus(StrEnum):
    """Current candle-build delay state of a live feed with a fresh heartbeat."""

    HEALTHY = "healthy"
    ELEVATED = "elevated"
    BEHIND = "behind"


@dataclass(frozen=True, slots=True)
class FeedLag:
    """Verdict on the candles of one feed.

    Attributes:
        exchange: Exchange identifier of the feed.
        status: Whether the feed is behind or has caught up.
        lag_seconds: Delay at the newest reading, in whole seconds.
        completed_through: End of the newest minute the feed has finished.
    """

    exchange: str
    status: FeedLagStatus
    lag_seconds: int
    completed_through: datetime


@dataclass(frozen=True, slots=True)
class FeedLagSnapshot:
    """Latest candle-build delay reading for one exchange feed.

    Attributes:
        exchange: Exchange identifier of the feed.
        status: ``"behind"`` while the sustained lag latch is active,
            ``"elevated"`` while the newest reading exceeds the threshold
            before the duration elapses, or ``"healthy"`` otherwise.
        lag_seconds: Delay at the newest reading, in whole seconds.
        completed_through: End of the newest minute the feed has finished.
        heartbeat_at: Feed clock timestamp of the newest heartbeat.
        threshold_seconds: Configured delay threshold in seconds.
        duration_seconds: Configured sustained duration in seconds.
    """

    exchange: str
    status: FeedLagSnapshotStatus
    lag_seconds: int
    completed_through: datetime
    heartbeat_at: datetime
    threshold_seconds: int
    duration_seconds: int


@runtime_checkable
class FeedLagSnapshotSource(Protocol):
    """Read-only provider of per-exchange candle-build lag snapshots."""

    def snapshots(self) -> list[FeedLagSnapshot]:
        """Return the newest candle-build delay reading for every fresh feed.

        Returns:
            Snapshots sorted by exchange for feeds with a recent heartbeat.
        """


_active_snapshot_source: list[FeedLagSnapshotSource | None] = [None]


def set_active_feed_lag_snapshots(source: FeedLagSnapshotSource | None) -> None:
    """Register or replace the process-local feed-lag snapshot provider.

    Args:
        source: Active snapshot source, or ``None`` to clear unconditionally.
    """
    _active_snapshot_source[0] = source


def clear_active_feed_lag_snapshots(source: object) -> None:
    """Detach ``source`` if it is still the registered snapshot provider.

    Args:
        source: Source stopping its lifecycle.
    """
    if _active_snapshot_source[0] is source:
        _active_snapshot_source[0] = None


def get_active_feed_lag_snapshots() -> list[FeedLagSnapshot]:
    """Return current candle-build lag snapshots from the active provider.

    Returns:
        Sorted snapshots from the active source, or an empty list when none is
        running.
    """
    source = _active_snapshot_source[0]
    return source.snapshots() if source is not None else []


class FeedLagSource(Protocol):
    """Where the market-data watchdog gets its verdicts from."""

    async def start(self) -> None:
        """Start receiving heartbeats; does nothing while that already runs."""

    async def stop(self) -> None:
        """Stop receiving heartbeats."""

    def verdicts(self) -> list[FeedLag]:
        """Return every feed whose recent readings allow a verdict.

        Returns:
            Feeds that are behind or have caught up.
        """


@dataclass(frozen=True, slots=True)
class _Reading:
    """Delay that one heartbeat reports.

    Attributes:
        session_id: Identity of the feed process.
        read_at: Time of the heartbeat on the feed's clock.
        completed_through: End of the newest finished minute, on the same clock.
    """

    session_id: str
    read_at: datetime
    completed_through: datetime

    @property
    def lag(self) -> timedelta:
        """Return how far the feed was behind when it sent the heartbeat.

        Returns:
            Time between the end of the newest finished minute and the heartbeat.
        """
        return self.read_at - self.completed_through

    def continues(self, earlier: Self) -> bool:
        """Return whether this reading belongs to the same unbroken observation.

        Args:
            earlier: The reading before this one.

        Returns:
            False after a restart, a long gap or a clock that went backwards.
        """
        elapsed = self.read_at - earlier.read_at
        return self.session_id == earlier.session_id and timedelta(0) <= elapsed <= timedelta(
            seconds=MAX_READING_GAP_SECONDS
        )


@dataclass(slots=True)
class _Observation:
    """Unbroken readings of one feed.

    Attributes:
        newest: Newest reading.
        received_at: When it arrived, on this process's monotonic clock.
        late_since: Start of the current stretch over the threshold.
        level_since: Start of the current stretch that counts as caught up.
        behind: Whether the feed was late for long enough and hasn't caught up.
    """

    newest: _Reading
    received_at: float
    late_since: datetime | None = None
    level_since: datetime | None = None
    behind: bool = False


def _resolve_seconds(env_value: str | None, default: int, minimum: int) -> int:
    """Parse a number of seconds, falling back to the default on bad input.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.
        default: Value when unset, unparseable or non-positive.
        minimum: Floor of a parsed value.

    Returns:
        The number of seconds to use.
    """
    try:
        parsed = int(env_value or "")
    except ValueError:
        return default
    return max(parsed, minimum) if parsed > 0 else default


def _feed_exchange(topic: str) -> str | None:
    """Return the exchange of a live feed's heartbeat topic.

    Args:
        topic: Topic the heartbeat arrived on.

    Returns:
        The exchange, or ``None`` for a paper replay and any other topic.
    """
    parent, _, exchange = topic.rpartition(".")
    return exchange if exchange and f"{parent}." == FEED_HEARTBEAT_PREFIX else None


def _completed_through(meta: JsonObject) -> datetime | None:
    """Return the end of the newest finished minute from a heartbeat's metadata.

    Args:
        meta: Heartbeat metadata.

    Returns:
        The aware instant, or ``None`` when it is missing or unusable.
    """
    venue = meta.get("venue")
    candles = venue.get("trade_candles") if isinstance(venue, dict) else None
    value = candles.get("completed_through") if isinstance(candles, dict) else None
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _parse_reading(payload: bytes) -> _Reading | None:
    """Return the delay that a heartbeat reports.

    Args:
        payload: Raw heartbeat frame.

    Returns:
        The reading, or ``None`` when the frame has no usable one. A minute that
        ends after the heartbeat means a clock that was set back, so it says
        nothing about the delay.
    """
    try:
        heartbeat = HeartbeatData.model_validate_json(payload)
    except ValueError:
        return None
    completed_through = _completed_through(heartbeat.meta)
    if completed_through is None or heartbeat.timestamp.tzinfo is None:
        return None
    reading = _Reading(heartbeat.session_id, heartbeat.timestamp, completed_through)
    return reading if reading.lag >= timedelta(0) else None


def _lasted(since: datetime | None, reading: _Reading, duration: timedelta) -> bool:
    """Return whether a stretch that is still going on has lasted long enough.

    Args:
        since: Start of the stretch, or ``None`` when there is none.
        reading: Newest reading.
        duration: Required length.

    Returns:
        True once the newest reading is at least that long after the start.
    """
    return since is not None and reading.read_at - since >= duration


class FeedLagTracker:
    """Turns feed heartbeats into a verdict for every feed that reports its delay."""

    def __init__(
        self,
        *,
        threshold_seconds: int | None = None,
        duration_seconds: int | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Resolve the configuration and start without any observation.

        Args:
            threshold_seconds: Delay over which a feed counts as late; ``None``
                reads ``MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS``.
            duration_seconds: How long it must be late; ``None`` reads
                ``MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS``.
            clock: Monotonic clock for the age of the newest heartbeat.
        """
        if threshold_seconds is None:
            threshold_seconds = _resolve_seconds(
                os.environ.get(_LAG_THRESHOLD_ENV_VAR),
                DEFAULT_LAG_THRESHOLD_SECONDS,
                MIN_LAG_THRESHOLD_SECONDS,
            )
        if duration_seconds is None:
            duration_seconds = _resolve_seconds(
                os.environ.get(_LAG_DURATION_ENV_VAR),
                DEFAULT_LAG_DURATION_SECONDS,
                MIN_LAG_DURATION_SECONDS,
            )
        self._threshold = timedelta(seconds=threshold_seconds)
        self._duration = timedelta(seconds=duration_seconds)
        self._clock = clock
        self._observations: dict[str, _Observation] = {}

    @property
    def threshold_seconds(self) -> int:
        """Return the delay over which a feed counts as late.

        Returns:
            Threshold in seconds.
        """
        return int(self._threshold.total_seconds())

    @property
    def duration_seconds(self) -> int:
        """Return how long a feed must be late before it is behind.

        Returns:
            Duration in seconds.
        """
        return int(self._duration.total_seconds())

    def record(self, topic: str, payload: bytes) -> None:
        """Take the reading of one heartbeat.

        Args:
            topic: Topic the heartbeat arrived on.
            payload: Raw heartbeat frame.
        """
        exchange = _feed_exchange(topic)
        if exchange is None:
            return
        reading = _parse_reading(payload)
        if reading is None:
            self._observations.pop(exchange, None)
            return
        seen = self._observations.get(exchange)
        if seen is None or not reading.continues(seen.newest):
            seen = _Observation(newest=reading, received_at=self._clock())
            self._observations[exchange] = seen
        self._extend(seen, reading)

    def _extend(self, seen: _Observation, reading: _Reading) -> None:
        """Add a reading to an observation and update whether the feed is behind.

        Args:
            seen: Observation the reading belongs to.
            reading: The new reading.
        """
        seen.newest = reading
        seen.received_at = self._clock()
        late = reading.lag > self._threshold
        level = reading.lag <= timedelta(seconds=CAUGHT_UP_LAG_SECONDS)
        seen.late_since = (seen.late_since or reading.read_at) if late else None
        seen.level_since = (seen.level_since or reading.read_at) if level else None
        if _lasted(seen.late_since, reading, self._duration):
            seen.behind = True
        elif _lasted(seen.level_since, reading, _CAUGHT_UP_DURATION):
            seen.behind = False

    def verdicts(self) -> list[FeedLag]:
        """Return every feed whose recent readings allow a verdict.

        Returns:
            Feeds that are behind or have caught up, sorted by exchange. A feed
            without a recent heartbeat, or still between the two, is left out.
        """
        verdicts: list[FeedLag] = []
        for exchange in sorted(self._observations):
            seen = self._observations[exchange]
            status = self._status(seen)
            if status is not None:
                lag_seconds = int(seen.newest.lag.total_seconds())
                verdicts.append(
                    FeedLag(exchange, status, lag_seconds, seen.newest.completed_through)
                )
        return verdicts

    def _status(self, seen: _Observation) -> FeedLagStatus | None:
        """Return the verdict on one observation.

        Args:
            seen: Observation of one feed.

        Returns:
            The verdict, or ``None`` when the readings don't allow one.
        """
        if self._clock() - seen.received_at > MAX_READING_GAP_SECONDS:
            return None
        if seen.behind:
            return FeedLagStatus.BEHIND
        if _lasted(seen.level_since, seen.newest, _CAUGHT_UP_DURATION):
            return FeedLagStatus.CAUGHT_UP
        return None

    def snapshots(self) -> list[FeedLagSnapshot]:
        """Return the newest candle-build delay reading for every fresh feed.

        Unlike :meth:`verdicts`, a fresh feed is visible immediately after its
        first heartbeat and while wavering between healthy and behind.

        Returns:
            Snapshots sorted by exchange for feeds whose newest heartbeat
            arrived within :data:`MAX_READING_GAP_SECONDS`.
        """
        items: list[FeedLagSnapshot] = []
        threshold = self.threshold_seconds
        duration = self.duration_seconds
        for exchange in sorted(self._observations):
            seen = self._observations[exchange]
            if self._clock() - seen.received_at > MAX_READING_GAP_SECONDS:
                continue
            items.append(
                FeedLagSnapshot(
                    exchange=exchange,
                    status=self._snapshot_status(seen),
                    lag_seconds=int(seen.newest.lag.total_seconds()),
                    completed_through=seen.newest.completed_through,
                    heartbeat_at=seen.newest.read_at,
                    threshold_seconds=threshold,
                    duration_seconds=duration,
                )
            )
        return items

    @staticmethod
    def _snapshot_status(seen: _Observation) -> FeedLagSnapshotStatus:
        """Return the current candle-build delay state of an active observation.

        Args:
            seen: Fresh observation of one feed.

        Returns:
            ``BEHIND`` while the sustained lag latch is set, ``ELEVATED`` while
            the newest reading exceeds the threshold before the duration has
            elapsed, or ``HEALTHY`` otherwise.
        """
        if seen.behind:
            return FeedLagSnapshotStatus.BEHIND
        if seen.late_since is not None:
            return FeedLagSnapshotStatus.ELEVATED
        return FeedLagSnapshotStatus.HEALTHY
