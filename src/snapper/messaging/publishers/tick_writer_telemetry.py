"""Telemetry, gap tracking, and bounded logging for the tick persistence writer.

Issue #675: during load bursts the bounded tick writer queue evicts the oldest
pending quote persistence rows after ZMQ publication. A rolling drop counter
alone cannot distinguish transient write delay from permanent loss, attribute
losses to instruments, bound log spam, or communicate quote-history gaps to
consumers.

This module isolates all tick-writer backlog and loss accounting behind a
strictly typed, per-publisher state machine:

- **Delayed vs. permanent loss**: high-water backlog and disconnect retries put
  the writer into ``"delayed"`` state (zero lost rows; ``quote_history_complete``
  stays ``True``). Queue-full evictions, non-retryable flush drops, and
  dead-writer shutdown abandonments put the writer into ``"loss"`` state and
  permanently flip ``quote_history_complete`` to ``False`` for the session.
- **Bounded attribution**: tracks cumulative lost rows, earliest and latest
  affected event timestamps, exact affected instrument count, and a bounded
  top-N map of affected instruments for heartbeat/status payloads and logs.
- **Bounded log cadence & recovery**: emits rate-limited warnings during an
  active episode and a single recovery summary once the queue drains below
  the hysteresis low-water mark on a clean flush.
"""

import collections
import math
from collections.abc import Callable
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from time import monotonic
from typing import Final
from typing import Literal

from loguru import logger

from snapper.core.json_types import JsonObject
from snapper.data.repository_types import TickUpsertRow

TickWriterState = Literal["healthy", "delayed", "loss"]
"""Operational state of the tick persistence writer."""

_TICK_WRITER_HIGH_WATER_FRACTION: Final[float] = 0.8
"""Fraction of queue capacity that opens a delayed-write episode."""

_TICK_WRITER_RECOVERY_FRACTION: Final[float] = 0.25
"""Fraction of queue capacity at or below which a clean flush closes an episode."""

_TICK_WRITER_DELAY_LOG_INTERVAL_S: Final[float] = 30.0
"""Minimum interval between delayed-backlog warning logs."""

_TICK_WRITER_EVICTION_LOG_INTERVAL_S: Final[float] = 30.0
"""Minimum interval between queue-full eviction warning logs."""

_MAX_TRACKED_INSTRUMENTS: Final[int] = 4096
"""Upper bound on distinct per-instrument loss entries kept in memory."""

_TOP_AFFECTED_INSTRUMENTS_LIMIT: Final[int] = 10
"""Maximum per-instrument loss entries serialized into heartbeat/status payloads."""

_LOG_SAMPLE_INSTRUMENTS_LIMIT: Final[int] = 5
"""Maximum per-instrument loss entries formatted into a single log line."""

_OVERFLOW_INSTRUMENT_BUCKET: Final[str] = "__other__"
"""Overflow bucket key when distinct affected instruments exceed the cap."""


def _utc_iso(value: datetime | None) -> str | None:
    """Serialize an aware datetime to UTC ISO-8601, or return ``None``."""
    if value is None:
        return None
    return value.astimezone(UTC).isoformat()


def _increment_bounded_counter(counts: dict[str, int], key: str) -> None:
    """Increment ``counts[key]``, routing keys past the cap into an overflow bucket."""
    if key in counts:
        counts[key] += 1
    elif len(counts) < _MAX_TRACKED_INSTRUMENTS:
        counts[key] = 1
    else:
        counts[_OVERFLOW_INSTRUMENT_BUCKET] = counts.get(_OVERFLOW_INSTRUMENT_BUCKET, 0) + 1


def _expand_event_bounds(
    oldest: datetime | None,
    latest: datetime | None,
    event_at: datetime,
) -> tuple[datetime, datetime]:
    """Expand inclusive ``(oldest, latest)`` event bounds with ``event_at``."""
    new_oldest = event_at if oldest is None or event_at < oldest else oldest
    new_latest = event_at if latest is None or event_at > latest else latest
    return new_oldest, new_latest


def _format_top_instruments(
    counts: dict[str, int],
    *,
    limit: int,
) -> str:
    """Format the top lost-row instruments into a compact ``symbol=count`` summary."""
    if not counts:
        return "none"
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:limit]
    return ", ".join(f"{name}={count}" for name, count in ranked)


class TickWriterTelemetry:
    """Per-publisher accounting for tick persistence queue backlog and quote loss.

    Designed for single-event-loop publishers. Tracks queue depth, queue age,
    flush latency, delayed retries, permanent loss counts, affected time bounds,
    affected instruments, and hysteresis-gated recovery with bounded log output.

    Attributes:
        label: Exchange or publisher label included in log lines.
        capacity: Maximum capacity of the bounded tick write queue.
    """

    def __init__(
        self,
        label: str,
        capacity: int,
        *,
        clock: Callable[[], float] = monotonic,
        utc_now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """Initialize empty telemetry state for one publisher instance.

        Args:
            label: Human-readable exchange label for operator logs.
            capacity: Maximum capacity of the publisher's tick write queue.
            clock: Monotonic seconds clock (injectable for deterministic tests).
            utc_now: Aware UTC wall-clock provider (injectable for tests).
        """
        self.label = label
        self.capacity = max(1, capacity)
        self._clock = clock
        self._utc_now = utc_now
        self._high_water = max(1, math.ceil(self.capacity * _TICK_WRITER_HIGH_WATER_FRACTION))
        self._low_water = max(1, int(self.capacity * _TICK_WRITER_RECOVERY_FRACTION))
        self._enqueue_monotonics: collections.deque[float] = collections.deque()
        self._state: TickWriterState = "healthy"
        self._episode_started_at: float = 0.0
        self._episode_peak_depth: int = 0
        self._episode_max_age_s: float = 0.0
        self._episode_evicted_rows: int = 0
        self._episode_flush_dropped_rows: int = 0
        self._episode_delayed_batches: int = 0
        self._episode_affected_instruments: dict[str, int] = {}
        self._episode_oldest_event_at: datetime | None = None
        self._episode_latest_event_at: datetime | None = None
        self._last_delay_log_at: float | None = None
        self._last_eviction_log_at: float | None = None
        self._evicted_since_last_log: int = 0
        self._peak_queue_depth: int = 0
        self._max_queue_age_s: float = 0.0
        self._delayed_batches_total: int = 0
        self._evicted_rows_total: int = 0
        self._flush_dropped_rows_total: int = 0
        self._shutdown_dropped_rows_total: int = 0
        self._gap_episodes: int = 0
        self._affected_instruments: dict[str, int] = {}
        self._oldest_affected_event_at: datetime | None = None
        self._latest_affected_event_at: datetime | None = None
        self._successful_flushes_total: int = 0
        self._persisted_rows_total: int = 0
        self._last_flush_latency_ms: float | None = None
        self._max_flush_latency_ms: float | None = None
        self._recovery_count: int = 0
        self._last_recovery_at: datetime | None = None

    @property
    def lost_rows_total(self) -> int:
        """Return total permanently lost quote persistence rows across all causes.

        Returns:
            Sum of queue-evicted, flush-dropped, and shutdown-dropped rows.
        """
        return (
            self._evicted_rows_total
            + self._flush_dropped_rows_total
            + self._shutdown_dropped_rows_total
        )

    @property
    def is_loss_active(self) -> bool:
        """Return whether an unrecovered permanent-loss episode is currently active.

        Returns:
            ``True`` while permanent quote persistence loss is active, else ``False``.
        """
        return self._state == "loss"

    def degraded_reason(self) -> str | None:
        """Return a concise heartbeat degradation reason during active quote loss.

        Delayed-only backlogs return ``None`` so consumers distinguish transient
        database lag from permanent quote persistence loss.

        Returns:
            Human-readable reason while a loss episode is active, else ``None``.
        """
        if self._state != "loss":
            return None
        oldest = _utc_iso(self._oldest_affected_event_at)
        return (
            f"tick persistence loss: {self.lost_rows_total} rows lost across "
            f"{len(self._affected_instruments)} instruments since {oldest} "
            f"(evicted={self._evicted_rows_total}, flush_dropped={self._flush_dropped_rows_total})"
        )

    def sync_bounds(self, label: str, capacity: int) -> None:
        """Keep publisher label and queue capacity aligned after dynamic test swaps.

        Args:
            label: Current publisher exchange label.
            capacity: Current bounded queue capacity.
        """
        self.label = label
        normalized = max(1, capacity)
        if normalized != self.capacity:
            self.capacity = normalized
            self._high_water = max(1, math.ceil(normalized * _TICK_WRITER_HIGH_WATER_FRACTION))
            self._low_water = max(1, int(normalized * _TICK_WRITER_RECOVERY_FRACTION))

    def _observe_depth_and_age(self, now_mono: float, queue_depth: int) -> float:
        """Update peak queue depth and max queue age, returning current queue age."""
        if queue_depth > self._peak_queue_depth:
            self._peak_queue_depth = queue_depth
        age_s = (
            max(0.0, now_mono - self._enqueue_monotonics[0]) if self._enqueue_monotonics else 0.0
        )
        if age_s > self._max_queue_age_s:
            self._max_queue_age_s = age_s
        if self._state != "healthy":
            if queue_depth > self._episode_peak_depth:
                self._episode_peak_depth = queue_depth
            if age_s > self._episode_max_age_s:
                self._episode_max_age_s = age_s
        return age_s

    def _open_episode(self, kind: Literal["delayed", "loss"], now_mono: float) -> None:
        """Open or escalate an active backlog/loss episode."""
        if self._state == "healthy":
            self._episode_started_at = now_mono
            self._episode_peak_depth = 0
            self._episode_max_age_s = 0.0
            self._episode_evicted_rows = 0
            self._episode_flush_dropped_rows = 0
            self._episode_delayed_batches = 0
            self._episode_affected_instruments = {}
            self._episode_oldest_event_at = None
            self._episode_latest_event_at = None
        if kind == "loss" and self._state != "loss":
            self._state = "loss"
            self._gap_episodes += 1
            self._last_eviction_log_at = None
            self._evicted_since_last_log = 0
        elif self._state == "healthy":
            self._state = "delayed"

    def _record_lost_instrument(self, instrument: str) -> None:
        """Increment bounded session and episode per-instrument loss maps."""
        _increment_bounded_counter(self._affected_instruments, instrument)
        _increment_bounded_counter(self._episode_affected_instruments, instrument)

    def _record_lost_timestamp(self, event_at: datetime) -> None:
        """Expand session and episode affected event-time bounds."""
        self._oldest_affected_event_at, self._latest_affected_event_at = _expand_event_bounds(
            self._oldest_affected_event_at,
            self._latest_affected_event_at,
            event_at,
        )
        self._episode_oldest_event_at, self._episode_latest_event_at = _expand_event_bounds(
            self._episode_oldest_event_at,
            self._episode_latest_event_at,
            event_at,
        )

    def _consume_enqueue_monotonics(
        self, count: int, queue_depth: int, in_flight_rows: int
    ) -> None:
        """Pop ``count`` completed/dropped timestamps and resync when completely drained."""
        if queue_depth == 0 and in_flight_rows == 0:
            self._enqueue_monotonics.clear()
            return
        for _ in range(min(count, len(self._enqueue_monotonics))):
            self._enqueue_monotonics.popleft()

    def _maybe_log_delay(
        self, now_mono: float, queue_depth: int, age_s: float, reason: str
    ) -> None:
        """Emit a rate-limited delayed-backlog warning without conflating it with loss."""
        if (
            self._last_delay_log_at is not None
            and now_mono - self._last_delay_log_at < _TICK_WRITER_DELAY_LOG_INTERVAL_S
        ):
            return
        self._last_delay_log_at = now_mono
        logger.warning(
            f"{self.label}:tick-writer backlog delayed (no rows lost): "
            f"reason={reason} depth={queue_depth}/{self.capacity} "
            f"queue_age_s={age_s:.2f} delayed_batches={self._delayed_batches_total} "
            f"last_flush_ms={self._last_flush_latency_ms}"
        )

    def record_enqueue(self, queue_depth: int) -> None:
        """Record a non-evicting tick row enqueue and watch for high-water delay.

        Args:
            queue_depth: Current queue size immediately after enqueueing.
        """
        now_mono = self._clock()
        self._enqueue_monotonics.append(now_mono)
        age_s = self._observe_depth_and_age(now_mono, queue_depth)
        if queue_depth >= self._high_water and self._state != "loss":
            self._open_episode("delayed", now_mono)
            self._observe_depth_and_age(now_mono, queue_depth)
            self._maybe_log_delay(now_mono, queue_depth, age_s, "high_water")

    def record_eviction(
        self,
        evicted_row: TickUpsertRow,
        evicted_instrument: str,
        queue_depth: int,
    ) -> None:
        """Record a queue-full drop-oldest eviction with bounded warning logging.

        Args:
            evicted_row: The oldest queued tick row discarded to make room.
            evicted_instrument: Native symbol (or instrument public ID fallback)
                of ``evicted_row``.
            queue_depth: Current queue size after replacing the evicted entry.
        """
        now_mono = self._clock()
        if self._enqueue_monotonics:
            self._enqueue_monotonics.popleft()
        self._enqueue_monotonics.append(now_mono)
        self._open_episode("loss", now_mono)
        self._evicted_rows_total += 1
        self._episode_evicted_rows += 1
        self._evicted_since_last_log += 1
        self._record_lost_instrument(evicted_instrument)
        self._record_lost_timestamp(evicted_row["timestamp"])
        age_s = self._observe_depth_and_age(now_mono, queue_depth)
        if (
            self._last_eviction_log_at is None
            or now_mono - self._last_eviction_log_at >= _TICK_WRITER_EVICTION_LOG_INTERVAL_S
        ):
            window_s = (
                0.0 if self._last_eviction_log_at is None else now_mono - self._last_eviction_log_at
            )
            sample = _format_top_instruments(
                self._affected_instruments, limit=_LOG_SAMPLE_INSTRUMENTS_LIMIT
            )
            logger.warning(
                f"{self.label}:tick-writer queue full (permanent quote persistence loss): "
                f"evicted_window={self._evicted_since_last_log} window_s={window_s:.1f} "
                f"total_evicted={self._evicted_rows_total} total_lost={self.lost_rows_total} "
                f"depth={queue_depth}/{self.capacity} queue_age_s={age_s:.2f} "
                f"oldest_affected={_utc_iso(self._oldest_affected_event_at)} "
                f"affected_instruments={len(self._affected_instruments)} top=[{sample}] "
                f"last_flush_ms={self._last_flush_latency_ms} "
                "(ZMQ delivery unaffected; trade and candle persistence are separate)"
            )
            self._evicted_since_last_log = 0
            self._last_eviction_log_at = now_mono

    def record_retry_delay(self, batch_size: int, queue_depth: int) -> None:
        """Record a disconnect-triggered batch retry (delayed, not permanently lost).

        Args:
            batch_size: Number of rows retained in flight for retry.
            queue_depth: Current queued rows waiting behind the in-flight batch.
        """
        now_mono = self._clock()
        self._delayed_batches_total += 1
        self._open_episode("delayed", now_mono)
        self._episode_delayed_batches += 1
        age_s = self._observe_depth_and_age(now_mono, queue_depth)
        if self._state == "delayed":
            self._maybe_log_delay(
                now_mono, queue_depth, age_s, f"session_retry(in_flight={batch_size})"
            )

    def record_flush_drop(
        self,
        batch: Sequence[TickUpsertRow],
        resolve_instrument: Callable[[str], str],
        *,
        sqlstate: str | None,
        queue_depth: int,
    ) -> None:
        """Record permanent loss of a batch abandoned after a non-retryable DB error.

        Args:
            batch: Rows discarded after rollback.
            resolve_instrument: Maps ``instrument_public_id`` to a native symbol.
            sqlstate: Structured SQLSTATE extracted from the database error, if any.
            queue_depth: Remaining queued rows after the abandoned batch.
        """
        if not batch:
            return
        now_mono = self._clock()
        self._open_episode("loss", now_mono)
        self._flush_dropped_rows_total += len(batch)
        self._episode_flush_dropped_rows += len(batch)
        for row in batch:
            self._record_lost_instrument(resolve_instrument(row["instrument_public_id"]))
            self._record_lost_timestamp(row["timestamp"])
        self._consume_enqueue_monotonics(len(batch), queue_depth, 0)
        self._observe_depth_and_age(now_mono, queue_depth)
        sample = _format_top_instruments(
            self._affected_instruments, limit=_LOG_SAMPLE_INSTRUMENTS_LIMIT
        )
        logger.error(
            f"{self.label}:tick-writer permanent flush loss: "
            f"dropped_rows={len(batch)} sqlstate={sqlstate} "
            f"total_lost={self.lost_rows_total} "
            f"oldest_affected={_utc_iso(self._oldest_affected_event_at)} "
            f"affected_instruments={len(self._affected_instruments)} top=[{sample}]"
        )

    def record_shutdown_abandonment(
        self,
        rows: Sequence[TickUpsertRow],
        resolve_instrument: Callable[[str], str],
        reason: str,
    ) -> None:
        """Record rows abandoned when shutdown cannot drain behind a dead writer.

        Args:
            rows: Unpersisted rows left in memory when the writer exited early.
            resolve_instrument: Maps ``instrument_public_id`` to a native symbol.
            reason: Human-readable reason shutdown could not drain the queue.
        """
        if not rows:
            return
        now_mono = self._clock()
        self._open_episode("loss", now_mono)
        self._shutdown_dropped_rows_total += len(rows)
        for row in rows:
            self._record_lost_instrument(resolve_instrument(row["instrument_public_id"]))
            self._record_lost_timestamp(row["timestamp"])
        self._enqueue_monotonics.clear()
        logger.warning(
            f"{self.label}:tick-writer abandoned shutdown rows: reason={reason} "
            f"rows={len(rows)} total_lost={self.lost_rows_total} "
            f"oldest_affected={_utc_iso(self._oldest_affected_event_at)} "
            f"affected_instruments={len(self._affected_instruments)}"
        )

    def record_flush_success(
        self,
        row_count: int,
        latency_ms: float,
        *,
        queue_depth: int,
        flush_error_count: int,
    ) -> None:
        """Record a committed tick batch and emit recovery once backlog clears.

        Args:
            row_count: Number of rows persisted in this batch.
            latency_ms: End-to-end flush latency in milliseconds.
            queue_depth: Remaining queued rows immediately after commit.
            flush_error_count: Current consecutive tick flush error counter.
        """
        now_mono = self._clock()
        rounded_ms = round(max(0.0, latency_ms), 2)
        self._successful_flushes_total += 1
        self._persisted_rows_total += row_count
        self._last_flush_latency_ms = rounded_ms
        if self._max_flush_latency_ms is None or rounded_ms > self._max_flush_latency_ms:
            self._max_flush_latency_ms = rounded_ms
        self._consume_enqueue_monotonics(row_count, queue_depth, 0)
        self._observe_depth_and_age(now_mono, queue_depth)
        if self._state != "healthy" and flush_error_count == 0 and queue_depth <= self._low_water:
            self._complete_recovery(now_mono, queue_depth, rounded_ms)

    def _complete_recovery(self, now_mono: float, queue_depth: int, flush_ms: float) -> None:
        """Close an active delayed or loss episode and emit one recovery summary."""
        previous_state = self._state
        duration_s = max(0.0, now_mono - self._episode_started_at)
        self._state = "healthy"
        self._recovery_count += 1
        self._last_recovery_at = self._utc_now()
        if previous_state == "loss":
            sample = _format_top_instruments(
                self._episode_affected_instruments, limit=_LOG_SAMPLE_INSTRUMENTS_LIMIT
            )
            logger.warning(
                f"{self.label}:tick-writer recovered after quote persistence loss: "
                f"duration_s={duration_s:.1f} depth={queue_depth}/{self.capacity} "
                f"peak_depth={self._episode_peak_depth} max_queue_age_s={self._episode_max_age_s:.2f} "
                f"episode_evicted={self._episode_evicted_rows} "
                f"episode_flush_dropped={self._episode_flush_dropped_rows} "
                f"total_lost={self.lost_rows_total} "
                f"affected_instruments={len(self._episode_affected_instruments)} top=[{sample}] "
                f"oldest_affected={_utc_iso(self._episode_oldest_event_at)} "
                f"latest_affected={_utc_iso(self._episode_latest_event_at)} "
                f"recovery_flush_ms={flush_ms:.2f}"
            )
        else:
            logger.info(
                f"{self.label}:tick-writer backlog recovered (no rows lost): "
                f"duration_s={duration_s:.1f} depth={queue_depth}/{self.capacity} "
                f"peak_depth={self._episode_peak_depth} max_queue_age_s={self._episode_max_age_s:.2f} "
                f"delayed_batches={self._episode_delayed_batches} "
                f"recovery_flush_ms={flush_ms:.2f}"
            )
        self._episode_started_at = 0.0
        self._last_delay_log_at = None
        self._last_eviction_log_at = None
        self._evicted_since_last_log = 0

    def snapshot(self, *, queue_depth: int, in_flight_rows: int) -> JsonObject:
        """Build a JSON-serializable telemetry snapshot for heartbeats and status.

        Args:
            queue_depth: Current number of rows waiting in the tick write queue.
            in_flight_rows: Number of rows dequeued into the current writer batch.

        Returns:
            Bounded :data:`JsonObject` describing backlog, latency, recovery,
            and permanent quote-persistence gaps.
        """
        now_mono = self._clock()
        if queue_depth == 0 and in_flight_rows == 0:
            self._enqueue_monotonics.clear()
        age_s = self._observe_depth_and_age(now_mono, queue_depth)
        top_ranked = sorted(
            self._affected_instruments.items(),
            key=lambda item: (-item[1], item[0]),
        )[:_TOP_AFFECTED_INSTRUMENTS_LIMIT]
        top_instruments: JsonObject = dict(top_ranked)
        return {
            "state": self._state,
            "quote_history_complete": self.lost_rows_total == 0,
            "queue_depth": queue_depth,
            "queue_capacity": self.capacity,
            "in_flight_rows": in_flight_rows,
            "peak_queue_depth": self._peak_queue_depth,
            "queue_age_s": round(age_s, 3),
            "max_queue_age_s": round(self._max_queue_age_s, 3),
            "delayed_batches_total": self._delayed_batches_total,
            "evicted_rows_total": self._evicted_rows_total,
            "flush_dropped_rows_total": self._flush_dropped_rows_total,
            "shutdown_dropped_rows_total": self._shutdown_dropped_rows_total,
            "lost_rows_total": self.lost_rows_total,
            "gap_episodes": self._gap_episodes,
            "oldest_affected_event_at": _utc_iso(self._oldest_affected_event_at),
            "latest_affected_event_at": _utc_iso(self._latest_affected_event_at),
            "affected_instrument_count": len(self._affected_instruments),
            "top_affected_instruments": top_instruments,
            "successful_flushes_total": self._successful_flushes_total,
            "persisted_rows_total": self._persisted_rows_total,
            "last_flush_latency_ms": self._last_flush_latency_ms,
            "max_flush_latency_ms": self._max_flush_latency_ms,
            "recovery_count": self._recovery_count,
            "last_recovery_at": _utc_iso(self._last_recovery_at),
        }
