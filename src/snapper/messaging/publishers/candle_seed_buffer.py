"""Defer live higher-timeframe aggregation while startup history is loading."""

from collections import deque
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime
from typing import TypedDict
from typing import Unpack

from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.candle_aggregator import _HtfBucket

_MAX_SEED_OPERATIONS = 100_000

type _Bars = list[tuple[str, CandleUpdate]]
type _VoidedWindows = list[tuple[str, str, datetime]]
type _ReplayResult = tuple[_Bars, _VoidedWindows]


class _AggregatorOptions(TypedDict, total=False):
    """Optional arguments forwarded to the regular aggregator."""

    live_epoch: datetime | None
    grace_seconds: float
    forward_fill: bool
    flush_grace_seconds: float


class DeferredCandleAggregator(CandleAggregator):
    """Load finalized history before applying live higher-timeframe operations.

    The publisher continues to handle its live one-minute path. Higher-timeframe
    folds and boundaries wait in call order, including any calls that arrive
    while the publisher is emitting the results of a replayed operation.
    """

    def __init__(
        self, timeframes: list[str], *, seed_cutoff: datetime, **options: Unpack[_AggregatorOptions]
    ) -> None:
        """Create an aggregator with an exclusive upper bound for seed minutes.

        Args:
            timeframes: Higher timeframes to synthesize.
            seed_cutoff: First one-minute start owned by the live stream.
            **options: Configuration of the underlying candle aggregator.
        """
        super().__init__(timeframes, **options)
        self._seed_cutoff = seed_cutoff
        self._protected_through = seed_cutoff
        self._seed_deferred = True
        self._seed_operations: deque[tuple[bool, Callable[[], _ReplayResult]]] = deque()
        self.seed_buffer_overflowed = False
        self.seed_invalidated_by_break = False

    @property
    def seed_replay_pending(self) -> bool:
        """Inspect the higher-timeframe handoff state.

        Returns:
            Whether the publisher still needs to finish or abort the handoff.
        """
        return self._seed_deferred

    @property
    def seed_replay_invalidated(self) -> bool:
        """Inspect the continuity of the buffered operations.

        Returns:
            Whether overflow or a feed break invalidated the replay.
        """
        return self.seed_buffer_overflowed or self.seed_invalidated_by_break

    def fold(self, candle_1m: CandleUpdate) -> _Bars:
        """Record a live frame during seeding or fold it directly afterward.

        Args:
            candle_1m: Latest snapshot of a one-minute candle.

        Returns:
            Any windows emitted by a direct fold.
        """
        if not self._seed_deferred:
            return super().fold(candle_1m)
        if candle_1m.interval_begin >= self._seed_cutoff:
            candle = replace(candle_1m)
            fold = super().fold
            self._record(lambda: (fold(candle), []))
        return []

    def certify(self, through: datetime, produced_at: datetime) -> None:
        """Record or apply a completion mark at its original stream position.

        Args:
            through: Boundary the mark certifies.
            produced_at: Original production time of the mark.
        """
        if not self._seed_deferred:
            super().certify(through, produced_at)
            return
        certify = super().certify

        def apply_certification() -> _ReplayResult:
            """Apply this mark without emitting any windows."""
            certify(through, produced_at)
            return [], []

        self._record(apply_certification)

    def flush(self, now: datetime) -> _Bars:
        """Record or apply a wall-clock flush at the original wall-clock instant.

        Args:
            now: Time at which the flush was requested.

        Returns:
            Any windows emitted by a direct flush.
        """
        flush = super().flush
        if not self._seed_deferred:
            return flush(now)
        self._record(lambda: (flush(now), []))
        return []

    def flush_through(self, through: datetime, produced_at: datetime) -> _Bars:
        """Record or apply the flush following a completion mark.

        Args:
            through: Boundary the mark certifies.
            produced_at: Original production time of the mark.

        Returns:
            Any windows emitted by a direct flush.
        """
        flush_through = super().flush_through
        if not self._seed_deferred:
            return flush_through(through, produced_at)
        self._record(lambda: (flush_through(through, produced_at), []))
        return []

    def suspend_across_feed_break(self, resumed_at: datetime) -> _VoidedWindows:
        """Invalidate pending replay or apply a break directly after startup.

        Args:
            resumed_at: The first instant from which live minutes are whole again.

        Returns:
            Windows voided by a direct break.
        """
        if not self._seed_deferred:
            return super().suspend_across_feed_break(resumed_at)
        self._seed_operations.clear()
        self.seed_invalidated_by_break = True
        return []

    def _record(self, operation: Callable[[], _ReplayResult]) -> None:
        """Append one operation or abandon replay on buffer overflow.

        Args:
            operation: A synchronous operation on the underlying aggregator.
        """
        if self.seed_replay_invalidated:
            return
        if len(self._seed_operations) >= _MAX_SEED_OPERATIONS:
            self._seed_operations.clear()
            self.seed_buffer_overflowed = True
            return
        self._seed_operations.append((self.authoring, operation))

    def replay_next_seed_operation(self) -> _ReplayResult | None:
        """Apply one recorded operation without enabling direct live aggregation.

        Returns:
            Emitted bars and voided windows, or None when the buffer is empty.
        """
        if not self._seed_operations:
            return None
        authoring, operation = self._seed_operations.popleft()
        previous_authoring = self.authoring
        self.authoring = authoring
        try:
            return operation()
        finally:
            self.authoring = previous_authoring

    def finish_seed_replay(self) -> bool:
        """Switch to direct aggregation once all recorded operations are applied.

        Returns:
            True if the buffer is drained without loss of continuity.
        """
        if self._seed_operations or self.seed_replay_invalidated:
            return False
        self._seed_deferred = False
        return True

    def abort_seed_replay(self, resumed_at: datetime) -> _VoidedWindows:
        """Discard the backlog and fence the accumulated state across the gap.

        Args:
            resumed_at: The first instant from which live minutes are whole again.

        Returns:
            Windows voided by the gap.
        """
        self._seed_operations.clear()
        self._seed_deferred = False
        return super().suspend_across_feed_break(resumed_at)

    def protect_seed_windows_through(self, through: datetime) -> None:
        """Extend coverage checks through the latest potentially unobserved window.

        Args:
            through: Latest window start that still needs a complete minute grid.
        """
        self._protected_through = max(self._protected_through, through)

    def _closes_complete(self, bucket: _HtfBucket) -> bool:
        """Require complete minute coverage for any window that includes the startup gap.

        Args:
            bucket: An accumulated higher-timeframe window ready to close.

        Returns:
            Whether the bucket is proven complete.
        """
        return super()._closes_complete(bucket) and (
            bucket.interval_begin > self._protected_through
            or len(bucket.counted_minutes) * 60 == self.timeframe_seconds(bucket.timeframe)
        )

    def _allows_empty_window_fill(self, begin_ts: int) -> bool:
        """Suppress carried closes until after the last protected startup window.

        Args:
            begin_ts: UNIX start of the empty higher-timeframe window.

        Returns:
            Whether the empty window is eligible for ordinary forward filling.
        """
        return begin_ts > self._protected_through.timestamp()
