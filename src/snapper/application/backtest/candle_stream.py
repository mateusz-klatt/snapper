"""Streaming candle merge for the direct-DB backtest engine.

Replaces the previous in-memory list-and-sort pattern in
``iter_sorted_candle_chunks`` with a k-way streaming merge over
per-(exchange, instrument) async generators. Memory footprint becomes
O(N_streams x per_stream_buffer) instead of O(N_total), which lets
minute-bar backtests over multi-instrument universes complete without
materializing the entire historical record at once.

Two helpers live here so the engine remains a thin loop driver:

- ``_candle_rows_iter``: async generator that streams ``CandleEvent``
  rows for a single (exchange, instrument) in ascending ``open_at``
  order. The repository still returns a list under the hood, but the
  helper yields per row so the merge layer pulls lazily.

- ``merge_sorted_streams``: k-way async merge ordered by
  ``(open_at, exchange, instrument)``. Uses ``heapq`` for log-k pop
  cost. Tie-breaking includes a stable per-stream index to keep
  ordering deterministic when ``(open_at, exchange, instrument)``
  collisions occur (which would only happen with duplicate DB rows
  but the determinism guard makes parity tests hashable).
"""

import heapq
from collections.abc import AsyncIterator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast

from snapper.application.backtest.batch_processor import CandleEvent
from snapper.application.backtest.calendar import candle_close_time
from snapper.application.backtest.calendar import parse_timeframe
from snapper.core.types import AllExchange
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow
from snapper.strategies.base import BaseStrategy

__all__ = ["merge_sorted_streams", "stream_candles_for_instrument"]


@dataclass(frozen=True, slots=True)
class CandleReadWindow:
    """Market-time bounds and visibility shared by the instrument streams."""

    snapshot_as_of: datetime
    end: datetime | None
    start: datetime = datetime.min.replace(tzinfo=UTC)
    warmup_bars: int | None = None


def declared_warmup_bars(strategy: BaseStrategy) -> int | None:
    """Return the number of bars when each instrument can be bounded independently."""
    if (
        getattr(type(strategy), "required_candle_history", None)
        is BaseStrategy.required_candle_history
    ):
        return None
    if strategy.requires_aligned_warmup() is True:
        return None
    bars = strategy.required_candle_history()
    return bars if type(bars) is int and bars >= 0 else None


async def _closed_warmup_rows(
    repository: Repository,
    source: tuple[str, str],
    timeframe: str,
    window: CandleReadWindow,
    count: int,
) -> list[CandleRow]:
    """Find the newest bars already closed at the start of the backtest.

    The storage limit counts rows by opening time. Page farther back when a
    completed row in the snapshot still straddles the requested start.
    """
    exchange, instrument = source
    interval = parse_timeframe(timeframe)
    earliest = datetime.min.replace(tzinfo=UTC)
    before = window.start
    remaining = count
    eligible: list[CandleRow] = []
    while remaining and before > earliest:
        page = await repository.get_candles(
            instrument=instrument,
            timeframe=timeframe,
            start=earliest,
            end=before - timedelta(microseconds=1),
            exchange=cast(AllExchange, exchange),
            as_of=window.snapshot_as_of,
            limit=remaining,
            order="desc",
            complete=True,
        )
        closed = [
            row for row in page if candle_close_time(row["open_at"], interval) <= window.start
        ]
        eligible.extend(closed)
        if len(page) < remaining:
            break
        remaining -= len(closed)
        before = page[-1]["open_at"]
    return eligible


async def stream_candles_for_instrument(
    repository: Repository,
    source: tuple[str, str],
    timeframe: str,
    window: CandleReadWindow,
) -> AsyncIterator[CandleEvent]:
    """Yield complete candles in ascending order, with up to the declared pre-start bars.

    Args:
        repository: Database repository for candle queries.
        source: Source exchange and instrument symbol.
        timeframe: Candle timeframe (e.g. ``"1d"``, ``"1h"``, ``"1m"``).
        window: Requested period, warmup count and temporal snapshot.

    Yields:
        ``CandleEvent`` rows for this instrument in ascending order.
    """
    exchange, instrument = source
    earliest = datetime.min.replace(tzinfo=UTC)
    if window.warmup_bars and window.start > earliest:
        warmup = await _closed_warmup_rows(
            repository, source, timeframe, window, window.warmup_bars
        )
        for row in reversed(warmup):
            yield CandleEvent(row["open_at"], exchange, instrument, row)
    rows = await repository.get_candles(
        instrument=instrument,
        timeframe=timeframe,
        start=_period_start(window, earliest),
        end=window.end,
        exchange=cast(AllExchange, exchange),
        as_of=window.snapshot_as_of,
        order="asc",
        complete=True,
    )
    for row in rows:
        yield CandleEvent(row["open_at"], exchange, instrument, row)


def _period_start(window: CandleReadWindow, earliest: datetime) -> datetime | None:
    """Choose the lower bound for the main query, preserving unbounded reads."""
    if window.end is None:
        return None
    return earliest if window.warmup_bars is None else window.start


async def merge_sorted_streams(
    streams: Sequence[AsyncIterator[CandleEvent]],
) -> AsyncIterator[CandleEvent]:
    """K-way async merge over per-instrument candle streams.

    Each input stream must yield ``CandleEvent`` rows in ascending
    ``(open_at, exchange, instrument)`` order. The merge yields events
    globally in the same key order. Ordering is deterministic even on
    key collisions because the per-stream insertion index participates
    in the heap key as a tie-breaker.

    Args:
        streams: Sorted async iterators of ``CandleEvent``. Empty
            sequence yields nothing.

    Yields:
        ``CandleEvent`` rows in global ascending order.
    """
    heap: list[tuple[tuple[datetime, str, str], int, CandleEvent]] = []
    for idx, stream in enumerate(streams):
        try:
            event = await anext(stream)
        except StopAsyncIteration:
            continue
        heap.append(
            (
                (event.open_at, event.exchange, event.instrument),
                idx,
                event,
            )
        )
    heapq.heapify(heap)
    while heap:
        _, idx, event = heapq.heappop(heap)
        yield event
        try:
            next_event = await anext(streams[idx])
        except StopAsyncIteration:
            continue
        heapq.heappush(
            heap,
            (
                (next_event.open_at, next_event.exchange, next_event.instrument),
                idx,
                next_event,
            ),
        )
