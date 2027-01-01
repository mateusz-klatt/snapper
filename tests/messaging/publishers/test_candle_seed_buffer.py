"""Regressions for replaying live candle operations across the startup seed."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.messaging.publishers import candle_seed_buffer
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.candle_seed_buffer import DeferredCandleAggregator

_START = datetime(2026, 12, 31, tzinfo=UTC)
_SYMBOL = "ETH-EUR"


def _at(minute: int) -> datetime:
    """Return a timestamp this many minutes from the test day's start."""
    return _START + timedelta(minutes=minute)


def _bar(minute: int, volume: float = 1.0) -> CandleUpdate:
    """Create one minute of distinct prices and an optional revised volume."""
    price = float(1_000 + minute)
    return CandleUpdate(
        symbol=_SYMBOL,
        open=price,
        high=price + 2,
        low=price - 1,
        close=price + 1,
        vwap=price,
        trades=2,
        volume=volume,
        interval_begin=_at(minute),
        interval=60,
        acquired_at=_at(minute + 1),
    )


def _drain(
    aggregator: DeferredCandleAggregator,
) -> tuple[list[tuple[str, CandleUpdate]], list[tuple[str, str, datetime]]]:
    """Collect operations in the order the publisher would replay them."""
    bars: list[tuple[str, CandleUpdate]] = []
    voids: list[tuple[str, str, datetime]] = []
    while (step := aggregator.replay_next_seed_operation()) is not None:
        emitted, voided = step
        bars.extend(emitted)
        voids.extend(voided)
    return bars, voids


def test_seeded_day_matches_uninterrupted_stream() -> None:
    """Keep the original daily candle when live updates cross midnight during seed.

    Given finalized history up to an exclusive cutoff and a duplicate before it,
    When the latest frame for a live minute and the following frames are replayed,
    Then the daily OHLCV, trades, and VWAP equal uninterrupted aggregation.
    """
    cutoff = 1437
    deferred = DeferredCandleAggregator(["1d"], live_epoch=_at(cutoff), seed_cutoff=_at(cutoff))
    continuous = CandleAggregator(["1d"], live_epoch=_START)
    for minute in range(cutoff):
        bar = _bar(minute)
        deferred.seed_1m("1d", bar)
        assert continuous.fold(bar) == []
    assert deferred.fold(_bar(cutoff - 1, 100.0)) == []
    frames = [_bar(cutoff, 3.0), _bar(cutoff, 7.0), *(_bar(n) for n in range(1438, 1442))]
    expected = []
    for frame in frames:
        assert deferred.fold(frame) == []
        expected.extend(continuous.fold(frame))
    assert not deferred.finish_seed_replay()
    emitted, voided = _drain(deferred)

    assert voided == []
    assert emitted == expected
    [(timeframe, day)] = emitted
    assert (timeframe, day.volume, day.trades) == ("1d", 1446.0, 2880)
    assert deferred.pop_late_drops() == []
    assert deferred.finish_seed_replay()
    assert not deferred.seed_replay_pending
    assert deferred.fold(_bar(cutoff - 1)) == []
    assert len(deferred.pop_late_drops()) == 1


def test_replayed_marks_keep_original_authoring_and_wait_for_new_folds() -> None:
    """Use the original mark even when the publisher changes modes between steps.

    Given an authored mark and a flush covering the first five complete minutes,
    When live work arrives between replayed operations,
    Then it waits behind the remaining operations and receives ordinary authorship.
    """
    deferred = DeferredCandleAggregator(["5m"], seed_cutoff=_START, forward_fill=True)
    deferred.authoring = True
    for minute in range(5):
        original = _bar(minute)
        assert deferred.fold(original) == []
        original.volume = 10.0
    produced_at = _at(5) + timedelta(seconds=2)
    deferred.certify(_at(5), produced_at)
    assert deferred.flush_through(_at(5), produced_at) == []

    deferred.authoring = False
    assert deferred.replay_next_seed_operation() == ([], [])
    for minute in range(5, 10):
        assert deferred.fold(_bar(minute)) == []
    assert deferred.flush(_at(10)) == []
    assert not deferred.finish_seed_replay()
    emitted, voided = _drain(deferred)

    assert voided == []
    assert [(bar.interval_begin, bar.acquired_at, bar.volume) for _, bar in emitted] == [
        (_at(0), produced_at, 5.0),
        (_at(5), None, 5.0),
    ]
    assert deferred.authoring is False
    assert deferred.finish_seed_replay()
    deferred.certify(_at(10), _at(10))
    assert deferred.flush_through(_at(10), _at(10)) == []
    assert deferred.flush(_at(10)) == []
    assert deferred.suspend_across_feed_break(_at(10)) == []


@pytest.mark.parametrize("already_replaying", [False, True])
def test_feed_break_invalidates_startup_replay(already_replaying: bool) -> None:
    """Discard all pending operations immediately when the feed generation breaks.

    Given startup inputs sufficient to close a complete window,
    When the feed breaks before that window is emitted,
    Then the next replay operation has no output and abort voids the seeded window.
    """
    deferred = DeferredCandleAggregator(["5m"], seed_cutoff=_at(2), forward_fill=True)
    deferred.seed_1m("5m", _bar(0))
    deferred.seed_1m("5m", _bar(1))
    for minute in range(2, 5):
        assert deferred.fold(_bar(minute)) == []
    assert deferred.flush(_at(5)) == []
    if already_replaying:
        for _ in range(3):
            assert deferred.replay_next_seed_operation() == ([], [])

    assert deferred.seed_replay_pending
    assert deferred.suspend_across_feed_break(_at(5)) == []
    assert deferred.seed_invalidated_by_break
    assert deferred.seed_replay_invalidated
    assert not deferred.seed_buffer_overflowed
    for minute in range(5, 8):
        assert deferred.fold(_bar(minute)) == []
    assert deferred.replay_next_seed_operation() is None
    assert not deferred.finish_seed_replay()
    assert deferred.seed_replay_pending

    assert deferred.abort_seed_replay(_at(5)) == [(_SYMBOL, "5m", _START)]
    assert not deferred.seed_replay_pending


def test_seed_buffer_overflow_never_replays_a_partial_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Continue aggregating after fencing the gap that a full buffer left.

    Given a seed buffer that fills before the database seed is ready,
    When another frame arrives and the publisher aborts replay,
    Then neither buffered frame emits and live aggregation can resume.
    """
    monkeypatch.setattr(candle_seed_buffer, "_MAX_SEED_OPERATIONS", 1)
    deferred = DeferredCandleAggregator(["5m"], seed_cutoff=_at(1))
    deferred.seed_1m("5m", _bar(0))
    for minute in range(1, 4):
        assert deferred.fold(_bar(minute)) == []
    assert deferred.seed_buffer_overflowed
    assert deferred.seed_replay_invalidated
    assert not deferred.seed_invalidated_by_break
    assert deferred.replay_next_seed_operation() is None
    assert not deferred.finish_seed_replay()

    assert deferred.abort_seed_replay(_at(5)) == [(_SYMBOL, "5m", _START)]
    emitted = [bar for minute in range(5, 12) for _, bar in deferred.fold(_bar(minute))]
    assert [bar.interval_begin for bar in emitted] == [_at(5)]
    assert emitted[0].volume == 5.0


@pytest.mark.parametrize("nonfinal", [False, True])
def test_sparse_startup_window_requires_every_finalized_minute(nonfinal: bool) -> None:
    """Suppress a partial seed alongside an ordinary complete live window.

    Given one missing or nonfinal interior minute in a native OHLC startup window,
    When aggregation crosses that window and a later sparse window,
    Then only the later window keeps the ordinary sparse-stream semantics.
    """
    deferred = DeferredCandleAggregator(["5m"], seed_cutoff=_at(3), live_epoch=_at(3))
    deferred.seed_1m("5m", _bar(0))
    deferred.seed_1m("5m", _bar(2))
    deferred.protect_seed_windows_through(_at(4))
    if nonfinal:
        unfinished = _bar(1)
        unfinished.complete = False
        deferred.seed_1m("5m", unfinished)
    for minute in (3, 4, 5, 8, 9, 10, 11):
        assert deferred.fold(_bar(minute)) == []

    emitted, voided = _drain(deferred)
    assert voided == []
    assert [(bar.interval_begin, bar.volume) for _, bar in emitted] == [(_at(5), 3.0)]
    [incomplete] = deferred.pop_seeded_incomplete_windows()
    assert incomplete.window_begin == _START
    assert incomplete.counted_minutes == {_at(0), _at(2), _at(3), _at(4)}
    assert deferred.finish_seed_replay()


def test_forward_fill_skips_an_empty_protected_window() -> None:
    """Keep normal forward fills after the protected period has ended.

    Given a complete older window followed by an empty protected window,
    When the wall clock crosses both the protected window and a later empty one,
    Then the carried close fills only the later empty window.
    """
    deferred = DeferredCandleAggregator(["5m"], seed_cutoff=_START, forward_fill=True)
    deferred.protect_seed_windows_through(_at(5))
    for minute in range(5):
        assert deferred.fold(_bar(minute)) == []
    assert deferred.flush(_at(5)) == []
    assert deferred.flush(_at(15)) == []

    emitted, voided = _drain(deferred)
    assert voided == []
    assert [(bar.interval_begin, bar.volume) for _, bar in emitted] == [
        (_at(0), 5.0),
        (_at(10), 0.0),
    ]
