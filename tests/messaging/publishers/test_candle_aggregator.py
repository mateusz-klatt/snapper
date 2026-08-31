"""Unit tests for the higher-timeframe candle synthesis aggregator.

Cover the Phase-1 contract: 1m finalization (exactly-once folding of the final
value despite many in-progress frames), UTC boundary alignment, emit-on-close
via a per-symbol watermark, OHLCV/VWAP roll-up, late-frame dropping, and the
restart seed path (including the cross-timeframe non-suppression watchpoint).
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.candle_aggregator import LateCandleDrop
from snapper.messaging.publishers.candle_aggregator import SeededIncompleteWindow

_BASE = datetime(2026, 6, 14, tzinfo=UTC)


def _at(hour: int, minute: int, *, day: int = 14) -> datetime:
    """Return a UTC datetime on the test day at the given hour/minute."""
    return datetime(2026, 6, day, hour, minute, tzinfo=UTC)


def _at_s(hour: int, minute: int, second: int, *, day: int = 14) -> datetime:
    """Return a UTC datetime on the test day at the given hour/minute/second."""
    return datetime(2026, 6, day, hour, minute, second, tzinfo=UTC)


def _candle(
    symbol: str,
    begin: datetime,
    *,
    open_: float = 100.0,
    high: float = 100.0,
    low: float = 100.0,
    close: float = 100.0,
    volume: float = 1.0,
    vwap: float | None = None,
    trades: int = 1,
    complete: bool = True,
) -> CandleUpdate:
    """Build a 1m :class:`CandleUpdate` for the given minute boundary."""
    return CandleUpdate(
        symbol=symbol,
        open=open_,
        high=high,
        low=low,
        close=close,
        vwap=close if vwap is None else vwap,
        trades=trades,
        volume=volume,
        interval_begin=begin,
        interval=60,
        complete=complete,
    )


def _seed_five_minute_window(agg: CandleAggregator, mutation: str | None = None) -> None:
    """Seed one 5m source set, optionally injecting one exact-seal defect."""
    for minute in range(5):
        if mutation == "missing" and minute == 2:
            continue
        begin = (
            _at_s(10, minute, 30)
            if mutation == "wrong_timestamp" and minute == 2
            else _at(10, minute)
        )
        candle = _candle(
            "A",
            begin,
            complete=not (mutation == "incomplete" and minute == 2),
        )
        agg.seed_1m("5m", candle)
        if mutation == "duplicate" and minute == 2:
            agg.seed_1m(
                "5m",
                _candle(
                    "A",
                    begin,
                    high=999.0,
                    close=999.0,
                    volume=100.0,
                    vwap=999.0,
                    trades=100,
                ),
            )


def _seal_seeded_window(agg: CandleAggregator, seal_path: str) -> list[tuple[str, CandleUpdate]]:
    """Close the seeded 5m window through the event or wall-clock path."""
    if seal_path == "flush":
        return agg.flush(_at_s(10, 5, 1))
    agg.fold(_candle("A", _at(10, 5)))
    return agg.fold(_candle("A", _at(10, 6)))


def _exact_aggregator(
    timeframes: list[str],
    scopes: frozenset[tuple[str, str]],
    *,
    live_epoch: datetime | None = None,
    forward_fill: bool = False,
) -> CandleAggregator:
    """Create an aggregator and opt into exact scopes before ingestion."""
    aggregator = CandleAggregator(
        timeframes,
        live_epoch=live_epoch,
        forward_fill=forward_fill,
    )
    aggregator.configure_exact_scopes(scopes)
    return aggregator


class TestFloor:
    """Canonical UTC boundary flooring per timeframe."""

    def test_floors_fixed_intervals_to_utc_boundary(self) -> None:
        """Given 14:37 UTC, when flooring, then each TF aligns to UTC."""
        ts = _at(14, 37)
        assert CandleAggregator._floor(ts, 300) == _at(14, 35)
        assert CandleAggregator._floor(ts, 900) == _at(14, 30)
        assert CandleAggregator._floor(ts, 1800) == _at(14, 30)
        assert CandleAggregator._floor(ts, 3600) == _at(14, 0)
        assert CandleAggregator._floor(ts, 14400) == _at(12, 0)

    def test_floors_day_to_midnight_utc(self) -> None:
        """Given any intraday UTC time, when flooring 1d, then 00:00 UTC."""
        assert CandleAggregator._floor(_at(14, 37), 86400) == _BASE


class TestFinalization:
    """In-progress frames fold the FINAL value exactly once."""

    def test_in_progress_frames_fold_once_no_double_count(self) -> None:
        """Two frames for one minute fold once with the final value, not both."""
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0), close=100.0, volume=1.0))
        agg.fold(_candle("A", _at(10, 0), close=105.0, high=110.0, volume=3.0))
        agg.fold(_candle("A", _at(10, 1), close=106.0, volume=2.0))
        agg.fold(_candle("A", _at(10, 5)))
        emitted = agg.fold(_candle("A", _at(10, 6)))
        assert len(emitted) == 1
        label, bar = emitted[0]
        assert label == "5m"
        assert bar.volume == 5.0

    def test_first_frame_is_held_not_emitted(self) -> None:
        """Given a single first frame, when folded, then nothing emits."""
        agg = CandleAggregator(["1h"])
        assert agg.fold(_candle("A", _at(10, 0))) == []

    def test_out_of_order_unfolded_minute_is_folded_not_dropped(self) -> None:
        """An out-of-order minute above the folded watermark still folds in."""
        agg = CandleAggregator(["5m"])
        agg.fold(
            _candle("A", _at(10, 0), open_=100.0, high=100.0, low=100.0, close=100.0, volume=10.0)
        )
        agg.fold(
            _candle("A", _at(10, 2), open_=102.0, high=102.0, low=102.0, close=102.0, volume=1.0)
        )
        agg.fold(
            _candle("A", _at(10, 1), open_=101.0, high=150.0, low=90.0, close=101.0, volume=20.0)
        )
        agg.fold(_candle("A", _at(10, 5)))
        emitted = agg.fold(_candle("A", _at(10, 6)))
        assert len(emitted) == 1
        _label, bar = emitted[0]
        assert bar.high == 150.0
        assert bar.low == 90.0
        assert bar.volume == 31.0
        assert agg.late_rolls_after_close == 0

    def test_late_warned_set_is_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The warn-dedupe set clears at its cap so memory stays bounded."""
        monkeypatch.setattr("snapper.messaging.publishers.candle_aggregator._WARNED_LATE_CAP", 2)
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 20)))
        agg.fold(_candle("A", _at(10, 21)))
        for minute in (0, 1, 2):
            agg.fold(_candle("A", _at(10, minute), close=1.0))
        assert agg.late_rolls_after_close == 3
        assert len(agg._warned_late) < 3

    def test_late_drop_signal_is_drainable(self) -> None:
        """Late drops expose a pure signal without changing fold output.

        Given: a finalized minute watermark,
        When: an older corrective 1m arrives,
        Then: the aggregator drops it from in-memory folding and exposes one
            drainable late-drop signal for the publisher repair path.
        """
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0)))
        agg.fold(_candle("A", _at(10, 1)))
        assert agg.fold(_candle("A", _at(10, 0), close=999.0)) == []
        assert agg.pop_late_drops() == [LateCandleDrop("A", _at(10, 0))]
        assert agg.pop_late_drops() == []

    def test_timeframes_and_closed_window_frontier_are_exposed(self) -> None:
        """The publisher can map late minutes and wait for sealed windows.

        Given: an aggregator configured for multiple higher timeframes,
        When: a 5m window is emitted,
        Then: the configured timeframes are visible and the emitted window is
            reported as closed while future windows are not.
        """
        agg = CandleAggregator(["5m", "1h"])
        assert agg.timeframes == ("5m", "1h")
        assert not agg.has_closed_window("A", "5m", _at(10, 0))
        for minute in range(7):
            agg.fold(_candle("A", _at(10, minute)))
        assert agg.has_closed_window("A", "5m", _at(10, 0))
        assert not agg.has_closed_window("A", "5m", _at(10, 5))


class TestRollup:
    """OHLCV and VWAP roll-up math."""

    def test_ohlcv_aggregates_over_window(self) -> None:
        """Given a full 5m window, when it closes, then OHLCV aggregates."""
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0), open_=10.0, high=12.0, low=9.0, close=11.0, volume=2.0))
        agg.fold(_candle("A", _at(10, 1), open_=11.0, high=15.0, low=10.0, close=14.0, volume=3.0))
        agg.fold(_candle("A", _at(10, 2), open_=14.0, high=14.5, low=8.0, close=9.0, volume=1.0))
        agg.fold(_candle("A", _at(10, 3), open_=9.0, high=13.0, low=8.5, close=12.0, volume=4.0))
        agg.fold(_candle("A", _at(10, 4), open_=12.0, high=12.5, low=11.0, close=11.5, volume=2.0))
        agg.fold(_candle("A", _at(10, 5)))
        emitted = agg.fold(_candle("A", _at(10, 6)))
        label, bar = emitted[0]
        assert label == "5m"
        assert bar.open == 10.0
        assert bar.close == 11.5
        assert bar.high == 15.0
        assert bar.low == 8.0
        assert bar.volume == 12.0
        assert bar.trades == 5
        assert bar.interval == 300
        assert bar.interval_begin == _at(10, 0)

    def test_vwap_is_volume_weighted(self) -> None:
        """Given two minutes, when closed, then VWAP is volume-weighted."""
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0), close=10.0, vwap=10.0, volume=1.0))
        agg.fold(_candle("A", _at(10, 1), close=20.0, vwap=20.0, volume=3.0))
        agg.fold(_candle("A", _at(10, 5)))
        emitted = agg.fold(_candle("A", _at(10, 6)))
        _label, bar = emitted[0]
        assert bar.vwap == (10.0 * 1.0 + 20.0 * 3.0) / 4.0

    def test_zero_volume_window_carries_the_close_as_vwap(self) -> None:
        """Given a window of zero-volume 1m, when closed, then VWAP is the close.

        A volume-weighted mean is undefined without volume, and zero is the
        one answer that is affirmatively wrong: the bar's OHLC still names a
        real price level, so a persisted ``vwap=0.0`` would price a valid bar
        at zero for every reader that joins on it. Carrying the close matches
        the ``_flat_fill`` bar the same aggregator writes when a window has no
        bucket at all.

        This is reached today by walutomat, whose real 1m bars all carry
        ``volume=0.0``, and by kraken once minute completion folds flat bars
        for a fully tradeless window.
        """
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0), close=10.0, volume=0.0))
        agg.fold(_candle("A", _at(10, 1), close=11.0, volume=0.0))
        agg.fold(_candle("A", _at(10, 5)))
        emitted = agg.fold(_candle("A", _at(10, 6)))
        _label, bar = emitted[0]
        assert bar.volume == 0.0
        assert bar.vwap == 11.0
        assert bar.close == 11.0


class TestEmitOnClose:
    """Buckets emit only once the per-symbol watermark passes their end."""

    def test_does_not_emit_before_window_end(self) -> None:
        """Given the window is not yet over, when folding, then no emit."""
        agg = CandleAggregator(["5m"])
        assert agg.fold(_candle("A", _at(10, 0))) == []
        assert agg.fold(_candle("A", _at(10, 1))) == []
        assert agg.fold(_candle("A", _at(10, 4))) == []
        assert agg.fold(_candle("A", _at(10, 5))) == []

    def test_emits_when_next_window_minute_finalizes(self) -> None:
        """Given the next window's minute finalizes, when folding, then emit."""
        agg = CandleAggregator(["5m"])
        for minute in (0, 1, 2, 3, 4, 5):
            assert agg.fold(_candle("A", _at(10, minute))) == []
        emitted = agg.fold(_candle("A", _at(10, 6)))
        assert [label for label, _bar in emitted] == ["5m"]

    def test_grace_delays_emission(self) -> None:
        """A positive grace withholds emission until the grace also elapses."""
        agg = CandleAggregator(["5m"], grace_seconds=120.0)
        agg.fold(_candle("A", _at(10, 0)))
        agg.fold(_candle("A", _at(10, 1)))
        agg.fold(_candle("A", _at(10, 5)))
        assert agg.fold(_candle("A", _at(10, 6))) == []

    def test_simultaneous_boundary_closes_ascending_order(self) -> None:
        """Given midnight UTC, when crossed, then 1h then 1d both emit."""
        agg = CandleAggregator(["1h", "1d"])
        agg.seed_1m("1h", _candle("A", _at(23, 0)))
        agg.seed_1m("1d", _candle("A", _BASE))
        agg.fold(_candle("A", _at(0, 0, day=15)))
        emitted = agg.fold(_candle("A", _at(0, 1, day=15)))
        assert [label for label, _bar in emitted] == ["1h", "1d"]
        labels = dict(emitted)
        assert labels["1h"].interval_begin == _at(23, 0)
        assert labels["1d"].interval_begin == _BASE

    def test_incomplete_window_joined_midstream_is_suppressed(self) -> None:
        """A pre-epoch window (mid-stream join) whose open minute was never observed is not emitted.

        Modelled with a live epoch inside the window: the window opened before the
        aggregator went live, so it is not trustworthy and is suppressed even
        though a later minute folds into it.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 2))
        agg.fold(_candle("A", _at(10, 2)))
        agg.fold(_candle("A", _at(10, 3)))
        agg.fold(_candle("A", _at(10, 5)))
        assert agg.fold(_candle("A", _at(10, 6))) == []
        assert agg.pop_seeded_incomplete_windows() == []

    def test_post_epoch_window_missing_open_minute_is_emitted(self) -> None:
        """A fully-observed post-epoch window emits even with no opening-minute trade.

        The window opened strictly after the live epoch, so every minute was
        observed; a missing opening minute is a genuine no-trade minute and the
        bar opens at its first traded minute rather than being suppressed.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(9, 59))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in (2, 3, 4, 5, 6):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) in begins
        assert agg.pop_seeded_incomplete_windows() == []

    def test_seeded_window_missing_open_minute_is_suppressed(self) -> None:
        """A seeded window whose opening minute is absent is suppressed, not truncated.

        The restart seed reconstructs the current window from the durable plane;
        seeding makes it trustworthy, but if the seed does not reach the window's
        opening minute the bucket must still NOT publish a truncated bar. This
        guard must hold even though seeding runs before the live epoch is set
        (the epoch is still 0 during seeding).
        """
        agg = CandleAggregator(["1d"])
        agg.seed_1m("1d", _candle("A", _at(0, 2)))
        agg.seed_1m("1d", _candle("A", _at(0, 3)))
        agg.set_live_epoch(_at(0, 4))
        agg.fold(_candle("A", _at(0, 0, day=15)))
        emitted = agg.fold(_candle("A", _at(0, 1, day=15)))
        assert [label for label, _bar in emitted if label == "1d"] == []
        assert agg.pop_seeded_incomplete_windows() == [
            SeededIncompleteWindow("A", "1d", _BASE, 2, frozenset({_at(0, 2), _at(0, 3)}))
        ]
        assert agg.pop_seeded_incomplete_windows() == []

    def test_seeded_incomplete_expected_count_tracks_distinct_complete_minutes(self) -> None:
        """A seeded incomplete signal counts each folded complete 1m minute once."""
        agg = CandleAggregator(["1d"])
        agg.seed_1m("1d", _candle("A", _at(0, 2)))
        agg.seed_1m("1d", _candle("A", _at(0, 2), close=200.0))
        agg.seed_1m("1d", _candle("A", _at(0, 3)))
        agg.set_live_epoch(_at(0, 4))
        agg.fold(_candle("A", _at(0, 0, day=15)))
        agg.fold(_candle("A", _at(0, 1, day=15)))
        assert agg.pop_seeded_incomplete_windows() == [
            SeededIncompleteWindow("A", "1d", _BASE, 2, frozenset({_at(0, 2), _at(0, 3)}))
        ]

    def test_pre_epoch_window_suppressed_post_epoch_self_heals(self) -> None:
        """A pre-epoch window is suppressed even if its open minute folds late."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 2))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(0, 12):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) not in begins
        assert _at(10, 5) in begins

    def test_minute_after_watermark_advanced_is_dropped(self) -> None:
        """A minute arriving after the watermark passed it is dropped + counted.

        Documents the bounded-reorder contract: deep reordering past a finalized
        window cannot be reconstructed.
        """
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0), volume=10.0))
        agg.fold(_candle("A", _at(10, 5), volume=1.0))
        agg.fold(_candle("A", _at(10, 4), volume=1.0))
        emitted = agg.fold(_candle("A", _at(10, 6), volume=1.0))
        assert len(emitted) == 1
        _label, bar = emitted[0]
        assert bar.volume == 11.0
        assert agg.fold(_candle("A", _at(10, 1), volume=20.0)) == []
        assert agg.late_rolls_after_close == 1


class TestExactSeal:
    """Opt-in exact source-set sealing for one native instrument scope."""

    def test_hourly_scope_requires_and_accepts_sixty_complete_minutes(self) -> None:
        """The production-shaped 1h predicate derives N=3600/60 and accepts 60/60.

        Given: sixty canonical complete sources for one exact hourly window,
        When: wall clock closes the hour,
        Then: one complete 1h bar emits.
        """
        agg = _exact_aggregator(
            ["1h"],
            frozenset({("A", "1h")}),
        )
        for minute in range(60):
            agg.seed_1m("1h", _candle("A", _at(10, minute)))
        emitted = agg.flush(_at_s(11, 0, 1))
        assert len(emitted) == 1
        assert emitted[0][0] == "1h"
        assert emitted[0][1].interval_begin == _at(10, 0)
        assert emitted[0][1].complete is True

    @pytest.mark.parametrize("seal_path", ["event", "flush"])
    def test_canonical_complete_n_of_n_emits_once(self, seal_path: str) -> None:
        """An exact 5/5 complete canonical grid emits once through either close path.

        Given: exact sealing for A with all five canonical complete 1m sources,
        When: event time or wall clock closes the 5m window,
        Then: one complete canonical bar emits and a repeated close emits nothing.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
        )
        _seed_five_minute_window(agg)
        emitted = _seal_seeded_window(agg, seal_path)
        assert len(emitted) == 1
        label, candle = emitted[0]
        assert label == "5m"
        assert candle.interval_begin == _at(10, 0)
        assert candle.complete is True
        repeated = (
            agg.flush(_at_s(10, 5, 2))
            if seal_path == "flush"
            else agg.fold(_candle("A", _at(10, 7)))
        )
        assert repeated == []

    @pytest.mark.parametrize("seal_path", ["event", "flush"])
    @pytest.mark.parametrize(
        "mutation",
        ["missing", "duplicate", "wrong_timestamp", "incomplete"],
    )
    def test_noncanonical_source_set_is_withheld_once(self, seal_path: str, mutation: str) -> None:
        """Every source-set defect is terminally withheld on both close paths.

        Given: an exact window with one missing, duplicate, mis-timestamped,
            or incomplete source,
        When: either close path seals it,
        Then: no canonical incomplete bar is emitted and the frontier prevents replay.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
        )
        _seed_five_minute_window(agg, mutation)
        assert _seal_seeded_window(agg, seal_path) == []
        assert agg.has_closed_window("A", "5m", _at(10, 0))
        repeated = (
            agg.flush(_at_s(10, 5, 2))
            if seal_path == "flush"
            else agg.fold(_candle("A", _at(10, 7)))
        )
        assert repeated == []

    def test_default_off_keeps_legacy_sparse_window_publishable(self) -> None:
        """Absent exact scope preserves the legacy sparse seeded-window behaviour.

        Given: the default empty exact scope and a seeded window missing an interior minute,
        When: event time closes the window,
        Then: the legacy complete heuristic still publishes it unchanged.
        """
        agg = CandleAggregator(["5m"])
        _seed_five_minute_window(agg, "missing")
        emitted = _seal_seeded_window(agg, "event")
        assert len(emitted) == 1
        assert emitted[0][1].complete is True

    def test_withheld_exact_window_logs_diagnostic_disposition(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A withheld exact window names its terminal diagnostic disposition.

        Given: an exact source set missing one canonical minute,
        When: the window is sealed,
        Then: the existing logger records scope, window, disposition, and reason.
        """
        messages: list[str] = []

        def capture(message: str) -> None:
            messages.append(message)

        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator.logger.warning", capture
        )
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        _seed_five_minute_window(agg, "missing")
        assert _seal_seeded_window(agg, "flush") == []
        assert len(messages) == 1
        assert "symbol=A timeframe=5m" in messages[0]
        assert "disposition=incomplete" in messages[0]
        assert "source_set=4/5" in messages[0]

    def test_conflicting_duplicate_is_withheld_without_changing_aggregate_math(self) -> None:
        """A conflicting duplicate taints the set without double-adding its values.

        Given: a complete source set whose minute 02 has a conflicting duplicate,
        When: the exact bucket accumulates and then seals,
        Then: its OHLCV/trades/VWAP math contains the slot once and publication fails closed.
        """
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        _seed_five_minute_window(agg, "duplicate")
        bucket = agg._buckets[("A", "5m", int(_at(10, 0).timestamp()))]
        assert bucket.high == 100.0
        assert bucket.close == 100.0
        assert bucket.volume == 5.0
        assert bucket.trades == 5
        assert bucket.vwap_sum == 500.0
        assert agg.flush(_at_s(10, 5, 1)) == []

    def test_more_than_n_off_grid_sources_keep_evidence_n_bounded(self) -> None:
        """Malformed durable sources cannot grow exact evidence with timestamps.

        Given: many unique off-grid timestamps plus all five canonical slots,
        When: they are seeded into one exact 5m bucket,
        Then: evidence retains at most N integer slots and the terminal seal is withheld.
        """
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        for offset in range(100):
            agg.seed_1m(
                "5m",
                _candle("A", _at(10, 2) + timedelta(microseconds=offset + 1)),
            )
        _seed_five_minute_window(agg)
        bucket = agg._buckets[("A", "5m", int(_at(10, 0).timestamp()))]
        assert bucket.exact_evidence is not None
        assert bucket.exact_evidence.canonical_slots == {0, 1, 2, 3, 4}
        assert len(bucket.exact_evidence.canonical_slots) <= 5
        assert bucket.exact_evidence.wrong_timestamp_count == 100
        assert bucket.counted_minutes == set()
        assert agg.flush(_at_s(10, 5, 1)) == []

    def test_exact_time_flush_never_flat_fills_an_empty_window(self) -> None:
        """Exact wall-clock sealing is independent from flat forward-fill.

        Given: an exact canonical 5m bar followed by an empty 5m window,
        When: wall clock seals both windows with forward-fill disabled,
        Then: the canonical bar emits and the empty window never becomes a flat bar.
        """
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        _seed_five_minute_window(agg)
        assert len(agg.flush(_at_s(10, 5, 1))) == 1
        assert agg.flush(_at_s(10, 10, 1)) == []

    def test_exact_flush_caps_bucket_dispositions_and_drains_next_tick(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One exact flush tick has a hard bucket-processing bound without orphaning.

        Given: three ended exact buckets and a per-tick cap of two,
        When: two consecutive wall-clock flushes run,
        Then: the first handles two and the second drains the remaining bucket once.
        """
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._EXACT_SEAL_MAX_BUCKETS_PER_FLUSH",
            2,
        )
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        for window_minute in (0, 5, 10):
            for offset in range(5):
                agg.seed_1m("5m", _candle("A", _at(10, window_minute + offset)))
        first = agg.flush(_at_s(10, 15, 1))
        second = agg.flush(_at_s(10, 15, 2))
        assert [candle.interval_begin for _label, candle in first] == [
            _at(10, 0),
            _at(10, 5),
        ]
        assert [candle.interval_begin for _label, candle in second] == [_at(10, 10)]
        assert agg.flush(_at_s(10, 15, 3)) == []

    def test_exact_flush_bucket_cap_is_global_across_scopes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The exact disposition budget applies once per flush, not once per scope."""
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._EXACT_SEAL_MAX_BUCKETS_PER_FLUSH",
            2,
        )
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m"), ("B", "5m")}),
            forward_fill=True,
        )
        for symbol in ("A", "B"):
            for minute in range(10):
                agg.seed_1m("5m", _candle(symbol, _at(10, minute)))
        first = agg.flush(_at_s(10, 10, 1))
        second = agg.flush(_at_s(10, 10, 2))
        assert [(candle.symbol, candle.interval_begin) for _label, candle in first] == [
            ("A", _at(10, 0)),
            ("A", _at(10, 5)),
        ]
        assert [(candle.symbol, candle.interval_begin) for _label, candle in second] == [
            ("B", _at(10, 0)),
            ("B", _at(10, 5)),
        ]

    def test_event_seal_then_flush_cannot_reemit_same_exact_window(self) -> None:
        """The event frontier dominates a later wall-clock close attempt."""
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        _seed_five_minute_window(agg)
        event_emitted = _seal_seeded_window(agg, "event")
        assert [candle.interval_begin for _label, candle in event_emitted] == [_at(10, 0)]
        assert agg.flush(_at_s(10, 10, 1)) == []

    def test_flush_seal_then_late_event_cannot_reemit_same_exact_window(self) -> None:
        """The wall-clock frontier dominates a later source event for that window."""
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        _seed_five_minute_window(agg)
        flushed = agg.flush(_at_s(10, 5, 1))
        assert [candle.interval_begin for _label, candle in flushed] == [_at(10, 0)]
        assert agg.fold(_candle("A", _at(10, 2), close=999.0)) == []
        assert agg.late_rolls_after_close == 1
        assert agg.flush(_at_s(10, 5, 2)) == []

    def test_exact_only_flush_does_not_finalize_legacy_timeframe_state(self) -> None:
        """An exact-only wall-clock tick leaves a same-symbol legacy TF event-driven.

        Given: A/1h exact and A/5m legacy with minute 59 still held,
        When: wall clock closes the exact hour while forward-fill is disabled,
        Then: 1h emits, 5m retains minute 59 until the ordinary event path finalizes it.
        """
        agg = _exact_aggregator(["5m", "1h"], frozenset({("A", "1h")}))
        for minute in range(60):
            agg.fold(_candle("A", _at(10, minute)))
        legacy_key = ("A", "5m", int(_at(10, 55).timestamp()))
        assert agg._buckets[legacy_key].volume == 4.0
        emitted = agg.flush(_at_s(11, 0, 1))
        assert [(label, candle.interval_begin) for label, candle in emitted] == [("1h", _at(10, 0))]
        assert agg._buckets[legacy_key].volume == 4.0
        assert int(_at(10, 59).timestamp()) in agg._open_minutes["A"]
        assert agg.fold(_candle("A", _at(11, 0))) == []
        legacy_emitted = agg.fold(_candle("A", _at(11, 1)))
        assert [(label, candle.interval_begin) for label, candle in legacy_emitted] == [
            ("5m", _at(10, 55))
        ]

    def test_late_repeated_live_minute_taints_open_exact_window(self) -> None:
        """A repeated finalized live minute cannot hide behind distinct counting.

        Given: an exact live bucket with a minute already finalized into it,
        When: the same minute arrives again before the higher-TF window seals,
        Then: the late signal taints the source set and the bar is withheld.
        """
        agg = _exact_aggregator(["5m"], frozenset({("A", "5m")}))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(3):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        assert agg.fold(_candle("A", _at(10, 1))) == []
        for minute in range(3, 7):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        assert emitted == []

    def test_reconnect_taint_is_sticky_and_next_clean_window_self_heals(self) -> None:
        """A reconnect frame cannot claim to authoritatively replace a tainted slot.

        Given: exact A and legacy B both started in the same 5m window,
        When: reconnect re-arms the epoch and another ordinary frame arrives for
            the tainted in-progress minute,
        Then: A's first window is withheld, B's legacy bucket is purged, and the
            next clean exact window self-heals and emits.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
            live_epoch=_at(10, 0),
            forward_fill=True,
        )
        for symbol in ("A", "B"):
            for minute in range(2):
                agg.fold(_candle(symbol, _at(10, minute)))
        window_ts = int(_at(10, 0).timestamp())
        agg.suspend_across_feed_break(_at_s(10, 2, 30))
        exact_bucket = agg._buckets[("A", "5m", window_ts)]
        assert exact_bucket.exact_evidence is not None
        assert exact_bucket.exact_evidence.feed_break_tainted is True
        assert ("B", "5m", window_ts) not in agg._buckets
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(1, 12):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        assert [bar.interval_begin for _label, bar in emitted] == [_at(10, 5)]

    def test_first_post_reconnect_frame_cannot_create_clean_straddling_bucket(self) -> None:
        """A bucket first created after reconnect cannot escape epoch lineage.

        Given: reconnect moves the epoch inside 10:00 before this aggregator has a bucket,
        When: a canonical 5/5 set for that earlier window arrives after the hook,
        Then: the pre-epoch unseeded window is withheld and the next clean window emits.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
            live_epoch=_at(10, 0),
        )
        agg.suspend_across_feed_break(_at_s(10, 2, 30))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(12):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        assert [bar.interval_begin for _label, bar in emitted] == [_at(10, 5)]

    def test_reconnect_at_htf_boundary_taints_future_epoch_minute_inclusively(self) -> None:
        """The first frame after a boundary reconnect cannot start a clean exact bucket.

        Given: reconnect at 10:05:30 with no existing exact bucket or held minute,
        When: the first post-hook source is 10:05 and subsequent minutes are complete,
        Then: 10:05 is withheld and the clean 10:10 window self-heals.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
            live_epoch=_at(10, 0),
        )
        agg.suspend_across_feed_break(_at_s(10, 5, 30))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(5, 17):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        assert [bar.interval_begin for _label, bar in emitted] == [_at(10, 10)]

    def test_reconnect_preserves_only_scoped_timeframe_for_same_symbol(self) -> None:
        """An exact symbol does not broaden reconnect preservation to legacy TFs.

        Given: A/1h is exact while A/5m remains legacy,
        When: reconnect moves the epoch inside both started buckets,
        Then: the exact hourly evidence remains reachable and the legacy 5m bucket is purged.
        """
        agg = _exact_aggregator(
            ["5m", "1h"],
            frozenset({("A", "1h")}),
            live_epoch=_at(10, 0),
            forward_fill=True,
        )
        for minute in range(3):
            agg.fold(_candle("A", _at(10, minute)))
        window_ts = int(_at(10, 0).timestamp())
        assert ("A", "5m", window_ts) in agg._buckets
        assert ("A", "1h", window_ts) in agg._buckets
        agg.suspend_across_feed_break(_at_s(10, 2, 30))
        assert ("A", "5m", window_ts) not in agg._buckets
        exact_bucket = agg._buckets[("A", "1h", window_ts)]
        assert exact_bucket.exact_evidence is not None
        assert exact_bucket.exact_evidence.feed_break_tainted is True

    def test_flush_disposes_preserved_missing_bucket_instead_of_orphaning_it(self) -> None:
        """The new epoch cannot hide a preserved exact bucket from wall-clock seal.

        Given: an exact bucket whose held reconnect minute never returns,
        When: wall clock crosses the boundary after the epoch moved inside it,
        Then: the bucket is withheld once, removed, and its frontier is closed.
        """
        agg = _exact_aggregator(
            ["5m"],
            frozenset({("A", "5m")}),
            live_epoch=_at(10, 0),
            forward_fill=True,
        )
        for minute in range(3):
            agg.fold(_candle("A", _at(10, minute)))
        agg.suspend_across_feed_break(_at(10, 3))
        for minute in (3, 4):
            agg.fold(_candle("A", _at(10, minute)))
        assert agg.flush(_at_s(10, 5, 30)) == []
        assert ("A", "5m", int(_at(10, 0).timestamp())) not in agg._buckets
        assert agg.has_closed_window("A", "5m", _at(10, 0))
        assert agg.flush(_at_s(10, 5, 31)) == []


class TestPerSymbol:
    """Watermark and emission are per symbol."""

    def test_one_symbol_crossing_midnight_does_not_emit_another(self) -> None:
        """One symbol crossing midnight does not emit another's daily bar."""
        agg = CandleAggregator(["1d"])
        agg.seed_1m("1d", _candle("A", _BASE))
        agg.fold(_candle("B", _at(12, 0)))
        agg.fold(_candle("B", _at(12, 1)))
        agg.fold(_candle("A", _at(0, 0, day=15)))
        emitted = agg.fold(_candle("A", _at(0, 1, day=15)))
        assert len(emitted) == 1
        _label, bar = emitted[0]
        assert bar.symbol == "A"
        assert ("B", "1d", int(_BASE.timestamp())) in agg._buckets


class TestLate:
    """Late older-minute frames are dropped, not folded."""

    def test_late_frame_dropped_and_counted_warns_once(self) -> None:
        """A re-seen finalized minute is dropped and counted, warning once."""
        agg = CandleAggregator(["5m"])
        agg.fold(_candle("A", _at(10, 0)))
        agg.fold(_candle("A", _at(10, 1)))
        agg.fold(_candle("A", _at(10, 2)))
        assert agg.fold(_candle("A", _at(10, 0), close=999.0)) == []
        assert agg.fold(_candle("A", _at(10, 0), close=888.0)) == []
        assert agg.late_rolls_after_close == 2
        assert agg._warned_late == {("A", int(_at(10, 0).timestamp()))}

    def test_finalize_of_already_folded_minute_drops(self) -> None:
        """A stale minute finalized after the seeded watermark is dropped."""
        agg = CandleAggregator(["5m"])
        agg.seed_1m("5m", _candle("A", _at(10, 5)))
        agg.fold(_candle("A", _at(10, 3)))
        assert agg.fold(_candle("A", _at(10, 8))) == []
        assert agg.late_rolls_after_close == 1


class TestSeed:
    """Restart rebuild folds finalized 1m without emitting."""

    def test_window_start_returns_floor_for_configured_tf(self) -> None:
        """Given a configured TF, when asked, then the UTC window start."""
        agg = CandleAggregator(["1h", "1d"])
        assert agg.window_start("1h", _at(14, 37)) == _at(14, 0)
        assert agg.window_start("1d", _at(14, 37)) == _BASE

    def test_window_start_none_for_unconfigured_tf(self) -> None:
        """Given an unconfigured TF, when asked, then None."""
        agg = CandleAggregator(["1h"])
        assert agg.window_start("1d", _at(14, 37)) is None

    def test_timeframe_seconds_returns_width(self) -> None:
        """timeframe_seconds returns the configured timeframe width in seconds."""
        agg = CandleAggregator(["1h", "1d"])
        assert agg.timeframe_seconds("1h") == 3600
        assert agg.timeframe_seconds("1d") == 86400

    def test_seed_unknown_timeframe_is_noop(self) -> None:
        """Given a non-configured TF, when seeding, then nothing changes."""
        agg = CandleAggregator(["1h"])
        agg.seed_1m("1m", _candle("A", _at(10, 0)))
        agg.seed_1m("5m", _candle("A", _at(10, 0)))
        assert agg._buckets == {}

    def test_seed_reconstructs_buckets_without_emitting_or_holding(self) -> None:
        """Seeding rebuilds buckets without emitting or holding the minute."""
        agg = CandleAggregator(["1h", "1d"])
        agg.seed_1m("1d", _candle("A", _at(10, 0), volume=2.0))
        agg.seed_1m("1d", _candle("A", _at(10, 1), volume=3.0))
        agg.seed_1m("1h", _candle("A", _at(10, 0), volume=2.0))
        agg.seed_1m("1h", _candle("A", _at(10, 1), volume=3.0))
        assert "A" not in agg._open_minutes
        day_bucket = agg._buckets[("A", "1d", int(_BASE.timestamp()))]
        hour_bucket = agg._buckets[("A", "1h", int(_at(10, 0).timestamp()))]
        assert day_bucket.volume == 5.0
        assert hour_bucket.volume == 5.0

    def test_seed_out_of_order_tracks_open_and_close(self) -> None:
        """Out-of-order seeds track the earliest open and latest close."""
        agg = CandleAggregator(["1h"])
        agg.seed_1m("1h", _candle("A", _at(10, 1), open_=11.0, close=11.0))
        agg.seed_1m("1h", _candle("A", _at(10, 0), open_=10.0, close=10.0))
        agg.seed_1m("1h", _candle("A", _at(10, 2), open_=12.0, close=12.0))
        bucket = agg._buckets[("A", "1h", int(_at(10, 0).timestamp()))]
        assert bucket.open == 10.0
        assert bucket.close == 12.0

    def test_seed_does_not_lower_watermark_or_folded_minute(self) -> None:
        """An earlier seed after a later one keeps the highest watermark."""
        agg = CandleAggregator(["1h"])
        agg.seed_1m("1h", _candle("A", _at(10, 1)))
        agg.seed_1m("1h", _candle("A", _at(10, 0)))
        assert agg._watermark["A"] == _at(10, 1)
        assert agg._folded_minute["A"] == int(_at(10, 1).timestamp())

    def test_seed_then_live_emits_with_seeded_data(self) -> None:
        """A seeded open window emits with the seeded volume once live closes it."""
        agg = CandleAggregator(["1h"])
        agg.seed_1m("1h", _candle("A", _at(10, 0), volume=5.0))
        agg.fold(_candle("A", _at(10, 58), volume=1.0))
        agg.fold(_candle("A", _at(10, 59), volume=1.0))
        agg.fold(_candle("A", _at(11, 0)))
        emitted = agg.fold(_candle("A", _at(11, 1)))
        assert len(emitted) == 1
        _label, bar = emitted[0]
        assert bar.interval_begin == _at(10, 0)
        assert bar.volume == 7.0
        assert agg.pop_seeded_incomplete_windows() == []


class TestCeil:
    """Canonical boundary ceiling used to clamp forward-fill to the live region."""

    def test_ceil_returns_boundary_or_next(self) -> None:
        """Given a timestamp, when ceiling, then the first boundary at or above."""
        assert CandleAggregator._ceil(300, 300) == 300
        assert CandleAggregator._ceil(301, 300) == 600
        assert CandleAggregator._ceil(0, 300) == 0


class TestForwardFillFlush:
    """Time-driven flush: trailing-window sealing and empty-window forward-fill."""

    def test_flag_off_flush_is_noop(self) -> None:
        """With forward-fill off, flush returns nothing regardless of state."""
        agg = CandleAggregator(["5m"], forward_fill=False)
        agg.fold(_candle("A", _at(10, 0)))
        agg.fold(_candle("A", _at(10, 1)))
        assert agg.flush(_at(10, 30)) == []
        assert agg.forward_fill is False

    def test_forward_fill_property_reflects_flag(self) -> None:
        """The forward_fill property reflects the constructor flag."""
        assert CandleAggregator(["5m"], forward_fill=True).forward_fill is True

    def test_trailing_real_window_sealed_at_wall_clock(self) -> None:
        """A complete window with no later 1m is sealed by flush at wall clock."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 6, 30))
        assert [label for label, _bar in emitted] == ["5m"]
        _label, bar = emitted[0]
        assert bar.interval_begin == _at(10, 0)
        assert bar.volume == 5.0

    def test_empty_window_forward_filled_with_carried_close(self) -> None:
        """An empty window after real data is filled flat at the prior close."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 11, 30))
        bars = {bar.interval_begin: bar for _label, bar in emitted}
        assert _at(10, 0) in bars
        fill = bars[_at(10, 5)]
        assert fill.open == fill.high == fill.low == fill.close == fill.vwap == 50.0
        assert fill.volume == 0.0
        assert fill.trades == 0
        assert fill.interval == 300

    def test_gap_preserved_when_real_data_resumes(self) -> None:
        """After a forward-filled gap, a resumed window keeps its own real open."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 11, 30))
        for minute in range(10, 16):
            agg.fold(_candle("A", _at(10, minute), open_=60.0, close=60.0))
        emitted = agg.fold(_candle("A", _at(10, 16), close=60.0))
        assert len(emitted) == 1
        _label, bar = emitted[0]
        assert bar.interval_begin == _at(10, 10)
        assert bar.open == 60.0

    def test_multiple_consecutive_empty_windows_filled_chronologically(self) -> None:
        """Several empty windows fill in order, each carrying the same close."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 21, 30))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert begins == [_at(10, 0), _at(10, 5), _at(10, 10), _at(10, 15)]
        fills = [bar for _label, bar in emitted][1:]
        assert all(bar.volume == 0.0 and bar.close == 50.0 for bar in fills)

    def test_flush_does_not_finalize_current_minute(self) -> None:
        """The in-progress current minute is never finalized by flush."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        agg.fold(_candle("A", _at(10, 5)))
        assert agg.flush(_at_s(10, 5, 30)) == []
        assert int(_at(10, 5).timestamp()) in agg._open_minutes["A"]

    def test_flush_does_not_seal_seeded_current_window(self) -> None:
        """A seeded current window is left to the data path, not sealed by flush."""
        agg = CandleAggregator(["1h"], live_epoch=_at(10, 31), forward_fill=True)
        for minute in range(31):
            agg.seed_1m("1h", _candle("A", _at(10, minute)))
        assert agg.flush(_at_s(10, 35, 30)) == []
        assert ("A", "1h", int(_at(10, 0).timestamp())) in agg._buckets

    def test_seeded_previous_window_emitted_by_flush_step_one(self) -> None:
        """A seeded just-closed previous window emits via flush's data-path step."""
        agg = CandleAggregator(["1h"], live_epoch=_at(11, 0), forward_fill=True)
        for minute in range(60):
            agg.seed_1m("1h", _candle("A", _at(10, minute), close=50.0))
        agg.fold(_candle("A", _at(11, 0)))
        emitted = agg.flush(_at_s(11, 1, 30))
        assert [label for label, _bar in emitted] == ["1h"]
        _label, bar = emitted[0]
        assert bar.interval_begin == _at(10, 0)

    def test_late_frame_for_filled_window_dropped_not_double_emitted(self) -> None:
        """A late 1m mapping into a flush-sealed window is dropped, not folded."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 11, 30))
        before = agg.late_rolls_after_close
        agg.fold(_candle("A", _at(10, 6)))
        emitted = agg.fold(_candle("A", _at(10, 7)))
        assert emitted == []
        assert agg.late_rolls_after_close == before + 1
        assert ("A", "5m", int(_at(10, 5).timestamp())) not in agg._buckets

    def test_data_path_emit_then_flush_does_not_re_emit(self) -> None:
        """A window the data path already emitted is not re-emitted by flush."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(7):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 7, 30))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) not in begins

    def test_no_baseline_incomplete_window_not_filled(self) -> None:
        """A symbol with only an incomplete pre-epoch window is never filled."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 3), forward_fill=True)
        agg.fold(_candle("A", _at(10, 2)))
        agg.fold(_candle("A", _at(10, 3)))
        assert agg.flush(_at_s(10, 11, 30)) == []
        assert ("A", "5m") not in agg._closed_window

    def test_empty_window_without_baseline_advances_frontier_no_fill(self) -> None:
        """An empty window with no carried close advances the frontier silently."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 3), forward_fill=True)
        for minute in (2, 3, 4, 11, 12):
            agg.fold(_candle("A", _at(10, minute)))
        assert agg.flush(_at_s(10, 13, 30)) == []
        assert agg._closed_window[("A", "5m")] == int(_at(10, 5).timestamp())
        assert ("A", "5m") not in agg._last_close

    def test_partial_live_window_missing_open_emits_real_bar(self) -> None:
        """In forward-fill mode a fully-live window missing its open minute is real.

        Its missing 1m frames are no-trade minutes (the corpus is contiguous), so
        the partially-filled window is the true bar — not a stale flat fill.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in (0, 1, 2, 3, 4, 7):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 11, 30))
        bars = {bar.interval_begin: bar for _label, bar in emitted}
        assert set(bars) == {_at(10, 0), _at(10, 5)}
        partial = bars[_at(10, 5)]
        assert partial.volume == 1.0
        assert partial.close == 50.0

    def test_fill_after_partial_window_carries_its_close(self) -> None:
        """A fill after a partial real window carries that window's real close."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        agg.fold(_candle("A", _at(10, 7), close=99.0))
        agg.flush(_at_s(10, 11, 30))
        emitted = agg.flush(_at_s(10, 16, 30))
        bars = {bar.interval_begin: bar for _label, bar in emitted}
        assert bars[_at(10, 10)].close == 99.0

    def test_stranded_pre_epoch_bucket_does_not_rewind_frontier(self) -> None:
        """Removing a stranded pre-epoch bucket never rewinds the frontier.

        A mid-window-epoch restart strands the epoch-straddle bucket; when a later
        finalize removes it, a non-monotone frontier would rewind and re-emit
        already-filled windows. The frontier must only advance. The epoch floors
        to 10:02 (CA-1) — strictly INSIDE [10:00,10:05) but past its first minute —
        so the window stays stranded (a first-minute-restart window is instead
        recovered as complete; see ``TestLiveEpochFloor``).
        """
        agg = CandleAggregator(["5m"], live_epoch=_at_s(10, 2, 30), forward_fill=True)
        for minute in range(55, 60):
            agg.seed_1m("5m", _candle("A", _at(9, minute), close=50.0))
        agg.fold(_candle("A", _at(10, 0), close=60.0))
        seen: list[datetime] = []
        for when in (_at_s(10, 1, 0), _at_s(10, 10, 0), _at_s(10, 15, 0)):
            seen += [bar.interval_begin for _label, bar in agg.flush(when)]
        agg.fold(_candle("A", _at(10, 16), close=70.0))
        agg.fold(_candle("A", _at(10, 17), close=71.0))
        seen += [bar.interval_begin for _label, bar in agg.flush(_at_s(10, 18, 0))]
        assert len(seen) == len(set(seen))
        assert _at(10, 5) in seen
        assert _at(10, 10) in seen

    def test_forward_fill_clamps_to_canonical_boundary(self) -> None:
        """A mid-window live epoch clamps the first fill to a TF boundary."""
        agg = CandleAggregator(["5m"], live_epoch=_at_s(10, 2, 30), forward_fill=True)
        for minute in range(55, 60):
            agg.seed_1m("5m", _candle("A", _at(9, minute), close=50.0))
        agg.fold(_candle("A", _at(10, 2), close=60.0))
        emitted = agg.flush(_at_s(10, 16, 30))
        begins = [int(bar.interval_begin.timestamp()) for _label, bar in emitted]
        assert all(begin % 300 == 0 for begin in begins)
        labels = [bar.interval_begin for _label, bar in emitted]
        assert _at(9, 55) in labels
        assert _at(10, 5) in labels


class TestForwardFillBounds:
    """The forward-fill window count is bounded to avoid unbounded synthesis."""

    def test_overflow_jumps_frontier_purges_and_warns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A gap beyond the bound jumps the frontier, purges, and warns once."""
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._FORWARD_FILL_MAX_WINDOWS", 2
        )
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        emitted = agg.flush(_at_s(10, 31, 30))
        assert emitted == []
        assert ("A", "5m", int(_at(10, 0).timestamp())) not in agg._buckets
        assert ("A", "5m") in agg._warned_fill_overflow

    def test_dead_symbol_stops_filling_after_max_then_resumes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A dark symbol forward-fills at most MAX windows past its last real bar.

        After the bound it stops manufacturing bars (no unbounded synthesis); when
        real data returns it resets and resumes without back-filling the dead gap.
        """
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._FORWARD_FILL_MAX_WINDOWS", 2
        )
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        fills: list[datetime] = []
        for end_minute in (11, 16, 21, 26):
            fills += [bar.interval_begin for _label, bar in agg.flush(_at_s(10, end_minute, 30))]
        assert fills == [_at(10, 5), _at(10, 10)]
        for minute in range(30, 36):
            agg.fold(_candle("A", _at(10, minute), close=60.0))
        resumed = [bar.interval_begin for _label, bar in agg.flush(_at_s(10, 41, 30))]
        assert _at(10, 30) in resumed
        assert _at(10, 20) not in resumed

    def test_overflow_warns_once_per_symbol_timeframe(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A repeated overflow for the same (symbol, timeframe) warns only once."""
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._FORWARD_FILL_MAX_WINDOWS", 2
        )
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        agg.flush(_at_s(10, 31, 30))
        agg.flush(_at_s(11, 31, 30))
        assert agg._warned_fill_overflow == {("A", "5m")}

    def test_warn_fill_overflow_set_is_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The overflow warn-dedupe set clears at its cap so memory stays bounded."""
        monkeypatch.setattr(
            "snapper.messaging.publishers.candle_aggregator._FORWARD_FILL_MAX_WINDOWS", 2
        )
        monkeypatch.setattr("snapper.messaging.publishers.candle_aggregator._WARNED_LATE_CAP", 1)
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for sym in ("A", "B"):
            for minute in range(5):
                agg.fold(_candle(sym, _at(10, minute), close=50.0))
            agg.flush(_at_s(10, 6, 30))
        agg.flush(_at_s(11, 31, 30))
        assert len(agg._warned_fill_overflow) <= 1


class TestSuspendAcrossFeedBreak:
    """Re-arming the live epoch around a feed break, failing closed.

    Before this existed, ``set_live_epoch`` had exactly one caller — the
    publisher at startup — so nothing re-armed the epoch on reconnect. The
    flush loop is process-scoped and kept running across the gap, carrying
    the pre-gap close forward and marking the results complete. These tests
    pin the three pieces of state that have to be dropped.
    """

    def test_carried_close_does_not_survive_the_break(self) -> None:
        """The whole point: a pre-gap price must not be filled into post-gap windows.

        Given real data ending at close 50.0 and then a feed break,
        When windows elapse after the break with no data,
        Then nothing is emitted at all — rather than a run of flat bars at
            50.0 asserting a price nobody observed during the gap.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        agg.suspend_across_feed_break(_at(10, 10))
        assert agg.flush(_at_s(10, 31, 30)) == []

    def test_window_straddling_the_break_is_dropped_not_filled(self) -> None:
        """A window whose minutes span the gap is missing, never fabricated.

        Given a window opened before the break with only its early minutes,
        When the break is recorded and the window's end passes,
        Then it emits nothing: its ``complete`` verdict was decided when it
            was created and no longer deserves trust, and the flush walk
            starts at the new epoch so it would otherwise be orphaned rather
            than judged. A missing window is honest; a truncated one is not.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(2):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.suspend_across_feed_break(_at(10, 3))
        emitted = agg.flush(_at_s(10, 11, 30))
        assert [bar.interval_begin for _label, bar in emitted] == []

    def test_fill_resumes_only_after_a_fresh_real_bar(self) -> None:
        """Self-healing: the first real bar after the break re-seeds the carry.

        Given a break followed by fresh real data at a NEW price,
        When later windows are empty,
        Then they fill at the new price — so the break costs only the windows
            it actually spans, and forward-fill is not disabled permanently.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(5):
            agg.fold(_candle("A", _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        agg.suspend_across_feed_break(_at(10, 10))
        for minute in range(10, 15):
            agg.fold(_candle("A", _at(10, minute), close=77.0))
        emitted = agg.flush(_at_s(10, 21, 30))
        bars = {bar.interval_begin: bar for _label, bar in emitted}
        assert bars[_at(10, 10)].close == 77.0
        fill = bars[_at(10, 15)]
        assert fill.open == fill.high == fill.low == fill.close == 77.0
        assert fill.volume == 0.0
        assert fill.trades == 0

    def test_window_opening_after_the_break_completes_normally(self) -> None:
        """The epoch moves forward, it does not poison everything after it.

        Given a break at 10:03,
        When a window opens fully after it and every minute is observed,
        Then it emits as a normal complete bar.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        agg.suspend_across_feed_break(_at(10, 3))
        for minute in range(5, 11):
            agg.fold(_candle("A", _at(10, minute), close=60.0))
        emitted = agg.flush(_at_s(10, 11, 30))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 5) in begins
        assert _at(10, 0) not in begins

    def test_break_is_floored_to_the_minute_like_the_startup_epoch(self) -> None:
        """Re-arming reuses ``set_live_epoch``, so it inherits its flooring.

        Given a break recorded at 10:05:45,
        When a window opening at 10:05 is fully observed,
        Then it still emits — the same reasoning as a restart landing
            partway through a minute.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        agg.suspend_across_feed_break(_at_s(10, 5, 45))
        for minute in range(5, 11):
            agg.fold(_candle("A", _at(10, minute), close=60.0))
        emitted = agg.flush(_at_s(10, 11, 30))
        assert _at(10, 5) in [bar.interval_begin for _label, bar in emitted]

    def test_break_affects_every_symbol(self) -> None:
        """A socket carries every symbol, so a break darkens all of them.

        Given two symbols both carrying a close,
        When the feed breaks,
        Then neither forward-fills — the gap is a property of the connection,
            not of one instrument.
        """
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for symbol in ("A", "B"):
            for minute in range(5):
                agg.fold(_candle(symbol, _at(10, minute), close=50.0))
        agg.flush(_at_s(10, 6, 30))
        agg.suspend_across_feed_break(_at(10, 10))
        assert agg.flush(_at_s(10, 31, 30)) == []


class TestLiveEpochFloor:
    """CA-1: the live epoch is floored to the minute so a restart mid-first-minute keeps its bar."""

    def test_epoch_floored_to_minute_emits_first_minute_window(self) -> None:
        """A restart at 10:00:30 still emits the [10:00,10:05) window it opened in."""
        agg = CandleAggregator(["5m"])
        agg.set_live_epoch(_at_s(10, 0, 30))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(0, 7):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) in begins

    def test_epoch_floor_still_suppresses_later_minute_window(self) -> None:
        """A restart at 10:02:30 still suppresses [10:00,10:05) (earlier minutes were missed)."""
        agg = CandleAggregator(["5m"])
        agg.set_live_epoch(_at_s(10, 2, 30))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(0, 12):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) not in begins
        assert _at(10, 5) in begins

    def test_constructor_epoch_also_floored_to_minute(self) -> None:
        """The constructor ``live_epoch`` is floored to the minute as well."""
        agg = CandleAggregator(["5m"], live_epoch=_at_s(10, 0, 45))
        emitted: list[tuple[str, CandleUpdate]] = []
        for minute in range(0, 7):
            emitted += agg.fold(_candle("A", _at(10, minute)))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) in begins

    def test_forward_fill_epoch_straddle_window_emits_best_effort(self) -> None:
        """FF + CA-1 floor: the restart-epoch window emits best-effort if its open minute is absent.

        A restart at 10:00:30 floors the epoch to 10:00, so [10:00,10:05) is
        trustworthy. With forward-fill ON the first-minute requirement is dropped,
        so even with minute 10:00 genuinely absent the window emits best-effort
        from 10:01-10:04 — intended (an absent minute is no-trade; the venue
        snapshot delivers it if it traded), and strictly better than suppressing
        the whole window (dual-Codex-reviewed).
        """
        agg = CandleAggregator(["5m"], forward_fill=True)
        agg.set_live_epoch(_at_s(10, 0, 30))
        for minute in range(1, 5):
            agg.fold(_candle("A", _at(10, minute), close=100.0 + minute))
        emitted = agg.flush(_at_s(10, 5, 31))
        bars = {bar.interval_begin: bar for _label, bar in emitted}
        assert _at(10, 0) in bars
        assert bars[_at(10, 0)].close == 104.0


class TestFlushGrace:
    """FF-1: flush_grace withholds a just-ended minute/window until a late final frame can arrive."""

    def test_flush_grace_withholds_just_ended_window(self) -> None:
        """A trailing window is not sealed until the flush grace past its end has elapsed."""
        agg = CandleAggregator(
            ["5m"], live_epoch=_at(10, 0), forward_fill=True, flush_grace_seconds=5.0
        )
        for minute in range(0, 5):
            agg.fold(_candle("A", _at(10, minute)))
        assert agg.flush(_at_s(10, 5, 3)) == []
        emitted = agg.flush(_at_s(10, 5, 6))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) in begins

    def test_zero_flush_grace_seals_at_boundary(self) -> None:
        """With no grace (the default) the trailing window seals as soon as the boundary passes."""
        agg = CandleAggregator(["5m"], live_epoch=_at(10, 0), forward_fill=True)
        for minute in range(0, 5):
            agg.fold(_candle("A", _at(10, minute)))
        emitted = agg.flush(_at_s(10, 5, 3))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert _at(10, 0) in begins

    def test_flush_grace_seals_exactly_at_boundary_plus_grace(self) -> None:
        """At exactly boundary+grace the window seals once (inclusive: effective == boundary)."""
        agg = CandleAggregator(
            ["5m"], live_epoch=_at(10, 0), forward_fill=True, flush_grace_seconds=5.0
        )
        for minute in range(0, 5):
            agg.fold(_candle("A", _at(10, minute)))
        emitted = agg.flush(_at_s(10, 5, 5))
        begins = [bar.interval_begin for _label, bar in emitted]
        assert begins.count(_at(10, 0)) == 1
