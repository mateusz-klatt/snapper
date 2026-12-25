"""Unit tests for ``TradeCandleBuilder`` + ``enqueue_or_drop_oldest_candle``.

The builder is the shared kernel behind candle synthesis for any
exchange whose WS feed lacks a server-side OHLC channel
(Kraken Equities, Kraken Futures). The helper module sits outside
the per-exchange test files because the same kernel powers multiple
clients; testing it once here is cheaper than duplicating the same
assertions inside every client test file.
"""

import asyncio
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Literal

import pytest
from loguru import logger

from snapper.infrastructure.exchanges import _trade_candle_builder as tcb
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleRetentionPolicy
from snapper.infrastructure.exchanges._trade_candle_builder import enqueue_or_drop_oldest_candle
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate


def _trade(
    symbol: str,
    price: float,
    quantity: float,
    ts: datetime,
) -> TradeUpdate:
    """Build a minimal ``TradeUpdate`` for one trade fold step.

    Missing identities preserve legitimate equal trades. Identity regressions
    supply actual distinct or repeated stable IDs explicitly.
    """
    return TradeUpdate(
        symbol=symbol,
        side="buy",
        quantity=quantity,
        price=price,
        ord_type="fill",
        timestamp=ts,
        trade_id=None,
    )


def _builder(
    retention: TradeCandleRetentionPolicy = TradeCandleRetentionPolicy(),
) -> TradeCandleBuilder:
    """Provide complete synthetic history from before every fixture's first minute."""
    return TradeCandleBuilder(history_start=datetime(2000, 1, 1, tzinfo=UTC), retention=retention)


_AFTER_ALL = datetime(2100, 1, 1, tzinfo=UTC)
"""A wall clock past every test trade, so that all open minutes are emitted."""

_SILENCE_GRACE = 180.0
"""The delayed feed's own grace for a symbol that stopped trading."""


@dataclass
class _Clock:
    """A settable stand-in for the builder module's ``monotonic``."""

    now: float = 100.0

    def __call__(self) -> float:
        """Return the current fake monotonic reading."""
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Replace the builder module's ``monotonic`` so that ``gap_s`` is deterministic."""
    fake = _Clock()
    monkeypatch.setattr(tcb, "monotonic", fake)
    return fake


class TestTradeCandleBuilder:
    """Tests for the per-minute OHLCV accumulator."""

    @pytest.mark.parametrize("close_method", ["wall_clock", "later_trade", "silence"])
    def test_late_correction_retains_the_entire_emitted_minute(
        self,
        close_method: Literal["wall_clock", "later_trade", "silence"],
        clock: _Clock,
    ) -> None:
        """A late correction includes original trades and preserves event-time OHLC.

        Given: A two-trade minute has already been emitted through a real pop path,
        When: Earlier and later event-time trades arrive for that same minute,
        Then: Its replacement retains all four trades, their volume, and full-minute VWAP.
        """
        minute = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        builder = _builder()
        builder.update(_trade("X-USD", 100.0, 2.0, minute + timedelta(seconds=20)))
        builder.update(_trade("X-USD", 110.0, 1.0, minute + timedelta(seconds=40)))
        if close_method == "wall_clock":
            emitted = builder.pop_completed(minute + timedelta(minutes=1))
        else:
            if close_method == "later_trade":
                builder.update(_trade("X-USD", 120.0, 1.0, minute + timedelta(minutes=3)))
            else:
                clock.now += 200.0
            emitted = builder.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert len(emitted) == 1
        assert emitted[0].volume == 3.0
        assert emitted[0].trades == 2

        builder.update(_trade("X-USD", 90.0, 3.0, minute + timedelta(seconds=5)))
        builder.update(_trade("X-USD", 105.0, 4.0, minute + timedelta(seconds=55)))
        corrected = [
            candle
            for candle in builder.pop_completed(_AFTER_ALL)
            if candle.interval_begin == minute
        ]

        assert len(corrected) == 1
        candle = corrected[0]
        assert (candle.open, candle.high, candle.low, candle.close) == (90.0, 110.0, 90.0, 105.0)
        assert candle.volume == 10.0
        assert candle.trades == 4
        assert candle.vwap == 100.0

    def test_first_trade_sets_open_high_low_close(self) -> None:
        """A single trade in a fresh minute produces a candle where OHLC == price.

        Given: An empty builder,
        When: One trade is folded,
        Then: ``active_buckets`` becomes 1 and a later ``pop_completed``
            past the bucket's minute returns ``open=high=low=close=price``,
            ``volume=quantity``, ``trades=1``, ``vwap=price``.
        """
        minute = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        b = _builder()
        b.update(_trade("BTC-USD-PERP", price=50000.0, quantity=0.5, ts=minute))
        assert b.active_buckets() == 1
        candles = b.pop_completed(minute + timedelta(minutes=1))
        assert len(candles) == 1
        c = candles[0]
        assert c.symbol == "BTC-USD-PERP"
        assert c.open == c.high == c.low == c.close == pytest.approx(50000.0)
        assert c.volume == pytest.approx(0.5)
        assert c.trades == 1
        assert c.vwap == pytest.approx(50000.0)
        assert c.interval == 60
        assert b.active_buckets() == 0

    def test_subsequent_trades_widen_high_low_and_volume(self) -> None:
        """Repeated trades in the same minute widen OHLC and accumulate volume.

        Given: Three trades in the same minute at prices 100 / 110 / 95,
            quantities 1 / 2 / 1,
        When: ``pop_completed`` runs after the minute closes,
        Then: ``open=100``, ``high=110``, ``low=95``, ``close=95``,
            ``volume=4``, ``trades=3``, ``vwap`` is the volume-weighted
            mean (``(100*1+110*2+95*1)/4``).
        """
        minute = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        b = _builder()
        b.update(_trade("MNQM6-CME", 100.0, 1.0, minute))
        b.update(_trade("MNQM6-CME", 110.0, 2.0, minute + timedelta(seconds=10)))
        b.update(_trade("MNQM6-CME", 95.0, 1.0, minute + timedelta(seconds=20)))
        candles = b.pop_completed(minute + timedelta(minutes=1))
        assert len(candles) == 1
        c = candles[0]
        assert c.open == pytest.approx(100.0)
        assert c.high == pytest.approx(110.0)
        assert c.low == pytest.approx(95.0)
        assert c.close == pytest.approx(95.0)
        assert c.volume == pytest.approx(4.0)
        assert c.trades == 3
        assert c.vwap == pytest.approx((100.0 + 220.0 + 95.0) / 4.0)

    def test_active_minute_not_emitted(self) -> None:
        """The bucket for the *current* minute is left in place — only strictly past minutes are emitted.

        Given: A trade in the current minute,
        When: ``pop_completed`` is called with ``now`` still inside
            that same minute,
        Then: No candles are emitted and the bucket remains live.
        """
        minute = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        b = _builder()
        b.update(_trade("BTC-USD-PERP", 50000.0, 0.1, minute))
        candles = b.pop_completed(minute + timedelta(seconds=45))
        assert candles == []
        assert b.active_buckets() == 1

    def test_separate_minutes_emit_independently(self) -> None:
        """Trades in two different minutes produce two candles.

        Given: A trade in minute M and another in minute M+1,
        When: ``pop_completed`` runs at minute M+2,
        Then: Two candles are returned (one per minute) and the
            accumulator is empty afterwards.
        """
        m1 = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        m2 = m1 + timedelta(minutes=1)
        b = _builder()
        b.update(_trade("ETH-USD-PERP", 3000.0, 1.0, m1 + timedelta(seconds=5)))
        b.update(_trade("ETH-USD-PERP", 3010.0, 1.0, m2 + timedelta(seconds=5)))
        candles = b.pop_completed(m2 + timedelta(minutes=1))
        assert len(candles) == 2
        opens = sorted(c.open for c in candles)
        assert opens == [pytest.approx(3000.0), pytest.approx(3010.0)]
        assert b.active_buckets() == 0

    def test_zero_volume_branch_carries_the_close_as_vwap(self) -> None:
        """An accumulator with zero volume yields a ``vwap == close`` candle.

        Given: A trade with ``quantity == 0`` (a degenerate but
            schema-legal case — exchanges occasionally send these for
            informational fills),
        When: The minute closes and ``pop_completed`` runs,
        Then: The emitted candle carries its own close as VWAP, never 0.0.

        The bucket exists only because a trade was accumulated into it, so
        its OHLC names a real traded price. A volume-weighted mean is
        undefined without volume, and zero is the one answer that is
        affirmatively wrong: it would price a valid bar at nothing for every
        reader that joins on VWAP. This matches the same guard in
        ``CandleAggregator._to_candle_update`` and in ``_build_rows`` in
        ``scripts/backfill_synth_candles.py``; all three feed the same
        durable candle plane and must agree.
        """
        minute = datetime(2026, 5, 12, 18, 30, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 1.0, 0.0, minute))
        candles = b.pop_completed(minute + timedelta(minutes=1))
        assert len(candles) == 1
        assert candles[0].volume == pytest.approx(0.0)
        assert candles[0].vwap == pytest.approx(1.0)
        assert candles[0].close == pytest.approx(1.0)


class TestTradeCandleBuilderEventWatermark:
    """Tests for the delayed-feed event-clock completion path."""

    def test_watermark_none_until_first_trade_then_monotonic(self) -> None:
        """The watermark starts ``None`` and only ever advances forward.

        Given: A fresh builder,
        When: Trades fold in out-of-order timestamps,
        Then: ``watermark`` is ``None`` initially, becomes the first
            trade's timestamp, ignores an earlier trade, and advances on a
            later trade.
        """
        b = _builder()
        assert b.watermark is None
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b.update(_trade("MCLQ6-CME", 89.5, 1.0, m + timedelta(seconds=30)))
        assert b.watermark == m + timedelta(seconds=30)
        b.update(_trade("MCLQ6-CME", 89.6, 1.0, m + timedelta(seconds=10)))
        assert b.watermark == m + timedelta(seconds=30)
        b.update(_trade("MCLQ6-CME", 89.7, 1.0, m + timedelta(seconds=50)))
        assert b.watermark == m + timedelta(seconds=50)

    def test_symbol_clock_returns_empty_before_first_trade(self) -> None:
        """Without a trade there is nothing to close.

        Given: A fresh builder with no trades,
        When: ``pop_completed_by_symbol_clock`` runs,
        Then: It returns ``[]``.
        """
        assert _builder().pop_completed_by_symbol_clock(_SILENCE_GRACE) == []

    def test_symbol_clock_accumulates_delayed_batches_into_one_candle(self) -> None:
        """Delayed multi-batch trades for one minute fold into ONE candle.

        Regression guard for the delayed-feed fragmentation bug: three trades
        for minute M arrive across batches, then a trade in M+2 proves that M is
        over.

        Given: M trades (89.59 / 90.00 / 89.74; volumes 1 / 33 / 8) then an
            M+2 trade,
        When: ``pop_completed_by_symbol_clock`` runs,
        Then: Exactly ONE candle for M is emitted carrying the FULL minute
            (open 89.59, high 90.00, low 89.59, close 89.74, volume 42,
            trades 3); the M+2 bucket stays open.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("MCLQ6-CME", 89.59, 1.0, m + timedelta(seconds=5)))
        b.update(_trade("MCLQ6-CME", 90.00, 33.0, m + timedelta(seconds=30)))
        b.update(_trade("MCLQ6-CME", 89.74, 8.0, m + timedelta(seconds=58)))
        assert b.pop_completed_by_symbol_clock(_SILENCE_GRACE) == []
        b.update(_trade("MCLQ6-CME", 89.80, 1.0, m + timedelta(minutes=2)))
        candles = b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert len(candles) == 1
        c = candles[0]
        assert c.open == pytest.approx(89.59)
        assert c.high == pytest.approx(90.00)
        assert c.low == pytest.approx(89.59)
        assert c.close == pytest.approx(89.74)
        assert c.volume == pytest.approx(42.0)
        assert c.trades == 3
        assert b.active_buckets() == 1

    def test_update_count_increments_per_trade(self) -> None:
        """``update_count`` counts every folded trade, including out-of-order.

        Given: A fresh builder,
        When: Two trades fold (the second with an earlier timestamp),
        Then: ``update_count`` is 0, then 2 — it tracks activity regardless
            of whether a trade advances the watermark.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        assert b.update_count == 0
        b.update(_trade("X-USD", 1.0, 1.0, m))
        b.update(_trade("X-USD", 1.0, 1.0, m - timedelta(minutes=5)))
        assert b.update_count == 2

    def test_only_a_trade_of_a_later_minute_closes_a_minute_at_once(self) -> None:
        """A symbol's trades arrive in order, so its next minute ends the one before.

        Given: A trade in minute M,
        When: The symbol trades in M's last millisecond, then at the start of M+1,
        Then: M stays open after the first and closes after the second.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=10)))
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=59, milliseconds=999)))
        assert b.pop_completed_by_symbol_clock(_SILENCE_GRACE) == []
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=60)))
        candles = b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert [(c.interval_begin, c.trades) for c in candles] == [(m, 2)]

    def test_silent_symbol_closes_its_minute_after_the_grace(self, clock: _Clock) -> None:
        """A symbol that stops trading doesn't strand its last bar.

        Given: One trade ten seconds into minute M and no later one,
        When: 229 s and then 230 s of silence have passed,
        Then: M closes at 230 s, when the symbol's clock is 180 s past M's end.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=10)))
        clock.now += 229.0
        assert b.pop_completed_by_symbol_clock(_SILENCE_GRACE) == []
        clock.now += 1.0
        candles = b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert [c.interval_begin for c in candles] == [m]

    def test_arriving_trades_keep_their_minute_open(self, clock: _Clock) -> None:
        """A minute that is still being delivered stays open, whatever the wall clock says.

        Given: A trade at the end of minute M,
        When: Older trades of M keep arriving 200 s apart,
        Then: M stays open, and one candle holds all of them after the last one.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=59)))
        for second in (10, 20, 30):
            clock.now += 200.0
            b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(seconds=second)))
            assert b.pop_completed_by_symbol_clock(_SILENCE_GRACE) == []
        clock.now += 200.0
        candles = b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert [(c.interval_begin, c.trades) for c in candles] == [(m, 4)]

    def test_faster_symbol_never_splits_the_minutes_of_a_delayed_one(self, clock: _Clock) -> None:
        """Every minute gives one candle when a feed mixes two delays (#889).

        Given: One contract that arrives 240 s late and one that arrives in batches
            every 120 s, 770 to 889 s late, as measured in production,
        When: Both trade every 5 s for ten minutes and the builder is read every second,
        Then: Each contract's ten minutes give ten candles with all twelve trades.
        """
        start = datetime(2026, 12, 23, 14, 30, tzinfo=UTC)
        arrivals: dict[int, list[TradeUpdate]] = {}
        for event in range(0, 600, 5):
            at = start + timedelta(seconds=event)
            arrivals.setdefault(event + 240, []).append(_trade("FAST-BTNL", 1.0, 1.0, at))
            batch = -(-(event + 770) // 120) * 120
            arrivals.setdefault(batch, []).append(_trade("SLOW-CME", 1.0, 1.0, at))
        b = _builder()
        candles: list[CandleUpdate] = []
        for second in range(1800):
            clock.now += 1.0
            for trade in arrivals.get(second, []):
                b.update(trade)
            candles.extend(b.pop_completed_by_symbol_clock(_SILENCE_GRACE))
        rows = Counter((c.symbol, c.interval_begin) for c in candles)
        assert len(rows) == 20
        assert set(rows.values()) == {1}
        assert {c.trades for c in candles} == {12}
        assert b.late_trades_after_close == 0

    def test_open_close_track_event_order_not_arrival_order(self) -> None:
        """``open`` / ``close`` follow event-time, not arrival order.

        Regression for delayed out-of-order same-minute batches: a late older
        trade must not overwrite ``close`` and a late earliest trade must set
        ``open``.

        Given: four trades for one minute folded in NON-event order — mid
            (m+30s, 100), latest (m+50s, 105), earliest (m+5s, 95), inner
            (m+40s, 110) — then a trade that advances the watermark,
        When: the minute closes,
        Then: ``open`` = earliest-EVENT price (95), ``close`` = latest-EVENT
            price (105), ``high``=110, ``low``=95 — independent of arrival
            order.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, m + timedelta(seconds=30)))
        b.update(_trade("X-USD", 105.0, 1.0, m + timedelta(seconds=50)))
        b.update(_trade("X-USD", 95.0, 1.0, m + timedelta(seconds=5)))
        b.update(_trade("X-USD", 110.0, 1.0, m + timedelta(seconds=40)))
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(minutes=2)))
        candles = [
            c for c in b.pop_completed_by_symbol_clock(_SILENCE_GRACE) if c.interval_begin == m
        ]
        assert len(candles) == 1
        c = candles[0]
        assert c.open == pytest.approx(95.0)
        assert c.close == pytest.approx(105.0)
        assert c.high == pytest.approx(110.0)
        assert c.low == pytest.approx(95.0)

    def test_open_close_tie_semantics_on_equal_timestamps(self) -> None:
        """Equal-timestamp ties: open keeps first-arriving, close takes last.

        Given: three trades at the SAME event timestamp, arriving in sequence
            (100, 105, 110), then a trade that advances the watermark,
        When: the minute closes,
        Then: open = first-arriving (100, strict ``<`` never replaces a tie)
            and close = last-arriving (110, ``>=`` takes the latest tie) —
            the documented tie rule.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        ts = m + timedelta(seconds=30)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, ts))
        b.update(_trade("X-USD", 105.0, 1.0, ts))
        b.update(_trade("X-USD", 110.0, 1.0, ts))
        b.update(_trade("X-USD", 1.0, 1.0, m + timedelta(minutes=2)))
        c = [x for x in b.pop_completed_by_symbol_clock(_SILENCE_GRACE) if x.interval_begin == m][0]
        assert c.open == pytest.approx(100.0)
        assert c.close == pytest.approx(110.0)


class TestLateTradesAfterClose:
    """Tests for the late-trade-after-close counter and re-open WARNING.

    A trade landing in an already-emitted ``(symbol, minute)`` produces
    a corrective candle that re-fragments the SCD2 row — the 2026-06
    Kraken Equities fragmentation class. The counter is the agreed
    trigger for widening the silence grace, so these tests pin
    every accounting path: fresh re-open, fold into a re-opened bucket,
    idle flush as a close, per-symbol independence, and the zero
    steady-state.
    """

    def test_counter_zero_in_steady_state(self) -> None:
        """On-time trades never touch the late counter.

        Given: Trades folding into open minutes and a normal
            clock-driven pop,
        When: No trade targets an already-emitted minute,
        Then: ``late_trades_after_close`` stays 0.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, m + timedelta(seconds=10)))
        b.update(_trade("X-USD", 101.0, 1.0, m + timedelta(seconds=40)))
        b.update(_trade("X-USD", 102.0, 1.0, m + timedelta(minutes=3)))
        b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert b.late_trades_after_close == 0

    def test_late_trade_reopens_bucket_counts_and_warns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A late trade for an emitted minute counts and WARNs once.

        Given: Minute M emitted via the symbol-clock pop,
        When: A trade for M arrives afterwards,
        Then: The counter increments, a fresh bucket exists for M (the
            corrective candle is not lost), and the re-open WARNING was
            logged exactly once.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, m + timedelta(seconds=10)))
        b.update(_trade("X-USD", 102.0, 1.0, m + timedelta(minutes=3)))
        emitted = b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        assert [c.interval_begin for c in emitted] == [m]
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            b.update(_trade("X-USD", 99.0, 1.0, m + timedelta(seconds=50)))
        finally:
            logger.remove(sink_id)
        assert b.late_trades_after_close == 1
        assert b.active_buckets() == 2
        reopens = [rec for rec in caplog.records if "re-opens bucket" in rec.message]
        assert len(reopens) == 1

    def test_fold_into_reopened_bucket_counts_without_second_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Subsequent late trades count but do not spam the log.

        Given: A re-opened bucket for an emitted minute,
        When: Another late trade folds into the SAME re-opened bucket,
        Then: The counter increments again but no second re-open
            WARNING fires (the bucket already exists).
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, m + timedelta(seconds=10)))
        b.update(_trade("X-USD", 102.0, 1.0, m + timedelta(minutes=3)))
        b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        b.update(_trade("X-USD", 99.0, 1.0, m + timedelta(seconds=50)))
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            b.update(_trade("X-USD", 98.0, 1.0, m + timedelta(seconds=55)))
        finally:
            logger.remove(sink_id)
        assert b.late_trades_after_close == 2
        reopens = [rec for rec in caplog.records if "re-opens bucket" in rec.message]
        assert len(reopens) == 0
        final = b.pop_completed(_AFTER_ALL)
        corrective = [c for c in final if c.interval_begin == m][0]
        assert corrective.trades == 3
        assert corrective.close == pytest.approx(98.0)

    def test_close_by_silence_counts_as_close(self, clock: _Clock) -> None:
        """A minute closed by silence is part of the late-trade accounting.

        Given: A bucket that closed because its symbol was silent, which
            can re-fragment after a delivery pause,
        When: A trade for that minute arrives later,
        Then: The counter increments — closing by silence must not be
            invisible to the early-close signal.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("X-USD", 100.0, 1.0, m + timedelta(seconds=10)))
        clock.now += 230.0
        assert len(b.pop_completed_by_symbol_clock(_SILENCE_GRACE)) == 1
        b.update(_trade("X-USD", 99.0, 1.0, m + timedelta(seconds=50)))
        assert b.late_trades_after_close == 1

    def test_late_accounting_is_per_symbol(self) -> None:
        """Closing one symbol's minute does not mark another's late.

        Given: Symbol A's minute M emitted while symbol B never traded,
        When: B trades in minute M and A trades in a LATER minute,
        Then: Neither counts as late — the closed-minute watermark is
            per symbol and only minutes at or before it count.
        """
        m = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        b = _builder()
        b.update(_trade("A-USD", 100.0, 1.0, m + timedelta(seconds=10)))
        b.update(_trade("A-USD", 102.0, 1.0, m + timedelta(minutes=3)))
        b.pop_completed_by_symbol_clock(_SILENCE_GRACE)
        b.update(_trade("B-USD", 50.0, 1.0, m + timedelta(seconds=20)))
        b.update(_trade("A-USD", 103.0, 1.0, m + timedelta(minutes=4)))
        assert b.late_trades_after_close == 0


class TestRetainedTradeHistory:
    """Keep complete correction state while refusing gaps, conflicts, and capacity loss."""

    @pytest.mark.parametrize("receipt_seconds", [0, 10])
    def test_live_receipt_fences_an_old_first_event(self, receipt_seconds: int) -> None:
        """A delayed first event cannot certify a minute before actual live observation.

        Given: The first received event belongs to the preceding minute,
        When: Receipt begins exactly at a minute edge or ten seconds later,
        Then: Only whole minutes beginning at or after receipt are eligible.
        """
        minute = datetime(2026, 10, 28, 21, 31, tzinfo=UTC)
        observed = minute + timedelta(seconds=receipt_seconds)
        builder = TradeCandleBuilder()
        builder.update(
            _trade("BTC-USD", 100.0, 1.0, minute - timedelta(seconds=1)),
            observed_at=observed,
        )
        builder.update(
            _trade("BTC-USD", 110.0, 2.0, minute + timedelta(seconds=20)),
            observed_at=minute + timedelta(seconds=21),
        )
        builder.update(
            _trade("BTC-USD", 120.0, 3.0, minute + timedelta(minutes=1, seconds=5)),
            observed_at=minute + timedelta(minutes=1, seconds=6),
        )
        builder.update(
            _trade("BTC-USD", 130.0, 4.0, minute + timedelta(minutes=1, seconds=10)),
            observed_at=minute + timedelta(minutes=1, seconds=11),
        )

        candles = builder.pop_completed(minute + timedelta(minutes=2))

        assert [c.interval_begin for c in candles] == (
            [minute, minute + timedelta(minutes=1)]
            if receipt_seconds == 0
            else [minute + timedelta(minutes=1)]
        )
        assert candles[-1].trades == 2
        assert candles[-1].volume == 7.0

    def test_a_later_new_symbol_keeps_its_own_cold_start_guard(self) -> None:
        """An earlier symbol's live boundary cannot certify a new symbol's first minute.

        Given: One symbol was observed before a different symbol first appears,
        When: The later symbol supplies a trade partway through its first minute,
        Then: That first partial minute remains refused until its next minute.
        """
        minute = datetime(2026, 10, 28, 21, 31, tzinfo=UTC)
        builder = TradeCandleBuilder()
        builder.update(_trade("BTC-USD", 100.0, 1.0, minute), observed_at=minute)
        later = minute + timedelta(minutes=4)
        builder.update(
            _trade("ETH-USD", 10.0, 1.0, later + timedelta(seconds=10)),
            observed_at=later + timedelta(seconds=11),
        )
        assert builder.pop_completed(_AFTER_ALL) == []

        builder.update(
            _trade("ETH-USD", 11.0, 2.0, later + timedelta(minutes=1)),
            observed_at=later + timedelta(minutes=1, seconds=1),
        )

        candles = builder.pop_completed(_AFTER_ALL)
        assert [(c.symbol, c.interval_begin) for c in candles] == [
            ("ETH-USD", later + timedelta(minutes=1))
        ]

    @pytest.mark.parametrize(
        "observed",
        [datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=1)))],
    )
    def test_live_receipt_boundary_requires_utc(self, observed: datetime) -> None:
        """Reject ambiguous receipt clocks before changing retained state or activity.

        Given: An actual receipt boundary is naive or uses a non-UTC offset,
        When: A live trade is passed to the builder,
        Then: Validation fails before any activity or retained state changes.
        """
        builder = TradeCandleBuilder()
        trade = _trade("BTC-USD", 100.0, 1.0, datetime(2026, 1, 1, tzinfo=UTC))
        with pytest.raises(ValueError, match="observation time must be UTC"):
            builder.update(trade, observed_at=observed)
        assert builder.update_count == 0
        assert builder.watermark is None

    def test_restart_withholds_unknown_first_minute_and_older_fragments(self) -> None:
        """A new live instance cannot overwrite a prior process's candle with startup fragments."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = TradeCandleBuilder()
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(seconds=20)))
        builder.update(_trade("X", 90.0, 2.0, minute - timedelta(seconds=10)))
        assert builder.pop_completed(_AFTER_ALL) == []
        assert builder.refused_trades == 2
        builder.update(_trade("X", 110.0, 3.0, minute + timedelta(minutes=1)))
        assert builder.pop_completed(_AFTER_ALL)[0].volume == 3.0
        restarted = TradeCandleBuilder()
        restarted.update(_trade("X", 120.0, 1.0, minute + timedelta(minutes=1, seconds=30)))
        assert restarted.pop_completed(_AFTER_ALL) == []

    def test_known_history_start_does_not_certify_partial_leading_minute(self) -> None:
        """An actual mid-minute history boundary withholds only its partial leading bar."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = TradeCandleBuilder(history_start=minute + timedelta(seconds=15))
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(seconds=20)))
        builder.update(_trade("X", 110.0, 2.0, minute + timedelta(minutes=1)))
        assert [c.interval_begin for c in builder.pop_completed(_AFTER_ALL)] == [
            minute + timedelta(minutes=1)
        ]

    @pytest.mark.parametrize(
        "start",
        [datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=1)))],
    )
    def test_history_boundary_requires_utc(self, start: datetime) -> None:
        """Reject ambiguous or non-UTC coverage boundaries."""
        with pytest.raises(ValueError, match="must be UTC"):
            TradeCandleBuilder(history_start=start)

    @pytest.mark.parametrize(
        "overrides",
        [
            {"closed_minutes_per_symbol": 0},
            {"max_buckets": 0},
            {"max_trade_ids": 0},
            {"max_symbols": 0},
        ],
    )
    def test_policy_requires_positive_limits(self, overrides: dict[str, int]) -> None:
        """Every independent memory budget must retain at least one item."""
        with pytest.raises(ValueError, match="must be positive"):
            TradeCandleRetentionPolicy(**overrides)

    def test_stable_id_redelivery_is_ignored_before_and_after_emission(self) -> None:
        """An exact redelivery never changes volume or dirties an already-emitted bar."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        trade = replace(_trade("X", 100.0, 2.0, minute), trade_id="one")
        builder = _builder()
        builder.update(trade)
        builder.update(trade)
        candle = builder.pop_completed(_AFTER_ALL)[0]
        builder.update(trade)
        assert builder.pop_completed(_AFTER_ALL) == []
        assert (candle.volume, candle.trades) == (2.0, 1)
        assert builder.duplicate_trades == 2
        assert builder.update_count == 3
        assert builder.late_trades_after_close == 0
        assert builder.retained_trade_ids == 1

    @pytest.mark.parametrize("identified", [False, True])
    def test_equal_trades_remain_distinct_without_a_shared_id(self, identified: bool) -> None:
        """Equal payloads represent two trades unless one stable ID proves redelivery."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        trade = _trade("X", 100.0, 2.0, minute)
        builder = _builder()
        builder.update(replace(trade, trade_id="one" if identified else None))
        builder.update(replace(trade, trade_id="two" if identified else None))
        candle = builder.pop_completed(_AFTER_ALL)[0]
        assert (candle.volume, candle.trades) == (4.0, 2)

    def test_trade_identity_is_scoped_to_symbol(self) -> None:
        """Different products may legitimately reuse the same stable trade ID."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder()
        for symbol in ["X", "Y"]:
            builder.update(replace(_trade(symbol, 100.0, 1.0, minute), trade_id="one"))
        assert len(builder.pop_completed(_AFTER_ALL)) == 2
        assert builder.retained_trade_ids == 2

    def test_changed_id_payload_invalidates_the_whole_minute(self) -> None:
        """Contradictory source identity cannot publish a revised partial or guessed candle."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        trade = replace(_trade("X", 100.0, 1.0, minute), trade_id="one")
        builder = _builder()
        builder.update(trade)
        builder.pop_completed(_AFTER_ALL)
        builder.update(replace(trade, price=110.0))
        builder.update(replace(trade, trade_id="two"))
        assert builder.pop_completed(_AFTER_ALL) == []
        assert builder.refused_trades == 2
        assert builder.retained_trade_ids == 0

    @pytest.mark.parametrize("target_exists", [False, True])
    def test_changed_id_timestamp_refuses_both_affected_minutes(self, target_exists: bool) -> None:
        """A moved stable identity never leaves either minute publishable from inconsistent evidence."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        trade = replace(_trade("X", 100.0, 1.0, minute), trade_id="one")
        builder = _builder()
        builder.update(trade)
        if target_exists:
            builder.update(replace(trade, timestamp=minute + timedelta(minutes=1), trade_id="two"))
        builder.update(replace(trade, timestamp=minute + timedelta(minutes=1)))
        assert builder.pop_completed(_AFTER_ALL) == []
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=1)))
        assert builder.pop_completed(_AFTER_ALL) == []

    def test_retention_evicts_whole_closed_minutes_and_refuses_old_fragments(self) -> None:
        """A bounded closed history permits full recent corrections and refuses evicted history."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(closed_minutes_per_symbol=2))
        for offset in range(3):
            trade = _trade("X", 100.0 + offset, 1.0, minute + timedelta(minutes=offset))
            builder.update(replace(trade, trade_id=str(offset)))
            builder.pop_completed(_AFTER_ALL)
        assert builder.retained_buckets == builder.retained_trade_ids == 2
        builder.update(_trade("X", 90.0, 1.0, minute + timedelta(seconds=20)))
        assert builder.pop_completed(_AFTER_ALL) == []
        builder.update(_trade("X", 99.0, 2.0, minute + timedelta(minutes=1, seconds=20)))
        assert builder.pop_completed(_AFTER_ALL)[0].volume == 3.0

    def test_default_retention_corrects_a_nine_minute_old_candle(self) -> None:
        """The live default covers multi-minute delayed corrections with original economics intact."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder()
        for offset in range(10):
            builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=offset)))
            builder.pop_completed(_AFTER_ALL)
        builder.update(_trade("X", 110.0, 2.0, minute + timedelta(seconds=30)))
        candle = builder.pop_completed(_AFTER_ALL)[0]
        assert candle.interval_begin == minute
        assert (candle.volume, candle.trades, candle.open, candle.close) == (3.0, 2, 100.0, 110.0)

    def test_active_bucket_eviction_cannot_recreate_a_fragment(self) -> None:
        """Accumulator capacity loss fences an unfinished minute through its later close."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(max_buckets=1))
        builder.update(_trade("X", 100.0, 1.0, minute))
        builder.update(_trade("X", 110.0, 2.0, minute + timedelta(minutes=1)))
        builder.update(_trade("X", 90.0, 3.0, minute + timedelta(seconds=30)))
        candles = builder.pop_completed(_AFTER_ALL)
        assert [(c.interval_begin, c.volume) for c in candles] == [
            (minute + timedelta(minutes=1), 2.0)
        ]
        assert builder.refused_trades == 1
        assert builder.retained_buckets == 1

    def test_capacity_loss_cannot_admit_an_older_unknown_minute(self) -> None:
        """Evicting newer state cannot make an older first fragment look newly complete."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(max_buckets=1))
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=2)))
        builder.update(_trade("X", 90.0, 1.0, minute + timedelta(minutes=1)))
        assert builder.pop_completed(_AFTER_ALL) == []

    def test_id_budget_loss_invalidates_an_active_minute(self) -> None:
        """An exhausted ID budget drops the whole active accumulator instead of forgetting one ID."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        trade = _trade("X", 100.0, 1.0, minute)
        builder = _builder(TradeCandleRetentionPolicy(max_trade_ids=1))
        builder.update(replace(trade, trade_id="one"))
        builder.update(replace(trade, trade_id="two"))
        builder.update(replace(trade, trade_id="three"))
        assert builder.pop_completed(_AFTER_ALL) == []
        assert builder.retained_trade_ids == builder.retained_buckets == 0
        assert builder.refused_trades == 2

    def test_id_budget_evicts_entire_other_buckets(self) -> None:
        """Capacity can retain a new complete bucket after removing all older bucket identities."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(max_trade_ids=1))
        builder.update(_trade("NO-ID", 100.0, 1.0, minute))
        builder.update(replace(_trade("X", 100.0, 1.0, minute), trade_id="one"))
        builder.update(replace(_trade("Y", 110.0, 2.0, minute), trade_id="two"))
        assert [c.symbol for c in builder.pop_completed(_AFTER_ALL)] == ["Y"]
        assert builder.retained_trade_ids == 1

    def test_symbol_history_eviction_reinstates_cold_start(self) -> None:
        """Losing a symbol fence cannot let its returning first minute overwrite history."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(max_symbols=1))
        builder.update(_trade("X", 100.0, 1.0, minute))
        builder.update(_trade("Y", 100.0, 1.0, minute))
        builder.update(_trade("Y", 100.0, 1.0, minute + timedelta(minutes=1)))
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=2)))
        assert builder.pop_completed(_AFTER_ALL) == []
        builder.update(_trade("X", 100.0, 2.0, minute + timedelta(minutes=3)))
        assert builder.pop_completed(_AFTER_ALL)[0].volume == 2.0
        assert builder.tracked_symbols == builder.retained_buckets == 1

    def test_history_eviction_keeps_lost_active_minutes_fenced_after_old_replay(self) -> None:
        """An older warmup replay cannot erase the fence of a newer evicted active minute."""
        minute = datetime(2026, 6, 8, 14, 39, tzinfo=UTC)
        builder = _builder(TradeCandleRetentionPolicy(max_symbols=1))
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=5)))
        builder.update(_trade("Y", 100.0, 1.0, minute + timedelta(minutes=6)))
        builder.update(_trade("X", 100.0, 1.0, minute + timedelta(minutes=2)))
        builder.update(_trade("X", 110.0, 2.0, minute + timedelta(minutes=5)))
        assert builder.pop_completed(_AFTER_ALL) == []
        builder.update(_trade("X", 120.0, 3.0, minute + timedelta(minutes=7)))
        assert builder.pop_completed(_AFTER_ALL)[0].volume == 3.0


class TestEnqueueOrDropOldestCandle:
    """Tests for the bounded candle queue helper."""

    def test_enqueue_normal(self) -> None:
        """Enqueue succeeds while capacity is available.

        Given: A bounded queue with capacity 2 holding one candle,
        When: A second candle is enqueued via the helper,
        Then: The queue size becomes 2 and the call did not drop
            the existing item.
        """
        q: asyncio.Queue[CandleUpdate] = asyncio.Queue(maxsize=2)
        seed = CandleUpdate(
            symbol="X",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            vwap=1.0,
            trades=1,
            volume=1.0,
            interval_begin=datetime(2026, 5, 12, 18, 0, tzinfo=UTC),
            interval=60,
        )
        q.put_nowait(seed)
        enqueue_or_drop_oldest_candle(q, seed, "test-candle")
        assert q.qsize() == 2

    def test_drops_oldest_when_full(self) -> None:
        """Helper drops the oldest candle when the queue is at capacity.

        Given: A bounded queue with capacity 1 already holding a
            candle,
        When: ``enqueue_or_drop_oldest_candle`` is called with a new
            candle,
        Then: The new candle is in the queue and the previous one is
            gone — first-in-first-out semantics under backpressure.
        """
        q: asyncio.Queue[CandleUpdate] = asyncio.Queue(maxsize=1)
        first = CandleUpdate(
            symbol="OLD",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            vwap=1.0,
            trades=1,
            volume=1.0,
            interval_begin=datetime(2026, 5, 12, 18, 0, tzinfo=UTC),
            interval=60,
        )
        second = CandleUpdate(
            symbol="NEW",
            open=2.0,
            high=2.0,
            low=2.0,
            close=2.0,
            vwap=2.0,
            trades=1,
            volume=1.0,
            interval_begin=datetime(2026, 5, 12, 18, 1, tzinfo=UTC),
            interval=60,
        )
        q.put_nowait(first)
        enqueue_or_drop_oldest_candle(q, second, "test-candle")
        assert q.qsize() == 1
        assert q.get_nowait().symbol == "NEW"

    def test_drop_log_is_rate_limited(self, caplog: pytest.LogCaptureFixture) -> None:
        """50 drops within one rate-limit window collapse to <=1 warning.

        Given: A capacity-1 queue and a freshly-reset drop counter,
        When: 50 drop-oldest events fire under the same wall-clock
            window,
        Then: At most one summary log line is emitted (matches the
            per-second rate limit other queue helpers share).
        """
        tcb._drop_counters.clear()
        q: asyncio.Queue[CandleUpdate] = asyncio.Queue(maxsize=1)
        seed = CandleUpdate(
            symbol="X",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            vwap=1.0,
            trades=1,
            volume=1.0,
            interval_begin=datetime(2026, 5, 12, 18, 0, tzinfo=UTC),
            interval=60,
        )
        q.put_nowait(seed)
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            for _ in range(50):
                enqueue_or_drop_oldest_candle(q, seed, "candle-label")
        finally:
            logger.remove(sink_id)
        tcb._drop_counters.clear()
        summaries = [rec for rec in caplog.records if "candle-label queue full" in rec.message]
        assert len(summaries) <= 1


_CONFLICT_MINUTE = datetime(2026, 11, 10, 18, 40, tzinfo=UTC)
_CONFLICT_MINUTE_TS = int(_CONFLICT_MINUTE.timestamp())
_CONFLICT_ID = "7706614438048191161"


def _identified_fill(trade_id: str = _CONFLICT_ID, minute_offset: int = 0) -> TradeUpdate:
    """Build one identified fill 3 ms into the conflict minute, shifted by whole minutes."""
    return TradeUpdate(
        symbol="MESZ6-CME",
        side="buy",
        quantity=1.0,
        price=6500.25,
        ord_type="fill",
        timestamp=_CONFLICT_MINUTE + timedelta(minutes=minute_offset, milliseconds=3),
        trade_id=trade_id,
    )


def _warnings_during(action: Callable[[], None]) -> list[str]:
    """Collect the warning messages a builder action writes."""
    messages: list[str] = []
    sink_id = logger.add(messages.append, format="{message}", level="WARNING")
    try:
        action()
    finally:
        logger.remove(sink_id)
    return [message.rstrip("\n") for message in messages]


def _conflict_line(minute_ts: int, refused: int, detail: str) -> str:
    """Return the complete bounded warning expected for one conflicting delivery."""
    return (
        "Withholding unproven trade candle: symbol=MESZ6-CME "
        f"minute={minute_ts} reason=conflicting_trade_id refused={refused} {detail}"
    )


class TestConflictDiagnostics:
    """The conflict warning names what differs without changing any decision or log volume."""

    @pytest.mark.parametrize(
        ("field_name", "value", "pair"),
        [
            (
                "timestamp",
                _CONFLICT_MINUTE + timedelta(milliseconds=4),
                "timestamp=2026-11-10T18:40:00.003000+00:00->2026-11-10T18:40:00.004000+00:00",
            ),
            ("price", 6500.5, "price=6500.25->6500.5"),
            ("quantity", 2.0, "quantity=1.0->2.0"),
            ("side", "sell", "side=buy->sell"),
            ("ord_type", "limit", "ord_type=fill->limit"),
        ],
    )
    def test_single_field_conflict_names_exactly_that_field(
        self, clock: _Clock, field_name: str, value: datetime | float | str, pair: str
    ) -> None:
        """Given one retained fill, a redelivery differing in one field names only that field."""
        builder = _builder()
        builder.update(_identified_fill())
        clock.now = 112.345
        conflicting = replace(_identified_fill(), **{field_name: value})
        lines = _warnings_during(lambda: builder.update(conflicting))
        detail = (
            f"fields={field_name} trade_id={_CONFLICT_ID} earlier_minute={_CONFLICT_MINUTE_TS} "
            f"{pair} gap_s=12.345 totals={field_name}:1"
        )
        assert lines == [_conflict_line(_CONFLICT_MINUTE_TS, 1, detail)]
        assert builder.conflict_fields == {field_name: 1}
        assert (builder.refused_trades, builder.duplicate_trades) == (1, 0)

    def test_two_field_conflict_lists_both_in_identity_order(self, clock: _Clock) -> None:
        """Fields and value pairs follow the identity order; totals are sorted by field name."""
        builder = _builder()
        builder.update(_identified_fill())
        clock.now = 101.5
        moved = replace(
            _identified_fill(), timestamp=_CONFLICT_MINUTE + timedelta(milliseconds=4), side="sell"
        )
        lines = _warnings_during(lambda: builder.update(moved))
        detail = (
            f"fields=timestamp,side trade_id={_CONFLICT_ID} earlier_minute={_CONFLICT_MINUTE_TS} "
            "timestamp=2026-11-10T18:40:00.003000+00:00->2026-11-10T18:40:00.004000+00:00 "
            "side=buy->sell gap_s=1.500 totals=side:1,timestamp:1"
        )
        assert lines == [_conflict_line(_CONFLICT_MINUTE_TS, 1, detail)]
        assert builder.conflict_fields == {"side": 1, "timestamp": 1}

    def test_exact_redelivery_stays_a_silent_duplicate(self, clock: _Clock) -> None:
        """An identical redelivery counts as a duplicate, writes nothing and counts no field."""
        builder = _builder()
        builder.update(_identified_fill())
        clock.now = 130.0
        lines = _warnings_during(lambda: builder.update(_identified_fill()))
        assert lines == []
        assert (builder.refused_trades, builder.duplicate_trades) == (0, 1)
        assert builder.conflict_fields == {}

    def test_gap_counts_from_the_first_retained_copy(self, clock: _Clock) -> None:
        """An exact duplicate in between does not restart the gap of a later conflict."""
        builder = _builder()
        builder.update(_identified_fill())
        clock.now = 105.0
        builder.update(_identified_fill())
        clock.now = 110.0
        lines = _warnings_during(lambda: builder.update(replace(_identified_fill(), price=6501.0)))
        assert " gap_s=10.000 " in lines[0]
        assert builder.duplicate_trades == 1

    def test_suppressed_warning_still_raises_the_totals(self, clock: _Clock) -> None:
        """A second conflict in the same minute writes no line, and the next line counts it."""
        builder = _builder()
        builder.update(_identified_fill(trade_id="m-2", minute_offset=-2))
        builder.update(_identified_fill(trade_id="m-1", minute_offset=-1))
        builder.update(_identified_fill(trade_id="m+1", minute_offset=1))
        clock.now = 103.0

        def conflicts() -> None:
            """Move two identities into minute M, then a third into minute M+1."""
            for trade_id, offset in (("m-2", -2), ("m-1", -1)):
                builder.update(
                    replace(
                        _identified_fill(trade_id=trade_id, minute_offset=offset),
                        timestamp=_CONFLICT_MINUTE + timedelta(seconds=10),
                    )
                )
            builder.update(
                replace(
                    _identified_fill(trade_id="m+1", minute_offset=1),
                    timestamp=_CONFLICT_MINUTE + timedelta(minutes=1, seconds=10),
                )
            )

        lines = _warnings_during(conflicts)
        assert [line.split(" reason=")[0] for line in lines] == [
            f"Withholding unproven trade candle: symbol=MESZ6-CME minute={_CONFLICT_MINUTE_TS}",
            f"Withholding unproven trade candle: symbol=MESZ6-CME minute={_CONFLICT_MINUTE_TS + 60}",
        ]
        assert lines[0].endswith(" gap_s=3.000 totals=timestamp:1")
        assert lines[1].endswith(" gap_s=3.000 totals=timestamp:3")
        assert builder.conflict_fields == {"timestamp": 3}
        assert builder.refused_trades == 3

    def test_redelivery_after_conflict_eviction_is_still_refused(self, clock: _Clock) -> None:
        """A trade whose bucket a conflict evicted is refused again, under the same bound."""
        builder = _builder()
        builder.update(_identified_fill(trade_id="a"))
        builder.update(_identified_fill(trade_id="b"))
        clock.now = 104.0

        def conflict_then_redelivery() -> None:
            """Contradict trade a, then deliver trade b again unchanged."""
            builder.update(replace(_identified_fill(trade_id="a"), price=6501.0))
            builder.update(_identified_fill(trade_id="b"))

        lines = _warnings_during(conflict_then_redelivery)
        assert len(lines) == 1
        assert " reason=conflicting_trade_id refused=1 fields=price " in lines[0]
        assert (builder.refused_trades, builder.duplicate_trades) == (2, 0)
        assert builder.conflict_fields == {"price": 1}
        assert builder.pop_completed(_AFTER_ALL) == []

    def test_conflict_counts_are_returned_as_a_copy(self, clock: _Clock) -> None:
        """Changing the returned mapping cannot change the builder's own counts."""
        builder = _builder()
        builder.update(_identified_fill())
        builder.update(replace(_identified_fill(), side="sell"))
        counts = builder.conflict_fields
        counts["side"] = 99
        assert builder.conflict_fields == {"side": 1}

    def test_decisions_counts_candles_and_warnings_match_the_previous_behaviour(
        self, clock: _Clock
    ) -> None:
        """A fixed sequence gives the refusals, duplicates, candles and warnings of the old code."""
        builder = _builder()
        sequence = [
            _identified_fill(trade_id="a"),
            _identified_fill(trade_id="b", minute_offset=1),
            _identified_fill(trade_id="a"),
            replace(_identified_fill(trade_id="b", minute_offset=1), quantity=3.0),
            _identified_fill(trade_id="c", minute_offset=2),
            replace(_identified_fill(trade_id="d", minute_offset=2), side="sell"),
            _identified_fill(trade_id="c", minute_offset=2),
        ]

        def run() -> None:
            """Fold the whole sequence."""
            for trade in sequence:
                builder.update(trade)

        lines = _warnings_during(run)
        candles = builder.pop_completed(_AFTER_ALL)
        assert len(lines) == 1
        assert (builder.refused_trades, builder.duplicate_trades) == (1, 2)
        assert candles == [
            CandleUpdate(
                symbol="MESZ6-CME",
                open=6500.25,
                high=6500.25,
                low=6500.25,
                close=6500.25,
                vwap=6500.25,
                trades=1,
                volume=1.0,
                interval_begin=_CONFLICT_MINUTE,
                interval=60,
                complete=True,
            ),
            CandleUpdate(
                symbol="MESZ6-CME",
                open=6500.25,
                high=6500.25,
                low=6500.25,
                close=6500.25,
                vwap=6500.25,
                trades=2,
                volume=2.0,
                interval_begin=_CONFLICT_MINUTE + timedelta(minutes=2),
                interval=60,
                complete=True,
            ),
        ]


def test_forgetting_a_symbol_withholds_its_first_minute_again() -> None:
    """An interrupted stream's first minute back is withheld like a cold start.

    Given: A live builder that has emitted BTC-USD's second observed minute,
    When: The symbol's history is forgotten and trades arrive in two later minutes,
    Then: The first of those minutes is withheld and the second is emitted.
    """
    builder = TradeCandleBuilder()
    base = datetime(2026, 12, 16, 11, 0, 30, tzinfo=UTC)
    for minute in (0, 1, 2):
        builder.update(_trade("BTC-USD", 100.0, 1.0, base + timedelta(minutes=minute)))
    before = [
        bar.interval_begin.minute for bar in builder.pop_completed(base + timedelta(minutes=3))
    ]
    builder.forget_symbol_history("BTC-USD")
    for minute in (5, 6, 7):
        builder.update(_trade("BTC-USD", 100.0, 1.0, base + timedelta(minutes=minute)))
    after = [
        bar.interval_begin.minute for bar in builder.pop_completed(base + timedelta(minutes=8))
    ]
    assert before == [1, 2]
    assert after == [6, 7]


def test_forgetting_a_symbol_drops_its_open_minute() -> None:
    """The minute open when a stream broke is not emitted without its later trades.

    Given: A live builder holding an open 11:03 minute for BTC-USD and one for ETH-USD,
    When: BTC-USD's history is forgotten and the minute closes,
    Then: Only ETH-USD's 11:03 minute is emitted.
    """
    builder = _builder()
    minute = datetime(2026, 12, 16, 11, 3, 10, tzinfo=UTC)
    builder.update(_trade("BTC-USD", 100.0, 1.0, minute))
    builder.update(_trade("ETH-USD", 10.0, 1.0, minute))
    builder.forget_symbol_history("BTC-USD")
    bars = builder.pop_completed(minute + timedelta(minutes=1))
    assert [bar.symbol for bar in bars] == ["ETH-USD"]


@pytest.mark.parametrize(
    ("complete_from_minute", "expected"),
    [(19, [19, 20]), (20, [20]), (21, [])],
)
def test_first_traded_minute_of_a_live_stream_is_complete(
    complete_from_minute: int, expected: list[int]
) -> None:
    """A new symbol's first trade completes its minute only inside the live stretch.

    Given: A stream whose every trade arrived since the start of some minute.
    When: The symbol's first two trades arrive at 21:19:18 and 21:20:18.
    Then: Exactly the minutes since that start are emitted.
    """
    builder = TradeCandleBuilder()
    minute = datetime(2026, 12, 23, 21, 0, tzinfo=UTC)
    for offset in (19, 20):
        at = minute + timedelta(minutes=offset, seconds=18)
        builder.update(
            _trade("EV-EUR", 1.0, 1.0, at),
            observed_at=at,
            complete_from=minute + timedelta(minutes=complete_from_minute),
        )
    bars = builder.pop_completed(minute + timedelta(minutes=30))
    assert [bar.interval_begin.minute for bar in bars] == expected


def test_live_stretch_proves_nothing_after_an_eviction() -> None:
    """A builder that dropped a symbol for space can't trust the stream's start alone.

    Given: Room for one symbol, and BTC-USD dropped for ETH-USD within 11:00.
    When: BTC-USD trades again at 11:00 and 11:01, on a stream live since 10:00.
    Then: Its 11:00 lacks the first trade and is withheld, 11:01 and 11:02 are emitted.
    """
    builder = TradeCandleBuilder(retention=TradeCandleRetentionPolicy(max_symbols=1))
    base = datetime(2026, 12, 16, 11, 0, 5, tzinfo=UTC)
    live = base.replace(hour=10, second=0)
    for symbol, seconds in (("BTC-USD", 0), ("ETH-USD", 10), ("BTC-USD", 20)):
        builder.update(
            _trade(symbol, 1.0, 1.0, base + timedelta(seconds=seconds)), complete_from=live
        )
    for minutes in (1, 2):
        builder.update(
            _trade("BTC-USD", 1.0, 1.0, base + timedelta(minutes=minutes)), complete_from=live
        )
    bars = builder.pop_completed(base + timedelta(minutes=5))
    assert [bar.interval_begin.minute for bar in bars] == [1, 2]


def test_start_of_the_live_stretch_must_be_utc() -> None:
    """Refuse a boundary whose instant is ambiguous.

    Given: A live stretch that starts at a time without a zone.
    When: A trade is folded with it.
    Then: The builder refuses it.
    """
    with pytest.raises(ValueError, match="must be UTC"):
        TradeCandleBuilder().update(
            _trade("BTC-USD", 1.0, 1.0, datetime(2026, 12, 16, 11, tzinfo=UTC)),
            complete_from=datetime(2026, 12, 16, 11),
        )
