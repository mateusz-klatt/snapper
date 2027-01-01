"""Unit tests for the streaming candle merge helpers.

Covers :mod:`snapper.application.backtest.candle_stream` —
``stream_candles_for_instrument`` and ``merge_sorted_streams``. Tests
are scoped narrowly to the merge / iteration semantics so the engine
layer's existing tests cover behavioural integration.
"""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock

import pytest

from snapper.application.backtest.batch_processor import CandleEvent
from snapper.application.backtest.candle_stream import CandleReadWindow
from snapper.application.backtest.candle_stream import declared_warmup_bars
from snapper.application.backtest.candle_stream import merge_sorted_streams
from snapper.application.backtest.candle_stream import stream_candles_for_instrument
from snapper.data.repository_types import CandleRow
from snapper.strategies.base import BaseStrategy

NOW = datetime(2026, 5, 8, 12, 0, 0, tzinfo=UTC)


def _row(ts: datetime, close: float) -> CandleRow:
    return cast(
        CandleRow,
        {
            "open_at": ts,
            "open": close - 1.0,
            "high": close + 1.0,
            "low": close - 2.0,
            "close": close,
            "volume": 1.0,
            "vwap": close,
            "instrument": "X",
            "timeframe": "1h",
        },
    )


def _event(ts: datetime, exchange: str, instrument: str) -> CandleEvent:
    return CandleEvent(
        open_at=ts,
        exchange=exchange,
        instrument=instrument,
        row=_row(ts, 100.0),
    )


async def _stream_from(events: list[CandleEvent]) -> AsyncIterator[CandleEvent]:
    for ev in events:
        yield ev


class TestStreamCandlesForInstrument:
    """Tests for ``stream_candles_for_instrument`` async generator."""

    @pytest.mark.asyncio
    async def test_yields_each_repository_row(self) -> None:
        """Each row from the repository becomes one yielded CandleEvent."""
        repo = AsyncMock()
        t1 = NOW
        t2 = NOW + timedelta(hours=1)
        repo.get_candles = AsyncMock(return_value=[_row(t1, 100.0), _row(t2, 101.0)])

        out: list[CandleEvent] = []
        async for ev in stream_candles_for_instrument(
            repository=repo,
            source=("kraken", "BTC-USD"),
            timeframe="1h",
            window=CandleReadWindow(NOW, t2),
        ):
            out.append(ev)
        assert len(out) == 2
        assert out[0].open_at == t1
        assert out[1].open_at == t2
        assert out[0].instrument == "BTC-USD"
        assert out[0].exchange == "kraken"

    @pytest.mark.asyncio
    async def test_query_bounds_completed_bars_and_preserves_warmup(self) -> None:
        """Use the repository's bounded completed-candle read.

        Given: A run with an end date and historical candles for warmup.
        When: The stream queries the candle repository.
        Then: Both bounds are present and provisional bars are excluded.
        """
        repo = AsyncMock()
        repo.get_candles.return_value = []
        async for _ in stream_candles_for_instrument(
            repo, ("kraken", "BTC-USD"), "1h", CandleReadWindow(NOW, NOW)
        ):
            pass
        query = repo.get_candles.await_args.kwargs
        assert query["start"] < NOW
        assert query["end"] == NOW
        assert query["complete"] is True

    @pytest.mark.asyncio
    async def test_empty_repository_yields_nothing(self) -> None:
        """Empty repository result yields no events."""
        repo = AsyncMock()
        repo.get_candles = AsyncMock(return_value=[])

        out: list[CandleEvent] = []
        async for ev in stream_candles_for_instrument(
            repository=repo,
            source=("kraken", "BTC-USD"),
            timeframe="1h",
            window=CandleReadWindow(NOW, None),
        ):
            out.append(ev)
        assert out == []

    @pytest.mark.asyncio
    async def test_calls_repository_with_asc_order(self) -> None:
        """Helper passes order='asc' to honour the repository contract."""
        repo = AsyncMock()
        repo.get_candles = AsyncMock(return_value=[])

        async for _ in stream_candles_for_instrument(
            repository=repo,
            source=("kraken", "BTC-USD"),
            timeframe="1h",
            window=CandleReadWindow(NOW, None),
        ):
            pass
        repo.get_candles.assert_awaited_once()
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["order"] == "asc"
        assert kwargs["start"] is None

    @pytest.mark.asyncio
    async def test_declared_warmup_reads_latest_bars_across_gaps(self) -> None:
        """Fetch only the requested completed pre-start bars and emit them chronologically."""
        older = NOW - timedelta(days=14)
        latest = NOW - timedelta(days=2)
        repo = AsyncMock()
        repo.get_candles.side_effect = [[_row(latest, 3), _row(older, 2)], [_row(NOW, 4)]]
        events = [
            event
            async for event in stream_candles_for_instrument(
                repo, ("kraken", "BTC-USD"), "1h", CandleReadWindow(NOW, NOW, NOW, 2)
            )
        ]
        assert [event.open_at for event in events] == [older, latest, NOW]
        warmup, period = (call.kwargs for call in repo.get_candles.await_args_list)
        assert (warmup["limit"], warmup["order"], warmup["complete"]) == (2, "desc", True)
        assert warmup["end"] == NOW - timedelta(microseconds=1)
        assert warmup["as_of"] == period["as_of"] == NOW
        assert period["start"] == NOW

    @pytest.mark.asyncio
    @pytest.mark.parametrize("start,bars", [(NOW, 0), (datetime.min.replace(tzinfo=UTC), 4)])
    async def test_no_prestart_query_when_no_warmup_is_possible(
        self, start: datetime, bars: int
    ) -> None:
        """Skip the extra read for zero bars or the earliest representable start.

        Args:
            start: Inclusive start of the requested candle period.
            bars: Declared per-instrument warmup size.
        """
        repo = AsyncMock()
        repo.get_candles.return_value = []
        events = [
            event
            async for event in stream_candles_for_instrument(
                repo, ("kraken", "BTC-USD"), "1h", CandleReadWindow(NOW, NOW, start, bars)
            )
        ]
        assert events == []
        repo.get_candles.assert_awaited_once()
        assert repo.get_candles.await_args.kwargs["start"] == start


class _UndeclaredStrategy(BaseStrategy):
    """A strategy that only inherits the live warmup default."""

    async def reset(self) -> None:
        """Reset the stateless fixture."""


def test_base_default_does_not_declare_backtest_history() -> None:
    """Keep the full history for a strategy with no warmup declaration.

    Given: A strategy that does not declare its warmup.
    When: The declared number of bars is read.
    Then: No limit is returned.
    """
    strategy = object.__new__(_UndeclaredStrategy)
    assert declared_warmup_bars(strategy) is None


class _AlignedStrategy(_UndeclaredStrategy):
    """A per-leg count cannot describe this strategy's complete aligned window."""

    def required_candle_history(self) -> int:
        """Return the number of matched bars."""
        return 2

    def requires_aligned_warmup(self) -> bool:
        """Require both legs to contribute a bar at the same timestamp."""
        return True


def test_aligned_strategies_keep_full_history() -> None:
    """Keep the full history when the latest bars may fall on different dates.

    Given: A strategy that needs both legs at the same timestamp.
    When: The declared number of bars is read.
    Then: No limit is returned.
    """
    strategy = object.__new__(_AlignedStrategy)
    assert declared_warmup_bars(strategy) is None


class TestMergeSortedStreams:
    """Tests for ``merge_sorted_streams`` k-way merge."""

    @pytest.mark.asyncio
    async def test_empty_input_yields_nothing(self) -> None:
        """No input streams produces no merged events."""
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([]):
            out.append(ev)
        assert out == []

    @pytest.mark.asyncio
    async def test_single_stream_passes_through(self) -> None:
        """Single-stream merge yields the source events in order."""
        events = [
            _event(NOW, "kraken", "BTC-USD"),
            _event(NOW + timedelta(hours=1), "kraken", "BTC-USD"),
        ]
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([_stream_from(events)]):
            out.append(ev)
        assert [e.open_at for e in out] == [e.open_at for e in events]

    @pytest.mark.asyncio
    async def test_two_streams_interleaved(self) -> None:
        """Two streams interleave by ascending open_at."""
        t1 = NOW
        t2 = NOW + timedelta(hours=1)
        t3 = NOW + timedelta(hours=2)
        s1 = _stream_from([_event(t1, "kraken", "BTC-USD"), _event(t3, "kraken", "BTC-USD")])
        s2 = _stream_from([_event(t2, "kraken", "ETH-USD")])
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([s1, s2]):
            out.append(ev)
        assert [(e.open_at, e.instrument) for e in out] == [
            (t1, "BTC-USD"),
            (t2, "ETH-USD"),
            (t3, "BTC-USD"),
        ]

    @pytest.mark.asyncio
    async def test_collision_breaks_ties_by_exchange_then_instrument(self) -> None:
        """Same-timestamp events sort by (exchange, instrument)."""
        s1 = _stream_from([_event(NOW, "kraken", "ETH-USD")])
        s2 = _stream_from([_event(NOW, "binance", "BTC-USD")])
        s3 = _stream_from([_event(NOW, "kraken", "BTC-USD")])
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([s1, s2, s3]):
            out.append(ev)
        assert [(e.exchange, e.instrument) for e in out] == [
            ("binance", "BTC-USD"),
            ("kraken", "BTC-USD"),
            ("kraken", "ETH-USD"),
        ]

    @pytest.mark.asyncio
    async def test_unbalanced_streams_drain_correctly(self) -> None:
        """Unbalanced stream sizes still drain in global order."""
        big = _stream_from(
            [_event(NOW + timedelta(minutes=i), "kraken", "BTC-USD") for i in range(10)]
        )
        small = _stream_from([_event(NOW + timedelta(minutes=5, seconds=30), "kraken", "ETH-USD")])
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([big, small]):
            out.append(ev)
        assert len(out) == 11
        assert sum(1 for e in out if e.instrument == "BTC-USD") == 10
        assert sum(1 for e in out if e.instrument == "ETH-USD") == 1
        for i in range(len(out) - 1):
            assert out[i].open_at <= out[i + 1].open_at

    @pytest.mark.asyncio
    async def test_one_empty_stream_still_drains_others(self) -> None:
        """An empty stream does not block the merge of others."""
        empty = _stream_from([])
        full = _stream_from([_event(NOW, "kraken", "BTC-USD")])
        out: list[CandleEvent] = []
        async for ev in merge_sorted_streams([empty, full]):
            out.append(ev)
        assert len(out) == 1
        assert out[0].instrument == "BTC-USD"
