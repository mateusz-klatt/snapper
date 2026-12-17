"""Unit tests for :class:`snapper.application.services.market_cache.MarketCacheService`.

Coverage targets: closed-bar dedup state machine, timeframe filter,
exchange filter, prewarm path, stale-key prune, listener lifecycle,
recv decode, ingest loop end-to-end against a fake subscriber.

The dedup state machine drives this service: tests for cold start
(no current slot), upsert (same open_at), promote (newer open_at →
prior current closed by construction), and drop (older open_at)
each have their own assertion.
"""

import asyncio
import contextlib
from collections import deque
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.services.market_cache import _PREWARM_INSTRUMENT_SLICE
from snapper.application.services.market_cache import _PREWARM_MAX_CONCURRENCY
from snapper.application.services.market_cache import _PREWARM_SLICE_FAILURE_BUDGET
from snapper.application.services.market_cache import CandleSnap
from snapper.application.services.market_cache import MarketCacheService
from snapper.application.services.market_cache import PairStats
from snapper.application.services.market_cache import _format_stale_age
from snapper.application.services.market_cache import _merge_gap_fill
from snapper.application.services.market_cache import _snap_from_candle_data
from snapper.core.types import ExchangeEnum
from snapper.data.repository_types import CandleRow
from snapper.messaging.schemas.data import CandleData


def _candle(
    *,
    instrument: str = "BTC-USD",
    exchange: str = ExchangeEnum.KRAKEN,
    open_at: datetime,
    timeframe: str = "1m",
    open_: float = 1.0,
    high: float = 1.5,
    low: float = 0.9,
    close: float = 1.2,
    volume: float = 100.0,
) -> CandleData:
    """Build a minimal valid :class:`CandleData` for the dispatcher tests."""
    return CandleData(
        public_id="00000000-0000-7000-8000-000000000001",
        timestamp=open_at,
        session_id="sess-test",
        sequence_id=1,
        instrument=instrument,
        exchange=cast(Any, exchange),
        timeframe=timeframe,
        open_at=open_at,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
    )


def _row(
    *,
    open_at: datetime,
    open_: float = 1.0,
    close: float = 1.1,
) -> CandleRow:
    """Build a stub :class:`CandleRow` for the prewarm path."""
    return CandleRow(
        open_at=open_at,
        timeframe="1m",
        open=open_,
        high=open_ + 0.1,
        low=open_ - 0.1,
        close=close,
        volume=50.0,
        vwap=None,
        trades=None,
        source="native",
        complete=True,
        public_id="00000000-0000-7000-8000-0000000000aa",
        timestamp=open_at,
        session_id="seed",
        sequence_id=1,
    )


def _pid(native_symbol: str) -> str:
    """Return the fake instrument public ID the test resolver assigns."""
    return f"pid-{native_symbol}"


def _build_service(
    *,
    persist_pairs: list[tuple[Any, str]] | None = None,
    candles_by_instrument: dict[str, list[CandleRow]] | None = None,
    instruments_by_exchange: dict[str, list[str]] | None = None,
    unresolvable_symbols: set[str] | None = None,
) -> tuple[MarketCacheService, MagicMock, MagicMock]:
    """Build a :class:`MarketCacheService` against AsyncMock repo + stub policy.

    The repository fakes model the batched prewarm path: symbols resolve
    to ``pid-<symbol>`` unless listed in ``unresolvable_symbols`` (the
    alias-only case), and the batch candle reader honours
    ``open_at_floor`` so the two-pass floor logic is exercised for real
    rather than stubbed away.
    """
    repo = MagicMock()
    candles_by_instrument = candles_by_instrument or {}
    instruments_by_exchange = instruments_by_exchange or {}
    unresolvable_symbols = unresolvable_symbols or set()

    async def _fake_get_candles(*, instrument: str, **kwargs: Any) -> list[CandleRow]:
        del kwargs
        return candles_by_instrument.get(instrument, [])

    async def _fake_get_exchange_instruments(*, exchange: str, **kwargs: Any) -> list[str]:
        del kwargs
        return list(instruments_by_exchange.get(exchange, []))

    async def _fake_resolve(
        native_symbols: set[str], exchange: str, as_of: datetime
    ) -> dict[str, str]:
        del exchange, as_of
        return {
            symbol: _pid(symbol) for symbol in native_symbols if symbol not in unresolvable_symbols
        }

    async def _fake_batch_candles(
        instrument_public_ids: Sequence[str],
        timeframe: str,
        as_of: datetime,
        limit_per_instrument: int,
        open_at_floor: datetime | None = None,
    ) -> dict[str, list[CandleRow]]:
        del timeframe, as_of
        batch: dict[str, list[CandleRow]] = {}
        for instrument_public_id in instrument_public_ids:
            rows = candles_by_instrument.get(instrument_public_id.removeprefix("pid-"), [])
            if open_at_floor is not None:
                rows = [row for row in rows if row["open_at"] >= open_at_floor]
            rows = rows[:limit_per_instrument]
            if rows:
                batch[instrument_public_id] = rows
        return batch

    repo.get_candles = AsyncMock(side_effect=_fake_get_candles)
    repo.get_exchange_instruments = AsyncMock(side_effect=_fake_get_exchange_instruments)
    repo.get_instrument_public_ids_by_symbols = AsyncMock(side_effect=_fake_resolve)
    repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_fake_batch_candles)
    policy = MagicMock()
    policy.iter_persisted_instruments.return_value = iter(persist_pairs or [])
    service = MarketCacheService(
        repository=cast(Any, repo),
        persist_policy=cast(Any, policy),
    )
    return service, repo, policy


def _snap_at(open_at_ms: int, *, close: float) -> CandleSnap:
    """Build one flat :class:`CandleSnap` at an explicit millisecond epoch.

    Args:
        open_at_ms: Window start in integer milliseconds.
        close: Close price, also used for the rest of the OHLC.

    Returns:
        The snapshot.
    """
    return CandleSnap(
        open_at_ms=open_at_ms, open=close, high=close, low=close, close=close, volume=0.0
    )


class TestDedupStateMachine:
    """Closed-bar dedup state machine drives the cache."""

    @pytest.mark.asyncio
    async def test_cold_start_seeds_current_slot(self) -> None:
        """First frame populates ``_current``; deque stays empty."""
        service, _, _ = _build_service()
        candle = _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))

        await service.record_candle_for_test(candle)

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        assert result == []
        assert (ExchangeEnum.KRAKEN, "BTC-USD") in service._current

    @pytest.mark.asyncio
    async def test_same_open_at_upserts_current_slot(self) -> None:
        """Second frame with same open_at replaces the current slot in place."""
        service, _, _ = _build_service()
        open_at = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        first = _candle(open_at=open_at, close=1.5)
        second = _candle(open_at=open_at, close=2.0)

        await service.record_candle_for_test(first)
        await service.record_candle_for_test(second)

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        assert result == []
        snap = service._current[(ExchangeEnum.KRAKEN, "BTC-USD")]
        assert snap.close == 2.0

    @pytest.mark.asyncio
    async def test_newer_open_at_promotes_prior_current_to_deque(self) -> None:
        """Newer open_at promotes the prior current to the deque (now closed)."""
        service, _, _ = _build_service()
        first_open = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        second_open = first_open + timedelta(minutes=1)
        first = _candle(open_at=first_open, close=1.5)
        second = _candle(open_at=second_open, close=1.6)

        await service.record_candle_for_test(first)
        await service.record_candle_for_test(second)

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        assert len(result) == 1
        assert result[0].close == 1.5
        assert service._current[(ExchangeEnum.KRAKEN, "BTC-USD")].close == 1.6

    @pytest.mark.asyncio
    async def test_older_open_at_is_dropped_as_stale(self) -> None:
        """An out-of-order older frame is silently dropped."""
        service, _, _ = _build_service()
        newer = _candle(open_at=datetime(2026, 5, 13, 10, 1, tzinfo=UTC), close=1.5)
        older = _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC), close=99.0)

        await service.record_candle_for_test(newer)
        await service.record_candle_for_test(older)

        assert service._current[(ExchangeEnum.KRAKEN, "BTC-USD")].close == 1.5
        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        assert result == []


class TestFilters:
    """Cache rejects non-1m timeframes + unknown exchanges before dispatch."""

    @pytest.mark.asyncio
    async def test_non_one_minute_timeframe_is_dropped(self) -> None:
        """A 5m frame must not pollute the 1m deque."""
        service, _, _ = _build_service()
        five_m = _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC), timeframe="5m")

        await service.record_candle_for_test(five_m)

        assert (ExchangeEnum.KRAKEN, "BTC-USD") not in service._current


class TestReadAccessor:
    """``get_1m_candles`` returns chronological slice limited by ``limit``."""

    @pytest.mark.asyncio
    async def test_limit_caps_result_to_most_recent(self) -> None:
        """When the deque has more than ``limit`` bars, return the latest slice."""
        service, _, _ = _build_service()
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        for minute in range(5):
            await service.record_candle_for_test(
                _candle(open_at=base + timedelta(minutes=minute), close=float(minute))
            )
        await service.record_candle_for_test(
            _candle(open_at=base + timedelta(minutes=5), close=99.0)
        )

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=2)
        assert [s.close for s in result] == [3.0, 4.0]

    @pytest.mark.asyncio
    async def test_unseen_instrument_returns_empty(self) -> None:
        """An instrument that never produced a frame returns an empty list."""
        service, _, _ = _build_service()
        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "NEVER-SEEN", limit=10)
        assert result == []

    @pytest.mark.asyncio
    async def test_limit_greater_than_deque_returns_all(self) -> None:
        """``limit >= len`` returns the full deque."""
        service, _, _ = _build_service()
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        for minute in range(3):
            await service.record_candle_for_test(
                _candle(open_at=base + timedelta(minutes=minute), close=float(minute))
            )
        await service.record_candle_for_test(
            _candle(open_at=base + timedelta(minutes=3), close=99.0)
        )

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=100)
        assert [s.close for s in result] == [0.0, 1.0, 2.0]


class TestPrewarm:
    """Prewarm seeds the cache from the persisted set + DB."""

    @pytest.mark.asyncio
    async def test_prewarm_pushes_rows_into_deque(self) -> None:
        """Repository rows land on the deque in chronological order."""
        base = datetime(2026, 5, 13, 9, 0, tzinfo=UTC)
        rows = [
            _row(open_at=base + timedelta(minutes=2), close=3.0),
            _row(open_at=base + timedelta(minutes=1), close=2.0),
            _row(open_at=base, close=1.0),
        ]
        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "BTC-USD")],
            candles_by_instrument={"BTC-USD": rows},
        )

        await service._prewarm()

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=100)
        assert [s.close for s in result] == [1.0, 2.0, 3.0]
        repo.get_candles.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_prewarm_empty_result_skips_instrument(self) -> None:
        """An instrument with zero DB rows produces no deque entry."""
        service, _, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "EMPTY")],
            candles_by_instrument={"EMPTY": []},
        )

        await service._prewarm()

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "EMPTY", limit=10)
        assert result == []

    @pytest.mark.asyncio
    async def test_prewarm_slice_failure_falls_back_per_instrument(self) -> None:
        """A slice-level raise degrades to the per-instrument path.

        Given: A batch reader that raises whenever a bad instrument is in
            the slice but succeeds for a single-instrument read of the
            good one,
        When: prewarm runs,
        Then: The bad symbol stays cold, the good symbol still warms, and
            the failure never escapes ``_prewarm``.
        """
        row = _row(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC), close=5.0)

        async def _fail_on_bad(
            instrument_public_ids: Sequence[str],
            timeframe: str,
            as_of: datetime,
            limit_per_instrument: int,
            open_at_floor: datetime | None = None,
        ) -> dict[str, list[CandleRow]]:
            del timeframe, as_of, limit_per_instrument, open_at_floor
            if _pid("BAD") in instrument_public_ids:
                raise RuntimeError("DB hiccup")
            return {_pid("GOOD"): [row]}

        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "BAD"),
                (ExchangeEnum.KRAKEN, "GOOD"),
            ],
        )
        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_fail_on_bad)

        await service._prewarm()

        bad = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BAD", limit=10)
        good = await service.get_1m_candles(ExchangeEnum.KRAKEN, "GOOD", limit=10)
        assert bad == []
        assert len(good) == 1

    @pytest.mark.asyncio
    async def test_prewarm_never_raises_out_of_start(self) -> None:
        """Every prewarm failure path is contained inside ``start``.

        Given: A repository whose resolve raises for one exchange while
            the other resolves normally, and whose batch candle read and
            per-instrument fallback then both raise,
        When: ``start`` runs with no broker address,
        Then: It returns normally and still spawns the prune loop, so a
            prewarm fault degrades the cache instead of aborting the
            application lifespan.

        The resolve failure is scoped to ONE exchange deliberately: if it
        raised for every exchange no target would survive, the batch
        reader would never be awaited, and this test would silently stop
        exercising the candle-read failure path it exists to cover.
        """

        async def _resolve(
            native_symbols: set[str], exchange: str, as_of: datetime
        ) -> dict[str, str]:
            del as_of
            if exchange == ExchangeEnum.KRAKEN:
                raise RuntimeError("resolve exploded")
            return {symbol: _pid(symbol) for symbol in native_symbols}

        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "BTC-USD"),
                (ExchangeEnum.WALUTOMAT, "EUR-PLN"),
            ],
        )
        repo.get_instrument_public_ids_by_symbols = AsyncMock(side_effect=_resolve)
        repo.get_latest_candles_for_instruments = AsyncMock(
            side_effect=RuntimeError("batch exploded")
        )

        await service.start("")

        assert repo.get_latest_candles_for_instruments.await_count > 0
        assert service._prune_task is not None
        await service.stop()

    @pytest.mark.asyncio
    async def test_prewarm_unresolved_symbol_never_queries_candles(self) -> None:
        """Alias-only symbols are dropped before any candle read.

        Given: Two persisted symbols of which one has no active instrument,
        When: prewarm runs,
        Then: The unresolved symbol's public ID never reaches the batch
            candle reader and it warms nothing.
        """
        row = _row(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC), close=7.0)
        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "REAL"),
                (ExchangeEnum.KRAKEN, "ALIAS-ONLY"),
            ],
            candles_by_instrument={"REAL": [row], "ALIAS-ONLY": [row]},
            unresolvable_symbols={"ALIAS-ONLY"},
        )

        await service._prewarm()

        queried = {
            instrument_public_id
            for call in repo.get_latest_candles_for_instruments.await_args_list
            for instrument_public_id in call.args[0]
        }
        assert _pid("ALIAS-ONLY") not in queried
        assert await service.get_1m_candles(ExchangeEnum.KRAKEN, "ALIAS-ONLY", limit=10) == []
        assert len(await service.get_1m_candles(ExchangeEnum.KRAKEN, "REAL", limit=10)) == 1

    @pytest.mark.asyncio
    async def test_prewarm_issues_one_resolve_query_per_exchange(self) -> None:
        """The batched path is O(1) per exchange, not O(n) per instrument.

        Given: Two exchanges each wildcard-expanding to 80 symbols,
        When: prewarm runs,
        Then: Resolution costs one call per exchange, the per-instrument
            ``get_candles`` path is never used, and every batch candle
            read carries more than one instrument. This is the guard that
            would have caught the 2948-sequential-query startup stall.
        """
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        kraken = [f"K{index}" for index in range(80)]
        walutomat = [f"W{index}" for index in range(80)]
        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "*"),
                (ExchangeEnum.WALUTOMAT, "*"),
            ],
            instruments_by_exchange={
                ExchangeEnum.KRAKEN: kraken,
                ExchangeEnum.WALUTOMAT: walutomat,
            },
            candles_by_instrument={
                symbol: [_row(open_at=base, close=1.0)] for symbol in kraken + walutomat
            },
        )

        await service._prewarm()

        assert repo.get_exchange_instruments.await_count == 2
        assert repo.get_instrument_public_ids_by_symbols.await_count == 2
        repo.get_candles.assert_not_awaited()
        assert all(
            len(call.args[0]) > 1
            for call in repo.get_latest_candles_for_instruments.await_args_list
        )

    @pytest.mark.asyncio
    async def test_prewarm_second_pass_is_unfloored_and_preserves_coverage(self) -> None:
        """An instrument outside the floor window is still warmed.

        Given: A symbol whose only rows predate the first pass's
            ``open_at`` floor,
        When: prewarm runs,
        Then: The floored pass returns nothing, a second pass runs with no
            floor, and the rows land in the deque — the floor is a pure
            optimisation and can never shrink cache coverage.
        """
        stale = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "OLD")],
            candles_by_instrument={"OLD": [_row(open_at=stale, close=9.0)]},
        )

        await service._prewarm()

        calls = repo.get_latest_candles_for_instruments.await_args_list
        assert len(calls) == 2
        assert calls[0].args[4] is not None
        assert calls[1].args[4] is None
        warmed = await service.get_1m_candles(ExchangeEnum.KRAKEN, "OLD", limit=10)
        assert [s.close for s in warmed] == [9.0]

    @pytest.mark.asyncio
    async def test_prewarm_failing_second_pass_keeps_first_pass_rows_and_status(self) -> None:
        """A failing unfloored pass must not disown rows the floored pass installed.

        Given: An instrument the floored pass warms with 40 bars, whose
            unfloored re-read then raises in both the slice and the
            per-instrument fallback,
        When: prewarm runs,
        Then: The deque still holds the 40 bars and the instrument is
            tallied as warmed, not failed — the completion log must
            describe the cache's actual contents.
        """
        recent = datetime.now(UTC)
        rows = [_row(open_at=recent - timedelta(minutes=index)) for index in range(40)]

        async def _floored_only(
            instrument_public_ids: Sequence[str],
            timeframe: str,
            as_of: datetime,
            limit_per_instrument: int,
            open_at_floor: datetime | None = None,
        ) -> dict[str, list[CandleRow]]:
            del timeframe, as_of, limit_per_instrument
            if open_at_floor is None:
                raise RuntimeError("statement timeout on the unfloored read")
            return dict.fromkeys(instrument_public_ids, rows)

        service, repo, _ = _build_service(persist_pairs=[(ExchangeEnum.KRAKEN, "PART")])
        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_floored_only)

        await service._prewarm()

        cached = await service.get_1m_candles(ExchangeEnum.KRAKEN, "PART", limit=100)
        assert len(cached) == 40
        assert await service.instruments_cached() == 1

    @pytest.mark.asyncio
    async def test_prewarm_skips_second_pass_when_first_fills_every_deque(self) -> None:
        """A fully-warmed first pass short-circuits the unfloored re-read."""
        recent = datetime.now(UTC)
        rows = [_row(open_at=recent - timedelta(minutes=index)) for index in range(100)]
        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "FULL")],
            candles_by_instrument={"FULL": rows},
        )

        await service._prewarm()

        assert repo.get_latest_candles_for_instruments.await_count == 1

    @pytest.mark.asyncio
    async def test_prewarm_stops_falling_back_when_failures_look_systemic(self) -> None:
        """A dead database must not multiply into thousands of retries.

        Given: 400 resolved instruments and a batch reader that raises
            for every call, as an unreachable database would,
        When: prewarm runs,
        Then: The per-instrument fallback stops once the slice-failure
            budget is spent, so total reads stay bounded instead of
            degenerating into one timing-out read per instrument per
            pass — which would block the port far longer than the
            sequential startup this change replaces.
        """
        symbols = [f"D{index}" for index in range(400)]
        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "*")],
            instruments_by_exchange={ExchangeEnum.KRAKEN: symbols},
        )
        repo.get_latest_candles_for_instruments = AsyncMock(
            side_effect=RuntimeError("connection refused")
        )

        await service._prewarm()

        slices = -(-len(symbols) // _PREWARM_INSTRUMENT_SLICE)
        ceiling = slices + _PREWARM_SLICE_FAILURE_BUDGET * _PREWARM_INSTRUMENT_SLICE
        assert repo.get_latest_candles_for_instruments.await_count <= ceiling
        assert repo.get_latest_candles_for_instruments.await_count < len(symbols)

    @pytest.mark.asyncio
    async def test_prewarm_bounds_slice_concurrency(self) -> None:
        """Concurrent slices never exceed the configured pool-safe cap."""
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        symbols = [f"S{index}" for index in range(400)]
        in_flight = 0
        peak = 0

        async def _tracking_batch(
            instrument_public_ids: Sequence[str],
            timeframe: str,
            as_of: datetime,
            limit_per_instrument: int,
            open_at_floor: datetime | None = None,
        ) -> dict[str, list[CandleRow]]:
            del timeframe, as_of, limit_per_instrument, open_at_floor
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0)
            in_flight -= 1
            return {pid: [_row(open_at=base)] for pid in instrument_public_ids}

        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "*")],
            instruments_by_exchange={ExchangeEnum.KRAKEN: symbols},
        )
        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_tracking_batch)

        await service._prewarm()

        assert peak <= _PREWARM_MAX_CONCURRENCY

    @pytest.mark.asyncio
    async def test_prewarm_dedupes_wildcard_and_explicit_symbol(self) -> None:
        """A symbol configured both explicitly and via `*` is read once per pass.

        Without the dedupe set the two persist entries would become two
        concurrent identical reads of the same instrument inside a single
        pass, which under fan-out is wasted pool capacity rather than the
        harmless sequential repeat it used to be.
        """
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "*"),
                (ExchangeEnum.KRAKEN, "BTC-USD"),
            ],
            instruments_by_exchange={ExchangeEnum.KRAKEN: ["BTC-USD"]},
            candles_by_instrument={"BTC-USD": [_row(open_at=base, close=4.0)]},
        )

        await service._prewarm()

        first_pass = list(repo.get_latest_candles_for_instruments.await_args_list[0].args[0])
        assert first_pass.count(_pid("BTC-USD")) == 1

    @pytest.mark.asyncio
    async def test_prewarm_expands_wildcard_via_exchange_instruments(self) -> None:
        """A `*` persist entry resolves to per-exchange symbols + warms each.

        Given: A persist policy yielding ``(KRAKEN, "*")``,
        When: prewarm runs against a repo that lists BTC-USD + ETH-USD on KRAKEN,
        Then: Both symbols are warmed and ``get_exchange_instruments`` is consulted.
        """
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        rows = [_row(open_at=base, close=10.0)]
        service, repo, _ = _build_service(
            persist_pairs=[(ExchangeEnum.KRAKEN, "*")],
            instruments_by_exchange={ExchangeEnum.KRAKEN: ["BTC-USD", "ETH-USD"]},
            candles_by_instrument={"BTC-USD": rows, "ETH-USD": rows},
        )

        await service._prewarm()

        repo.get_exchange_instruments.assert_awaited_once()
        btc = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        eth = await service.get_1m_candles(ExchangeEnum.KRAKEN, "ETH-USD", limit=10)
        assert [s.close for s in btc] == [10.0]
        assert [s.close for s in eth] == [10.0]

    @pytest.mark.asyncio
    async def test_prewarm_instrument_resolve_failure_skips_exchange(self) -> None:
        """A resolve DB error skips that exchange and still warms the others."""
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)

        async def _resolve(
            native_symbols: set[str], exchange: str, as_of: datetime
        ) -> dict[str, str]:
            del as_of
            if exchange == ExchangeEnum.KRAKEN:
                raise RuntimeError("resolve failed")
            return {symbol: _pid(symbol) for symbol in native_symbols}

        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "BTC-USD"),
                (ExchangeEnum.WALUTOMAT, "EUR-PLN"),
            ],
            candles_by_instrument={"EUR-PLN": [_row(open_at=base, close=30.0)]},
        )
        repo.get_instrument_public_ids_by_symbols = AsyncMock(side_effect=_resolve)

        await service._prewarm()

        assert await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10) == []
        walutomat = await service.get_1m_candles(ExchangeEnum.WALUTOMAT, "EUR-PLN", limit=10)
        assert [s.close for s in walutomat] == [30.0]

    @pytest.mark.asyncio
    async def test_prewarm_wildcard_expansion_failure_skips_exchange(self) -> None:
        """A wildcard expansion DB error is logged + skipped, others still warm.

        Given: A persist policy yielding wildcards for two exchanges,
        When: ``get_exchange_instruments`` raises for the first,
        Then: The first exchange is skipped and the second still resolves.
        """
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        rows = [_row(open_at=base, close=20.0)]

        async def _expand(*, exchange: str, **kwargs: Any) -> list[str]:
            del kwargs
            if exchange == ExchangeEnum.KRAKEN:
                raise RuntimeError("symbols query failed")
            return ["FOO-BAR"]

        service, repo, _ = _build_service(
            persist_pairs=[
                (ExchangeEnum.KRAKEN, "*"),
                (ExchangeEnum.WALUTOMAT, "*"),
            ],
            candles_by_instrument={"FOO-BAR": rows},
        )
        repo.get_exchange_instruments = AsyncMock(side_effect=_expand)

        await service._prewarm()

        kraken_btc = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        walutomat = await service.get_1m_candles(ExchangeEnum.WALUTOMAT, "FOO-BAR", limit=10)
        assert kraken_btc == []
        assert [s.close for s in walutomat] == [20.0]


class TestPrune:
    """Stale-key prune drops idle instruments after the cutoff."""

    @pytest.mark.asyncio
    async def test_prune_drops_stale_keys(self) -> None:
        """A key with ``last_seen_at`` older than the cutoff is removed."""
        service, _, _ = _build_service()
        await service.record_candle_for_test(
            _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))
        )
        key = (ExchangeEnum.KRAKEN, "BTC-USD")
        service.force_stale_for_test(key, age_s=service.staleness_window_seconds() + 60)

        await service._prune_once()

        assert key not in service._current
        assert key not in service._candles
        assert key not in service.last_seen_for_test

    @pytest.mark.asyncio
    async def test_prune_leaves_fresh_keys_untouched(self) -> None:
        """A key seen within the cutoff stays in the cache."""
        service, _, _ = _build_service()
        await service.record_candle_for_test(
            _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))
        )

        await service._prune_once()

        assert (ExchangeEnum.KRAKEN, "BTC-USD") in service._current


class TestTopicAndPayloadGates:
    """Cheap gates run BEFORE Pydantic validation to skip non-candle frames."""

    @pytest.mark.parametrize(
        ("topic", "expected"),
        [
            ("market.kraken.BTC-USD.candles.1m", True),
            ("market.kraken.BTC-USD.candles.5m", False),
            ("market.kraken.BTC-USD.ticks", False),
            ("market.kraken.BTC-USD.trades", False),
        ],
    )
    def test_should_ingest_topic_suffix_gate(self, topic: str, expected: bool) -> None:
        """Only ``.candles.1m`` suffixes pass the cheap gate."""
        assert MarketCacheService._should_ingest_topic(topic) is expected

    def test_parse_candle_returns_none_on_bad_payload(self) -> None:
        """Pydantic validation failure logs + returns None."""
        result = MarketCacheService._parse_candle(b"not-a-json")
        assert result is None

    def test_parse_candle_returns_object_on_valid_payload(self) -> None:
        """A valid JSON payload parses to :class:`CandleData`."""
        candle = _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))
        result = MarketCacheService._parse_candle(candle.model_dump_json().encode())
        assert result is not None
        assert result.instrument == "BTC-USD"


class TestRecvFrame:
    """``_recv_one_frame`` decodes bytes / str / returns None on failure."""

    @pytest.mark.asyncio
    async def test_recv_one_frame_decodes_bytes_topic_and_payload(self) -> None:
        """Bytes topic decodes via UTF-8 + bytes payload passes through."""
        service, _, _ = _build_service()
        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(
            return_value=(b"market.kraken.BTC-USD.candles.1m", b'{"x": 1}')
        )

        result = await service._recv_one_frame(subscriber)
        assert result == ("market.kraken.BTC-USD.candles.1m", b'{"x": 1}')

    @pytest.mark.asyncio
    async def test_recv_one_frame_accepts_str_topic_and_str_payload(self) -> None:
        """Non-bytes inputs are coerced via str / encode for forward compat."""
        service, _, _ = _build_service()
        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(return_value=("topic-str", 42))

        result = await service._recv_one_frame(subscriber)
        assert result == ("topic-str", b"42")

    @pytest.mark.asyncio
    async def test_recv_one_frame_returns_none_on_failure(self) -> None:
        """A non-cancellation error logs + returns None."""
        service, _, _ = _build_service()
        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=RuntimeError("recv fail"))

        result = await service._recv_one_frame(subscriber)
        assert result is None

    @pytest.mark.asyncio
    async def test_recv_one_frame_propagates_cancellation(self) -> None:
        """``CancelledError`` propagates out of the helper."""
        service, _, _ = _build_service()
        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await service._recv_one_frame(subscriber)


class TestIngestLoop:
    """End-to-end ingest loop against a fake subscriber."""

    @pytest.mark.asyncio
    async def test_ingest_loop_dispatches_candle_then_exits(self) -> None:
        """One valid frame lands in ``_current``; loop exits on ``running=False``."""
        service, _, _ = _build_service()
        candle = _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))
        payload = candle.model_dump_json().encode()

        async def _recv_then_stop() -> tuple[bytes, bytes]:
            service._running = False
            return (b"market.kraken.BTC-USD.candles.1m", payload)

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_recv_then_stop)
        service._subscriber = subscriber
        service._running = True

        await service._ingest_loop()
        assert (ExchangeEnum.KRAKEN, "BTC-USD") in service._current

    @pytest.mark.asyncio
    async def test_ingest_loop_skips_non_candle_topic(self) -> None:
        """A tick topic is gated out before parsing."""
        service, _, _ = _build_service()

        async def _recv_then_stop() -> tuple[bytes, bytes]:
            service._running = False
            return (b"market.kraken.BTC-USD.ticks", b'{"x": 1}')

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_recv_then_stop)
        service._subscriber = subscriber
        service._running = True

        await service._ingest_loop()
        assert service._current == {}

    @pytest.mark.asyncio
    async def test_ingest_loop_skips_unparseable_payload(self) -> None:
        """A candle topic with invalid JSON is logged + skipped."""
        service, _, _ = _build_service()

        async def _recv_then_stop() -> tuple[bytes, bytes]:
            service._running = False
            return (b"market.kraken.BTC-USD.candles.1m", b"not-json")

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_recv_then_stop)
        service._subscriber = subscriber
        service._running = True

        await service._ingest_loop()
        assert service._current == {}

    @pytest.mark.asyncio
    async def test_ingest_loop_skips_when_recv_returns_none(self) -> None:
        """A transient recv error returns None; loop continues until stopped."""
        service, _, _ = _build_service()

        async def _fail_then_stop() -> tuple[bytes, bytes]:
            service._running = False
            raise RuntimeError("boom")

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_fail_then_stop)
        service._subscriber = subscriber
        service._running = True

        await service._ingest_loop()
        assert service._current == {}

    @pytest.mark.asyncio
    async def test_ingest_loop_returns_early_without_subscriber(self) -> None:
        """A loop without a subscriber returns immediately."""
        service, _, _ = _build_service()
        service._subscriber = None
        service._running = True

        await service._ingest_loop()

    @pytest.mark.asyncio
    async def test_ingest_loop_drops_wrong_timeframe_payload(self) -> None:
        """A 5m candle slipped through the topic gate is filtered at parse."""
        service, _, _ = _build_service()
        candle = _candle(
            open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC),
            timeframe="5m",
        )
        payload = candle.model_dump_json().encode()

        async def _recv_then_stop() -> tuple[bytes, bytes]:
            service._running = False
            return (b"market.kraken.BTC-USD.candles.1m", payload)

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_recv_then_stop)
        service._subscriber = subscriber
        service._running = True

        await service._ingest_loop()
        assert service._current == {}

    @pytest.mark.asyncio
    async def test_ingest_loop_propagates_cancellation(self) -> None:
        """``CancelledError`` from recv exits the loop after the info log."""
        service, _, _ = _build_service()

        async def _cancel() -> tuple[bytes, bytes]:
            raise asyncio.CancelledError()

        subscriber = MagicMock()
        subscriber.recv_multipart = AsyncMock(side_effect=_cancel)
        service._subscriber = subscriber
        service._running = True

        with pytest.raises(asyncio.CancelledError):
            await service._ingest_loop()


class TestLifecycle:
    """``start`` / ``stop`` idempotency + empty-endpoint short-circuit."""

    @pytest.mark.asyncio
    async def test_start_with_empty_broker_skips_ingest_but_prewarms(self) -> None:
        """An empty XPUB endpoint prewarms + spawns the prune loop only."""
        service, _, _ = _build_service()

        await service.start("")
        try:
            assert service._ingest_task is None
            assert service._prune_task is not None
        finally:
            await service.stop()

    @pytest.mark.asyncio
    async def test_stop_without_start_is_idempotent(self) -> None:
        """``stop`` on a never-started service is a no-op."""
        service, _, _ = _build_service()
        await service.stop()
        assert service._ingest_task is None

    @pytest.mark.asyncio
    async def test_start_with_running_task_returns_early(self) -> None:
        """A second ``start`` while a task is alive short-circuits."""
        service, _, _ = _build_service()
        live = asyncio.create_task(asyncio.sleep(10))
        service._ingest_task = live
        try:
            await service.start("inproc://nope")
            assert service._ingest_task is live
        finally:
            live.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await live

    @pytest.mark.asyncio
    async def test_start_reaps_completed_prior_task(self) -> None:
        """A done-but-not-reaped prior task triggers cleanup then no-op."""
        service, _, _ = _build_service()

        async def _done() -> None:
            return None

        finished = asyncio.create_task(_done())
        await finished
        service._ingest_task = finished

        await service.start("")
        assert service._ingest_task is None

    @pytest.mark.asyncio
    async def test_start_with_real_endpoint_creates_subscriber(self) -> None:
        """A non-empty endpoint allocates a SUB socket + spawns ingest task."""
        service, _, _ = _build_service()

        await service.start("inproc://market-cache-test")
        try:
            assert service._ingest_task is not None
            assert service._heal_task is not None
            assert service._subscriber is not None
        finally:
            await service.stop()
        assert service._heal_task is None

    @pytest.mark.asyncio
    async def test_pair_stats_round_trip_through_accessors(self) -> None:
        """``set_pair_stats`` round-trips through ``get_pair_stats``."""
        service, _, _ = _build_service()
        stats = PairStats(pearson_r=0.5, pearson_n=10, is_warm=True, sample_count=10)

        await service.set_pair_stats("kraken:BTC-USD", "kraken:ETH-USD", stats)
        result = await service.get_pair_stats("kraken:BTC-USD", "kraken:ETH-USD")
        assert result is stats

    @pytest.mark.asyncio
    async def test_get_pair_stats_returns_none_for_unknown_key(self) -> None:
        """An unknown pair key returns ``None``."""
        service, _, _ = _build_service()
        assert await service.get_pair_stats("a", "b") is None

    @pytest.mark.asyncio
    async def test_pair_stats_keys_returns_snapshot(self) -> None:
        """``pair_stats_keys`` returns a snapshot of the stat map keys."""
        service, _, _ = _build_service()
        await service.set_pair_stats("a:1", "a:2", PairStats())
        await service.set_pair_stats("b:1", "b:2", PairStats())

        keys = await service.pair_stats_keys()
        assert set(keys) == {("a:1", "a:2"), ("b:1", "b:2")}

    @pytest.mark.asyncio
    async def test_instruments_cached_counts_distinct_keys(self) -> None:
        """``instruments_cached`` returns the count of distinct deque keys."""
        service, _, _ = _build_service()
        base = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        await service.record_candle_for_test(_candle(open_at=base, instrument="BTC-USD"))
        await service.record_candle_for_test(
            _candle(open_at=base + timedelta(minutes=1), instrument="BTC-USD")
        )
        await service.record_candle_for_test(_candle(open_at=base, instrument="ETH-USD"))
        await service.record_candle_for_test(
            _candle(open_at=base + timedelta(minutes=1), instrument="ETH-USD")
        )

        assert await service.instruments_cached() == 2


class TestPruneLoopDriver:
    """The prune background task wakes the prune helper on its interval."""

    @pytest.mark.asyncio
    async def test_prune_loop_propagates_cancellation(self) -> None:
        """``CancelledError`` exits the loop after the info log."""
        service, _, _ = _build_service()
        service._running = True
        service._prune_task = asyncio.create_task(asyncio.sleep(0))

        task = asyncio.create_task(service._prune_loop())
        await asyncio.sleep(0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_prune_loop_runs_prune_once_each_iteration(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The loop body invokes ``_prune_once`` after each sleep tick."""
        service, _, _ = _build_service()
        service._running = True
        service._prune_task = asyncio.create_task(asyncio.sleep(0))

        sleep_calls = {"n": 0}

        async def _fast_sleep(_seconds: float) -> None:
            sleep_calls["n"] += 1
            if sleep_calls["n"] >= 2:
                service._running = False

        monkeypatch.setattr("snapper.application.services.market_cache.asyncio.sleep", _fast_sleep)
        prune_calls = {"n": 0}
        original = service._prune_once

        async def _spy_prune() -> None:
            prune_calls["n"] += 1
            await original()

        monkeypatch.setattr(service, "_prune_once", _spy_prune)

        await service._prune_loop()
        assert prune_calls["n"] >= 1


class TestSnapHelpers:
    """Dataclass + helper utilities."""

    def test_snap_from_candle_data_preserves_ohlcv(self) -> None:
        """All six OHLCV+open_at fields project to the snap."""
        open_at = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        candle = _candle(open_at=open_at, open_=1.0, high=2.0, low=0.5, close=1.5)
        snap = _snap_from_candle_data(candle)
        assert snap.open_at_ms == int(open_at.timestamp() * 1000)
        assert (snap.open, snap.high, snap.low, snap.close) == (1.0, 2.0, 0.5, 1.5)

    def test_format_stale_age_renders_hms(self) -> None:
        """The formatter renders seconds as ``H:MM:SS``."""
        assert _format_stale_age(3600) == "1:00:00"
        assert _format_stale_age(65) == "0:01:05"

    def test_diagnostic_constants_exposed(self) -> None:
        """Public diagnostic accessors return the configured constants."""
        service, _, _ = _build_service()
        assert service.staleness_window_seconds() == 6 * 60 * 60
        assert service.cache_capacity_per_instrument() == 100

    @pytest.mark.asyncio
    async def test_record_candle_for_test_respects_timeframe_filter(self) -> None:
        """The test hook applies the 1m timeframe gate even when called directly."""
        service, _, _ = _build_service()
        await service.record_candle_for_test(
            _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC), timeframe="5m")
        )
        assert service._current == {}


class TestElapsedCurrentIsReadable:
    """The in-flight bar becomes readable once its own window has ended.

    Without this the newest bar of every instrument stays invisible until a
    STRICTLY NEWER one arrives, which for an instrument trading every few hours
    means the served series is hours behind the persisted plane. Measured on
    production before the fix: the cache's newest 1INCH-USD bar was 16:22 while
    the database already held 18:27.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("offset_s", "expected"),
        [(59.0, []), (64.0, []), (65.0, [7.5]), (600.0, [7.5])],
    )
    async def test_the_grace_boundary_is_exactly_the_window_end_plus_the_grace(
        self, offset_s: float, expected: list[float], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Nothing is exposed before window end plus the grace; everything after is.

        Given: one frame and a clock pinned relative to that frame's window start,
        When: the facade asks for the elapsed current,
        Then: the bar appears only from ``60 + _ELAPSED_CURRENT_GRACE_S`` onward.

        The clock is controlled rather than inferred from a distant fixture date,
        so the boundary itself is pinned and a change to the grace has to be a
        deliberate edit here rather than something a date happens to hide.
        """
        service, _, _ = _build_service()
        open_at = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        await service.record_candle_for_test(_candle(open_at=open_at, close=7.5))
        monkeypatch.setattr(
            "snapper.application.services.market_cache.time.time",
            lambda: open_at.timestamp() + offset_s,
        )

        result = await service.get_1m_candles(
            ExchangeEnum.KRAKEN, "BTC-USD", limit=10, include_elapsed_current=True
        )

        assert [snap.close for snap in result] == expected

    @pytest.mark.asyncio
    async def test_the_in_flight_bar_is_returned_once_its_window_ended(self) -> None:
        """Past the window end plus the grace, the bar is readable.

        Given: one frame for a minute that ended well in the past,
        When: the facade asks for the elapsed current,
        Then: that bar is returned even though no newer frame ever arrived.
        """
        service, _, _ = _build_service()
        open_at = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        await service.record_candle_for_test(_candle(open_at=open_at, close=7.5))

        result = await service.get_1m_candles(
            ExchangeEnum.KRAKEN, "BTC-USD", limit=10, include_elapsed_current=True
        )

        assert [snap.close for snap in result] == [7.5]

    @pytest.mark.asyncio
    async def test_every_other_reader_still_sees_the_deque_alone(self) -> None:
        """The default is off, and that is what keeps the other readers honest.

        Given: an ended in-flight bar and no closed bars at all,
        When: a reader that did not opt in asks,
        Then: it gets nothing.

        ``candle_coverage`` compares this deque against the database and the
        ``/api/candles/cache`` route exists to report it literally, so a bar
        the deque does not hold must not appear for either.
        """
        service, _, _ = _build_service()
        await service.record_candle_for_test(
            _candle(open_at=datetime(2026, 5, 13, 10, 0, tzinfo=UTC))
        )

        assert await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10) == []

    @pytest.mark.asyncio
    async def test_an_equal_tail_is_replaced_rather_than_duplicated(self) -> None:
        """A prewarmed bar and the in-flight bar for the same minute are one bar.

        Given: prewarm seeded a minute the live feed then re-sent,
        When: the elapsed current is merged,
        Then: the minute appears once, carrying the live value.
        """
        service, _, _ = _build_service()
        key = (ExchangeEnum.KRAKEN, "BTC-USD")
        open_at_ms = int(datetime(2026, 5, 13, 10, 0, tzinfo=UTC).timestamp() * 1000)
        service._candles[key] = deque([_snap_at(open_at_ms, close=1.0)])
        service._current[key] = _snap_at(open_at_ms, close=2.0)

        result = await service.get_1m_candles(
            ExchangeEnum.KRAKEN, "BTC-USD", limit=10, include_elapsed_current=True
        )

        assert [snap.close for snap in result] == [2.0]

    @pytest.mark.asyncio
    async def test_a_stale_current_behind_the_deque_is_not_appended(self) -> None:
        """An out-of-order current must never land after a newer closed bar.

        Given: a deque whose newest bar is later than the in-flight slot,
        When: the elapsed current is merged,
        Then: the series is left alone rather than being given a bar out of
            chronological order, which every downstream consumer assumes.
        """
        service, _, _ = _build_service()
        key = (ExchangeEnum.KRAKEN, "BTC-USD")
        base_ms = int(datetime(2026, 5, 13, 10, 0, tzinfo=UTC).timestamp() * 1000)
        service._candles[key] = deque([_snap_at(base_ms + 120_000, close=3.0)])
        service._current[key] = _snap_at(base_ms, close=9.0)

        result = await service.get_1m_candles(
            ExchangeEnum.KRAKEN, "BTC-USD", limit=10, include_elapsed_current=True
        )

        assert [snap.close for snap in result] == [3.0]

    @pytest.mark.asyncio
    async def test_promotion_replaces_a_prewarmed_minute_instead_of_duplicating_it(
        self,
    ) -> None:
        """Prewarm and the live feed can both hold one minute; the deque keeps one.

        Given: prewarm seeded minute M and a live frame for M is the in-flight bar,
        When: minute M+1 arrives and promotes M into the deque,
        Then: M appears once, carrying the live value.

        Without this the series carries the same ``open_at`` twice the moment
        promotion happens — the read-side merge hides it only until then, which
        is worse than not hiding it at all because the duplicate appears later
        and elsewhere.
        """
        service, _, _ = _build_service()
        key = (ExchangeEnum.KRAKEN, "BTC-USD")
        open_at = datetime(2026, 5, 13, 10, 0, tzinfo=UTC)
        open_at_ms = int(open_at.timestamp() * 1000)
        service._candles[key] = deque([_snap_at(open_at_ms, close=1.0)])
        service._current[key] = _snap_at(open_at_ms, close=2.0)

        await service.record_candle_for_test(
            _candle(open_at=open_at + timedelta(minutes=1), close=3.0)
        )

        result = await service.get_1m_candles(ExchangeEnum.KRAKEN, "BTC-USD", limit=10)
        assert [(snap.open_at_ms, snap.close) for snap in result] == [(open_at_ms, 2.0)]

    @pytest.mark.asyncio
    async def test_an_instrument_with_no_in_flight_bar_is_unaffected(self) -> None:
        """Opting in for an instrument holding only closed bars changes nothing."""
        service, _, _ = _build_service()
        key = (ExchangeEnum.KRAKEN, "BTC-USD")
        base_ms = int(datetime(2026, 5, 13, 10, 0, tzinfo=UTC).timestamp() * 1000)
        service._candles[key] = deque([_snap_at(base_ms, close=4.0)])

        result = await service.get_1m_candles(
            ExchangeEnum.KRAKEN, "BTC-USD", limit=10, include_elapsed_current=True
        )

        assert [snap.close for snap in result] == [4.0]


_RECENT_BASE = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(hours=1)


def _minute(minute: int) -> datetime:
    """Return a recent UTC base minute plus ``minute`` minutes."""
    return _RECENT_BASE + timedelta(minutes=minute)


def _ms(minute: int) -> int:
    """Return :func:`_minute` as an integer millisecond epoch."""
    return int(_minute(minute).timestamp() * 1000)


def _desc_rows(minutes: Sequence[int], *, complete: bool = True) -> list[CandleRow]:
    """Build database rows for ``minutes`` in descending ``open_at`` order."""
    rows = [_row(open_at=_minute(minute)) for minute in sorted(minutes, reverse=True)]
    for row in rows:
        row["complete"] = complete
    return rows


_BTC = (ExchangeEnum.KRAKEN, "BTC-EUR")
_ETH = (ExchangeEnum.KRAKEN, "ETH-EUR")
_SOL = (ExchangeEnum.KRAKEN, "SOL-EUR")


async def _restarted(
    database: dict[str, list[CandleRow]],
    live_minute: int | None,
    *,
    pairs: Sequence[tuple[ExchangeEnum, str]] = (_BTC, _ETH),
) -> tuple[MarketCacheService, MagicMock]:
    """Prewarm ``pairs`` from ``database`` and optionally open a live minute on BTC-EUR.

    Args:
        database: Rows per native symbol, mutated later to model catch-up.
        live_minute: Minute of the first live BTC-EUR frame, or ``None``.
        pairs: Persisted ``(exchange, symbol)`` pairs to prewarm.

    Returns:
        The service after prewarm and its repository mock.
    """
    service, repo, _ = _build_service(
        persist_pairs=list(pairs),
        candles_by_instrument=database,
    )
    await service._prewarm()
    if live_minute is not None:
        await service.record_candle_for_test(
            _candle(instrument="BTC-EUR", open_at=_minute(live_minute))
        )
    repo.get_latest_candles_for_instruments.reset_mock()
    return service, repo


def _held(service: MarketCacheService, key: tuple[ExchangeEnum, str] = _BTC) -> list[int]:
    """Return a deque's open times as minutes after :data:`_RECENT_BASE`."""
    base = _ms(0)
    return [(snap.open_at_ms - base) // 60_000 for snap in service._candles[key]]


class TestRestartHoleHeal:
    """Issue #709: the restart hole is read back from the database after prewarm."""

    @pytest.mark.asyncio
    async def test_catch_up_minutes_fill_the_hole_before_the_first_live_minute(self) -> None:
        """Fill the hole between the prewarm tail and the first live minute.

        Given prewarm stopped at minute 0 and the first live frame is minute 8,
        when catch-up has since written minutes 1..7, then one pass adds them.
        """
        database = {"BTC-EUR": _desc_rows([-2, -1, 0]), "ETH-EUR": _desc_rows([-1, 0])}
        service, repo = await _restarted(database, live_minute=8)
        database["BTC-EUR"] = _desc_rows(range(-2, 8))

        await service._heal_restart_hole()

        assert _held(service) == list(range(-2, 8))
        call = repo.get_latest_candles_for_instruments.await_args
        assert call is not None
        assert call.args[0] == ["pid-BTC-EUR"]
        assert call.args[3] == 100
        assert call.args[4] == _minute(0)

    @pytest.mark.asyncio
    async def test_dormant_instrument_tail_clamps_floor_to_prewarm_lookback(self) -> None:
        """Clamp old prewarm tails to the lookback floor for partition pruning.

        Given a long-dormant instrument whose prewarm tail is 30 days old and
        a live bar that opens a restart hole, when the pass runs, then the
        batch reader floor is clamped to ``as_of - _PREWARM_LOOKBACK``.
        """
        dormant_ts = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(days=30)
        database = {"BTC-EUR": [_row(open_at=dormant_ts)], "ETH-EUR": []}
        service, repo = await _restarted(database, live_minute=5)
        before = datetime.now(UTC)

        await service._heal_restart_hole()

        after = datetime.now(UTC)
        call = repo.get_latest_candles_for_instruments.await_args
        assert call is not None
        floor = call.args[4]
        assert before - timedelta(days=2) <= floor <= after - timedelta(days=2)

    @pytest.mark.asyncio
    async def test_a_provisional_row_is_not_taken(self) -> None:
        """Leave a provisional minute out so its final value can still arrive.

        Given catch-up has written minute 1 as not yet complete, when the pass
        runs, then the gap stays.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, _ = await _restarted(database, live_minute=2)
        database["BTC-EUR"] = _desc_rows([1], complete=False) + _desc_rows([0])

        await service._heal_restart_hole()

        assert _held(service) == [0]

    @pytest.mark.asyncio
    async def test_gaps_inside_the_prewarm_range_cause_no_read(self) -> None:
        """Skip no-trade gaps that prewarm already read from the database.

        Given a sparse instrument with gaps only up to its prewarm tail, when
        the pass runs, then the database is not read at all.
        """
        database = {"BTC-EUR": _desc_rows([0, 5, 9]), "ETH-EUR": _desc_rows([0, 3])}
        service, repo = await _restarted(database, live_minute=10)

        await service._heal_restart_hole()

        repo.get_latest_candles_for_instruments.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_batches_follow_the_prewarm_slice(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Read the affected instruments in prewarm-sized batches.

        Given two instruments with a restart hole and a batch size of one,
        when the pass runs, then it issues one bounded read per batch.
        """
        monkeypatch.setattr(
            "snapper.application.services.market_cache._PREWARM_INSTRUMENT_SLICE", 1
        )
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": _desc_rows([0])}
        service, repo = await _restarted(database, live_minute=3)
        await service.record_candle_for_test(_candle(instrument="ETH-EUR", open_at=_minute(4)))
        database["BTC-EUR"] = _desc_rows([0, 1, 2])
        database["ETH-EUR"] = _desc_rows([0, 1, 2, 3])

        await service._heal_restart_hole()

        assert repo.get_latest_candles_for_instruments.await_count == 2
        assert _held(service) == [0, 1, 2]
        assert _held(service, _ETH) == [0, 1, 2, 3]

    @pytest.mark.asyncio
    async def test_a_failed_read_is_logged_and_adds_nothing(self) -> None:
        """Keep the cache as it is when the batch read raises.

        Given a restart hole, when the batch read fails, then the deque is
        unchanged and the pass does not raise.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, repo = await _restarted(database, live_minute=3)
        repo.get_latest_candles_for_instruments.side_effect = RuntimeError("database down")

        await service._heal_restart_hole()

        assert _held(service) == [0]

    @pytest.mark.asyncio
    async def test_a_timed_out_slice_is_bounded_and_later_pass_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Abort a stalled database read at the slice timeout without wedging later passes.

        Given a repository read that stalls indefinitely on the first pass and
        recovers on the second, when both passes run, then the first returns
        within the slice timeout and the second fills the gap.
        """
        monkeypatch.setattr("snapper.application.services.market_cache._HEAL_SLICE_TIMEOUT_S", 0.02)
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, repo = await _restarted(database, live_minute=3)
        database["BTC-EUR"] = _desc_rows([0, 1, 2])
        calls = 0

        async def _stall_once(ids: Sequence[str], *_args: object) -> dict[str, list[CandleRow]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                await asyncio.Event().wait()
            return {"pid-BTC-EUR": database["BTC-EUR"]} if "pid-BTC-EUR" in ids else {}

        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_stall_once)

        await service._heal_restart_hole()
        assert _held(service) == [0]

        await service._heal_restart_hole()
        assert _held(service) == [0, 1, 2]

    @pytest.mark.asyncio
    async def test_timed_out_slice_rotates_so_later_instruments_are_not_starved(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Rotate timed-out slices behind unvisited instruments on the next pass.

        Given the first instrument visited always stalls past the pass deadline
        and the second instrument is healthy behind it, when two passes run,
        then pass 2 starts with the second instrument and fills its gap instead
        of starving behind the stalled one.
        """
        monkeypatch.setattr(
            "snapper.application.services.market_cache._PREWARM_INSTRUMENT_SLICE", 1
        )
        monkeypatch.setattr("snapper.application.services.market_cache._HEAL_SLICE_TIMEOUT_S", 0.02)
        monkeypatch.setattr("snapper.application.services.market_cache._HEAL_PASS_DEADLINE_S", 0.02)
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": _desc_rows([0])}
        service, repo = await _restarted(database, live_minute=3)
        await service.record_candle_for_test(_candle(instrument="ETH-EUR", open_at=_minute(4)))
        database["BTC-EUR"] = _desc_rows([0, 1, 2])
        database["ETH-EUR"] = _desc_rows([0, 1, 2, 3])
        seen: list[list[str]] = []
        stalled_id: str | None = None

        async def _first_hangs(ids: Sequence[str], *_args: object) -> dict[str, list[CandleRow]]:
            nonlocal stalled_id
            seen.append(list(ids))
            if stalled_id is None:
                stalled_id = ids[0]
            if stalled_id in ids:
                await asyncio.Event().wait()
            symbol = ids[0].removeprefix("pid-")
            return {ids[0]: database[symbol]}

        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_first_hangs)

        await service._heal_restart_hole()
        assert stalled_id is not None
        assert seen == [[stalled_id]]
        healthy_key = _ETH if stalled_id == "pid-BTC-EUR" else _BTC
        healthy_id = "pid-ETH-EUR" if healthy_key == _ETH else "pid-BTC-EUR"
        expected_minutes = [0, 1, 2, 3] if healthy_key == _ETH else [0, 1, 2]
        assert _held(service, healthy_key) == [0]

        await service._heal_restart_hole()
        assert seen[1] == [healthy_id]
        assert _held(service, healthy_key) == expected_minutes

    @pytest.mark.asyncio
    async def test_slice_cap_bounds_pass_and_rotates_deferred_instruments_first(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Bound statements per pass and visit deferred targets first on the next pass.

        Given three instruments with restart holes and a pass cap of two slices
        of one instrument each, when two passes run, then pass 1 issues two
        reads and pass 2 visits the deferred third instrument first.
        """
        monkeypatch.setattr(
            "snapper.application.services.market_cache._PREWARM_INSTRUMENT_SLICE", 1
        )
        monkeypatch.setattr(
            "snapper.application.services.market_cache._HEAL_MAX_SLICES_PER_PASS", 2
        )
        database = {
            "BTC-EUR": _desc_rows([0]),
            "ETH-EUR": _desc_rows([0]),
            "SOL-EUR": _desc_rows([0]),
        }
        service, repo = await _restarted(database, live_minute=3, pairs=(_BTC, _ETH, _SOL))
        await service.record_candle_for_test(_candle(instrument="ETH-EUR", open_at=_minute(3)))
        await service.record_candle_for_test(_candle(instrument="SOL-EUR", open_at=_minute(3)))
        seen: list[list[str]] = []

        async def _empty_capture(ids: Sequence[str], *_args: object) -> dict[str, list[CandleRow]]:
            seen.append(list(ids))
            return {}

        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_empty_capture)

        await service._heal_restart_hole()
        assert len(seen) == 2
        deferred = ({"pid-BTC-EUR", "pid-ETH-EUR", "pid-SOL-EUR"} - {s[0] for s in seen}).pop()

        await service._heal_restart_hole()
        assert seen[2] == [deferred]

    @pytest.mark.asyncio
    async def test_live_bars_win_and_the_in_flight_minute_is_left_alone(self) -> None:
        """Add only missing minutes older than the in-flight bar.

        Given database rows overlapping held bars and the in-flight minute,
        when merged, then the held bar keeps its live value.
        """
        service, _, _ = _build_service()
        service._candles[_BTC] = deque([_snap_at(_ms(0), close=7.0)], maxlen=100)
        service._current[_BTC] = _snap_at(_ms(3), close=2.0)

        added = await service._apply_heal_rows(_BTC, _desc_rows([0, 1, 2, 3]))

        assert added == 2
        assert _held(service) == [0, 1, 2]
        assert service._candles[_BTC][0].close == 7.0

    @pytest.mark.asyncio
    async def test_rows_for_a_pruned_or_unknown_instrument_are_ignored(self) -> None:
        """Do nothing for an instrument that is gone or got no rows.

        Given an instrument no longer cached, or an empty row list, when rows
        are applied, then nothing is recreated or counted.
        """
        service, _, _ = _build_service()

        assert await service._apply_heal_rows(_BTC, _desc_rows([1])) == 0
        assert await service._apply_heal_rows(_BTC, []) == 0
        assert _BTC not in service._candles

    @pytest.mark.asyncio
    async def test_targets_skip_instruments_without_a_tail_or_deque(self) -> None:
        """List only prewarmed instruments that still have a deque.

        Given one instrument that prewarmed empty and one whose deque was
        dropped, when targets are listed, then neither is read.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, repo = await _restarted(database, live_minute=3)
        service._candles.pop(_BTC)

        await service._heal_restart_hole()

        repo.get_latest_candles_for_instruments.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_heal_loop_runs_each_scheduled_pass_once_and_exits(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Run each scheduled pass once in order and stop once exhausted.

        Given four due timestamps scheduled by prewarm, when the heal loop
        runs, then it invokes the heal pass four times and exits cleanly.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, _ = await _restarted(database, live_minute=None)
        assert len(service._heal_due) == 4
        service._running = True
        heal = AsyncMock()
        monkeypatch.setattr(service, "_heal_restart_hole", heal)

        async def _instant_sleep(_seconds: float) -> None:
            return None

        monkeypatch.setattr(
            "snapper.application.services.market_cache.asyncio.sleep", _instant_sleep
        )

        await service._heal_loop()

        assert heal.await_count == 4
        assert service._heal_due == []

    @pytest.mark.asyncio
    async def test_heal_loop_stops_when_service_stops_during_sleep(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Exit without running a pass if the service stops while sleeping.

        Given a scheduled heal pass, when the service flips ``_running`` to
        False during sleep, then the loop exits without touching the database.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, _ = await _restarted(database, live_minute=None)
        service._running = True
        heal = AsyncMock()
        monkeypatch.setattr(service, "_heal_restart_hole", heal)

        async def _stop_during_sleep(_seconds: float) -> None:
            service._running = False

        monkeypatch.setattr(
            "snapper.application.services.market_cache.asyncio.sleep", _stop_during_sleep
        )

        await service._heal_loop()

        heal.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_heal_loop_propagates_cancellation(self) -> None:
        """Propagate task cancellation cleanly from the heal loop.

        Given a running heal loop awaiting its next due pass, when cancelled,
        then ``CancelledError`` propagates out of the task.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, _ = await _restarted(database, live_minute=None)
        service._running = True

        task = asyncio.create_task(service._heal_loop())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.asyncio
    async def test_stalled_heal_read_does_not_block_stale_key_eviction(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep periodic stale-key eviction running while a heal DB read is suspended.

        Given a restart-heal repository call suspended on a stalled database
        pool and an idle instrument past the staleness cutoff, when both the
        heal loop and prune loop run concurrently, then the prune loop evicts
        the stale instrument while the heal call is still blocked.
        """
        monkeypatch.setattr(
            "snapper.application.services.market_cache._PRUNE_LOOP_INTERVAL_S", 0.01
        )
        monkeypatch.setattr("snapper.application.services.market_cache._HEAL_SLICE_TIMEOUT_S", 5.0)
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": _desc_rows([0])}
        service, repo = await _restarted(database, live_minute=3)
        service.force_stale_for_test(_ETH, age_s=service.staleness_window_seconds() + 60)
        service._heal_due = [0.0]
        service._running = True

        read_started = asyncio.Event()
        release_read = asyncio.Event()

        async def _suspended_read(
            *_args: object,
        ) -> dict[str, list[CandleRow]]:
            read_started.set()
            await release_read.wait()
            return {}

        repo.get_latest_candles_for_instruments = AsyncMock(side_effect=_suspended_read)
        heal_task = asyncio.create_task(service._heal_loop())
        prune_task = asyncio.create_task(service._prune_loop())
        service._prune_task = prune_task
        service._heal_task = heal_task
        try:
            await asyncio.wait_for(read_started.wait(), timeout=1.0)
            eviction_deadline = asyncio.get_event_loop().time() + 1.0
            while _ETH in service._candles and asyncio.get_event_loop().time() < eviction_deadline:
                await asyncio.sleep(0.01)

            assert _ETH not in service._candles
            assert _BTC in service._candles
            assert not release_read.is_set()
            assert not heal_task.done()
        finally:
            release_read.set()
            await service.stop()

    @pytest.mark.asyncio
    async def test_prune_forgets_the_prewarm_tail_and_heal_attempts(self) -> None:
        """Drop prewarm tail and heal attempt counters with the pruned instrument.

        Given a prewarmed instrument gone stale with recorded heal attempts,
        when prune runs, then both its tail and attempt counter are forgotten.
        """
        database = {"BTC-EUR": _desc_rows([0]), "ETH-EUR": []}
        service, _ = await _restarted(database, live_minute=None)
        service._heal_attempts[_BTC] = 2
        service.force_stale_for_test(_BTC, age_s=service.staleness_window_seconds() + 60)

        await service._prune_once()

        assert _BTC not in service._prewarm_tail_ms
        assert _BTC not in service._heal_attempts

    def test_merge_into_an_empty_deque_takes_every_bar(self) -> None:
        """Take every database bar when the deque is empty.

        Given an empty deque and no in-flight bar, when merged, then the bars
        come out in chronological order.
        """
        merged, added = _merge_gap_fill(
            [], [_snap_at(_ms(1), close=1.0), _snap_at(_ms(0), close=1.0)], None
        )

        assert added == 2
        assert [snap.open_at_ms for snap in merged] == [_ms(0), _ms(1)]
