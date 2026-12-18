"""Service-level tests for :mod:`snapper.application.services.candle_query`.

Tests cover the three public entry points (:func:`fetch_candles`,
:func:`fetch_db_only`, :func:`fetch_cache_only`) plus the projection
helpers (:func:`row_from_snap`, :func:`row_from_db`,
:func:`derive_snaps`). The smart-routing decision tree is exercised by
:class:`TestFetchCandlesSmartRouter`; cache-only diagnostic semantics
by :class:`TestFetchCacheOnly`; DB-only escape hatch by
:class:`TestFetchDbOnly`; backfill + dedup logic by
:class:`TestFetchCandlesBackfill`.
"""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.services import candle_query
from snapper.application.services.candle_query import CACHE_ELIGIBLE_TIMEFRAMES
from snapper.application.services.candle_query import CACHE_TAIL_MAX_LAG_BARS
from snapper.application.services.candle_query import DB_FALLBACK_TIMEFRAMES
from snapper.application.services.candle_query import MINUTE_MS
from snapper.application.services.candle_query import VALID_TIMEFRAMES
from snapper.application.services.candle_query import CacheUnavailableError
from snapper.application.services.candle_query import CandleQueryResult
from snapper.application.services.candle_query import CandleReadPolicy
from snapper.application.services.candle_query import _cache_tail_is_fresh
from snapper.application.services.candle_query import _utc_now
from snapper.application.services.candle_query import densify_range_result
from snapper.application.services.candle_query import densify_rows
from snapper.application.services.candle_query import densify_snaps
from snapper.application.services.candle_query import derive_snaps
from snapper.application.services.candle_query import fetch_cache_only
from snapper.application.services.candle_query import fetch_candles
from snapper.application.services.candle_query import fetch_db_only
from snapper.application.services.candle_query import fetch_db_range
from snapper.application.services.candle_query import row_from_db
from snapper.application.services.candle_query import row_from_snap
from snapper.application.services.market_cache import CandleSnap
from snapper.core.types import AllExchange
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow


def _snap(open_at_ms: int, close: float) -> CandleSnap:
    """Tiny :class:`CandleSnap` builder."""
    return CandleSnap(
        open_at_ms=open_at_ms,
        open=close,
        high=close + 1.0,
        low=close - 1.0,
        close=close,
        volume=10.0,
    )


def _row(open_at_ms: int, close: float, timeframe: str = "1m") -> CandleRow:
    """Stub :class:`CandleRow` for the DB path."""
    return CandleRow(
        open_at=datetime.fromtimestamp(open_at_ms / 1000, tz=UTC),
        timeframe=timeframe,
        open=close,
        high=close + 1.0,
        low=close - 1.0,
        close=close,
        volume=10.0,
        vwap=0.5,
        trades=7,
        source="native",
        complete=True,
        public_id="00000000-0000-7000-8000-0000000000aa",
        timestamp=datetime.fromtimestamp(open_at_ms / 1000, tz=UTC),
        session_id="seed-sid",
        sequence_id=1,
    )


def _stub_cache(snaps: list[CandleSnap], elapsed: CandleSnap | None = None) -> MagicMock:
    """Mock :class:`MarketCacheService` honouring ``limit`` like the real cache.

    The real cache slices its deque via ``list(cached)[-limit:]`` so the
    mock mirrors that contract; tests asserting cache-only responses
    depend on the slice happening at the service level, not in the
    cache mock.

    ``elapsed`` stands in for the in-flight bar the real cache returns only
    when ``include_elapsed_current`` is set, so a test can prove the facade
    asks for it and the diagnostic route does not.

    Args:
        snaps: Closed bars the deque holds.
        elapsed: In-flight bar whose window has already ended, if any.

    Returns:
        The configured cache mock.
    """

    def _get_1m_candles(
        _exchange: AllExchange,
        _symbol: str,
        *,
        limit: int = 100,
        include_elapsed_current: bool = False,
    ) -> list[CandleSnap]:
        available = [*snaps, elapsed] if include_elapsed_current and elapsed else list(snaps)
        if limit >= len(available):
            return available
        return available[-limit:]

    cache = MagicMock()
    cache.get_1m_candles = AsyncMock(side_effect=_get_1m_candles)
    cache.cache_capacity_per_instrument = MagicMock(return_value=100)
    return cache


def _stub_repo(rows: list[CandleRow]) -> MagicMock:
    """Mock :class:`Repository` returning the given rows for ``get_candles``."""
    repo = MagicMock()
    repo.get_candles = AsyncMock(return_value=rows)
    return repo


class TestConstants:
    """Module-level constants form the contract surface for routes."""

    def test_cache_eligible_set_is_one_through_thirty(self) -> None:
        """Only 1m/5m/15m/30m can be cache-served."""
        assert frozenset({"1m", "5m", "15m", "30m"}) == CACHE_ELIGIBLE_TIMEFRAMES

    def test_db_fallback_set_is_long_frames(self) -> None:
        """1h/4h/1d cannot be cache-served from a 100-minute deque."""
        assert frozenset({"1h", "4h", "1d"}) == DB_FALLBACK_TIMEFRAMES

    def test_valid_timeframes_is_union(self) -> None:
        """All seven supported timeframes accepted."""
        assert VALID_TIMEFRAMES == CACHE_ELIGIBLE_TIMEFRAMES | DB_FALLBACK_TIMEFRAMES


class TestDeriveSnaps:
    """``derive_snaps`` aggregates fixed-size windows + drops partial tails."""

    def test_aggregates_full_windows(self) -> None:
        """Five 1m bars aggregate into one 5m bar with correct OHLCV."""
        snaps = [
            _snap(0, 1.0),
            _snap(60_000, 2.0),
            _snap(120_000, 1.5),
            _snap(180_000, 0.5),
            _snap(240_000, 3.0),
        ]
        derived = derive_snaps(snaps, minutes_per_bar=5)
        assert len(derived) == 1
        bar = derived[0]
        assert bar.open == pytest.approx(1.0)
        assert bar.close == pytest.approx(3.0)
        assert bar.high == pytest.approx(4.0)
        assert bar.low == pytest.approx(-0.5)
        assert bar.volume == pytest.approx(50.0)

    def test_drops_partial_trailing_bucket(self) -> None:
        """A 7-snap input with bucket size 5 yields one bar (5 used, 2 dropped)."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(7)]
        assert len(derive_snaps(snaps, minutes_per_bar=5)) == 1

    def test_empty_input_returns_empty(self) -> None:
        """No snaps means no derived bars."""
        assert derive_snaps([], minutes_per_bar=5) == []

    def test_minutes_per_bar_one_is_identity(self) -> None:
        """``minutes_per_bar=1`` passes input through unchanged."""
        snaps = [_snap(0, 1.0), _snap(60_000, 2.0)]
        assert derive_snaps(snaps, minutes_per_bar=1) == snaps

    def test_skips_off_boundary_leading_snaps(self) -> None:
        """Snaps starting off a canonical boundary are skipped until alignment.

        A cache window that began at 60_000 (one minute past a 5m
        boundary) cannot synthesise a canonical 5m bar at that
        timestamp; the bucket must start at 300_000.
        """
        snaps = [_snap((i + 1) * 60_000, 1.0) for i in range(5)]
        derived = derive_snaps(snaps, minutes_per_bar=5)
        assert derived == []

    def test_skips_bucket_with_internal_gap(self) -> None:
        """A gap inside the bucket aborts that bucket and advances by one.

        Five candidate 1m bars are spaced ``[0, 60k, 180k, 240k, 300k]``
        — the missing 120k slot prevents the bucket from completing.
        The walker then advances to the next snap and tries again;
        none of the remaining starts land on a 5m boundary that has
        a full gap-free run, so no derived bar appears.
        """
        snaps = [
            _snap(0, 1.0),
            _snap(60_000, 2.0),
            _snap(180_000, 3.0),
            _snap(240_000, 4.0),
            _snap(300_000, 5.0),
        ]
        derived = derive_snaps(snaps, minutes_per_bar=5)
        assert derived == []

    def test_resumes_after_gap_on_next_boundary(self) -> None:
        """A gap followed by a full bucket on a later boundary still emits.

        First bucket at ``0`` is incomplete due to a gap; second
        bucket at ``300_000`` is contiguous and complete; only the
        second bar materialises.
        """
        snaps = [
            _snap(0, 1.0),
            _snap(60_000, 2.0),
            _snap(300_000, 10.0),
            _snap(360_000, 11.0),
            _snap(420_000, 12.0),
            _snap(480_000, 13.0),
            _snap(540_000, 14.0),
        ]
        derived = derive_snaps(snaps, minutes_per_bar=5)
        assert len(derived) == 1
        assert derived[0].open_at_ms == 300_000


class TestRowFromSnap:
    """``row_from_snap`` projects cache snaps with ``None`` provenance."""

    def test_provenance_fields_are_none(self) -> None:
        """Cache rows carry no DB-row identity."""
        snap = _snap(60_000, 1.5)
        row = row_from_snap(snap, "1m")
        assert row.public_id is None
        assert row.timestamp is None
        assert row.session_id is None
        assert row.sequence_id is None
        assert row.vwap is None
        assert row.trades is None
        assert row.complete is True

    def test_ohlcv_preserved(self) -> None:
        """OHLCV survives the projection."""
        snap = _snap(0, 2.0)
        row = row_from_snap(snap, "5m")
        assert row.open == pytest.approx(2.0)
        assert row.high == pytest.approx(3.0)
        assert row.low == pytest.approx(1.0)
        assert row.close == pytest.approx(2.0)
        assert row.volume == pytest.approx(10.0)
        assert row.timeframe == "5m"


class TestRowFromDb:
    """``row_from_db`` preserves DB-row provenance + optional vwap/trades."""

    def test_provenance_populated(self) -> None:
        """DB rows pass their session/sequence identity through."""
        db = _row(0, 1.0, timeframe="1h")
        row = row_from_db(db, "1h")
        assert row.public_id == "00000000-0000-7000-8000-0000000000aa"
        assert row.session_id == "seed-sid"
        assert row.sequence_id == 1
        assert row.timestamp is not None

    @pytest.mark.parametrize("complete", [False, True])
    def test_preserves_durable_completeness(self, complete: bool) -> None:
        """An incomplete persisted row never becomes final during projection."""
        db = _row(0, 1.0)
        db["complete"] = complete

        assert row_from_db(db, "1m").complete is complete


class TestFetchDbOnly:
    """``fetch_db_only`` always reads the repository, regardless of cache."""

    @pytest.mark.asyncio
    async def test_returns_db_rows_with_source_db(self) -> None:
        """Three DB rows come back chronologically with ``source='db'``."""
        rows = [_row(i * 3600_000, float(i), timeframe="1h") for i in range(3)]
        repo = _stub_repo(rows)
        result = await fetch_db_only(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 3
        assert result.is_warm is False
        repo.get_candles.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_is_warm_true_when_limit_satisfied(self) -> None:
        """``is_warm`` flips ``True`` once ``sample_count >= limit``."""
        rows = [_row(i * 3600_000, 1.0) for i in range(5)]
        repo = _stub_repo(rows)
        result = await fetch_db_only(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=5,
        )
        assert result.is_warm is True

    @pytest.mark.asyncio
    async def test_chronological_order_after_reverse(self) -> None:
        """``order='desc'`` from repo gets reversed to oldest-first."""
        rows = [_row(2_000, 2.0), _row(1_000, 1.0)]
        repo = _stub_repo(rows)
        result = await fetch_db_only(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert [row.open for row in result.rows] == [1.0, 2.0]

    @pytest.mark.asyncio
    async def test_omitted_as_of_passes_none_for_current_head_read(self) -> None:
        """Given omitted ``as_of``, when ``fetch_db_only`` runs, then ``as_of=None`` reaches the repo."""
        repo = _stub_repo([])
        await fetch_db_only(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert repo.get_candles.await_args.kwargs["as_of"] is None

    @pytest.mark.asyncio
    async def test_explicit_as_of_overrides_now(self) -> None:
        """An ``as_of`` argument is passed to the repo verbatim."""
        repo = _stub_repo([])
        explicit = datetime(2026, 1, 1, tzinfo=UTC)
        await fetch_db_only(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
            as_of=explicit,
        )
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["as_of"] == explicit


class TestFetchDbRange:
    """``fetch_db_range`` reads a market-time ``open_at`` window from the DB."""

    @pytest.mark.asyncio
    async def test_returns_db_rows_chronologically(self) -> None:
        """Range rows come back oldest-first with ``source='db'`` and warm."""
        rows = [_row(i * 86_400_000, float(i), timeframe="1d") for i in range(3)]
        repo = _stub_repo(rows)
        result = await fetch_db_range(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1d",
            start=datetime(2023, 1, 1, tzinfo=UTC),
            end=datetime(2023, 1, 4, tzinfo=UTC),
            limit=1000,
        )
        assert result.source == "db"
        assert result.sample_count == 3
        assert result.is_warm is True
        assert [row.open for row in result.rows] == [0.0, 1.0, 2.0]

    @pytest.mark.asyncio
    async def test_passes_window_and_ascending_order_to_repo(self) -> None:
        """start/end/limit/order='asc' are forwarded to the repository."""
        repo = _stub_repo([])
        start = datetime(2023, 1, 1, tzinfo=UTC)
        end = datetime(2023, 6, 1, tzinfo=UTC)
        await fetch_db_range(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1d",
            start=start,
            end=end,
            limit=750,
        )
        kwargs = repo.get_candles.await_args.kwargs
        assert kwargs["start"] == start
        assert kwargs["end"] == end
        assert kwargs["order"] == "asc"
        assert kwargs["limit"] == 750

    @pytest.mark.asyncio
    async def test_omitted_as_of_passes_none_for_current_head_read(self) -> None:
        """Given omitted ``as_of``, when ``fetch_db_range`` runs, then ``as_of=None`` reaches the repo."""
        repo = _stub_repo([])
        await fetch_db_range(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1d",
            start=datetime(2023, 1, 1, tzinfo=UTC),
            end=datetime(2023, 6, 1, tzinfo=UTC),
            limit=500,
        )
        assert repo.get_candles.await_args.kwargs["as_of"] is None

    @pytest.mark.asyncio
    async def test_explicit_as_of_passed_through(self) -> None:
        """An explicit ``as_of`` reaches the repo verbatim for SCD2 pinning."""
        repo = _stub_repo([])
        explicit = datetime(2026, 1, 1, tzinfo=UTC)
        await fetch_db_range(
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1d",
            start=datetime(2023, 1, 1, tzinfo=UTC),
            end=datetime(2023, 6, 1, tzinfo=UTC),
            limit=500,
            as_of=explicit,
        )
        assert repo.get_candles.await_args.kwargs["as_of"] == explicit


class TestFetchCacheOnly:
    """``fetch_cache_only`` mirrors the diagnostic route's strict cache semantics."""

    @pytest.mark.asyncio
    async def test_one_minute_returns_cache_source(self) -> None:
        """``1m`` reads the cache deque with ``source='cache'``."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(50)]
        cache = _stub_cache(snaps)
        result = await fetch_cache_only(
            cache=cache,
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=50,
        )
        assert result.source == "cache"
        assert result.sample_count == 50
        assert result.is_warm is True

    @pytest.mark.asyncio
    async def test_cold_cache_returns_is_warm_false(self) -> None:
        """A short cache returns the available rows + ``is_warm=False``."""
        cache = _stub_cache([_snap(0, 1.0)])
        result = await fetch_cache_only(
            cache=cache,
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=100,
        )
        assert result.is_warm is False
        assert result.sample_count == 1

    @pytest.mark.asyncio
    async def test_derived_five_minute_source_derived(self) -> None:
        """``5m`` aggregates the 1m deque + flags ``source='derived'``."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(50)]
        cache = _stub_cache(snaps)
        result = await fetch_cache_only(
            cache=cache,
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=10,
        )
        assert result.source == "derived"
        assert result.sample_count == 10

    @pytest.mark.asyncio
    async def test_derived_truncates_to_limit(self) -> None:
        """The derived series gets sliced to the requested ``limit``."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(100)]
        cache = _stub_cache(snaps)
        result = await fetch_cache_only(
            cache=cache,
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=5,
        )
        assert result.sample_count == 5

    @pytest.mark.asyncio
    async def test_one_hour_falls_back_to_db(self) -> None:
        """``1h`` cannot live in the cache; falls through to DB."""
        rows = [_row(i * 3600_000, float(i), timeframe="1h") for i in range(3)]
        result = await fetch_cache_only(
            cache=_stub_cache([_snap(0, 1.0)]),
            repo=cast(Repository, _stub_repo(rows)),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 3

    @pytest.mark.asyncio
    async def test_cache_unavailable_for_cache_eligible_raises(self) -> None:
        """``cache is None`` on 1m raises :class:`CacheUnavailableError`."""
        empty_repo = cast(Repository, _stub_repo([]))
        with pytest.raises(CacheUnavailableError):
            await fetch_cache_only(
                cache=None,
                repo=empty_repo,
                exchange="kraken",
                native_symbol="BTC-USD",
                timeframe="1m",
                limit=100,
            )

    @pytest.mark.asyncio
    async def test_cache_unavailable_for_derived_raises(self) -> None:
        """``cache is None`` on 5m raises :class:`CacheUnavailableError`."""
        empty_repo = cast(Repository, _stub_repo([]))
        with pytest.raises(CacheUnavailableError):
            await fetch_cache_only(
                cache=None,
                repo=empty_repo,
                exchange="kraken",
                native_symbol="BTC-USD",
                timeframe="5m",
                limit=100,
            )

    @pytest.mark.asyncio
    async def test_cache_unavailable_long_frame_still_falls_back(self) -> None:
        """``cache is None`` on 1h still serves DB (no raise)."""
        rows = [_row(0, 1.0, timeframe="1h")]
        result = await fetch_cache_only(
            cache=None,
            repo=cast(Repository, _stub_repo(rows)),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 1


class TestFetchCandlesSmartRouter:
    """``fetch_candles`` smart-routes between cache / cache+backfill / DB."""

    @pytest.mark.asyncio
    async def test_as_of_hard_routes_to_db(self) -> None:
        """``as_of`` set always reads DB even when cache could serve."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(100)]
        cache = _stub_cache(snaps)
        rows = [_row(60_000, 99.0, timeframe="1m")]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=10,
            as_of=datetime(2026, 1, 1, tzinfo=UTC),
        )
        assert result.source == "db"
        cache.get_1m_candles.assert_not_called()
        repo.get_candles.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_cache_none_routes_to_db(self) -> None:
        """No cache wired → DB path even without ``as_of``."""
        rows = [_row(60_000, 1.0)]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=None,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 1

    @pytest.mark.asyncio
    async def test_long_frame_routes_to_db_with_warm_cache(self) -> None:
        """``1h`` reads DB even when cache has 1m data."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(100)]
        cache = _stub_cache(snaps)
        rows = [_row(i * 3600_000, float(i), timeframe="1h") for i in range(3)]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 3

    @pytest.mark.asyncio
    async def test_warm_cache_serves_one_minute_directly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fresh warm 1m cache returns bars directly without touching DB."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(100)]
        monkeypatch.setattr(
            candle_query,
            "_utc_now",
            lambda: datetime.fromtimestamp(100 * 60, tz=UTC),
        )
        cache = _stub_cache(snaps)
        repo = _stub_repo([])
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=50,
        )
        assert result.source == "cache"
        assert result.sample_count == 50
        assert result.is_warm is True
        repo.get_candles.assert_not_called()

    @pytest.mark.asyncio
    async def test_derived_serves_five_minute_directly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fresh warm cache aggregates 5m bars without DB backfill when long enough."""
        snaps = [_snap(i * 60_000, float(i)) for i in range(100)]
        monkeypatch.setattr(
            candle_query,
            "_utc_now",
            lambda: datetime.fromtimestamp(100 * 60, tz=UTC),
        )
        cache = _stub_cache(snaps)
        repo = _stub_repo([])
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=15,
        )
        assert result.source == "derived"
        assert result.sample_count == 15
        repo.get_candles.assert_not_called()


class TestFetchCandlesBackfill:
    """``fetch_candles`` merges cache + DB when cache is short."""

    @pytest.mark.asyncio
    async def test_backfill_prepends_older_db_rows(self) -> None:
        """Cache holds 2 newest; DB holds 3 older; merged result has all 5 chronological."""
        snaps = [_snap(3 * 60_000, 30.0), _snap(4 * 60_000, 40.0)]
        cache = _stub_cache(snaps)
        rows = [
            _row(2 * 60_000, 20.0),
            _row(1 * 60_000, 10.0),
            _row(0, 0.0),
        ]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=5,
        )
        assert result.sample_count == 5
        assert [row.open for row in result.rows] == [0.0, 10.0, 20.0, 30.0, 40.0]
        assert result.source == "cache"
        assert repo.get_candles.await_args.kwargs["as_of"] is None

    @pytest.mark.asyncio
    async def test_backfill_dedups_overlapping_db_rows(self) -> None:
        """DB row at same ``open_at_ms`` as a cache snap is dropped."""
        snaps = [_snap(60_000, 99.0), _snap(120_000, 100.0)]
        cache = _stub_cache(snaps)
        rows = [_row(60_000, 11.0), _row(0, 0.0)]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=3,
        )
        assert result.sample_count == 3
        assert [row.open for row in result.rows] == [0.0, 99.0, 100.0]
        assert result.source == "cache"

    @pytest.mark.asyncio
    async def test_backfill_with_empty_cache_falls_back_to_db_source(self) -> None:
        """No cache rows but DB rows present → ``source='db'``."""
        cache = _stub_cache([])
        rows = [_row(i * 60_000, float(i)) for i in range(3)]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=10,
        )
        assert result.source == "db"
        assert result.sample_count == 3

    @pytest.mark.asyncio
    async def test_backfill_trims_to_limit(self) -> None:
        """Cache + DB total exceeds ``limit``; the oldest rows are dropped."""
        snaps = [_snap(5 * 60_000, 50.0)]
        cache = _stub_cache(snaps)
        rows = [
            _row(4 * 60_000, 40.0),
            _row(3 * 60_000, 30.0),
            _row(2 * 60_000, 20.0),
            _row(1 * 60_000, 10.0),
        ]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=3,
        )
        assert result.sample_count == 3
        assert [row.open for row in result.rows] == [30.0, 40.0, 50.0]

    @pytest.mark.asyncio
    async def test_backfill_dedups_overlapping_derived_db_row(self) -> None:
        """Derived 5m cache bar at canonical boundary dedupes a DB 5m row at same open_at_ms.

        Closes a dedup hole at the canonical-boundary case:
        when the derived bar's ``open_at_ms`` lands on a canonical
        boundary (e.g. ``300_000``) and the DB returns a 5m row at
        the same boundary, the cache wins and the DB row is dropped.
        """
        snaps = [_snap((i + 5) * 60_000, 1.0) for i in range(5)]
        cache = _stub_cache(snaps)
        rows = [
            _row(300_000, 99.0, timeframe="5m"),
            _row(0, 88.0, timeframe="5m"),
        ]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=10,
        )
        assert result.source == "derived"
        opens = [row.open for row in result.rows]
        assert pytest.approx(99.0) not in opens
        assert pytest.approx(1.0) in opens
        assert pytest.approx(88.0) in opens

    @pytest.mark.asyncio
    async def test_backfill_derived_five_minute(self) -> None:
        """5m short cache backfills from DB with ``source='derived'``.

        Cache holds one derived 5m bar at ``open_at_ms=300_000``
        (built from five 1m bars at indices 5..9 → 300_000 / 360_000 /
        420_000 / 480_000 / 540_000, with the canonical-boundary
        chunker emitting one 5m bar at the first 1m bar's open_at_ms).
        DB returns three older non-overlapping 5m rows so the merged
        chronological slice is ``[db, db, db, cache]`` — exactly the
        requested limit.
        """
        snaps = [_snap((i + 5) * 60_000, 1.0) for i in range(5)]
        cache = _stub_cache(snaps)
        rows = [
            _row(2 * 60_000, 12.0, timeframe="5m"),
            _row(1 * 60_000, 11.0, timeframe="5m"),
            _row(0, 10.0, timeframe="5m"),
        ]
        repo = _stub_repo(rows)
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=4,
        )
        assert result.source == "derived"
        assert result.sample_count == 4


class TestFetchCandlesSingleSource:
    """Phase 3 slice-4 read cutover: ``single_source`` routes >1m to the DB."""

    @pytest.mark.asyncio
    async def test_single_source_routes_derived_frame_to_db(self) -> None:
        """With the flag ON, a 5m read serves the persisted plane, not derive.

        Given: a warm cache that WOULD derive a 5m bar and a DB 5m row with a
            distinct close,
        When: fetch_candles runs with single_source=True for 5m,
        Then: it serves the DB row (source 'db'), bypassing the cache derive.
        """
        snaps = [_snap((i + 5) * 60_000, 1.0) for i in range(5)]
        cache = _stub_cache(snaps)
        repo = _stub_repo([_row(300_000, 999.0, timeframe="5m")])
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=1,
            policy=CandleReadPolicy(single_source=True),
        )
        assert result.source == "db"
        assert [row.close for row in result.rows] == [999.0]
        cache.get_1m_candles.assert_not_called()

    @pytest.mark.asyncio
    async def test_single_source_off_keeps_derive(self) -> None:
        """With the flag OFF (default), a 5m read still derives from the cache.

        Given: the same warm cache and DB row,
        When: fetch_candles runs with single_source=False for 5m,
        Then: it serves the derived bar (source 'derived'), not the DB row.
        """
        snaps = [_snap((i + 5) * 60_000, 1.0) for i in range(5)]
        cache = _stub_cache(snaps)
        repo = _stub_repo([_row(300_000, 999.0, timeframe="5m")])
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="5m",
            limit=1,
            policy=CandleReadPolicy(single_source=False),
        )
        assert result.source == "derived"
        assert [row.close for row in result.rows] == [1.0]

    @pytest.mark.asyncio
    async def test_single_source_keeps_1m_on_cache(self) -> None:
        """The flag does not move 1m off the cache (only the derived frames).

        Given: a warm 1m cache and the flag ON,
        When: fetch_candles runs for 1m,
        Then: it still serves the cache (1m is native, not a derived frame).
        """
        snaps = [_snap(i * 60_000, float(i)) for i in range(10)]
        cache = _stub_cache(snaps)
        repo = _stub_repo([])
        result = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=5,
            policy=CandleReadPolicy(single_source=True),
        )
        assert result.source == "cache"
        cache.get_1m_candles.assert_awaited()


class TestDensifySnaps:
    """``densify_snaps`` bridges interior tradeless minutes, and only those."""

    def test_disabled_and_degenerate_inputs_pass_through(self) -> None:
        """Zero budget or fewer than two bars returns the input unchanged.

        Given: a gapped series with the feature off, and a single-bar series,
        When: densify_snaps runs,
        Then: neither grows — there is nothing to interpolate between.
        """
        gapped = [_snap(0, 1.0), _snap(300_000, 2.0)]
        assert densify_snaps(gapped, 0) == gapped
        assert densify_snaps(gapped, -1) == gapped
        single = [_snap(0, 1.0)]
        assert densify_snaps(single, 60) == single
        assert densify_snaps([], 60) == []

    def test_interior_gap_is_bridged_with_carried_close_bars(self) -> None:
        """A hole becomes flat bars priced at the last observed close.

        Given: bars at minute 0 and minute 4 with nothing between,
        When: densify_snaps runs with room to spare,
        Then: minutes 1-3 appear as flat OHLC at the minute-0 close with
            zero volume, which is exactly the bar the live minute-completion
            path publishes for an observed tradeless minute.
        """
        filled = densify_snaps([_snap(0, 7.0), _snap(240_000, 9.0)], 60)
        assert [s.open_at_ms for s in filled] == [0, 60_000, 120_000, 180_000, 240_000]
        bridged = filled[1:4]
        assert all(s.volume == 0.0 for s in bridged)
        assert all(s.open == s.high == s.low == s.close == 7.0 for s in bridged)
        assert filled[-1].close == pytest.approx(9.0)

    def test_a_gap_longer_than_the_budget_stays_a_hole(self) -> None:
        """Beyond the bound the series keeps its hole rather than inventing bars.

        Given: bars six minutes apart, so five minutes are missing, and a
            budget of four,
        When: densify_snaps runs,
        Then: nothing is inserted; raising the budget to exactly five fills it.

        Read-side nothing distinguishes a quiet market from a blind
        collector, so past the bound the honest answer is the gap itself.
        """
        gapped = [_snap(0, 1.0), _snap(360_000, 2.0)]
        assert densify_snaps(gapped, 4) == gapped
        assert len(densify_snaps(gapped, 5)) == 7

    def test_never_extends_past_either_end_of_the_window(self) -> None:
        """Filling is interior only, so a dead instrument grows no flat tail.

        Given: two adjacent bars,
        When: densify_snaps runs with a large budget,
        Then: the series still starts and ends on the observed bars.
        """
        observed = [_snap(600_000, 1.0), _snap(660_000, 2.0)]
        filled = densify_snaps(observed, 600)
        assert filled == observed

    def test_out_of_order_or_duplicate_input_inserts_nothing(self) -> None:
        """A non-increasing pair yields no bars rather than a negative range.

        Given: a duplicate timestamp and a backwards step,
        When: densify_snaps runs,
        Then: the guard leaves both alone.
        """
        duplicate = [_snap(0, 1.0), _snap(0, 2.0)]
        assert densify_snaps(duplicate, 60) == duplicate
        backwards = [_snap(120_000, 1.0), _snap(60_000, 2.0)]
        assert densify_snaps(backwards, 60) == backwards


class TestDensifyRows:
    """``densify_rows`` applies the same rule after provenance is attached."""

    def test_bridged_row_prices_itself_and_claims_no_identity(self) -> None:
        """A synthesized row carries close-as-VWAP, zero trades and no identity.

        Given: two 1m rows two minutes apart,
        When: densify_rows bridges the hole,
        Then: the inserted row prices its VWAP at its own close — never 0.0,
            which would price a valid bar at nothing — reports zero trades,
            and leaves every persisted-identity field None because no such
            row was ever written.
        """
        rows = [row_from_db(_row(0, 5.0), "1m"), row_from_db(_row(120_000, 6.0), "1m")]
        filled = densify_rows(rows, 60)
        assert len(filled) == 3
        bridged = filled[1]
        assert bridged.close == pytest.approx(5.0)
        assert bridged.vwap == pytest.approx(5.0)
        assert bridged.trades == 0
        assert bridged.volume == 0.0
        assert bridged.timeframe == "1m"
        assert bridged.public_id is None
        assert bridged.timestamp is None
        assert bridged.session_id is None
        assert bridged.sequence_id is None

    def test_disabled_and_degenerate_inputs_pass_through(self) -> None:
        """Zero budget or fewer than two rows returns the input unchanged."""
        rows = [row_from_db(_row(0, 5.0), "1m"), row_from_db(_row(300_000, 6.0), "1m")]
        assert densify_rows(rows, 0) == rows
        assert densify_rows(rows[:1], 60) == rows[:1]

    def test_a_gap_longer_than_the_budget_stays_a_hole(self) -> None:
        """Beyond the bound the row series keeps its hole.

        Given: rows six minutes apart, so five minutes are missing,
        When: densify_rows runs with a budget of four,
        Then: nothing is inserted; exactly five fills it.
        """
        rows = [row_from_db(_row(0, 5.0), "1m"), row_from_db(_row(360_000, 6.0), "1m")]
        assert densify_rows(rows, 4) == rows
        assert len(densify_rows(rows, 5)) == 7


class TestGapFillOnTheFacade:
    """Gap filling reaches the public façade and stops at both escape hatches."""

    @pytest.mark.asyncio
    async def test_a_sparse_instrument_can_finally_derive_a_higher_frame(self) -> None:
        """Bridging the 1m plane is what lets a thin instrument produce a 5m bar.

        Given: a 1m cache holding only minutes 0 and 4 of one 5m window,
        When: fetch_candles serves 5m with and without a gap-fill budget,
        Then: without it derive_snaps finds no contiguous run and returns
            nothing; with it the window completes.

        This is the dominant effect of the whole feature. derive_snaps
        requires minutes_per_bar CONSECUTIVE bars, so an instrument that
        trades a few minutes an hour otherwise yields no derived cells at all.
        """
        snaps = [_snap(0, 1.0), _snap(240_000, 5.0)]

        async def _serve(policy: CandleReadPolicy) -> CandleQueryResult:
            return await fetch_candles(
                cache=_stub_cache(snaps),
                repo=cast(Repository, _stub_repo([])),
                exchange="kraken",
                native_symbol="PAXG-USD",
                timeframe="5m",
                limit=1,
                policy=policy,
            )

        sparse = await _serve(CandleReadPolicy())
        assert sparse.rows == []
        filled = await _serve(CandleReadPolicy(gap_fill_minutes=60))
        assert len(filled.rows) == 1
        assert filled.rows[0].open == pytest.approx(1.0)
        assert filled.rows[0].close == pytest.approx(5.0)

    @pytest.mark.asyncio
    async def test_the_1m_facade_fills_and_still_honours_the_limit(self) -> None:
        """A bridged 1m response is contiguous and never longer than ``limit``.

        Given: a 1m cache with a three-minute hole and a limit of 4,
        When: fetch_candles serves 1m with a budget,
        Then: the response is exactly 4 consecutive minutes.
        """
        snaps = [_snap(0, 1.0), _snap(240_000, 5.0), _snap(300_000, 6.0)]
        result = await fetch_candles(
            cache=_stub_cache(snaps),
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=4,
            policy=CandleReadPolicy(gap_fill_minutes=60),
        )
        stamps = [int(row.open_at.timestamp() * 1000) for row in result.rows]
        assert stamps == [120_000, 180_000, 240_000, 300_000]

    @pytest.mark.asyncio
    async def test_the_db_backfill_merge_is_filled_and_warmth_stays_honest(self) -> None:
        """Rows merged from the DB are bridged, but synthetic bars never warm the cache.

        Given: one cache snap plus older DB rows with a hole between them,
        When: fetch_candles takes the backfill path under a limit it cannot meet,
        Then: the merged series is contiguous, yet ``is_warm`` stays False
            because only observed bars count toward warmth.
        """
        result = await fetch_candles(
            cache=_stub_cache([_snap(300_000, 6.0)]),
            repo=cast(Repository, _stub_repo([_row(0, 1.0), _row(60_000, 2.0)])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=50,
            policy=CandleReadPolicy(gap_fill_minutes=60),
        )
        stamps = [int(row.open_at.timestamp() * 1000) for row in result.rows]
        assert stamps == [0, 60_000, 120_000, 180_000, 240_000, 300_000]
        assert result.is_warm is False
        assert result.sample_count == 6

    @pytest.mark.asyncio
    async def test_time_travel_is_never_filled(self) -> None:
        """An ``as_of`` read reports what was known then, holes included.

        Given: a gapped DB series and a point-in-time request,
        When: fetch_candles routes to the DB path,
        Then: the response keeps its hole regardless of the budget.
        """
        result = await fetch_candles(
            cache=_stub_cache([_snap(0, 1.0)]),
            repo=cast(Repository, _stub_repo([_row(300_000, 6.0), _row(0, 1.0)])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=50,
            as_of=datetime.fromtimestamp(600, tz=UTC),
            policy=CandleReadPolicy(gap_fill_minutes=60),
        )
        assert [int(row.open_at.timestamp() * 1000) for row in result.rows] == [0, 300_000]

    @pytest.mark.asyncio
    async def test_the_cache_diagnostic_route_stays_literal(self) -> None:
        """``/api/candles/cache`` never fills, so it can still answer "is it lying?".

        Given: a gapped 1m cache,
        When: fetch_cache_only serves it,
        Then: the hole survives and sample_count reports the real deque depth.
        """
        result = await fetch_cache_only(
            cache=_stub_cache([_snap(0, 1.0), _snap(300_000, 6.0)]),
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=50,
        )
        assert [int(row.open_at.timestamp() * 1000) for row in result.rows] == [0, 300_000]
        assert result.sample_count == 2


class TestDensifyRangeResult:
    """The ranged read is what a zoom uses, and it was the one path left sparse."""

    @staticmethod
    def _result(*open_at_ms: int) -> CandleQueryResult:
        """Build a chronological 1m range result at the given millisecond epochs."""
        rows = [row_from_db(_row(ms, 5.0), "1m") for ms in open_at_ms]
        return CandleQueryResult(rows=rows, source="db", sample_count=len(rows), is_warm=True)

    def test_an_interior_hole_inside_the_window_is_bridged(self) -> None:
        """Zooming must not reveal holes the default view had already closed.

        Given: a ranged read with a two-minute interior hole,
        When: the range result is densified,
        Then: the series comes back contiguous.
        """
        filled = densify_range_result(self._result(0, 180_000), "1m", None, 60, 500)
        stamps = [int(row.open_at.timestamp() * 1000) for row in filled.rows]
        assert stamps == [0, 60_000, 120_000, 180_000]
        assert filled.sample_count == 4
        assert filled.source == "db"
        assert filled.is_warm is True

    def test_nothing_is_emitted_before_the_first_observed_bar(self) -> None:
        """A named range is not evidence that anything traded inside it.

        Given: a window whose first real bar sits well after ``start``,
        When: the range result is densified,
        Then: the series still begins on that first real bar.

        Naming a range says what the caller wants to see. The leading edge is
        exactly where "the market was quiet" and "our collector was blind" are
        indistinguishable, and there is no earlier bar to carry forward from.
        """
        filled = densify_range_result(self._result(600_000, 660_000), "1m", None, 60, 500)
        assert int(filled.rows[0].open_at.timestamp() * 1000) == 600_000
        assert len(filled.rows) == 2

    def test_a_point_in_time_read_is_never_filled(self) -> None:
        """Reconstructing a past instant means reporting what was known then."""
        pinned = densify_range_result(
            self._result(0, 180_000), "1m", datetime.fromtimestamp(600, tz=UTC), 60, 500
        )
        assert len(pinned.rows) == 2

    def test_only_the_one_minute_plane_is_filled(self) -> None:
        """``densify_rows`` steps by whole minutes and would fabricate 1m bars.

        Given: an hourly range result with a gap,
        When: densification is attempted,
        Then: it is refused — inserting minute bars into an hourly series would
            invent fifty-nine rows per hole.
        """
        hourly = densify_range_result(self._result(0, 7_200_000), "1h", None, 60, 500)
        assert len(hourly.rows) == 2

    def test_a_disabled_budget_passes_the_range_through(self) -> None:
        """Zero keeps the ranged read literal, exactly as on the facade."""
        assert densify_range_result(self._result(0, 180_000), "1m", None, 0, 500).rows == (
            self._result(0, 180_000).rows
        )

    def test_the_backstop_cap_is_reapplied_from_the_start_of_the_window(self) -> None:
        """Filling can exceed the cap, and the ascending read keeps its head.

        Given: a bridged series longer than the range read's backstop,
        When: the cap is reapplied,
        Then: the EARLIEST rows survive — the range query orders ascending and
            its limit is a backstop on an over-wide window, so truncation has
            to drop the tail rather than the head the caller anchored on.
        """
        capped = densify_range_result(self._result(0, 300_000), "1m", None, 60, 3)
        stamps = [int(row.open_at.timestamp() * 1000) for row in capped.rows]
        assert stamps == [0, 60_000, 120_000]
        assert capped.sample_count == 3


class TestElapsedCurrentReachesOnlyTheFacade:
    """Which route asks the cache for its in-flight bar, and which must not.

    The two ``_CacheRead`` constructions differ by one boolean. Coverage sees
    both lines execute whatever those literals say, so without these tests a
    refactor could collapse or flip them and every gate would stay green while
    thin instruments silently returned to an hours-stale head — the exact
    incident this shipped to fix.
    """

    @pytest.mark.asyncio
    async def test_the_public_facade_asks_for_the_in_flight_bar(self) -> None:
        """``/api/candles`` reaches the present, which is the whole point.

        Given: a cache holding one closed bar and one ended in-flight bar,
        When: the public facade serves 1m,
        Then: both appear.
        """
        result = await fetch_candles(
            cache=_stub_cache([_snap(0, 1.0)], _snap(60_000, 2.0)),
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=10,
            policy=CandleReadPolicy(gap_fill_minutes=60),
        )
        assert [row.close for row in result.rows] == [1.0, 2.0]

    @pytest.mark.asyncio
    async def test_the_cache_diagnostic_route_does_not(self) -> None:
        """``/api/candles/cache`` reports the deque, and the in-flight bar is not in it.

        Given: the same cache,
        When: the diagnostic route serves 1m,
        Then: only the closed bar appears.

        This route exists to answer "is the cache lying?", and
        ``candle_coverage`` compares the same deque against the database, so a
        bar the deque does not hold must not be reported by either.
        """
        result = await fetch_cache_only(
            cache=_stub_cache([_snap(0, 1.0)], _snap(60_000, 2.0)),
            repo=cast(Repository, _stub_repo([])),
            exchange="kraken",
            native_symbol="PAXG-USD",
            timeframe="1m",
            limit=10,
        )
        assert [row.close for row in result.rows] == [1.0]


class TestFetchCandlesStaleCacheFallback:
    """Stale full caches fall through to DB merge rather than pinning a frozen tail."""

    def test_utc_now_returns_timezone_aware_utc(self) -> None:
        """The default wall-clock helper returns an aware UTC datetime.

        Given: No clock monkeypatch.
        When: ``_utc_now`` is called.
        Then: It returns a timezone-aware datetime bound to ``UTC``.
        """
        current = _utc_now()
        assert current.tzinfo is UTC

    @pytest.mark.parametrize(
        ("timeframe", "bar_minutes"),
        [("1m", 1), ("5m", 5), ("15m", 15), ("30m", 30)],
    )
    def test_cache_tail_is_fresh_honours_empty_and_timeframe_lag_bound(
        self, timeframe: str, bar_minutes: int
    ) -> None:
        """Tail freshness allows up to ``CACHE_TAIL_MAX_LAG_BARS`` widths and rejects older tails.

        Given: An empty snap sequence, a snap at the exact freshness boundary, a snap 1 ms
            past the boundary, and a snap slightly ahead of local wall clock.
        When: ``_cache_tail_is_fresh`` evaluates each case for ``timeframe``.
        Then: Empty and over-bound tails return ``False`` while in-bound and ahead tails
            return ``True``.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        now_ms = int(now.timestamp() * 1000)
        max_lag_ms = CACHE_TAIL_MAX_LAG_BARS * bar_minutes * MINUTE_MS

        assert _cache_tail_is_fresh([], timeframe, now) is False
        assert _cache_tail_is_fresh([_snap(now_ms - max_lag_ms, 1.0)], timeframe, now) is True
        assert _cache_tail_is_fresh([_snap(now_ms - max_lag_ms - 1, 1.0)], timeframe, now) is False
        assert _cache_tail_is_fresh([_snap(now_ms + 5_000, 1.0)], timeframe, now) is True

    @pytest.mark.asyncio
    async def test_fresh_warm_cache_preserves_zero_db_fast_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fresh 1m and derived caches with ``len >= limit`` perform zero DB reads.

        Given: Wall clock at ``09:36:35Z`` and a 100-minute 1m cache ending at ``09:35:00Z``.
        When: ``fetch_candles`` serves ``1m`` (limit 60) and ``5m`` (limit 10).
        Then: Both return warm RAM results without calling ``repo.get_candles``.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)
        end_ms = int(datetime(2026, 12, 17, 9, 35, 0, tzinfo=UTC).timestamp() * 1000)
        snaps = [_snap(end_ms - (99 - i) * MINUTE_MS, float(i + 1)) for i in range(100)]
        cache = _stub_cache(snaps)
        repo = _stub_repo([])

        res_1m = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-EUR",
            timeframe="1m",
            limit=60,
        )
        res_5m = await fetch_candles(
            cache=cache,
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-EUR",
            timeframe="5m",
            limit=10,
        )

        assert res_1m.source == "cache"
        assert res_1m.sample_count == 60
        assert res_1m.is_warm is True
        assert res_5m.source == "derived"
        assert res_5m.sample_count == 10
        assert res_5m.is_warm is True
        repo.get_candles.assert_not_called()

    @pytest.mark.asyncio
    async def test_stale_1m_cache_falls_through_to_db_merge_for_newer_catchup_rows(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A full 1m cache lagging 28 minutes behind wall clock merges newer catch-up DB rows.

        Given: Wall clock at ``09:36:35Z``, a 60-bar cache ending at ``09:08:00Z`` (stale),
            and PostgreSQL holding overlapping rows plus 21 newer catch-up rows through
            ``09:32:00Z``.
        When: ``fetch_candles`` runs with ``limit=60`` and ``as_of=None``.
        Then: It queries the DB with ``as_of=None`` and returns 60 chronological bars ending
            at ``09:32:00Z`` with cache values retained on overlapping minutes.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)
        cache_start_ms = int(datetime(2026, 12, 17, 8, 9, 0, tzinfo=UTC).timestamp() * 1000)
        snaps = [_snap(cache_start_ms + i * MINUTE_MS, 100.0 + i) for i in range(60)]
        catchup_start_ms = int(datetime(2026, 12, 17, 9, 12, 0, tzinfo=UTC).timestamp() * 1000)
        overlap_start_ms = int(datetime(2026, 12, 17, 8, 33, 0, tzinfo=UTC).timestamp() * 1000)
        db_chrono = [
            *[_row(overlap_start_ms + i * MINUTE_MS, 999.0) for i in range(36)],
            *[_row(catchup_start_ms + i * MINUTE_MS, 200.0 + i) for i in range(21)],
        ]
        repo = _stub_repo(list(reversed(db_chrono)))

        result = await fetch_candles(
            cache=_stub_cache(snaps),
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-EUR",
            timeframe="1m",
            limit=60,
        )

        repo.get_candles.assert_awaited_once()
        assert repo.get_candles.await_args.kwargs["as_of"] is None
        assert repo.get_candles.await_args.kwargs["limit"] == 60
        assert repo.get_candles.await_args.kwargs["order"] == "desc"
        assert result.sample_count == 60
        assert result.is_warm is True
        assert result.source == "cache"
        assert result.rows[-1].open_at == datetime(2026, 12, 17, 9, 32, 0, tzinfo=UTC)
        assert result.rows[-1].close == pytest.approx(220.0)
        overlap_row = next(
            row for row in result.rows if row.open_at == datetime(2026, 12, 17, 9, 8, 0, tzinfo=UTC)
        )
        assert overlap_row.close == pytest.approx(159.0)

    @pytest.mark.asyncio
    async def test_stale_cache_fully_superseded_by_db_reports_db_source(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When newer DB rows push every stale cache bar out of the trailing window, source is ``db``.

        Given: A 60-bar cache stuck two hours behind wall clock and 60 fresh DB rows.
        When: ``fetch_candles`` runs with ``limit=60``.
        Then: All 60 returned rows come from DB and ``source`` is ``"db"``.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)
        stale_start_ms = int(datetime(2026, 12, 17, 7, 0, 0, tzinfo=UTC).timestamp() * 1000)
        snaps = [_snap(stale_start_ms + i * MINUTE_MS, 50.0 + i) for i in range(60)]
        fresh_start_ms = int(datetime(2026, 12, 17, 8, 37, 0, tzinfo=UTC).timestamp() * 1000)
        db_chrono = [_row(fresh_start_ms + i * MINUTE_MS, 300.0 + i) for i in range(60)]
        repo = _stub_repo(list(reversed(db_chrono)))

        result = await fetch_candles(
            cache=_stub_cache(snaps),
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-EUR",
            timeframe="1m",
            limit=60,
        )

        assert result.sample_count == 60
        assert result.source == "db"
        assert result.is_warm is True
        assert result.rows[0].open_at == datetime(2026, 12, 17, 8, 37, 0, tzinfo=UTC)
        assert result.rows[-1].open_at == datetime(2026, 12, 17, 9, 36, 0, tzinfo=UTC)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("timeframe", "minutes_per_bar"), [("5m", 5), ("15m", 15)])
    async def test_stale_derived_cache_falls_through_to_db_merge(
        self,
        monkeypatch: pytest.MonkeyPatch,
        timeframe: str,
        minutes_per_bar: int,
    ) -> None:
        """Stale derived 5m and 15m caches fall through and include newer persisted bars.

        Given: A 1m cache deriving at least ``limit`` bars whose tail sits more than three
            ``timeframe`` widths behind wall clock, plus newer persisted bars in the DB.
        When: ``fetch_candles`` runs with ``single_source=False``.
        Then: It queries the DB for ``timeframe`` and returns the trailing ``limit`` window
            ending on the newest persisted bar.
        """
        bar_ms = minutes_per_bar * MINUTE_MS
        limit = 4
        stale_start = datetime(2026, 12, 17, 6, 0, 0, tzinfo=UTC)
        stale_start_ms = int(stale_start.timestamp() * 1000)
        snaps = [
            _snap(stale_start_ms + i * MINUTE_MS, 10.0 + i) for i in range(limit * minutes_per_bar)
        ]
        last_derived_ms = stale_start_ms + (limit - 1) * bar_ms
        newer_1_ms = last_derived_ms + bar_ms
        newer_2_ms = last_derived_ms + 2 * bar_ms
        now = datetime.fromtimestamp((last_derived_ms + 4 * bar_ms) / 1000.0, tz=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)

        repo = _stub_repo(
            [
                _row(newer_2_ms, 502.0, timeframe=timeframe),
                _row(newer_1_ms, 501.0, timeframe=timeframe),
            ]
        )

        result = await fetch_candles(
            cache=_stub_cache(snaps),
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="ETH-EUR",
            timeframe=timeframe,
            limit=limit,
        )

        repo.get_candles.assert_awaited_once()
        assert repo.get_candles.await_args.kwargs["timeframe"] == timeframe
        assert result.sample_count == limit
        assert result.is_warm is True
        assert result.source == "derived"
        assert [int(row.open_at.timestamp() * 1000) for row in result.rows] == [
            stale_start_ms + 2 * bar_ms,
            last_derived_ms,
            newer_1_ms,
            newer_2_ms,
        ]
        assert result.rows[-1].close == pytest.approx(502.0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("with_older_db_rows", [False, True])
    async def test_stale_cache_on_unpersisted_or_quiet_instrument_returns_cached_series(
        self, monkeypatch: pytest.MonkeyPatch, with_older_db_rows: bool
    ) -> None:
        """Unpersisted or quiet instruments with stale caches fall back to cached rows cleanly.

        Given: A 60-bar cache lagging 30 minutes behind wall clock and a DB returning either
            no rows (unpersisted) or only rows at-or-before the cache tail (quiet market).
        When: ``fetch_candles`` runs with ``limit=60``.
        Then: It returns all 60 cached bars without error, preserving ``source="cache"`` and
            ``is_warm=True``.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)
        cache_start_ms = int(datetime(2026, 12, 17, 8, 7, 0, tzinfo=UTC).timestamp() * 1000)
        snaps = [_snap(cache_start_ms + i * MINUTE_MS, 75.0 + i) for i in range(60)]
        db_rows = (
            [_row(cache_start_ms + i * MINUTE_MS, 1.0) for i in reversed(range(10))]
            if with_older_db_rows
            else []
        )
        repo = _stub_repo(db_rows)

        result = await fetch_candles(
            cache=_stub_cache(snaps),
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="QUIET-EUR",
            timeframe="1m",
            limit=60,
        )

        repo.get_candles.assert_awaited_once()
        assert result.sample_count == 60
        assert result.source == "cache"
        assert result.is_warm is True
        assert result.rows[0].close == pytest.approx(75.0)
        assert result.rows[-1].close == pytest.approx(134.0)

    @pytest.mark.asyncio
    async def test_fetch_cache_only_stays_literal_when_cache_tail_is_stale(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``/api/candles/cache`` stays literal and never queries DB on a stale 1m deque.

        Given: A 60-bar cache lagging 30 minutes behind wall clock and newer rows in DB.
        When: ``fetch_cache_only`` runs with ``limit=60``.
        Then: It returns the raw stale deque without calling ``repo.get_candles``.
        """
        now = datetime(2026, 12, 17, 9, 36, 35, tzinfo=UTC)
        monkeypatch.setattr(candle_query, "_utc_now", lambda: now)
        cache_start_ms = int(datetime(2026, 12, 17, 8, 7, 0, tzinfo=UTC).timestamp() * 1000)
        snaps = [_snap(cache_start_ms + i * MINUTE_MS, 75.0 + i) for i in range(60)]
        repo = _stub_repo([_row(int(now.timestamp() * 1000), 999.0)])

        result = await fetch_cache_only(
            cache=_stub_cache(snaps),
            repo=cast(Repository, repo),
            exchange="kraken",
            native_symbol="BTC-EUR",
            timeframe="1m",
            limit=60,
        )

        repo.get_candles.assert_not_called()
        assert result.source == "cache"
        assert result.sample_count == 60
        assert result.is_warm is True
        assert result.rows[-1].open_at == datetime(2026, 12, 17, 9, 6, 0, tzinfo=UTC)
