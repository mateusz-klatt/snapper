"""Regression tests for unpinned current-head reads in ``Repository.get_candles``.

Covers issue #674 Part 1: when ``as_of`` is omitted (``None``), live reads
filter solely on ``known_to == KNOWN_TO_MAX`` (inlined via
``literal_execute=True``) so PostgreSQL generic plans and SQLite query plans
use ``uq_candle_itf_open`` without dropping bars on concurrent ``T -> T+1``
revisions, while explicit ``as_of`` preserves exact SCD2 point-in-time reads.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import asyncpg as pg_asyncpg

from snapper.application.services.candle_query import fetch_candles
from snapper.application.services.candle_query import fetch_db_only
from snapper.application.services.candle_query import fetch_db_range
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _active_known_to_literal

_T0 = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
_T_REV1 = datetime(2026, 7, 1, 13, 0, 0, tzinfo=UTC)
_T_REV2 = datetime(2026, 7, 1, 13, 0, 1, tzinfo=UTC)
_T_FUTURE = datetime(2099, 1, 1, 0, 0, 0, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class _SymbolSeed:
    """Parameters for inserting one explicit SCD2 Symbol/Instrument pair.

    Attributes:
        native_symbol: Canonical symbol name.
        base: Base asset code.
        quote: Quote asset code.
        exchange: Venue identifier.
        timestamp: SCD2 valid-from timestamp.
        known_to: SCD2 valid-to horizon.
        symbol_public_id: Optional explicit symbol UUID to supersede an
            existing identity.
        instrument_public_id: Optional explicit instrument UUID to supersede
            an existing identity.
        sequence_id: Monotonic sequence number for provenance.
    """

    native_symbol: str = "BTC-USD"
    base: str = "BTC"
    quote: str = "USD"
    exchange: str = "kraken"
    timestamp: datetime = _T_REV1
    known_to: datetime = KNOWN_TO_MAX
    symbol_public_id: str | None = None
    instrument_public_id: str | None = None
    sequence_id: int = 1


@dataclass(frozen=True, slots=True)
class _CandleSeed:
    """Parameters for inserting one explicit SCD2 candle row.

    Attributes:
        instrument_public_id: Instrument UUID owning the candle.
        timeframe: Candle timeframe string.
        open_at: Bar interval start timestamp (UTC).
        close: Closing price identifying the revision.
        timestamp: SCD2 valid-from timestamp.
        known_to: SCD2 valid-to horizon.
        complete: Whether the bar is finalized.
        sequence_id: Monotonic sequence number for provenance.
    """

    instrument_public_id: str
    timeframe: str
    open_at: datetime
    close: float
    timestamp: datetime
    known_to: datetime = KNOWN_TO_MAX
    complete: bool = True
    sequence_id: int = 1


async def _create_repo(tmp_path: Path, name: str = "current_head.db") -> SQLAlchemyRepository:
    """Create and initialize a fresh SQLite repository for one test.

    Args:
        tmp_path: Per-test temporary directory.
        name: SQLite filename inside ``tmp_path``.

    Returns:
        Initialized :class:`SQLAlchemyRepository`.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / name}")
    await repo.create_all()
    return repo


async def _seed_symbol_and_instrument(
    repo: SQLAlchemyRepository,
    seed: _SymbolSeed | None = None,
) -> tuple[str, str]:
    """Insert one explicit SCD2 Symbol/Instrument version pair.

    Args:
        repo: Target SQLite repository.
        seed: Optional seed specification; defaults to active BTC-USD@kraken.

    Returns:
        Tuple of ``(symbol_public_id, instrument_public_id)``.
    """
    spec = seed or _SymbolSeed()
    async with repo.session() as session:
        symbol_kwargs: dict[str, Any] = {
            "native_symbol": spec.native_symbol,
            "base": spec.base,
            "quote": spec.quote,
            "asset_type": "crypto",
            "created_at": spec.timestamp,
            "timestamp": spec.timestamp,
            "known_to": spec.known_to,
            "session_id": "test-session",
            "sequence_id": spec.sequence_id,
        }
        if spec.symbol_public_id is not None:
            symbol_kwargs["public_id"] = spec.symbol_public_id
        sym = Symbol(**symbol_kwargs)
        session.add(sym)
        await session.flush()

        inst_kwargs: dict[str, Any] = {
            "symbol_public_id": sym.public_id,
            "exchange": spec.exchange,
            "timestamp": spec.timestamp,
            "known_to": spec.known_to,
            "session_id": "test-session",
            "sequence_id": spec.sequence_id,
        }
        if spec.instrument_public_id is not None:
            inst_kwargs["public_id"] = spec.instrument_public_id
        inst = Instrument(**inst_kwargs)
        session.add(inst)
        await session.commit()
        return sym.public_id, inst.public_id


async def _insert_candle(repo: SQLAlchemyRepository, seed: _CandleSeed) -> None:
    """Insert one explicit SCD2 candle row without upsert side effects.

    Args:
        repo: Target SQLite repository.
        seed: Candle row specification.
    """
    async with repo.session() as session:
        session.add(
            Candle(
                instrument_public_id=seed.instrument_public_id,
                timeframe=seed.timeframe,
                open_at=seed.open_at,
                open=seed.close - 1.0,
                high=seed.close + 1.0,
                low=seed.close - 2.0,
                close=seed.close,
                volume=10.0,
                vwap=seed.close,
                trades=5,
                source="native",
                complete=seed.complete,
                timestamp=seed.timestamp,
                known_to=seed.known_to,
                session_id="test-session",
                sequence_id=seed.sequence_id,
            )
        )
        await session.commit()


@pytest.mark.asyncio
async def test_current_head_survives_t_to_t_plus_1_revision_race(tmp_path: Path) -> None:
    """Verify unpinned reads return revision B across a T -> T+1 supersede.

    Given: A bar at T0 superseded from revision A (timestamp=T, known_to=T+1)
        to revision B (timestamp=T+1, known_to=KNOWN_TO_MAX) alongside a
        steady bar at T0+1h,
    When: ``get_candles`` runs in both latest-N and range modes with
        ``as_of=None``, ``as_of=T``, and ``as_of=T+1``,
    Then: ``as_of=None`` returns revision B without dropping or duplicating T0,
        ``as_of=T`` returns revision A, and ``as_of=T+1`` returns revision B.
    """
    repo = await _create_repo(tmp_path)
    try:
        _, inst_id = await _seed_symbol_and_instrument(repo)
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=100.0,
                timestamp=_T_REV1,
                known_to=_T_REV2,
                sequence_id=1,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=101.5,
                timestamp=_T_REV2,
                known_to=KNOWN_TO_MAX,
                sequence_id=2,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0 + timedelta(hours=1),
                close=102.0,
                timestamp=_T_REV1,
                known_to=KNOWN_TO_MAX,
                sequence_id=3,
            ),
        )

        latest_live = await repo.get_candles(
            "BTC-USD",
            "1h",
            None,
            None,
            exchange="kraken",
            as_of=None,
            limit=10,
            order="desc",
        )
        assert [(r["open_at"], r["close"]) for r in latest_live] == [
            (_T0 + timedelta(hours=1), 102.0),
            (_T0, 101.5),
        ]

        range_live = await repo.get_candles(
            "BTC-USD",
            "1h",
            _T0,
            _T0 + timedelta(hours=1),
            exchange="kraken",
            as_of=None,
            limit=10,
            order="asc",
        )
        assert [(r["open_at"], r["close"]) for r in range_live] == [
            (_T0, 101.5),
            (_T0 + timedelta(hours=1), 102.0),
        ]

        pinned_before = await repo.get_candles(
            "BTC-USD",
            "1h",
            _T0,
            _T0 + timedelta(hours=1),
            exchange="kraken",
            as_of=_T_REV1,
            limit=10,
            order="asc",
        )
        assert [(r["open_at"], r["close"]) for r in pinned_before] == [
            (_T0, 100.0),
            (_T0 + timedelta(hours=1), 102.0),
        ]

        pinned_after = await repo.get_candles(
            "BTC-USD",
            "1h",
            None,
            None,
            exchange="kraken",
            as_of=_T_REV2,
            limit=10,
            order="desc",
        )
        assert [(r["open_at"], r["close"]) for r in pinned_after] == [
            (_T0 + timedelta(hours=1), 102.0),
            (_T0, 101.5),
        ]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_current_head_handles_future_stamped_replacement_and_closed_only_bar(
    tmp_path: Path,
) -> None:
    """Verify future-stamped active replacements remain visible and closed bars vanish.

    Given: Bar 1 replaced by a future-stamped active row (timestamp > now) and
        Bar 2 closed without a replacement,
    When: ``get_candles`` runs with ``as_of=None`` and with pinned ``as_of=T``,
    Then: ``as_of=None`` returns only Bar 1's active replacement and omits
        closed-only Bar 2, while ``as_of=T`` returns both historical rows.
    """
    repo = await _create_repo(tmp_path)
    try:
        _, inst_id = await _seed_symbol_and_instrument(repo)
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="4h",
                open_at=_T0,
                close=200.0,
                timestamp=_T_REV1,
                known_to=_T_FUTURE,
                sequence_id=1,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="4h",
                open_at=_T0,
                close=205.0,
                timestamp=_T_FUTURE,
                known_to=KNOWN_TO_MAX,
                sequence_id=2,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="4h",
                open_at=_T0 + timedelta(hours=4),
                close=300.0,
                timestamp=_T_REV1,
                known_to=_T_REV2,
                sequence_id=3,
            ),
        )

        live_rows = await repo.get_candles(
            "BTC-USD",
            "4h",
            None,
            None,
            exchange="kraken",
            as_of=None,
            limit=10,
            order="asc",
        )
        assert [(r["open_at"], r["close"]) for r in live_rows] == [(_T0, 205.0)]

        historical_rows = await repo.get_candles(
            "BTC-USD",
            "4h",
            None,
            None,
            exchange="kraken",
            as_of=_T_REV1,
            limit=10,
            order="asc",
        )
        assert [(r["open_at"], r["close"]) for r in historical_rows] == [
            (_T0, 200.0),
            (_T0 + timedelta(hours=4), 300.0),
        ]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_current_head_resolves_active_symbol_and_instrument_revisions(
    tmp_path: Path,
) -> None:
    """Verify clock-free symbol and instrument resolution handles revisions and closes.

    Given: An active symbol/instrument superseded by a future-stamped active
        revision, plus a closed-only symbol/instrument with historical candles,
    When: ``get_candles`` queries both with ``as_of=None`` and ``as_of=T``,
    Then: ``as_of=None`` resolves the active revision and returns empty for the
        closed symbol, while ``as_of=T`` still resolves the closed symbol.
    """
    repo = await _create_repo(tmp_path)
    try:
        sym_id, inst_id = await _seed_symbol_and_instrument(
            repo,
            _SymbolSeed(
                native_symbol="BTC-USD",
                timestamp=_T_REV1,
                known_to=_T_FUTURE,
                sequence_id=1,
            ),
        )
        await _seed_symbol_and_instrument(
            repo,
            _SymbolSeed(
                native_symbol="BTC-USD",
                timestamp=_T_FUTURE,
                known_to=KNOWN_TO_MAX,
                symbol_public_id=sym_id,
                instrument_public_id=inst_id,
                sequence_id=2,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1d",
                open_at=_T0,
                close=50_000.0,
                timestamp=_T_FUTURE,
                known_to=KNOWN_TO_MAX,
                sequence_id=3,
            ),
        )

        _, dead_inst_id = await _seed_symbol_and_instrument(
            repo,
            _SymbolSeed(
                native_symbol="DEAD-USD",
                base="DEAD",
                timestamp=_T_REV1,
                known_to=_T_REV2,
                sequence_id=4,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=dead_inst_id,
                timeframe="1d",
                open_at=_T0,
                close=1.25,
                timestamp=_T_REV1,
                known_to=_T_REV2,
                sequence_id=5,
            ),
        )

        active_rows = await repo.get_candles(
            "BTC-USD",
            "1d",
            None,
            None,
            exchange="kraken",
            as_of=None,
            limit=5,
            order="desc",
        )
        assert [r["close"] for r in active_rows] == [50_000.0]

        dead_live = await repo.get_candles(
            "DEAD-USD",
            "1d",
            None,
            None,
            exchange="kraken",
            as_of=None,
            limit=5,
            order="desc",
        )
        assert dead_live == []

        dead_pinned = await repo.get_candles(
            "DEAD-USD",
            "1d",
            None,
            None,
            exchange="kraken",
            as_of=_T_REV1,
            limit=5,
            order="desc",
        )
        assert [r["close"] for r in dead_pinned] == [1.25]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_current_head_respects_complete_filter_and_timeframe_isolation(
    tmp_path: Path,
) -> None:
    """Verify current-head reads isolate timeframe and honour ``complete=True``.

    Given: Active 1m bars, two active complete 1h bars, one active provisional
        1h bar, and a closed 1h revision,
    When: ``get_candles`` runs with ``as_of=None``, ``timeframe='1h'``,
        ``complete=True``, ``limit=2``, ``order='desc'``,
    Then: Exactly the two active complete 1h bars return in descending order.
    """
    repo = await _create_repo(tmp_path)
    try:
        _, inst_id = await _seed_symbol_and_instrument(repo)
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1m",
                open_at=_T0,
                close=999.0,
                timestamp=_T_REV1,
                sequence_id=1,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=10.0,
                timestamp=_T_REV1,
                known_to=_T_REV2,
                sequence_id=2,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=11.0,
                timestamp=_T_REV2,
                sequence_id=3,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0 + timedelta(hours=1),
                close=12.0,
                timestamp=_T_REV1,
                sequence_id=4,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0 + timedelta(hours=2),
                close=13.0,
                timestamp=_T_REV1,
                complete=False,
                sequence_id=5,
            ),
        )

        rows = await repo.get_candles(
            "BTC-USD",
            "1h",
            None,
            None,
            exchange="kraken",
            as_of=None,
            limit=2,
            order="desc",
            complete=True,
        )
        assert [(r["open_at"], r["close"]) for r in rows] == [
            (_T0 + timedelta(hours=1), 12.0),
            (_T0, 11.0),
        ]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_current_head_uses_uq_candle_itf_open_partial_index_on_sqlite(
    tmp_path: Path,
) -> None:
    """Verify unpinned queries inline ``KNOWN_TO_MAX`` and hit partial indexes.

    Given: A SQLite repository populated with active 1m and 1h candles,
    When: ``get_candles`` executes in latest-N and range modes with
        ``as_of=None`` while SQL statements are captured,
    Then: The candle SQL inlines the active ``known_to`` literal without a
        ``timestamp <=`` predicate, and ``EXPLAIN QUERY PLAN`` selects
        ``uq_candle_itf_open`` for candles plus ``uq_symbols_active_native``
        and ``uq_instrument_spid_exchange`` for instrument resolution.
    """
    repo = await _create_repo(tmp_path)
    captured: list[tuple[str, Any]] = []

    def _capture(
        _conn: Any,
        _cursor: Any,
        statement: str,
        parameters: Any,
        _context: Any,
        _executemany: bool,
    ) -> None:
        captured.append((statement, parameters))

    try:
        _, inst_id = await _seed_symbol_and_instrument(repo)
        for minute in range(60):
            await _insert_candle(
                repo,
                _CandleSeed(
                    instrument_public_id=inst_id,
                    timeframe="1m",
                    open_at=_T0 + timedelta(minutes=minute),
                    close=100.0 + minute,
                    timestamp=_T_REV1,
                    sequence_id=minute + 1,
                ),
            )
        for hour in range(5):
            await _insert_candle(
                repo,
                _CandleSeed(
                    instrument_public_id=inst_id,
                    timeframe="1h",
                    open_at=_T0 + timedelta(hours=hour),
                    close=200.0 + hour,
                    timestamp=_T_REV1,
                    sequence_id=100 + hour,
                ),
            )

        event.listen(repo.engine.sync_engine, "before_cursor_execute", _capture)
        try:
            await repo.get_candles(
                "BTC-USD",
                "1h",
                None,
                None,
                exchange="kraken",
                as_of=None,
                limit=3,
                order="desc",
            )
            await repo.get_candles(
                "BTC-USD",
                "1h",
                _T0,
                _T0 + timedelta(hours=4),
                exchange="kraken",
                as_of=None,
                limit=10,
                order="asc",
            )
        finally:
            event.remove(repo.engine.sync_engine, "before_cursor_execute", _capture)

        candle_queries = [(sql, params) for sql, params in captured if "FROM candles" in sql]
        instrument_queries = [
            (sql, params) for sql, params in captured if "FROM instruments" in sql
        ]
        assert len(candle_queries) == 2
        assert len(instrument_queries) == 2

        async with repo.engine.connect() as conn:
            for sql, params in candle_queries:
                assert "9999-12-31 23:59:59.000000" in sql
                assert "candles.timestamp <=" not in sql
                plan_rows = (await conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                plan_text = " ".join(str(row[-1]) for row in plan_rows)
                assert "uq_candle_itf_open" in plan_text

            inst_sql, inst_params = instrument_queries[0]
            assert "9999-12-31 23:59:59.000000" in inst_sql
            inst_plan_rows = (
                await conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {inst_sql}", inst_params)
            ).all()
            inst_plan_text = " ".join(str(row[-1]) for row in inst_plan_rows)
            assert "uq_symbols_active_native" in inst_plan_text
            assert "uq_instrument_spid_exchange" in inst_plan_text
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_candle_query_services_use_current_head_end_to_end(tmp_path: Path) -> None:
    """Verify ``candle_query`` live paths return revision B and pinned reads return A.

    Given: A SQLite repository containing a T0 bar superseded by a future
        revision B alongside an unchanged T0+1h bar,
    When: ``fetch_db_only``, ``fetch_db_range``, and ``fetch_candles`` cold
        backfill run without ``as_of``, and ``fetch_db_only`` runs with
        explicit ``as_of=T``,
    Then: Unpinned calls return revision B without dropping T0, while explicit
        ``as_of=T`` returns revision A.
    """
    repo = await _create_repo(tmp_path)
    try:
        _, inst_id = await _seed_symbol_and_instrument(repo)
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=50.0,
                timestamp=_T_REV1,
                known_to=_T_FUTURE,
                sequence_id=1,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1h",
                open_at=_T0,
                close=55.0,
                timestamp=_T_FUTURE,
                known_to=KNOWN_TO_MAX,
                sequence_id=2,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1m",
                open_at=_T0,
                close=60.0,
                timestamp=_T_REV1,
                known_to=_T_FUTURE,
                sequence_id=3,
            ),
        )
        await _insert_candle(
            repo,
            _CandleSeed(
                instrument_public_id=inst_id,
                timeframe="1m",
                open_at=_T0,
                close=65.0,
                timestamp=_T_FUTURE,
                known_to=KNOWN_TO_MAX,
                sequence_id=4,
            ),
        )

        db_only_live = await fetch_db_only(
            repo=repo,
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=5,
        )
        assert [row.close for row in db_only_live.rows] == [55.0]

        db_range_live = await fetch_db_range(
            repo=repo,
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            start=_T0,
            end=_T0 + timedelta(hours=1),
            limit=5,
        )
        assert [row.close for row in db_range_live.rows] == [55.0]

        cold_cache = AsyncMock()
        cold_cache.get_1m_candles = AsyncMock(return_value=[])
        backfill_live = await fetch_candles(
            cache=cold_cache,
            repo=repo,
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1m",
            limit=5,
        )
        assert [row.close for row in backfill_live.rows] == [65.0]

        db_only_pinned = await fetch_db_only(
            repo=repo,
            exchange="kraken",
            native_symbol="BTC-USD",
            timeframe="1h",
            limit=5,
            as_of=_T_REV1,
        )
        assert [row.close for row in db_only_pinned.rows] == [50.0]
    finally:
        await repo.engine.dispose()


def test_active_known_to_literal_inlines_for_asyncpg_generic_plans() -> None:
    """Verify PostgreSQL asyncpg compilation inlines ``KNOWN_TO_MAX`` as a literal.

    Given: A ``candles`` query filtering on ``_active_known_to_literal()``,
    When: Compiled with the PostgreSQL ``asyncpg`` dialect and post-compile
        expansion,
    Then: The rendered SQL inlines ``'9999-12-31 23:59:59+00:00'`` with no
        bound parameter so PostgreSQL generic prepared plans match
        ``uq_candle_itf_open``.
    """
    stmt = select(Candle.open_at).where(Candle.known_to == _active_known_to_literal())
    compiled = stmt.compile(dialect=pg_asyncpg.dialect())
    expanded = compiled._process_parameters_for_postcompile(compiled.construct_params())
    assert "'9999-12-31 23:59:59+00:00'" in expanded.statement
    assert expanded.parameters == {}
