"""Tests for batched latest-candle and restart-seed reads.

The market cache's prewarm replaced ~3000 sequential per-instrument
reads with this batched reader. The predicate must stay byte-equivalent
to ``get_candles`` latest-as-of mode — same ``timeframe`` equality, same
``where_active`` SCD2 pair, same ``as_of`` threading — and the optional
``open_at_floor`` must be a pure optimisation: dropping it can only add
rows, which is what lets prewarm run a floored pass followed by an
unfloored one without ever shrinking cache coverage.
"""

from collections.abc import AsyncIterator
from contextlib import aclosing
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import Select
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import asyncpg as pg_asyncpg

from snapper.application.services.market_cache import MarketCacheService
from snapper.application.services.market_persist_policy import MarketPersistPolicy
from snapper.core.types import ExchangeEnum
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleUpsertRow
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id
from snapper.messaging.schemas.data import CandleData

_BASE_TS = datetime(2026, 7, 1, tzinfo=UTC)


async def _instrument(repo: SQLAlchemyRepository, native_symbol: str) -> str:
    """Create one symbol + kraken instrument and return its public id.

    Args:
        repo: Repository to seed.
        native_symbol: Native symbol string to create.

    Returns:
        The instrument public id.
    """
    async with repo.session() as s:
        s.add(
            Symbol(
                native_symbol=native_symbol,
                base=native_symbol.split("-", maxsplit=1)[0],
                quote="USD",
                asset_type="crypto",
                created_at=datetime.now(UTC),
                timestamp=datetime.now(UTC),
                session_id="test-session",
                sequence_id=1,
            )
        )
        await s.commit()
    symbol_public_id = await resolve_symbol_public_id(repo, native_symbol, as_of=datetime.now(UTC))
    assert symbol_public_id is not None
    _, instrument_public_id = await repo.ensure_instrument(
        symbol_public_id=symbol_public_id,
        exchange="kraken",
        session_id="test-session",
        sequence_id=1,
        timestamp=datetime.now(UTC),
    )
    return instrument_public_id


def _candle_rows(
    instrument_public_id: str,
    count: int,
    *,
    timeframe: str = "1m",
    first_open_at: datetime = _BASE_TS,
) -> list[CandleUpsertRow]:
    """Build ``count`` consecutive one-minute candle rows for upsert.

    Args:
        instrument_public_id: Owning instrument.
        count: Number of rows to build.
        timeframe: Candle timeframe to stamp.
        first_open_at: ``open_at`` of the earliest row.

    Returns:
        Rows ready for ``upsert_candles``.
    """
    return [
        {
            "instrument_public_id": instrument_public_id,
            "timeframe": timeframe,
            "open_at": first_open_at + timedelta(minutes=index),
            "timestamp": first_open_at + timedelta(minutes=index),
            "open": 10.0 + index,
            "high": 11.0 + index,
            "low": 9.0 + index,
            "close": 10.5 + index,
            "volume": 5.0,
            "vwap": 10.4 + index,
            "trades": 3,
            "session_id": "test-session",
            "sequence_id": index + 1,
            "complete": True,
        }
        for index in range(count)
    ]


async def _repo(tmp_path: Path) -> SQLAlchemyRepository:
    """Create an empty SQLite repository.

    Args:
        tmp_path: Per-test temporary directory.

    Returns:
        The created repository.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'candles.db'}")
    await repo.create_all()
    return repo


@pytest.mark.asyncio
async def test_empty_input_returns_empty_mapping(tmp_path: Path) -> None:
    """Verify an empty instrument list short-circuits before any query.

    Given: No instrument public ids,
    When: get_latest_candles_for_instruments runs,
    Then: An empty mapping returns.
    """
    repo = await _repo(tmp_path)

    result = await repo.get_latest_candles_for_instruments([], "1m", datetime.now(UTC), 100)

    assert result == {}


@pytest.mark.asyncio
async def test_respects_limit_and_returns_descending_rows(tmp_path: Path) -> None:
    """Verify the per-instrument cap and DESC ordering match get_candles.

    Given: One instrument holding 150 one-minute bars,
    When: the batch reader runs with limit 100,
    Then: Exactly the newest 100 rows return, newest first, fully projected.
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "BTC-USD")
    await repo.upsert_candles(_candle_rows(instrument_public_id, 150))

    result = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", datetime.now(UTC), 100
    )

    rows = result[instrument_public_id]
    assert len(rows) == 100
    assert [row["open_at"] for row in rows] == sorted(
        (row["open_at"] for row in rows), reverse=True
    )
    assert rows[0]["open_at"] == _BASE_TS + timedelta(minutes=149)
    assert set(rows[0]) == {
        "open_at",
        "timeframe",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "trades",
        "source",
        "complete",
        "public_id",
        "timestamp",
        "session_id",
        "sequence_id",
    }


@pytest.mark.asyncio
async def test_instrument_without_matching_timeframe_is_omitted(tmp_path: Path) -> None:
    """Verify the timeframe predicate holds and misses are omitted, not empty.

    Given: An instrument holding only 1d bars,
    When: the batch reader asks for 1m,
    Then: The instrument is absent from the mapping rather than mapped to [].
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "ETH-USD")
    await repo.upsert_candles(_candle_rows(instrument_public_id, 3, timeframe="1d"))

    result = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", datetime.now(UTC), 100
    )

    assert instrument_public_id not in result


@pytest.mark.asyncio
async def test_floor_excludes_rows_then_unfloored_read_returns_them(tmp_path: Path) -> None:
    """Verify the floor bounds the read and dropping it is a strict superset.

    Given: An instrument whose only bars predate the floor,
    When: the batch reader runs floored and then unfloored,
    Then: The floored read omits it and the unfloored read returns its rows,
        which is the property prewarm's two-pass design depends on.
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "SOL-USD")
    await repo.upsert_candles(_candle_rows(instrument_public_id, 5))
    as_of = datetime.now(UTC)

    floored = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", as_of, 100, _BASE_TS + timedelta(days=365)
    )
    unfloored = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", as_of, 100, None
    )

    assert instrument_public_id not in floored
    assert len(unfloored[instrument_public_id]) == 5


@pytest.mark.asyncio
async def test_superseded_versions_are_excluded_at_both_as_of_points(tmp_path: Path) -> None:
    """Verify SCD2 threading selects one version per bar at any as_of.

    Given: One bar upserted twice, so the first version is closed,
    When: the batch reader runs at a current as_of,
    Then: Only the successor returns, and a historical as_of taken before
        the supersede still returns the original version.
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "ADA-USD")
    first = _candle_rows(instrument_public_id, 1)
    await repo.upsert_candles(first)
    before_supersede = datetime.now(UTC)
    second = _candle_rows(instrument_public_id, 1)
    second[0]["close"] = 999.0
    second[0]["timestamp"] = datetime.now(UTC)
    await repo.upsert_candles(second)

    current = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", datetime.now(UTC), 100
    )
    historical = await repo.get_latest_candles_for_instruments(
        [instrument_public_id], "1m", before_supersede, 100
    )

    assert [row["close"] for row in current[instrument_public_id]] == [999.0]
    assert [row["close"] for row in historical[instrument_public_id]] == [10.5]


@pytest.mark.asyncio
async def test_unknown_instrument_does_not_corrupt_the_batch(tmp_path: Path) -> None:
    """Verify one unknown id leaves the real instruments' rows intact.

    Given: A batch mixing a seeded instrument with a well-formed but
        unused instrument id,
    When: the batch reader runs,
    Then: The seeded instrument returns its rows and the unused id is absent.

    The unknown id must be a syntactically valid UUID: ``instrument_public_id``
    is a ``UUIDColumn``, so Postgres rejects a malformed literal before
    executing the statement while SQLite accepts it, and an arbitrary
    string here would pass under the test fixture yet fail in production.
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "DOT-USD")
    await repo.upsert_candles(_candle_rows(instrument_public_id, 4))
    unused_public_id = "00000000-0000-7000-8000-0000000000ff"

    result = await repo.get_latest_candles_for_instruments(
        [instrument_public_id, unused_public_id], "1m", datetime.now(UTC), 100
    )

    assert len(result[instrument_public_id]) == 4
    assert unused_public_id not in result


@pytest.mark.asyncio
async def test_non_positive_limit_short_circuits_without_querying(tmp_path: Path) -> None:
    """Verify a non-positive per-instrument cap returns empty without SQL I/O.

    Given: A seeded instrument with bars,
    When: ``get_latest_candles_for_instruments`` is called with limit ``0``,
    Then: An empty mapping returns and zero SQL statements run.
    """
    repo = await _repo(tmp_path)
    instrument_public_id = await _instrument(repo, "LINK-USD")
    await repo.upsert_candles(_candle_rows(instrument_public_id, 3))
    statements: list[str] = []

    def _count_sql(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        statements.append(statement)

    event.listen(repo.engine.sync_engine, "before_cursor_execute", _count_sql)
    try:
        result = await repo.get_latest_candles_for_instruments(
            [instrument_public_id], "1m", datetime.now(UTC), 0
        )
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", _count_sql)

    assert result == {}
    assert statements == []


@pytest.mark.asyncio
async def test_multi_instrument_batch_executes_single_set_based_select(tmp_path: Path) -> None:
    """Verify many instruments read in one SQL round-trip with deduplication.

    Given: Five instruments (including one empty and duplicate requested ids),
    When: ``get_latest_candles_for_instruments`` runs with limit 100,
    Then: Exactly one SQL SELECT runs and each non-empty instrument returns its
        newest bars in descending order without duplicates.
    """
    repo = await _repo(tmp_path)
    counts = [("BTC-USD", 130), ("ETH-USD", 105), ("SOL-USD", 40), ("XRP-USD", 0), ("AVAX-USD", 12)]
    ids: dict[str, str] = {}
    for sym, count in counts:
        pid = await _instrument(repo, sym)
        ids[sym] = pid
        if count:
            await repo.upsert_candles(_candle_rows(pid, count))

    statements: list[str] = []

    def _count_sql(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(repo.engine.sync_engine, "before_cursor_execute", _count_sql)
    try:
        result = await repo.get_latest_candles_for_instruments(
            [
                ids["BTC-USD"],
                ids["ETH-USD"],
                ids["BTC-USD"],
                ids["SOL-USD"],
                ids["XRP-USD"],
                ids["AVAX-USD"],
            ],
            "1m",
            datetime.now(UTC),
            100,
        )
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", _count_sql)

    assert len(statements) == 1
    assert len(result[ids["BTC-USD"]]) == 100
    assert result[ids["BTC-USD"]][0]["open_at"] == _BASE_TS + timedelta(minutes=129)
    assert len(result[ids["ETH-USD"]]) == 100
    assert len(result[ids["SOL-USD"]]) == 40
    assert len(result[ids["AVAX-USD"]]) == 12
    assert ids["XRP-USD"] not in result


@pytest.mark.asyncio
async def test_chunking_bounds_parameters_per_set_based_statement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify large requests split across bounded chunks rather than per-instrument queries.

    Given: Five seeded instruments and a chunk size of two,
    When: ``get_latest_candles_for_instruments`` runs,
    Then: Exactly three set-based SELECT statements run and all five instruments return.
    """
    monkeypatch.setattr(SQLAlchemyRepository, "_BATCH_LATEST_CANDLES_CHUNK_SIZE", 2)
    repo = await _repo(tmp_path)
    pids: list[str] = []
    for sym in ("BTC-USD", "ETH-USD", "SOL-USD", "ADA-USD", "DOT-USD"):
        pid = await _instrument(repo, sym)
        pids.append(pid)
        await repo.upsert_candles(_candle_rows(pid, 3))

    selects: list[str] = []

    def _count_sql(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        if statement.lstrip().upper().startswith("SELECT"):
            selects.append(statement)

    event.listen(repo.engine.sync_engine, "before_cursor_execute", _count_sql)
    try:
        result = await repo.get_latest_candles_for_instruments(pids, "1m", datetime.now(UTC), 10)
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", _count_sql)

    assert len(selects) == 3
    assert set(result) == set(pids)
    assert all(len(rows) == 3 for rows in result.values())


@pytest.mark.asyncio
async def test_seed_reads_batch_symbols_in_one_half_open_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve scalar candle and catalog scope while cutting the query count.

    Given: Two Kraken instruments, an empty instrument, a repeated symbol, and another venue.
    When: Reading one minute range as of before a correction, in batches of two symbols.
    Then: Two queries return only the old Kraken rows, retaining the provisional flag.
    """
    repo = await _repo(tmp_path)
    monkeypatch.setattr(SQLAlchemyRepository, "_CANDLE_SEED_SYMBOL_BATCH_SIZE", 2)
    btc = await _instrument(repo, "BTC-USD")
    eth = await _instrument(repo, "ETH-USD")
    await _instrument(repo, "SOL-USD")
    try:
        symbol_public_id = await resolve_symbol_public_id(repo, "BTC-USD", as_of=datetime.now(UTC))
        assert symbol_public_id is not None
        _, other = await repo.ensure_instrument(
            symbol_public_id=symbol_public_id,
            exchange="kraken_futures",
            session_id="test-session",
            sequence_id=1,
            timestamp=datetime.now(UTC),
        )
        start = _BASE_TS + timedelta(minutes=1)
        end = _BASE_TS + timedelta(minutes=3)
        rows = _candle_rows(btc, 4)
        rows[1]["complete"] = False
        await repo.upsert_candles(rows)
        await repo.upsert_candles(_candle_rows(eth, 4))
        await repo.upsert_candles(_candle_rows(other, 4))
        await repo.upsert_candles(_candle_rows(btc, 4, timeframe="1h"))
        as_of = datetime.now(UTC)
        await repo.upsert_candles(
            [{**rows[1], "complete": True, "timestamp": as_of + timedelta(seconds=1)}]
        )
        expected = {
            native: await repo.get_candles(
                native, "1m", start, end - timedelta(microseconds=1), "kraken", as_of
            )
            for native in ("BTC-USD", "ETH-USD")
        }

        selects: list[str] = []

        def _count_sql(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
            selects.append(statement)

        event.listen(repo.engine.sync_engine, "before_cursor_execute", _count_sql)
        try:
            actual = [
                (symbol, candles)
                async for symbol, candles in repo.iter_candle_seed_rows(
                    ("BTC-USD", "ETH-USD", "BTC-USD", "SOL-USD", "UNKNOWN-USD"),
                    "kraken",
                    start,
                    end,
                    as_of,
                )
            ]
        finally:
            event.remove(repo.engine.sync_engine, "before_cursor_execute", _count_sql)

        assert actual == list(expected.items())
        assert len(selects) == 2
        assert [row["open_at"] for row in expected["BTC-USD"]] == [
            start,
            start + timedelta(minutes=1),
        ]
        assert [row["complete"] for row in expected["BTC-USD"]] == [False, True]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_seed_rejects_duplicate_visible_minute(tmp_path: Path) -> None:
    """Reject overlapping versions before emitting an ambiguous symbol's rows.

    Given: A normal 1m row and a corrupt overlapping historical version.
    When: Both versions are visible at the seed's pinned clock.
    Then: The reader refuses to yield rows for that instrument.
    """
    repo = await _repo(tmp_path)
    try:
        instrument = await _instrument(repo, "BTC-USD")
        [row] = _candle_rows(instrument, 1)
        await repo.upsert_candles([row])
        as_of = datetime.now(UTC)
        async with repo.session() as session, session.begin():
            session.add(Candle(**{**row, "known_to": as_of + timedelta(seconds=1)}))
        async with aclosing(
            repo.iter_candle_seed_rows(
                ["BTC-USD"], "kraken", _BASE_TS, _BASE_TS + timedelta(minutes=1), as_of
            )
        ) as reader:
            with pytest.raises(RuntimeError, match="duplicate visible minutes"):
                await anext(reader)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_seed_reads_handle_empty_range_ambiguous_identity_and_scalar_fallback(
    tmp_path: Path,
) -> None:
    """Cover empty windows, temporally ambiguous instruments, and base Repository fallback.

    Given: A SQLite repository and a scalar Repository stub implementing ``get_candles``.
    When: ``iter_candle_seed_rows`` runs with inverted bounds, overlapping active instruments,
        normal scalar results, and duplicate scalar minutes.
    Then: Inverted bounds yield nothing, ambiguous instruments raise, and the base fallback
        yields non-empty symbols while rejecting duplicates.
    """
    repo = await _repo(tmp_path)
    try:
        as_of = datetime.now(UTC)
        empty = [
            item
            async for item in repo.iter_candle_seed_rows(
                ["BTC-USD"], "kraken", _BASE_TS, _BASE_TS, as_of
            )
        ]
        assert empty == []

        symbol_pid = await resolve_symbol_public_id(repo, "BTC-USD", as_of=as_of)
        if symbol_pid is None:
            await _instrument(repo, "BTC-USD")
            symbol_pid = await resolve_symbol_public_id(repo, "BTC-USD", as_of=datetime.now(UTC))
        assert symbol_pid is not None
        as_of = datetime.now(UTC)
        async with repo.session() as session, session.begin():
            session.add(
                Instrument(
                    public_id="00000000-0000-7000-8000-000000000099",
                    symbol_public_id=symbol_pid,
                    exchange="kraken",
                    timestamp=as_of - timedelta(seconds=5),
                    known_to=as_of + timedelta(seconds=10),
                    session_id="test-session",
                    sequence_id=99,
                )
            )
        async with aclosing(
            repo.iter_candle_seed_rows(
                ["BTC-USD"], "kraken", _BASE_TS, _BASE_TS + timedelta(minutes=1), as_of
            )
        ) as reader:
            with pytest.raises(RuntimeError, match="temporally ambiguous"):
                await anext(reader)
    finally:
        await repo.engine.dispose()

    row_a = _candle_rows("inst-a", 1)[0]

    class _ScalarRepo:
        """Minimal repository double exercising Repository.iter_candle_seed_rows."""

        def __init__(self, rows_by_symbol: dict[str, list[CandleUpsertRow]]) -> None:
            """Store canned candle lists keyed by native symbol."""
            self._rows = rows_by_symbol

        async def get_candles(
            self,
            symbol: str,
            _timeframe: str,
            _start: datetime,
            _end: datetime,
            _exchange: object,
            _as_of: datetime,
        ) -> list[CandleUpsertRow]:
            """Return canned candle rows for the requested symbol."""
            return self._rows.get(symbol, [])

    scalar: Any = _ScalarRepo({"BTC-USD": [row_a], "EMPTY-USD": []})
    as_of = datetime.now(UTC)
    assert [
        item
        async for item in Repository.iter_candle_seed_rows(
            scalar, ["BTC-USD"], "kraken", _BASE_TS, _BASE_TS, as_of
        )
    ] == []
    assert [
        item
        async for item in Repository.iter_candle_seed_rows(
            scalar,
            ["BTC-USD", "EMPTY-USD", "BTC-USD"],
            "kraken",
            _BASE_TS,
            _BASE_TS + timedelta(minutes=1),
            as_of,
        )
    ] == [("BTC-USD", [row_a])]

    dup_scalar: Any = _ScalarRepo({"BTC-USD": [row_a, row_a]})
    async with aclosing(
        Repository.iter_candle_seed_rows(
            dup_scalar, ["BTC-USD"], "kraken", _BASE_TS, _BASE_TS + timedelta(minutes=1), as_of
        )
    ) as dup_reader:
        with pytest.raises(RuntimeError, match="duplicate visible minutes"):
            await anext(dup_reader)


@pytest.mark.asyncio
async def test_postgresql_dialect_uses_single_unnest_lateral_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify PostgreSQL dispatches one ``unnest`` + ``LATERAL`` query per chunk.

    Given: A repository configured for the PostgreSQL dialect and two instrument ids,
    When: ``get_latest_candles_for_instruments`` runs both floored and unfloored,
    Then: Each call executes one ``unnest`` + ``JOIN LATERAL`` statement preserving
        per-instrument ``ORDER BY open_at DESC LIMIT`` and returns mapped rows.
    """
    repo = await _repo(tmp_path)
    pid_a = "00000000-0000-7000-8000-000000000001"
    pid_b = "00000000-0000-7000-8000-000000000002"
    as_of = _BASE_TS + timedelta(minutes=10)
    fake_row = SimpleNamespace(
        open_at=_BASE_TS,
        timeframe="1m",
        open=10.0,
        high=11.0,
        low=9.0,
        close=10.5,
        volume=5.0,
        vwap=10.4,
        trades=3,
        source="exchange",
        complete=True,
        public_id="00000000-0000-7000-8000-0000000000aa",
        timestamp=_BASE_TS,
        session_id="test-session",
        sequence_id=1,
        batch_instrument_public_id=pid_a,
    )
    compiled_sql: list[str] = []

    class _FakeResult:
        def all(self) -> list[SimpleNamespace]:
            return [fake_row]

    async def _fake_execute(statement: Select[Any]) -> _FakeResult:
        compiled = statement.compile(dialect=pg_asyncpg.dialect())
        compiled_sql.append(str(compiled))
        return _FakeResult()

    @asynccontextmanager
    async def _fake_session() -> AsyncIterator[Any]:
        yield SimpleNamespace(execute=AsyncMock(side_effect=_fake_execute))

    monkeypatch.setattr(type(repo), "dialect_name", property(lambda _self: "postgresql"))
    monkeypatch.setattr(repo, "session", _fake_session)

    floored = await repo.get_latest_candles_for_instruments(
        [pid_a, pid_b], "1m", as_of, 100, open_at_floor=_BASE_TS
    )
    unfloored = await repo.get_latest_candles_for_instruments(
        [pid_a, pid_b], "1m", as_of, 100, open_at_floor=None
    )

    assert len(compiled_sql) == 2
    assert "unnest(" in compiled_sql[0]
    assert "JOIN LATERAL" in compiled_sql[0]
    assert "candles.open_at >=" in compiled_sql[0]
    assert "ORDER BY candles.open_at DESC" in compiled_sql[0]
    assert "candles.open_at >=" not in compiled_sql[1]
    assert list(floored) == [pid_a]
    assert list(unfloored) == [pid_a]


@pytest.mark.asyncio
async def test_market_cache_restart_heal_runs_single_sql_round_trip_for_slice(
    tmp_path: Path,
) -> None:
    """Verify end-to-end restart heal fills multiple instruments in one SQL SELECT.

    Given: Four Kraken instruments prewarmed from a real SQLite repository and
        each opening a restart hole after catch-up writes the missing minutes,
    When: ``MarketCacheService._heal_restart_hole`` runs one pass,
    Then: Exactly one SQL SELECT statement runs and fills every instrument's gap.
    """
    repo = await _repo(tmp_path)
    base_ts = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=20)
    symbols = ("BTC-EUR", "ETH-EUR", "SOL-EUR", "ADA-EUR")
    pids: dict[str, str] = {}
    for sym in symbols:
        pid = await _instrument(repo, sym)
        pids[sym] = pid
        await repo.upsert_candles(_candle_rows(pid, 2, first_open_at=base_ts))

    policy = MagicMock(spec=MarketPersistPolicy)
    policy.iter_persisted_instruments.return_value = [(ExchangeEnum.KRAKEN, sym) for sym in symbols]
    service = MarketCacheService(repository=repo, persist_policy=policy)
    await service._prewarm()
    for index, sym in enumerate(symbols, start=1):
        await service.record_candle_for_test(
            CandleData(
                exchange=ExchangeEnum.KRAKEN,
                instrument=sym,
                timeframe="1m",
                open_at=base_ts + timedelta(minutes=5),
                timestamp=base_ts + timedelta(minutes=5),
                open=20.0,
                high=21.0,
                low=19.0,
                close=20.5,
                volume=1.0,
                vwap=20.2,
                trades=1,
                public_id=f"00000000-0000-7000-8000-00000000010{index}",
                session_id="test-session",
                sequence_id=index,
            )
        )
        await repo.upsert_candles(
            _candle_rows(pids[sym], 3, first_open_at=base_ts + timedelta(minutes=2))
        )

    selects: list[str] = []

    def _count_sql(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        if statement.lstrip().upper().startswith("SELECT"):
            selects.append(statement)

    event.listen(repo.engine.sync_engine, "before_cursor_execute", _count_sql)
    try:
        await service._heal_restart_hole()
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", _count_sql)

    assert len(selects) == 1
    for sym in symbols:
        candles = await service.get_1m_candles(ExchangeEnum.KRAKEN, sym, limit=100)
        assert len(candles) == 5
