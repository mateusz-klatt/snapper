"""Repository tests for clock-free active 1m candle USD pricing queries.

Pins both new reads on :class:`SQLAlchemyRepository`:
    - :meth:`get_active_latest_1m_candle_price`
    - :meth:`get_active_usd_fx_candle_candidates`

Also compiles the FX query for SQLite and PostgreSQL to check correlation and
the literal active predicate needed by the partial candle index.
"""

from collections.abc import AsyncIterator
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import dialect as postgresql_dialect
from sqlalchemy.dialects.sqlite import dialect as sqlite_dialect
from sqlalchemy.engine import Dialect

from snapper.data import repository as repository_module
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.repository import SQLAlchemyRepository

_NOW = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _FxPlane:
    """Seed controls for one forex metadata and candle plane."""

    identity: str
    base: str = "EUR"
    quote: str = "USD"
    exchange: str = "kraken"
    asset_type: str = "forex"
    can_market_data: bool = True
    closed: str = ""
    capability_exchange: str | None = None
    timeframe: str = "1m"
    has_candle: bool = True


@pytest.fixture
async def repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Yield an isolated in-memory repository with full schema."""
    repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


@dataclass(frozen=True)
class _CandleSpec:
    """Seed parameters for one persisted Candle row."""

    public_id: str
    instrument_public_id: str
    open_at: datetime
    close: float
    timeframe: str = "1m"
    complete: bool = True
    source: str = "calculated"
    known_to: datetime = KNOWN_TO_MAX
    timestamp: datetime | None = None


async def _add_candle(repo: SQLAlchemyRepository, spec: _CandleSpec) -> None:
    """Persist one Candle row with explicit temporal and provenance fields."""
    async with repo.session() as session:
        session.add(
            Candle(
                public_id=spec.public_id,
                instrument_public_id=spec.instrument_public_id,
                open_at=spec.open_at,
                timeframe=spec.timeframe,
                open=spec.close,
                high=spec.close,
                low=spec.close,
                close=spec.close,
                volume=1.0,
                vwap=spec.close,
                trades=1,
                source=spec.source,
                complete=spec.complete,
                timestamp=spec.timestamp or spec.open_at,
                known_to=spec.known_to,
                session_id="test",
                sequence_id=1,
            )
        )
        await session.commit()


async def _seed_fx_plane(repo: SQLAlchemyRepository, plane: _FxPlane) -> None:
    """Persist Symbol, Instrument, capability, and optional candle for one plane."""
    symbol = Symbol(
        public_id=f"sym-{plane.identity}",
        native_symbol=f"NS-{plane.identity}",
        base=plane.base,
        quote=plane.quote,
        asset_type=plane.asset_type,
        created_at=_NOW,
        timestamp=_NOW,
        known_to=_NOW if plane.closed == "symbol" else KNOWN_TO_MAX,
        session_id="test",
        sequence_id=1,
    )
    instrument = Instrument(
        public_id=plane.identity,
        symbol_public_id=symbol.public_id,
        exchange=plane.exchange,
        timestamp=_NOW,
        known_to=_NOW if plane.closed == "instrument" else KNOWN_TO_MAX,
        session_id="test",
        sequence_id=1,
    )
    capability = SymbolExchangeCapability(
        public_id=f"cap-{plane.identity}",
        symbol_public_id=symbol.public_id,
        exchange=plane.capability_exchange or plane.exchange,
        can_market_data=plane.can_market_data,
        created_at=_NOW,
        timestamp=_NOW,
        known_to=_NOW if plane.closed == "capability" else KNOWN_TO_MAX,
        session_id="test",
        sequence_id=1,
    )
    async with repo.session() as session:
        session.add_all([symbol, instrument, capability])
        await session.commit()
    if plane.has_candle:
        await _add_candle(
            repo,
            _CandleSpec(
                public_id=f"candle-{plane.identity}",
                instrument_public_id=plane.identity,
                open_at=_NOW - timedelta(minutes=1),
                close=1.25,
                timeframe=plane.timeframe,
                known_to=_NOW if plane.closed == "candle" else KNOWN_TO_MAX,
            ),
        )


@pytest.mark.asyncio
async def test_get_active_latest_1m_candle_price_selects_newest_active_1m(
    repo: SQLAlchemyRepository,
) -> None:
    """Newest active 1m candle wins, ignoring 5m bars, closed rows, and bus-time lag.

    Given: no candles (returns None), then an older active 1m bar, a newer 5m
        bar, a newer closed 1m bar, and a newest active provisional 1m bar
        whose ``timestamp`` is ahead of wall clock,
    When: ``get_active_latest_1m_candle_price`` runs,
    Then: absent returns ``None``, and present returns the newest active 1m row.
    """
    assert await repo.get_active_latest_1m_candle_price("missing-inst") is None
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-old",
            instrument_public_id="inst-1",
            open_at=_NOW - timedelta(minutes=5),
            close=100.0,
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-5m",
            instrument_public_id="inst-1",
            open_at=_NOW,
            close=999.0,
            timeframe="5m",
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-closed",
            instrument_public_id="inst-1",
            open_at=_NOW + timedelta(minutes=1),
            close=888.0,
            known_to=_NOW,
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-newest",
            instrument_public_id="inst-1",
            open_at=_NOW - timedelta(minutes=1),
            close=105.5,
            complete=False,
            timestamp=_NOW + timedelta(seconds=30),
        ),
    )
    row = await repo.get_active_latest_1m_candle_price("inst-1")
    assert row is not None
    assert row["candle_public_id"] == "c-newest"
    assert row["instrument_public_id"] == "inst-1"
    assert row["close"] == 105.5
    assert row["open_at"] == _NOW - timedelta(minutes=1)
    assert row["timestamp"] == _NOW + timedelta(seconds=30)
    assert row["open_at"].tzinfo is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"closed": "symbol"},
        {"closed": "instrument"},
        {"closed": "capability"},
        {"closed": "candle"},
        {"has_candle": False},
        {"timeframe": "5m"},
        {"exchange": "paper", "capability_exchange": "paper"},
        {"asset_type": "crypto"},
        {"can_market_data": False},
        {"base": "GBP"},
        {"capability_exchange": "walutomat"},
    ],
)
async def test_get_active_usd_fx_candle_candidates_enforces_eligibility_and_latest_per_plane(
    repo: SQLAlchemyRepository,
    change: dict[str, object],
) -> None:
    """Include direct and inverse FX planes with newest active 1m candle only.

    Given: eligible direct (EUR-USD) and inverse (USD-EUR) FX planes where the
        direct plane also has an older 1m candle, plus one excluded plane,
    When: ``get_active_usd_fx_candle_candidates('EUR')`` runs,
    Then: only the two eligible planes are returned with their newest active
        1m candle close and open_at, including a provisional candle with bus-time lag.
    """
    await _seed_fx_plane(repo, _FxPlane("direct", has_candle=False))
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="candle-direct",
            instrument_public_id="direct",
            open_at=_NOW - timedelta(minutes=1),
            close=1.25,
            complete=False,
            timestamp=_NOW + timedelta(seconds=30),
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="candle-direct-older",
            instrument_public_id="direct",
            open_at=_NOW - timedelta(minutes=5),
            close=1.10,
        ),
    )
    await _seed_fx_plane(repo, _FxPlane("inverse", base="USD", quote="EUR", exchange="walutomat"))
    await _seed_fx_plane(repo, replace(_FxPlane("excluded"), **change))

    rows = await repo.get_active_usd_fx_candle_candidates("EUR")
    assert [row["instrument_public_id"] for row in rows] == ["direct", "inverse"]
    assert {row["candle_public_id"] for row in rows} == {"candle-direct", "candle-inverse"}
    assert all(row["open_at"] == _NOW - timedelta(minutes=1) for row in rows)
    assert all(row["open_at"].tzinfo is not None for row in rows)


@pytest.mark.parametrize(
    ("dialect", "active_sentinel", "use_lateral", "expected_probes"),
    [
        (sqlite_dialect(), "'9999-12-31 23:59:59.000000'", False, 3),
        (postgresql_dialect(), "'9999-12-31 23:59:59+00:00'", True, 1),
    ],
)
def test_fx_candle_query_compiles_to_index_ordered_correlated_probes(
    dialect: Dialect,
    active_sentinel: str,
    use_lateral: bool,
    expected_probes: int,
) -> None:
    """Match the candle index key, partition floor, and single lateral probe on PostgreSQL.

    Given: the SQLAlchemy query built for ``get_active_usd_fx_candle_candidates`` with and
        without ``open_at_floor`` and ``instrument_public_ids``,
    When: compiled against SQLite (scalar subqueries) and PostgreSQL (single ``LATERAL`` join)
        with late literals rendered,
    Then: PostgreSQL emits one lateral probe per FX plane while SQLite keeps three correlated
        probes, and floored queries include ``candles.open_at >=`` on every probe.
    """
    unfloored = repository_module._active_usd_fx_candle_candidates_query(
        "EUR",
        use_lateral=use_lateral,
    )
    compiled = " ".join(
        str(unfloored.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})).split()
    )
    assert "FROM instruments JOIN symbols" in compiled
    assert "JOIN symbol_exchange_capabilities" in compiled
    if use_lateral:
        assert "LEFT OUTER JOIN LATERAL (SELECT candles.public_id" in compiled
        assert ") AS latest_candle ON true" in compiled
    else:
        assert "JOIN candles" not in compiled
    assert (
        compiled.count("FROM candles WHERE candles.instrument_public_id = instruments.public_id")
        == expected_probes
    )
    assert compiled.count("candles.timeframe =") == expected_probes
    assert compiled.count(f"candles.known_to = {active_sentinel}") == expected_probes
    assert compiled.count("ORDER BY candles.open_at DESC LIMIT 1") == expected_probes
    assert "candles.open_at >=" not in compiled

    floored = repository_module._active_usd_fx_candle_candidates_query(
        "EUR",
        open_at_floor=_NOW - timedelta(days=2),
        instrument_public_ids=("inst-a",),
        use_lateral=use_lateral,
    )
    compiled_floored = " ".join(
        str(floored.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})).split()
    )
    assert compiled_floored.count("candles.open_at >=") == expected_probes
    assert "instruments.public_id IN" in compiled_floored


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"closed": "symbol"},
        {"closed": "instrument"},
        {"closed": "capability"},
        {"exchange": "paper", "capability_exchange": "paper"},
        {"asset_type": "crypto"},
        {"can_market_data": False},
        {"base": "EUR", "quote": "PLN"},
        {"base": "USD", "quote": "USD"},
        {"capability_exchange": "walutomat"},
    ],
)
async def test_active_usd_fx_persist_pairs_use_catalog_without_candles(
    repo: SQLAlchemyRepository, change: dict[str, object]
) -> None:
    """Discover both USD orientations for auto candle persistence before any candle exists.

    Given: two active USD forex sources and an instrument outside the eligible catalog,
    When: the persistence dependency query runs,
    Then: it returns the native symbol and venue of each eligible source.
    """
    await _seed_fx_plane(repo, _FxPlane("direct", has_candle=False))
    await _seed_fx_plane(
        repo, _FxPlane("inverse", base="USD", quote="PLN", exchange="walutomat", has_candle=False)
    )
    await _seed_fx_plane(repo, replace(_FxPlane("excluded", has_candle=False), **change))
    assert await repo.list_active_usd_fx_instrument_pairs() == {
        ("kraken", "NS-direct"),
        ("walutomat", "NS-inverse"),
    }


@contextmanager
def _capture_sql(repo: SQLAlchemyRepository) -> Iterator[list[str]]:
    """Record SQL statements executed against ``repo`` while active."""
    statements: list[str] = []

    def _before_cursor_execute(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        statements.append(" ".join(statement.split()))

    event.listen(repo.engine.sync_engine, "before_cursor_execute", _before_cursor_execute)
    try:
        yield statements
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", _before_cursor_execute)


@pytest.mark.asyncio
async def test_get_active_latest_1m_candle_price_uses_single_floored_pass_for_fresh_and_falls_back(
    repo: SQLAlchemyRepository,
) -> None:
    """Fresh candles resolve in one floored pass; aged candles fall back cleanly to Pass 2.

    Given: One instrument with a fresh 1m candle inside the 2-day lookback and one
        instrument whose newest 1m candle is 10 days old,
    When: ``get_active_latest_1m_candle_price`` runs for each instrument,
    Then: The fresh instrument executes one floored query (``candles.open_at >=``) and
        the aged instrument executes Pass 1 floored followed by Pass 2 unfloored to
        return the aged bar.
    """
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-fresh",
            instrument_public_id="inst-fresh",
            open_at=now - timedelta(minutes=5),
            close=500.0,
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="c-aged",
            instrument_public_id="inst-aged",
            open_at=now - timedelta(days=10),
            close=400.0,
        ),
    )

    with _capture_sql(repo) as fresh_sql:
        fresh_row = await repo.get_active_latest_1m_candle_price("inst-fresh")
    assert fresh_row is not None
    assert fresh_row["candle_public_id"] == "c-fresh"
    assert len(fresh_sql) == 1
    assert "candles.open_at >=" in fresh_sql[0]

    with _capture_sql(repo) as aged_sql:
        aged_row = await repo.get_active_latest_1m_candle_price("inst-aged")
    assert aged_row is not None
    assert aged_row["candle_public_id"] == "c-aged"
    assert aged_row["close"] == 400.0
    assert len(aged_sql) == 2
    assert "candles.open_at >=" in aged_sql[0]
    assert "candles.open_at >=" not in aged_sql[1]


@pytest.mark.asyncio
async def test_get_active_usd_fx_candle_candidates_two_pass_prunes_fresh_and_recovers_aged(
    repo: SQLAlchemyRepository,
) -> None:
    """Fresh FX planes finish in one floored query; Pass 2 targets only missing planes.

    Given: Eligible EUR/USD and USD/EUR planes with fresh candles, then an additional
        aged plane and a candle-less plane,
    When: ``get_active_usd_fx_candle_candidates('EUR')`` runs in each state,
    Then: All-fresh resolves in 1 floored SQL query, and mixed fresh/aged/empty resolves
        in 2 queries where Pass 2 scopes ``instruments.public_id IN`` to the missing planes
        only and preserves ascending ``instrument_public_id`` order.
    """
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    await _seed_fx_plane(repo, _FxPlane("fx-a-direct", has_candle=False))
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="candle-fx-a",
            instrument_public_id="fx-a-direct",
            open_at=now - timedelta(minutes=5),
            close=1.10,
        ),
    )
    await _seed_fx_plane(
        repo,
        _FxPlane("fx-b-inverse", base="USD", quote="EUR", exchange="walutomat", has_candle=False),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="candle-fx-b",
            instrument_public_id="fx-b-inverse",
            open_at=now - timedelta(minutes=5),
            close=0.91,
        ),
    )

    with _capture_sql(repo) as fresh_sql:
        fresh_rows = await repo.get_active_usd_fx_candle_candidates("EUR")
    assert [row["instrument_public_id"] for row in fresh_rows] == ["fx-a-direct", "fx-b-inverse"]
    assert len(fresh_sql) == 1
    assert "candles.open_at >=" in fresh_sql[0]

    await _seed_fx_plane(
        repo, _FxPlane("fx-c-aged", base="EUR", quote="USD", exchange="walutomat", has_candle=False)
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="candle-fx-c",
            instrument_public_id="fx-c-aged",
            open_at=now - timedelta(days=10),
            close=1.08,
        ),
    )
    await _seed_fx_plane(
        repo, _FxPlane("fx-d-empty", base="USD", quote="EUR", exchange="kraken", has_candle=False)
    )

    with _capture_sql(repo) as mixed_sql:
        mixed_rows = await repo.get_active_usd_fx_candle_candidates("EUR")
    assert [row["instrument_public_id"] for row in mixed_rows] == [
        "fx-a-direct",
        "fx-b-inverse",
        "fx-c-aged",
    ]
    assert mixed_rows[2]["candle_public_id"] == "candle-fx-c"
    assert len(mixed_sql) == 2
    assert "candles.open_at >=" in mixed_sql[0]
    assert "candles.open_at >=" not in mixed_sql[1]
    assert "instruments.public_id IN" in mixed_sql[1]


@pytest.mark.asyncio
async def test_latest_position_candle_marks_use_two_pass_lookback(
    repo: SQLAlchemyRepository,
) -> None:
    """Batched current-mark reads prune with ``as_of - lookback`` first and fall back if aged.

    Given: Instruments with a fresh candle, a candle 10 days before ``as_of`` and no candle,
    When: ``_latest_position_candle_marks`` runs for none, the fresh one, and all of them,
    Then: No instrument issues 0 SQL statements, the fresh one 1 floored query, and all of
        them 2 queries, the second unfloored and only for those without a recent candle.
    """
    as_of = _NOW
    for identity in ("inst-pos-fresh", "inst-pos-aged", "inst-pos-empty"):
        await _seed_fx_plane(repo, _FxPlane(identity, has_candle=False))
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="pos-fresh",
            instrument_public_id="inst-pos-fresh",
            open_at=as_of - timedelta(minutes=2),
            close=250.0,
        ),
    )
    await _add_candle(
        repo,
        _CandleSpec(
            public_id="pos-aged",
            instrument_public_id="inst-pos-aged",
            open_at=as_of - timedelta(days=10),
            close=240.0,
        ),
    )
    fresh = (250.0, as_of - timedelta(minutes=1))
    aged = (240.0, as_of - timedelta(days=10) + timedelta(minutes=1))

    async with repo.session() as session:
        with _capture_sql(repo) as none_sql:
            assert (
                await SQLAlchemyRepository._latest_position_candle_marks(session, [], as_of) == {}
            )
        assert none_sql == []

        with _capture_sql(repo) as fresh_sql:
            fresh_quotes = await SQLAlchemyRepository._latest_position_candle_marks(
                session, ["inst-pos-fresh", "inst-pos-fresh"], as_of
            )
        assert fresh_quotes == {"inst-pos-fresh": fresh}
        assert len(fresh_sql) == 1
        assert "candles.open_at >=" in fresh_sql[0]

        with _capture_sql(repo) as mixed_sql:
            mixed_quotes = await SQLAlchemyRepository._latest_position_candle_marks(
                session, ["inst-pos-aged", "inst-pos-fresh", "inst-pos-empty"], as_of
            )
        assert mixed_quotes == {"inst-pos-fresh": fresh, "inst-pos-aged": aged}
        assert len(mixed_sql) == 2
        assert "candles.open_at >=" in mixed_sql[0]
        assert "candles.open_at >=" not in mixed_sql[1]
        assert mixed_sql[1].count("?") < mixed_sql[0].count("?")
