"""Tests for P&L timeline repository reads (Phase 5A).

Pins canonical source-venue symbol resolution, batched finalized candle ranges,
and exact wallet/mode fill-shard discovery used by the timeline service.
"""

import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from math import inf
from pathlib import Path

import pytest
from sqlalchemy import create_engine
from sqlalchemy import event as sa_event

from snapper.application.portfolio.pnl_timeline_service import _partition_series_price_refs
from snapper.application.portfolio.pnl_timeline_service import _usable_mark_closes
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository

_NOW = datetime(2026, 7, 20, 12, 0, tzinfo=UTC)
_SESSION = "00000000-0000-7000-8000-000000000901"
_SPID_USD = "00000000-0000-7000-8000-000000000a01"
_SPID_EUR = "00000000-0000-7000-8000-000000000a02"
_SPID_EQ = "00000000-0000-7000-8000-000000000a03"
_SPID_REVISED = "00000000-0000-7000-8000-000000000a04"
_INST_USD = "00000000-0000-7000-8000-000000000b01"
_INST_EUR = "00000000-0000-7000-8000-000000000b02"
_INST_EQ = "00000000-0000-7000-8000-000000000b03"
_INST_PAPER = "00000000-0000-7000-8000-000000000b04"
_INST_REVISED = "00000000-0000-7000-8000-000000000b05"
_WALLET = "00000000-0000-7000-8000-000000000c01"
_FOREIGN_WALLET = "00000000-0000-7000-8000-000000000c02"


def _symbol(
    public_id: str,
    native_symbol: str,
    quote: str | None,
    asset_type: str,
    timestamp: datetime = _NOW,
    known_to: datetime = KNOWN_TO_MAX,
) -> Symbol:
    """Build one active symbol row."""
    return Symbol(
        public_id=public_id,
        native_symbol=native_symbol,
        base=native_symbol.split("-", maxsplit=1)[0],
        quote=quote,
        asset_type=asset_type,
        created_at=timestamp,
        timestamp=timestamp,
        known_to=known_to,
        session_id=_SESSION,
        sequence_id=1,
    )


def _instrument(
    public_id: str,
    symbol_public_id: str,
    exchange: str,
    source_exchange: str | None = None,
    timestamp: datetime = _NOW,
    known_to: datetime = KNOWN_TO_MAX,
) -> Instrument:
    """Build one active instrument row linked to a symbol."""
    return Instrument(
        public_id=public_id,
        symbol_public_id=symbol_public_id,
        exchange=exchange,
        source_exchange=source_exchange,
        requires_ai_review=False,
        timestamp=timestamp,
        known_to=known_to,
        session_id=_SESSION,
        sequence_id=1,
    )


def _candle(
    instrument_public_id: str,
    open_at: datetime,
    close: float,
    timeframe: str = "1m",
    complete: bool = True,
    timestamp: datetime = _NOW,
) -> Candle:
    """Build one active candle row for range-read tests."""
    return Candle(
        instrument_public_id=instrument_public_id,
        open_at=open_at,
        timeframe=timeframe,
        open=close,
        high=close,
        low=close,
        close=close,
        volume=1.0,
        vwap=close,
        trades=1,
        source="native",
        complete=complete,
        timestamp=timestamp,
        session_id=_SESSION,
        sequence_id=1,
    )


def _venue_event(
    shard_key: str,
    wallet_public_id: str,
    mode: str,
    event_type: str = "fill_observed",
) -> VenueEvent:
    """Build one append-only venue event for scoped shard discovery."""
    return VenueEvent(
        event_type=event_type,
        shard_key=shard_key,
        wallet_public_id=wallet_public_id,
        exchange="kraken",
        instrument="BTC-USD",
        mode=mode,
        received_at=_NOW,
        liquidity_role="taker",
        timestamp=_NOW,
        session_id=_SESSION,
        sequence_id=1,
    )


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create an isolated repository seeded with symbols and instruments."""
    db_path = tmp_path / "instrument-refs.db"
    schema_engine = create_engine(f"sqlite:///{db_path}")
    Symbol.__table__.create(schema_engine)
    Instrument.__table__.create(schema_engine)
    Candle.__table__.create(schema_engine)
    VenueEvent.__table__.create(schema_engine)
    schema_engine.dispose()
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    async with repo.session() as s:
        s.add_all(
            [
                _symbol(_SPID_USD, "BTC-USD", "USD", "crypto"),
                _symbol(_SPID_EUR, "BTC-EUR", "EUR", "crypto"),
                _symbol(_SPID_EQ, "AAPL", None, "equity"),
                _instrument(_INST_USD, _SPID_USD, "kraken"),
                _instrument(_INST_EUR, _SPID_EUR, "kraken"),
                _instrument(_INST_EQ, _SPID_EQ, "kraken_equities"),
                _instrument(_INST_PAPER, _SPID_USD, "paper", "kraken"),
            ]
        )
        await s.commit()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


class TestGetInstrumentSymbolRefs:
    """Cover the symbol-reference resolution read."""

    async def test_empty_ids_short_circuit(self, repository: SQLAlchemyRepository) -> None:
        """An empty id sequence returns an empty list without a query."""
        rows = await repository.get_instrument_symbol_refs([], _NOW)
        assert rows == []

    async def test_resolves_native_symbol_exchange_and_quote(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """Each live instrument resolves to its native/candle-venue/quote triple."""
        rows = await repository.get_instrument_symbol_refs([_INST_USD, _INST_EUR], _NOW)
        by_id = {r["instrument_public_id"]: r for r in rows}
        assert by_id[_INST_USD]["native_symbol"] == "BTC-USD"
        assert by_id[_INST_USD]["exchange"] == "kraken"
        assert by_id[_INST_USD]["base_currency"] == "BTC"
        assert by_id[_INST_USD]["quote_currency"] == "USD"
        assert by_id[_INST_EUR]["base_currency"] == "BTC"
        assert by_id[_INST_EUR]["quote_currency"] == "EUR"

    async def test_paper_instrument_projects_source_exchange(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """A PAPER identity resolves marks from its canonical source venue."""
        rows = await repository.get_instrument_symbol_refs([_INST_PAPER], _NOW)
        assert rows == [
            {
                "instrument_public_id": _INST_PAPER,
                "native_symbol": "BTC-USD",
                "exchange": "kraken",
                "instrument_exchange": "paper",
                "base_currency": "BTC",
                "quote_currency": "USD",
                "valid_from": _NOW,
                "valid_to": KNOWN_TO_MAX,
            }
        ]

    async def test_null_quote_for_non_quoted_asset(self, repository: SQLAlchemyRepository) -> None:
        """An equity symbol has a null quote currency (no direct USD mark)."""
        rows = await repository.get_instrument_symbol_refs([_INST_EQ], _NOW)
        assert len(rows) == 1
        assert rows[0]["native_symbol"] == "AAPL"
        assert rows[0]["base_currency"] == "AAPL"
        assert rows[0]["quote_currency"] is None

    async def test_unknown_instrument_is_omitted(self, repository: SQLAlchemyRepository) -> None:
        """An unknown instrument id yields no row rather than a null-symbol row."""
        rows = await repository.get_instrument_symbol_refs(
            ["00000000-0000-7000-8000-0000000000ff"], _NOW
        )
        assert rows == []

    async def test_returns_every_historical_reference_interval_known_at_horizon(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """A response-time successor cannot erase the identity that covered fills."""
        created_at = _NOW - timedelta(hours=2)
        revised_at = _NOW - timedelta(hours=1)
        async with repository.session() as session:
            session.add_all(
                [
                    _symbol(
                        _SPID_REVISED,
                        "EUR-X",
                        "PLN",
                        "forex",
                        created_at,
                        revised_at,
                    ),
                    _symbol(
                        _SPID_REVISED,
                        "EUR-X",
                        "USD",
                        "forex",
                        revised_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "walutomat",
                        timestamp=created_at,
                    ),
                ]
            )
            await session.commit()
        rows = await repository.get_instrument_symbol_refs([_INST_REVISED], _NOW)
        assert rows == [
            {
                "instrument_public_id": _INST_REVISED,
                "native_symbol": "EUR-X",
                "exchange": "walutomat",
                "instrument_exchange": "walutomat",
                "base_currency": "EUR",
                "quote_currency": "PLN",
                "valid_from": created_at,
                "valid_to": revised_at,
            },
            {
                "instrument_public_id": _INST_REVISED,
                "native_symbol": "EUR-X",
                "exchange": "walutomat",
                "instrument_exchange": "walutomat",
                "base_currency": "EUR",
                "quote_currency": "USD",
                "valid_from": revised_at,
                "valid_to": KNOWN_TO_MAX,
            },
        ]

    async def test_empty_version_intervals_are_not_returned(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """A version closed at its own start cannot become a conflicting reference.

        Given: A symbol version that starts before its paper instrument, an
            instrument history whose source-less version is closed at its own
            start ``t`` between two Kraken-sourced versions, and an empty symbol
            version inside the instrument's validity.
        When: The references are read and fills on both sides of ``t`` are
            proven against them.
        Then: Only non-empty intersections are returned, the Kraken intervals
            merge into one candidate and the fills are priced from Kraken.
        """
        symbol_from = _NOW - timedelta(hours=4)
        created_at = _NOW - timedelta(hours=3)
        corrected_at = _NOW - timedelta(hours=2)
        empty_symbol_at = _NOW - timedelta(hours=1)
        async with repository.session() as session:
            session.add_all(
                [
                    _symbol(_SPID_REVISED, "ETH-USD", "USD", "crypto", symbol_from),
                    _symbol(
                        _SPID_REVISED,
                        "ETH-USD",
                        "EUR",
                        "crypto",
                        empty_symbol_at,
                        empty_symbol_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "paper",
                        "kraken",
                        created_at,
                        corrected_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "paper",
                        None,
                        corrected_at,
                        corrected_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "paper",
                        "kraken",
                        corrected_at,
                    ),
                ]
            )
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_REVISED], _NOW)
        assert [(ref["exchange"], ref["valid_from"], ref["valid_to"]) for ref in refs] == [
            ("kraken", created_at, corrected_at),
            ("kraken", corrected_at, KNOWN_TO_MAX),
        ]
        trusted, untrusted = _partition_series_price_refs(
            {
                _INST_REVISED: (
                    corrected_at - timedelta(minutes=1),
                    corrected_at + timedelta(minutes=1),
                )
            },
            refs,
        )
        assert untrusted == {}
        assert [(ref["exchange"], ref["valid_from"], ref["valid_to"]) for ref in trusted] == [
            ("kraken", created_at, KNOWN_TO_MAX)
        ]


class TestGetPnlTimelineCandles:
    """Cover the single-query finalized candle range projection."""

    async def test_empty_refs_short_circuit(self, repository: SQLAlchemyRepository) -> None:
        """An empty reference sequence returns without opening a query."""
        rows = await repository.get_pnl_timeline_candles([], _NOW, _NOW, _NOW)
        assert rows == []

    async def test_batches_source_series_and_preserves_requested_ids(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """One bounded query maps source candles onto live and PAPER identities."""
        start = _NOW.replace(minute=58) - timedelta(hours=1)
        end = start + timedelta(minutes=1)
        async with repository.session() as session:
            session.add_all(
                [
                    _candle(_INST_USD, start - timedelta(minutes=1), 90.0),
                    _candle(_INST_USD, start, 100.0),
                    _candle(_INST_USD, end, 101.0),
                    _candle(_INST_USD, start + timedelta(seconds=30), 102.0, complete=False),
                    _candle(_INST_USD, start + timedelta(seconds=45), 103.0, timeframe="5m"),
                    _candle(_INST_EUR, start, 200.0),
                ]
            )
            await session.commit()
        refs = await repository.get_instrument_symbol_refs(
            [_INST_USD, _INST_PAPER, _INST_EUR], _NOW
        )
        statements: list[str] = []

        def _capture(
            connection: object,
            cursor: object,
            statement: str,
            parameters: object,
            context: object,
            executemany: bool,
        ) -> None:
            """Capture SQL emitted by the batched range read."""
            statements.append(statement)

        sa_event.listen(repository.engine.sync_engine, "before_cursor_execute", _capture)
        try:
            rows = await repository.get_pnl_timeline_candles(refs, start, end, _NOW)
        finally:
            sa_event.remove(repository.engine.sync_engine, "before_cursor_execute", _capture)
        assert len(statements) == 1
        assert {(row["instrument_public_id"], row["open_at"], row["close"]) for row in rows} == {
            (_INST_USD, start, 100.0),
            (_INST_USD, end, 101.0),
            (_INST_PAPER, start, 100.0),
            (_INST_PAPER, end, 101.0),
            (_INST_EUR, start, 200.0),
        }
        assert [row["open_at"] for row in rows] == sorted(row["open_at"] for row in rows)
        assert all(set(row) == {"instrument_public_id", "open_at", "close"} for row in rows)

    async def test_interval_read_returns_only_the_requested_opens(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """Single minutes and ranges combine across batches, in range-read order."""
        start = _NOW - timedelta(hours=12)
        opens = [start + timedelta(minutes=index) for index in range(602)]
        async with repository.session() as session:
            session.add_all([_candle(_INST_USD, open_at, 100.0) for open_at in opens])
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_USD, _INST_PAPER], _NOW)
        singles = [(open_at, open_at) for open_at in opens[1:402]]
        ranges = [(opens[410], opens[412]), (opens[500], opens[599])]
        rows = await repository.get_pnl_timeline_candles_in(refs, [*ranges, *singles], _NOW)
        expected = [*opens[1:402], *opens[410:413], *opens[500:600]]
        assert [(row["open_at"], row["instrument_public_id"]) for row in rows] == [
            (open_at, instrument)
            for open_at in expected
            for instrument in sorted((_INST_USD, _INST_PAPER))
        ]

    async def test_interval_batches_share_one_snapshot(
        self, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A correction committed between two batches is seen by all of them or none.

        Given: Two bars at 100 and a batch size that needs one statement each.
        When: Another connection commits 200 for both right after the first one.
        Then: The running read keeps both old closes, the next read has both new.
        """
        opens = [_NOW - timedelta(minutes=10), _NOW - timedelta(minutes=5)]
        async with repository.session() as session:
            session.add_all([_candle(_INST_USD, open_at, 100.0) for open_at in opens])
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_USD], _NOW)
        monkeypatch.setattr("snapper.data.repository._PNL_EXACT_MINUTE_BATCH", 1)
        path = repository.engine.url.database
        assert path is not None
        reads: list[str] = []

        def _correct_after_first_read(
            connection: object,
            cursor: object,
            statement: str,
            *details: object,
        ) -> None:
            """Rewrite both bars from a second connection after the first read."""
            if not statement.startswith("SELECT"):
                return
            if not reads:
                with closing(sqlite3.connect(path)) as other, other:
                    other.execute("UPDATE candles SET close = 200.0")
            reads.append(statement)

        intervals = [(open_at, open_at) for open_at in opens]
        sa_event.listen(
            repository.engine.sync_engine, "after_cursor_execute", _correct_after_first_read
        )
        try:
            during = await repository.get_pnl_timeline_candles_in(refs, intervals, _NOW)
        finally:
            sa_event.remove(
                repository.engine.sync_engine, "after_cursor_execute", _correct_after_first_read
            )
        after = await repository.get_pnl_timeline_candles_in(refs, intervals, _NOW)
        assert len(reads) == 2
        assert [row["close"] for row in during] == [100.0, 100.0]
        assert [row["close"] for row in after] == [200.0, 200.0]

    async def test_unsorted_overlapping_intervals_return_each_bar_once(
        self, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The order and overlap of the intervals don't change what is read.

        Given: Three bars and a batch size of one interval.
        When: They are requested by unsorted intervals that overlap.
        Then: Every bar returns once, in time order.
        """
        monkeypatch.setattr("snapper.data.repository._PNL_OPEN_INTERVAL_BATCH", 1)
        opens = [_NOW - timedelta(minutes=age) for age in (30, 20, 10)]
        async with repository.session() as session:
            session.add_all([_candle(_INST_USD, open_at, 100.0) for open_at in opens])
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_USD], _NOW)
        intervals = [(opens[1], opens[2]), (opens[2], opens[2]), (opens[0], opens[1])]
        rows = await repository.get_pnl_timeline_candles_in(refs, intervals, _NOW)
        assert [row["open_at"] for row in rows] == opens

    async def test_many_source_series_are_read_in_bounded_statements(
        self, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Source series are split, so no statement exceeds the parameter limit.

        Given: One bar, two source series and a batch size of one series.
        When: The bars of both series are requested.
        Then: Two statements run and the stored bar returns.
        """
        monkeypatch.setattr("snapper.data.repository._PNL_SOURCE_SERIES_BATCH", 1)
        async with repository.session() as session:
            session.add(_candle(_INST_USD, _NOW - timedelta(minutes=5), 100.0))
            await session.commit()
        (ref,) = await repository.get_instrument_symbol_refs([_INST_USD], _NOW)
        other = ref.copy()
        other["native_symbol"] = "UNKNOWN"
        reads: list[str] = []

        def _count_read(
            connection: object, cursor: object, statement: str, *details: object
        ) -> None:
            """Record every read statement."""
            if statement.startswith("SELECT"):
                reads.append(statement)

        engine = repository.engine.sync_engine
        sa_event.listen(engine, "after_cursor_execute", _count_read)
        try:
            rows = await repository.get_pnl_timeline_candles(
                [other, ref], _NOW - timedelta(minutes=10), _NOW, _NOW
            )
        finally:
            sa_event.remove(engine, "after_cursor_execute", _count_read)
        assert len(reads) == 2
        assert [row["close"] for row in rows] == [100.0]

    async def test_latest_read_finds_one_usable_minute_per_interval(
        self, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Each gap yields its latest minute whose closes agree and are positive.

        Given: A listing and a later withdrawn twin of the same series. In the first gap the newest
            minutes contradict each other, are zero, negative or infinite, and the
            one before them agrees. The second gap is empty, the third has one bar.
        When: The latest bars are read, one gap per statement.
        Then: Only the agreeing minute and the single bar return.
        """
        monkeypatch.setattr("snapper.data.repository._PNL_OPEN_INTERVAL_BATCH", 1)
        twin = "00000000-0000-7000-8000-000000000bff"
        start = _NOW - timedelta(hours=9)
        opens = [start + timedelta(minutes=index) for index in range(100)]
        async with repository.session() as session:
            session.add_all(
                [
                    _instrument(twin, _SPID_USD, "kraken", known_to=_NOW + timedelta(minutes=1)),
                    _candle(_INST_USD, opens[0], 90.0),
                    _candle(_INST_USD, opens[1], 101.0),
                    _candle(twin, opens[1], 101.0),
                    _candle(_INST_USD, opens[2], 0.0),
                    _candle(_INST_USD, opens[3], -5.0),
                    _candle(_INST_USD, opens[4], inf),
                    _candle(_INST_USD, opens[5], 103.0),
                    _candle(twin, opens[5], 104.0),
                    _candle(_INST_USD, opens[6], 105.0, complete=False),
                    _candle(_INST_USD, opens[80], 107.0),
                ]
            )
            await session.commit()
        ref = (await repository.get_instrument_symbol_refs([_INST_PAPER], _NOW))[0]
        gaps = [(opens[0], opens[9]), (opens[20], opens[29]), (opens[70], opens[99])]
        rows = await repository.get_pnl_latest_timeline_candles(ref, gaps, _NOW)
        assert [(row["instrument_public_id"], row["open_at"], row["close"]) for row in rows] == [
            (_INST_PAPER, opens[1], 101.0),
            (_INST_PAPER, opens[1], 101.0),
            (_INST_PAPER, opens[80], 107.0),
        ]
        assert await repository.get_pnl_latest_timeline_candles(ref, [gaps[1]], _NOW) == []
        assert await repository.get_pnl_latest_timeline_candles(ref, [], _NOW) == []

    async def test_interval_read_without_refs_or_intervals_is_empty(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """Nothing to look up, or nowhere to look, returns nothing."""
        refs = await repository.get_instrument_symbol_refs([_INST_USD], _NOW)
        assert await repository.get_pnl_timeline_candles_in([], [(_NOW, _NOW)], _NOW) == []
        assert await repository.get_pnl_timeline_candles_in(refs, [], _NOW) == []

    async def test_returns_candle_version_known_at_as_of(
        self,
        repository: SQLAlchemyRepository,
    ) -> None:
        """A correction learned after the horizon cannot rewrite an as-of mark."""
        open_at = _NOW - timedelta(minutes=1)
        correction_at = _NOW + timedelta(hours=2)
        horizon = _NOW + timedelta(hours=1)
        candle_public_id = "00000000-0000-7000-8000-000000000d01"
        original = _candle(_INST_USD, open_at, 100.0)
        original.public_id = candle_public_id
        original.known_to = correction_at
        corrected = _candle(_INST_USD, open_at, 125.0)
        corrected.public_id = candle_public_id
        corrected.timestamp = correction_at
        corrected.known_to = KNOWN_TO_MAX
        corrected.sequence_id = 2
        async with repository.session() as session:
            session.add_all([original, corrected])
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_USD], horizon)
        rows = await repository.get_pnl_timeline_candles(refs, open_at, open_at, horizon)
        assert [(row["open_at"], row["close"]) for row in rows] == [(open_at, 100.0)]

    async def test_candle_uses_identity_valid_at_its_authoring_time(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """A later quote revision cannot relabel a historical candle close."""
        created_at = _NOW - timedelta(hours=3)
        candle_time = _NOW - timedelta(hours=2)
        revised_at = _NOW - timedelta(hours=1)
        open_at = candle_time - timedelta(minutes=1)
        async with repository.session() as session:
            session.add_all(
                [
                    _symbol(
                        _SPID_REVISED,
                        "EUR-X",
                        "PLN",
                        "forex",
                        created_at,
                        revised_at,
                    ),
                    _symbol(
                        _SPID_REVISED,
                        "EUR-X",
                        "USD",
                        "forex",
                        revised_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "walutomat",
                        timestamp=created_at,
                    ),
                    _candle(
                        _INST_REVISED,
                        open_at,
                        4.2,
                        timestamp=candle_time,
                    ),
                ]
            )
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_REVISED], _NOW)
        pln_ref = next(ref for ref in refs if ref["quote_currency"] == "PLN")
        usd_ref = next(ref for ref in refs if ref["quote_currency"] == "USD")
        historical = await repository.get_pnl_timeline_candles([pln_ref], open_at, open_at, _NOW)
        relabeled = await repository.get_pnl_timeline_candles([usd_ref], open_at, open_at, _NOW)
        assert historical == [
            {
                "instrument_public_id": _INST_REVISED,
                "open_at": open_at,
                "close": 4.2,
            }
        ]
        assert relabeled == []

    async def test_two_source_identities_make_a_minute_unusable_for_carry(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """The read projects every source series, so carried marks must fold its rows.

        Given: A retired and a current instrument identity of one series whose
            candles disagree about the same minute.
        When: The requesting instrument's candles are read through the real query.
        Then: Both rows arrive under one identity and the minute cannot feed a carry.
        """
        old_at = _NOW - timedelta(hours=3)
        retired_at = _NOW - timedelta(hours=2)
        open_at = old_at - timedelta(minutes=30)
        async with repository.session() as session:
            session.add_all(
                [
                    _symbol(_SPID_USD, "BTC-USD", "USD", "crypto", old_at, _NOW),
                    _instrument(
                        _INST_REVISED,
                        _SPID_USD,
                        "kraken",
                        timestamp=old_at,
                        known_to=retired_at,
                    ),
                    _candle(_INST_REVISED, open_at, 100.0, timestamp=old_at),
                    _candle(_INST_USD, open_at, 101.0),
                ]
            )
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_USD], _NOW)
        rows = await repository.get_pnl_timeline_candles([refs[-1]], open_at, open_at, _NOW)
        assert sorted(row["close"] or 0.0 for row in rows) == [100.0, 101.0]
        assert {row["instrument_public_id"] for row in rows} == {_INST_USD}
        assert _usable_mark_closes(rows) == {}

    async def test_fill_reference_interval_does_not_bound_later_same_series_marks(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """Metadata churn after a fill cannot erase later same-series marks."""
        created_at = _NOW - timedelta(hours=3)
        revised_at = _NOW - timedelta(hours=1)
        open_at = _NOW - timedelta(minutes=1)
        async with repository.session() as session:
            session.add_all(
                [
                    _symbol(
                        _SPID_REVISED,
                        "EUR-USD",
                        "USD",
                        "forex",
                        created_at,
                        revised_at,
                    ),
                    _symbol(
                        _SPID_REVISED,
                        "EUR-USD",
                        "USD",
                        "crypto",
                        revised_at,
                    ),
                    _instrument(
                        _INST_REVISED,
                        _SPID_REVISED,
                        "walutomat",
                        timestamp=created_at,
                    ),
                    _candle(_INST_REVISED, open_at, 100.0, timestamp=_NOW),
                ]
            )
            await session.commit()
        refs = await repository.get_instrument_symbol_refs([_INST_REVISED], _NOW)
        fill_ref = next(ref for ref in refs if ref["valid_to"] == revised_at)
        rows = await repository.get_pnl_timeline_candles([fill_ref], open_at, open_at, _NOW)
        assert rows == [
            {
                "instrument_public_id": _INST_REVISED,
                "open_at": open_at,
                "close": 100.0,
            }
        ]


class TestGetFillShardKeysForScope:
    """Cover exact wallet/mode fill-evidence discovery."""

    async def test_filters_exact_scope_event_type_and_duplicates(
        self, repository: SQLAlchemyRepository
    ) -> None:
        """Only distinct fill shards for the requested full scope are returned."""
        async with repository.session() as session:
            session.add_all(
                [
                    _venue_event("shard-b", _WALLET, "live"),
                    _venue_event("shard-a", _WALLET, "live"),
                    _venue_event("shard-b", _WALLET, "live"),
                    _venue_event("paper-shard", _WALLET, "paper"),
                    _venue_event("foreign-shard", _FOREIGN_WALLET, "live"),
                    _venue_event("accepted-shard", _WALLET, "live", "order_accepted"),
                ]
            )
            await session.commit()
        rows = await repository.get_fill_shard_keys_for_scope(_WALLET, "live", _NOW)
        assert rows == ["shard-a", "shard-b"]
