"""Tests for the live venue that a paper instrument takes its prices from."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest
import pytest_asyncio
from loguru import logger

from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.paper_source_venue import missing_paper_source
from snapper.data.repository import SQLAlchemyRepository

_SYMBOL = "symbol-btc-perp"
_START = datetime(2026, 12, 1, tzinfo=UTC)


@pytest_asyncio.fixture
async def repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty catalog with one symbol."""
    repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        await repository.create_all()
        async with repository.session() as session:
            session.add(
                Symbol(
                    public_id=_SYMBOL,
                    native_symbol="BTC-USD-PERP",
                    base="BTC",
                    quote="USD",
                    created_at=_START,
                    timestamp=_START,
                    session_id="test",
                    sequence_id=1,
                )
            )
            await session.commit()
        yield repository
    finally:
        await repository.engine.dispose()


async def _list_on(
    repo: SQLAlchemyRepository, *venues: str, source: str | None = None, retired: bool = False
) -> None:
    """List the symbol on venues, with ``source`` on paper, optionally in a closed revision."""
    async with repo.session() as session:
        for venue in venues:
            row = Instrument(
                public_id=f"{venue}-btc-perp",
                symbol_public_id=_SYMBOL,
                exchange=venue,
                source_exchange=source if venue == "paper" else None,
                timestamp=_START,
                session_id="test",
                sequence_id=1,
            )
            if retired:
                row.known_to = _START + timedelta(days=1)
            session.add(row)
        await session.commit()


@pytest.mark.parametrize(
    ("venues", "expected", "warnings"),
    [
        (("kraken_futures",), "kraken_futures", 0),
        (("paper", "kraken_futures"), "kraken_futures", 0),
        (("polygon", "kraken"), "kraken", 0),
        (("polygon", "walutomat"), "walutomat", 0),
        (("kraken_futures", "walutomat"), None, 1),
        (("polygon",), None, 1),
        (("paper",), None, 1),
        ((), None, 1),
    ],
)
async def test_missing_source_is_the_only_possible_venue(
    repo: SQLAlchemyRepository,
    caplog: pytest.LogCaptureFixture,
    venues: tuple[str, ...],
    expected: str | None,
    warnings: int,
) -> None:
    """Name Kraken Spot or the only live venue, and never guess between others.

    Given: A symbol without a recorded paper source, listed on several venues or none,
    When: Its missing source is looked up,
    Then: Only a clear answer is returned, and a missing one is logged.
    """
    await _list_on(repo, *venues)
    sink = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        assert await missing_paper_source(repo, _SYMBOL) == expected
    finally:
        logger.remove(sink)
    assert sum("gets no source venue" in record.message for record in caplog.records) == warnings


async def test_recorded_source_is_kept(repo: SQLAlchemyRepository) -> None:
    """A source that somebody recorded wins over Kraken Spot.

    Given: A paper instrument bound to Polygon, while Kraken Spot lists the symbol too,
    When: The missing source is looked up,
    Then: There is nothing to add.
    """
    await _list_on(repo, "paper", source="polygon")
    await _list_on(repo, "kraken", "polygon")
    assert await missing_paper_source(repo, _SYMBOL) is None


async def test_retired_listing_is_not_a_source(repo: SQLAlchemyRepository) -> None:
    """A venue that no longer lists the symbol doesn't count.

    Given: Kraken Spot retired the symbol and Kraken Futures still lists it,
    When: The missing source is looked up,
    Then: It is Kraken Futures.
    """
    await _list_on(repo, "kraken", retired=True)
    await _list_on(repo, "kraken_futures")
    assert await missing_paper_source(repo, _SYMBOL) == "kraken_futures"


async def test_recorded_source_gives_a_paper_perpetual_its_marks(
    repo: SQLAlchemyRepository,
) -> None:
    """The P&L of a paper perpetual reads the futures candles.

    Given: A perpetual that only Kraken Futures lists, with a one-minute candle there,
    When: Its paper instrument is created with the missing source,
    Then: The candle's close is the paper instrument's mark.
    """
    await _list_on(repo, "kraken_futures")
    source = await missing_paper_source(repo, _SYMBOL)
    _, paper_id = await repo.ensure_instrument(_SYMBOL, "paper", "test", 1, _START, source)
    opened = _START + timedelta(hours=1)
    async with repo.session() as session:
        session.add(
            Candle(
                instrument_public_id="kraken_futures-btc-perp",
                timeframe="1m",
                open_at=opened,
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                volume=1.0,
                complete=True,
                timestamp=opened + timedelta(minutes=1),
                session_id="test",
                sequence_id=1,
            )
        )
        await session.commit()
    now = opened + timedelta(minutes=5)
    refs = await repo.get_instrument_symbol_refs([paper_id], now)
    marks = await repo.get_pnl_timeline_candles(refs, opened, opened, now)
    assert [(mark["instrument_public_id"], mark["close"]) for mark in marks] == [(paper_id, 100.5)]
