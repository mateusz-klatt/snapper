"""Commit a repaired synthesized bar only while the 1m versions it was derived from are current."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy import update

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import repair_source_versions
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import RepairSourceVersion
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import OPEN
from tests.helpers.candle_repair import seed_instrument

_AUTHOR = datetime(2026, 11, 11, 9, 0, tzinfo=UTC)
"""Author time of the seeded minutes."""

_PRIOR = datetime(2026, 11, 11, 9, 30, tzinfo=UTC)
"""Author time of the synthesized bar that is current before the repair."""

_REPAIRED = datetime(2026, 11, 11, 10, 0, tzinfo=UTC)
"""Author time of the repaired bar."""

_REVISED = datetime(2026, 11, 11, 9, 45, tzinfo=UTC)
"""Author time of a 1m revision that lands between the repair's read and commit."""


def _minute(index: int, *, author: datetime = _AUTHOR, close: float = 1.1) -> CandleUpsertRow:
    """Build one complete native 1m row of the repaired window.

    Args:
        index: Minute offset from the window's opening.
        author: Author time of the row.
        close: Close price.

    Returns:
        The row.
    """
    return {
        "instrument_public_id": BTC,
        "open_at": OPEN + timedelta(minutes=index),
        "timestamp": author,
        "timeframe": "1m",
        "open": 1.0,
        "high": 1.2,
        "low": 0.9,
        "close": close,
        "volume": 2.0,
        "vwap": 1.05,
        "trades": 3,
        "source": "native",
        "complete": True,
        "session_id": "00000000-0000-4000-8000-000000000a01",
        "sequence_id": index + 1,
    }


def _bar(*, author: datetime, close: float) -> CandleUpsertRow:
    """Build the window's complete synthesized 5m bar.

    Args:
        author: Author time of the bar.
        close: Close price.

    Returns:
        The row.
    """
    return {
        "instrument_public_id": BTC,
        "open_at": OPEN,
        "timestamp": author,
        "timeframe": "5m",
        "open": 1.0,
        "high": 1.2,
        "low": 0.9,
        "close": close,
        "volume": 10.0,
        "vwap": 1.05,
        "trades": 15,
        "source": "synthesized",
        "complete": True,
        "session_id": "00000000-0000-4000-8000-000000000a02",
        "sequence_id": 1,
    }


@pytest_asyncio.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a file-backed store with BTC-USD, four of its minutes and a current 5m bar."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'x.db'}")
    await repo.create_all()
    await seed_instrument(repo, BTC, "BTC-USD", None)
    await repo.upsert_candles([_minute(index) for index in range(4)])
    await repo.upsert_historical_synthesized_candles([_bar(author=_PRIOR, close=1.0)])
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def _read_sources(repo: SQLAlchemyRepository) -> frozenset[RepairSourceVersion]:
    """Read the window's minutes as the publisher's repair does.

    Args:
        repo: Repository under test.

    Returns:
        The versions the repair derives from.
    """
    rows = await repo.get_candles(
        "BTC-USD",
        "1m",
        OPEN,
        OPEN + timedelta(minutes=5) - timedelta(microseconds=1),
        "kraken",
        datetime.now(UTC),
        order="asc",
    )
    return repair_source_versions(rows)


async def _current_bars(repo: SQLAlchemyRepository) -> list[tuple[datetime, float, str]]:
    """Read the current 5m bars of the window.

    Args:
        repo: Repository under test.

    Returns:
        Author, close and public ID of each current bar.
    """
    async with repo.session() as session:
        result = await session.execute(
            select(Candle.timestamp, Candle.close, Candle.public_id).where(
                Candle.timeframe == "5m", Candle.known_to == KNOWN_TO_MAX
            )
        )
        return [(author, close, public_id) for author, close, public_id in result.all()]


async def _change_grid(repo: SQLAlchemyRepository, change: str) -> None:
    """Change the window's 1m grid the way a concurrent writer would.

    Args:
        repo: Repository under test.
        change: ``revised`` versions a minute, ``rewritten`` edits one in place
            under its public ID and author time, ``added`` stores a missing
            minute, and ``removed`` closes one without a successor.
    """
    if change == "revised":
        await repo.upsert_candles([_minute(1, author=_REVISED, close=1.15)])
    elif change == "added":
        await repo.upsert_candles([_minute(4)])
    else:
        values = {"close": 1.15} if change == "rewritten" else {"known_to": _REVISED}
        async with repo.session() as session:
            await session.execute(
                update(Candle)
                .where(
                    Candle.timeframe == "1m",
                    Candle.open_at == OPEN + timedelta(minutes=2),
                    Candle.known_to == KNOWN_TO_MAX,
                )
                .values(**values)
            )
            await session.commit()


@pytest.mark.asyncio
async def test_unchanged_sources_commit_the_repaired_bar(
    repository: SQLAlchemyRepository,
) -> None:
    """A repair whose minutes are still current is written.

    Given: The minutes a repair read through the publisher's reader.
    When: Its bar is committed with exactly those versions.
    Then: The commit reports True and the repaired bar is the window's current one.
    """
    sources = await _read_sources(repository)
    assert len(sources) == 4

    committed = await repository.commit_repaired_synthesized_candle(
        _bar(author=_REPAIRED, close=1.1), sources
    )

    assert committed is True
    assert [(author, close) for author, close, _ in await _current_bars(repository)] == [
        (_REPAIRED, 1.1)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["revised", "rewritten", "added", "removed"])
async def test_a_source_minute_changed_after_the_read_refuses_the_commit(
    repository: SQLAlchemyRepository, change: str
) -> None:
    """A repair derived from an older grid never replaces the window's bar.

    Given: A repair that read the window's minutes and a current 5m bar.
    When: A minute is revised, edited in place, added or removed before the commit.
    Then: The commit reports False and the current bar is untouched.
    """
    sources = await _read_sources(repository)
    before = await _current_bars(repository)
    await _change_grid(repository, change)

    committed = await repository.commit_repaired_synthesized_candle(
        _bar(author=_REPAIRED, close=1.1), sources
    )

    assert committed is False
    assert await _current_bars(repository) == before
    assert await _read_sources(repository) != sources
