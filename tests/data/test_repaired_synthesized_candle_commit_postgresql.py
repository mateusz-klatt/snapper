"""Opt-in PostgreSQL witnesses that a stale candle repair cannot replace a newer rebuild.

Select PostgreSQL with ``PNL_TEST_POSTGRES_URL`` pointing at a migrated scratch
database. Each test clones the candle and catalog tables into a private schema.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from snapper.data.candle_instrument_locks import candle_fence_sql
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import SQLAlchemyRepository
from tests.data.test_repaired_synthesized_candle_commit import _PRIOR
from tests.data.test_repaired_synthesized_candle_commit import _REPAIRED
from tests.data.test_repaired_synthesized_candle_commit import _REVISED
from tests.data.test_repaired_synthesized_candle_commit import _bar
from tests.data.test_repaired_synthesized_candle_commit import _current_bars
from tests.data.test_repaired_synthesized_candle_commit import _minute
from tests.data.test_repaired_synthesized_candle_commit import _read_sources
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import seed_instrument

_MODELS = (Candle, Instrument, Symbol, SymbolAlias)
_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()


def _configured_backend_name() -> str:
    """Return the configured backend, if the test database URL is valid."""
    try:
        return make_url(_POSTGRES_URL).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a migrated scratch database",
)


@pytest.fixture
async def postgres_repo() -> AsyncIterator[tuple[SQLAlchemyRepository, str]]:
    """Clone the migrated candle and catalog tables and seed one window's four minutes."""
    schema = f"repair_fence_test_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(
        url.render_as_string(hide_password=False), application_name=schema
    )
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            for model in _MODELS:
                name = model.__tablename__
                await connection.execute(
                    text(f"CREATE TABLE {schema}.{name} (LIKE public.{name} INCLUDING ALL)")
                )
        await seed_instrument(repository, BTC, "BTC-USD", None)
        await repository.upsert_candles([_minute(index) for index in range(4)])
        await repository.upsert_historical_synthesized_candles([_bar(author=_PRIOR, close=1.0)])
        yield repository, schema
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


async def _wait_for_candle_fence(repository: SQLAlchemyRepository, application_name: str) -> None:
    """Witness a contender blocked on the candle writer fence.

    Args:
        repository: Repository used to observe the server.
        application_name: Connection name of the contender's engine.
    """
    statement = text(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = :name "
        "AND wait_event_type = 'Lock' AND wait_event = 'advisory')"
    )
    async with asyncio.timeout(5):
        while True:
            async with repository.session() as observer:
                if await observer.scalar(statement, {"name": application_name}):
                    return
            await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_a_stale_repair_cannot_replace_a_bar_rebuilt_from_a_revised_minute(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """The later of two repairs wins even when the stale one commits last.

    Given: Repair A has read the window's minutes in its own session.
    When: Repair B revises one minute, rebuilds from it and commits, and then A
        commits the bar it derived from the old minutes.
    Then: B's commit reports True, A's reports False, and B's bar stays current.
    """
    repository, _schema = postgres_repo
    stale = await _read_sources(repository)
    await repository.upsert_candles([_minute(1, author=_REVISED, close=1.15)])
    fresh = await _read_sources(repository)
    assert fresh != stale

    assert await repository.commit_repaired_synthesized_candle(
        _bar(author=_REPAIRED, close=1.15), fresh
    )
    rebuilt = await _current_bars(repository)
    assert (
        await repository.commit_repaired_synthesized_candle(
            _bar(author=_REPAIRED + timedelta(minutes=1), close=1.1), stale
        )
        is False
    )

    assert [(author, close) for author, close, _ in rebuilt] == [(_REPAIRED, 1.15)]
    assert await _current_bars(repository) == rebuilt


@pytest.mark.asyncio
async def test_a_repair_waiting_on_the_fence_rechecks_after_the_revision_commits(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """The recheck runs after the fence is granted, not before it.

    Given: Repair A has read the window's minutes and a second session holds the
        candle writer fence.
    When: A's commit waits on that fence while the holder revises one minute and
        commits.
    Then: A sees the revision once it is granted the fence, reports False and
        leaves the current bar untouched.
    """
    repository, schema = postgres_repo
    stale = await _read_sources(repository)
    before = await _current_bars(repository)
    async with repository.session() as holder:
        for statement in candle_fence_sql((BTC,), exclusive=True):
            await holder.execute(text(statement))
        attempt = asyncio.create_task(
            repository.commit_repaired_synthesized_candle(_bar(author=_REPAIRED, close=1.1), stale)
        )
        await _wait_for_candle_fence(repository, schema)
        await repository.upsert_candles([_minute(1, author=_REVISED, close=1.15)], session=holder)
        await holder.commit()

    assert await attempt is False
    assert await _current_bars(repository) == before
