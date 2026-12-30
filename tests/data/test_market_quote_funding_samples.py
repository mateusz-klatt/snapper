"""Verify paired quote storage, conflict handling and the minute sample migration."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from typing import cast
from unittest.mock import Mock

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Table
from sqlalchemy import create_engine
from sqlalchemy import inspect
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from snapper.data import market_quote_funding_samples
from snapper.data.market_quote_funding_samples import QuoteFundingSample
from snapper.data.market_quote_funding_samples import _sample_upsert
from snapper.data.market_quote_funding_samples import prune_quote_funding_samples
from snapper.data.market_quote_funding_samples import write_quote_funding_samples
from snapper.data.models import MarketQuoteFundingSample
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository

_TABLE = cast(Table, MarketQuoteFundingSample.__table__)
_MINUTE = datetime(2026, 12, 30, 2, 1, tzinfo=UTC)
_SPOT_RECEIVED_AT = _MINUTE + timedelta(seconds=5)
_PERP_RECEIVED_AT = _MINUTE + timedelta(seconds=22)
_SPOT = QuoteFundingSample(
    asset="BTC",
    minute_at=_MINUTE,
    is_perpetual=False,
    received_at=_SPOT_RECEIVED_AT,
    venue_at=None,
    bid=89_000.0,
    bid_size=0.1,
    ask=None,
    ask_size=None,
)
_PERP = QuoteFundingSample(
    asset="BTC",
    minute_at=_MINUTE,
    is_perpetual=True,
    received_at=_PERP_RECEIVED_AT,
    venue_at=_MINUTE + timedelta(seconds=21),
    bid=89_005.0,
    bid_size=12.0,
    ask=89_006.0,
    ask_size=10.0,
    predicted_relative_funding=0.0,
    next_funding_at=_MINUTE.replace(hour=3, minute=0),
    funding_received_at=_MINUTE + timedelta(seconds=23),
    funding_venue_at=_MINUTE + timedelta(seconds=20),
)


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Build the minute table on an isolated SQLite file.

    Args:
        tmp_path: Per-test directory.

    Yields:
        The repository that owns the test database.
    """
    repo = SQLAlchemyRepository(
        f"sqlite+aiosqlite:///{tmp_path / 'quote-samples.db'}", caller_disposes=True
    )
    try:
        async with repo.engine.begin() as connection:
            await connection.run_sync(_TABLE.create)
        yield repo
    finally:
        await repo.engine.dispose()


async def _only_sample(repository: Repository) -> MarketQuoteFundingSample:
    """Load the only paired record from the disposable test database.

    Args:
        repository: Async repository containing one expected row.

    Returns:
        The persisted minute record.
    """
    async with repository.session() as session:
        return (await session.scalars(select(MarketQuoteFundingSample))).one()


@pytest.mark.parametrize(("first", "second"), [(_SPOT, _PERP), (_PERP, _SPOT)])
async def test_independent_legs_preserve_missing_values(
    repository: SQLAlchemyRepository, first: QuoteFundingSample, second: QuoteFundingSample
) -> None:
    """Preserve both books and their missing fields.

    Given either the Spot or the perpetual observation arrives first,
    When both legs are persisted under one minute key,
    Then the partial row becomes paired without fabricating missing values.
    """
    await write_quote_funding_samples(repository, [first])
    partial = await _only_sample(repository)
    assert (partial.spot_received_at, partial.perp_received_at) == (
        (None, first.received_at) if first.is_perpetual else (first.received_at, None)
    )
    await write_quote_funding_samples(repository, [second])
    paired = await _only_sample(repository)
    assert paired.minute_at == _MINUTE
    assert paired.asset == "BTC"
    assert paired.spot_received_at == _SPOT.received_at
    assert paired.spot_venue_at is None
    assert paired.spot_bid == _SPOT.bid
    assert paired.spot_bid_size == _SPOT.bid_size
    assert paired.spot_ask is None
    assert paired.spot_ask_size is None
    assert paired.perp_received_at == _PERP.received_at
    assert paired.perp_venue_at == _PERP.venue_at
    assert paired.perp_bid == _PERP.bid
    assert paired.perp_bid_size == _PERP.bid_size
    assert paired.perp_ask == _PERP.ask
    assert paired.perp_ask_size == _PERP.ask_size
    assert paired.funding_received_at == _PERP.funding_received_at
    assert paired.funding_venue_at == _PERP.funding_venue_at
    assert paired.predicted_relative_funding == 0.0
    assert paired.next_funding_at == _PERP.next_funding_at


async def test_stale_and_duplicate_delivery_cannot_overwrite_newer_leg(
    repository: SQLAlchemyRepository,
) -> None:
    """Ignore old and equal-time deliveries.

    Given both feeds have written their minute observations concurrently,
    When newer, stale and equal-time records arrive for the same leg,
    Then only newer clocks update their respective observation groups.
    """
    await asyncio.gather(
        write_quote_funding_samples(repository, [_PERP]),
        write_quote_funding_samples(repository, [_SPOT]),
    )
    fresh_spot = replace(
        _SPOT,
        received_at=_SPOT_RECEIVED_AT + timedelta(seconds=17),
        bid=88_765.0,
    )
    await write_quote_funding_samples(
        repository, [fresh_spot, _SPOT, replace(fresh_spot, bid=88_123.0)]
    )
    row = await _only_sample(repository)
    assert row.spot_bid == fresh_spot.bid
    assert row.spot_received_at == fresh_spot.received_at
    assert row.perp_bid == _PERP.bid
    assert row.predicted_relative_funding == _PERP.predicted_relative_funding

    fresh_perp = replace(
        _PERP,
        received_at=_PERP_RECEIVED_AT + timedelta(seconds=15),
        predicted_relative_funding=-0.0001,
        next_funding_at=None,
        funding_received_at=_MINUTE + timedelta(seconds=38),
        funding_venue_at=_MINUTE + timedelta(seconds=37),
    )
    await write_quote_funding_samples(repository, [fresh_perp, _PERP])
    updated = await _only_sample(repository)
    assert updated.spot_bid == fresh_spot.bid
    assert updated.predicted_relative_funding == fresh_perp.predicted_relative_funding
    assert updated.next_funding_at is None


async def test_funding_only_and_quote_only_frames_update_separately(
    repository: SQLAlchemyRepository,
) -> None:
    """Merge forecast-only and quote-only observations.

    Given a funding forecast was received without book data,
    When fresh book data and mixed-age observations subsequently arrive,
    Then the book and the funding fields follow their own clocks.
    """
    forecast = replace(
        _PERP,
        received_at=None,
        venue_at=None,
        bid=None,
        bid_size=None,
        ask=None,
        ask_size=None,
        predicted_relative_funding=-0.0003,
    )
    await write_quote_funding_samples(repository, [forecast])
    partial = await _only_sample(repository)
    assert partial.spot_received_at is None
    assert partial.perp_received_at is None
    assert partial.perp_bid is None
    assert partial.predicted_relative_funding == forecast.predicted_relative_funding

    book = replace(_PERP, funding_received_at=None, funding_venue_at=None)
    await write_quote_funding_samples(repository, [book])
    paired = await _only_sample(repository)
    assert paired.perp_received_at == book.received_at
    assert paired.perp_bid == book.bid
    assert paired.predicted_relative_funding == forecast.predicted_relative_funding

    older_book_and_newer_forecast = replace(
        _PERP,
        received_at=_MINUTE + timedelta(seconds=1),
        bid=88_000.0,
        funding_received_at=_MINUTE + timedelta(seconds=44),
        funding_venue_at=_MINUTE + timedelta(seconds=43),
        predicted_relative_funding=0.0002,
    )
    await write_quote_funding_samples(repository, [older_book_and_newer_forecast])
    final = await _only_sample(repository)
    assert final.perp_received_at == book.received_at
    assert final.perp_bid == book.bid
    assert final.funding_received_at == older_book_and_newer_forecast.funding_received_at
    assert final.funding_venue_at == older_book_and_newer_forecast.funding_venue_at
    assert final.predicted_relative_funding == 0.0002


def _sample_clock(seconds: int | None) -> datetime | None:
    """Build a test clock in the current minute with an optional venue value.

    Args:
        seconds: Offset from the minute or None for a missing exchange clock.

    Returns:
        The timestamp or None.
    """
    return None if seconds is None else _MINUTE + timedelta(seconds=seconds)


@pytest.mark.parametrize(
    ("stored", "incoming", "replaces"),
    [
        pytest.param((18, 30), (17, 40), False, id="older-venue-later-receipt"),
        pytest.param((18, 30), (None, 40), False, id="missing-clock-cannot-replace-known"),
        pytest.param((None, 40), (18, 30), True, id="known-clock-wins-with-earlier-receipt"),
        pytest.param((18, 40), (19, 30), True, id="newer-venue-wins-with-earlier-receipt"),
        pytest.param((18, 30), (18, 40), True, id="receipt-breaks-known-venue-tie"),
        pytest.param((18, 30), (18, 30), False, id="exact-clock-repeat"),
        pytest.param((None, 30), (None, 40), True, id="receipt-breaks-unknown-venue-tie"),
        pytest.param((None, 40), (None, 30), False, id="older-receipt-without-venue-loses"),
    ],
)
async def test_native_clock_orders_durable_updates_independently_for_each_group(
    repository: SQLAlchemyRepository,
    stored: tuple[int | None, int],
    incoming: tuple[int | None, int],
    replaces: bool,
) -> None:
    """Apply the same native-clock priority to both books and the forecast.

    Given stored Spot book, perpetual book and forecast observations,
    When the same minute receives another observation with different clock evidence,
    Then the accepted payload and clocks for each group follow the sampler's ordering.
    """
    stored_venue, incoming_venue = _sample_clock(stored[0]), _sample_clock(incoming[0])
    stored_at = _MINUTE + timedelta(seconds=stored[1])
    incoming_at = _MINUTE + timedelta(seconds=incoming[1])
    spot = replace(_SPOT, venue_at=stored_venue, received_at=stored_at)
    perp = replace(
        _PERP,
        venue_at=stored_venue,
        received_at=stored_at,
        funding_venue_at=stored_venue,
        funding_received_at=stored_at,
    )
    await write_quote_funding_samples(repository, [spot, perp])
    await write_quote_funding_samples(
        repository,
        [
            replace(spot, bid=100.0, venue_at=incoming_venue, received_at=incoming_at),
            replace(
                perp,
                bid=200.0,
                venue_at=incoming_venue,
                received_at=incoming_at,
                funding_venue_at=incoming_venue,
                funding_received_at=incoming_at,
                predicted_relative_funding=-0.004,
            ),
        ],
    )
    row = await _only_sample(repository)
    chosen_venue, chosen_receipt = (
        (incoming_venue, incoming_at) if replaces else (stored_venue, stored_at)
    )
    assert row.spot_venue_at == row.perp_venue_at == row.funding_venue_at == chosen_venue
    assert row.spot_received_at == row.perp_received_at == row.funding_received_at == chosen_receipt
    assert row.spot_bid == (100.0 if replaces else spot.bid)
    assert row.perp_bid == (200.0 if replaces else perp.bid)
    assert row.predicted_relative_funding == (
        -0.004 if replaces else perp.predicted_relative_funding
    )


async def test_retention_excludes_cutoff_and_empty_batches_skip_the_database(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the cutoff minute and skip empty writes.

    Given an empty input or a cutoff and two minutes around it,
    When writing the empty batch and pruning the sampled data,
    Then there is no empty write session and the cutoff minute remains.
    """
    empty_repo = Mock(spec=Repository)
    await write_quote_funding_samples(empty_repo, [])
    empty_repo.session.assert_not_called()

    earlier = replace(
        _PERP,
        minute_at=_MINUTE - timedelta(minutes=1),
        received_at=_PERP_RECEIVED_AT - timedelta(minutes=1),
    )
    current = replace(_PERP, asset="ETH")
    await write_quote_funding_samples(repository, [current, earlier])
    await prune_quote_funding_samples(repository, _MINUTE)
    kept = await _only_sample(repository)
    assert kept.minute_at == _MINUTE
    assert kept.asset == "ETH"


async def test_retention_deletes_one_index_ordered_batch(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prune the oldest keys before the cutoff in a bounded batch.

    Given several expired minutes and a small batch limit,
    When a single pruning pass runs,
    Then the oldest keys are removed and remaining expired minutes wait for the next pass.
    """
    monkeypatch.setattr(market_quote_funding_samples, "_PRUNE_BATCH_SIZE", 2)
    recent = replace(_PERP, minute_at=_MINUTE - timedelta(minutes=1))
    oldest = replace(_PERP, minute_at=_MINUTE - timedelta(minutes=3))
    one_before = replace(_PERP, minute_at=_MINUTE - timedelta(minutes=2))
    await write_quote_funding_samples(repository, [recent, oldest, one_before, _PERP])
    await prune_quote_funding_samples(repository, _MINUTE)

    async with repository.session() as session:
        remaining = (
            await session.scalars(
                select(MarketQuoteFundingSample.minute_at).order_by(
                    MarketQuoteFundingSample.minute_at
                )
            )
        ).all()
    assert remaining == [recent.minute_at, _MINUTE]


def test_postgresql_upsert_is_guarded_and_updates_only_the_perpetual_leg() -> None:
    """Compile PostgreSQL-specific statements.

    Given independent book and forecast writes compiled for PostgreSQL,
    When inspecting their upserts and the table declaration,
    Then each statement updates one group and stores timestamps with timezone.
    """
    sql = str(_sample_upsert("postgresql", _PERP).compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (minute_at, asset)" in sql
    assert "perp_venue_at IS NOT NULL" in sql
    assert "coalesce(excluded.perp_venue_at, excluded.perp_received_at)" in sql
    assert "perp_received_at) < (excluded.perp_venue_at IS NOT NULL" in sql
    assert "spot_received_at" not in sql
    assert "spot_bid" not in sql
    assert "predicted_relative_funding" not in sql
    funding_stmt = _sample_upsert("postgresql", _PERP, funding=True)
    funding_sql = str(funding_stmt.compile(dialect=postgresql.dialect()))
    assert "predicted_relative_funding = excluded.predicted_relative_funding" in funding_sql
    assert "coalesce(excluded.funding_venue_at, excluded.funding_received_at)" in funding_sql
    assert "perp_received_at" not in funding_sql
    assert "spot_received_at" not in funding_sql
    ddl = str(CreateTable(_TABLE).compile(dialect=postgresql.dialect()))
    assert "TIMESTAMP WITH TIME ZONE" in ddl


def test_migration_creates_and_drops_the_model_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Check the reversible SQLite table migration.

    Given a disposable SQLite database,
    When upgrading and downgrading the quote migration,
    Then its columns, constraints and key match the model and downgrade drops it.
    """
    migration = import_module("snapper.data.migrations.versions.0099_market_quote_funding_samples")
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
            migration.upgrade()
            columns = inspect(connection).get_columns(_TABLE.name)
            assert [(col["name"], col["nullable"], str(col["type"])) for col in columns] == [
                (col.name, col.nullable, col.type.compile(dialect=connection.dialect))
                for col in _TABLE.columns
            ]
            primary = inspect(connection).get_pk_constraint(_TABLE.name)
            assert primary["constrained_columns"] == ["minute_at", "asset"]
            assert {
                check["name"] for check in inspect(connection).get_check_constraints(_TABLE.name)
            } == {"ck_market_quote_funding_asset", "ck_market_quote_funding_has_observation"}
            migration.downgrade()
            assert not inspect(connection).has_table(_TABLE.name)
    finally:
        engine.dispose()
