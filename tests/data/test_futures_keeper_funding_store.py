"""Store readings of a round's funding in SQLite, and in PostgreSQL when it is offered (#1431)."""

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_funding_store import load_round_fundings
from snapper.data.futures_keeper_funding_store import store_round_funding
from snapper.data.models import FuturesKeeperRoundFunding
from snapper.data.repository import SQLAlchemyRepository

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_AT = datetime(2026, 8, 24, 18, 0, 0, 488000, tzinfo=UTC)
_TRADED = (
    RoundExecution(
        "fill-alpha",
        str(uuid7()),
        TradeSideEnum.BUY,
        _AT - timedelta(minutes=30),
        Decimal("0.0003"),
        Decimal("94010.5"),
        Decimal("0.0141"),
    ),
    RoundExecution(
        "fill-beta",
        str(uuid7()),
        TradeSideEnum.SELL,
        _AT + timedelta(minutes=90),
        Decimal("0.0000003"),
        Decimal(94100),
        Decimal("-0.0019"),
    ),
)
_BOOKED = (
    FundingPosting(901, _AT, Decimal("-0.000400000000000001")),
    FundingPosting(907, _AT + timedelta(hours=1), Decimal("0.0000001")),
)


@pytest.fixture(params=["sqlite", _POSTGRESQL])
async def repository(
    request: pytest.FixtureRequest, tmp_path: Path
) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty SQLite file, or the PostgreSQL scratch database."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{(tmp_path / 'funding.db').as_posix()}"
    else:
        parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        url = parsed.render_as_string(hide_password=False)
    created = SQLAlchemyRepository(url)
    if request.param == "sqlite":
        await created.create_all()
    try:
        yield created
    finally:
        async with created.session() as session:
            await session.execute(delete(FuturesKeeperRoundFunding))
            await session.commit()
        await created.engine.dispose()


@pytest.fixture
def reading() -> RoundFunding:
    """Build a partial reading with one booking."""
    return RoundFunding(
        round_public_id=str(uuid7()),
        wallet_public_id=str(uuid7()),
        instrument="BTC-USD-PERP",
        account_digest="a" * 64,
        verdict=FundingVerdict("partial", "round_open", _BOOKED[:1]),
        covered_from=_AT - timedelta(hours=2),
        covered_until=_AT,
        observed_at=_AT + timedelta(minutes=2),
    )


async def _stored(repository: SQLAlchemyRepository, reading: RoundFunding) -> RoundFunding:
    """Read the stored reading of the same round."""
    return (await load_round_fundings(repository, [reading.round_public_id]))[
        reading.round_public_id
    ]


async def test_reading_comes_back_exactly(
    repository: SQLAlchemyRepository, reading: RoundFunding
) -> None:
    """Every booking and execution keeps Kraken's ID, time and exact amounts.

    Given: A complete reading with small amounts, and one that proves no amount.
    When: Both are stored and read back.
    Then: Nothing has changed, and an unknown round has no reading.
    """
    complete = replace(reading, verdict=FundingVerdict("complete", "", _BOOKED, _TRADED))
    unknown = replace(
        reading,
        round_public_id=str(uuid7()),
        verdict=FundingVerdict("unassigned", "foreign_trade"),
    )

    assert await store_round_funding(repository, complete, None)
    assert await store_round_funding(repository, unknown, None)

    wanted = [complete.round_public_id, unknown.round_public_id, str(uuid7())]
    assert await load_round_fundings(repository, wanted) == {
        complete.round_public_id: complete,
        unknown.round_public_id: unknown,
    }
    assert await load_round_fundings(repository, []) == {}


def _later(reading: RoundFunding, minutes: int, verdict: FundingVerdict) -> RoundFunding:
    """Build a later reading of the same round."""
    observed_at = reading.observed_at + timedelta(minutes=minutes)
    return replace(reading, verdict=verdict, covered_until=observed_at, observed_at=observed_at)


async def test_reading_replaces_only_the_one_that_it_was_compared_with(
    repository: SQLAlchemyRepository, reading: RoundFunding
) -> None:
    """A reading that somebody else has stored in the meantime was compared with nothing.

    Given: A stored partial reading.
    When: A reading comes that knows of no stored one, then one that was compared with it, and
        then one that was compared with it as well, but is later.
    Then: Only the second one is stored, so the booking that it added can't get lost.
    """
    assert await store_round_funding(repository, reading, None)
    unaware = _later(reading, 60, FundingVerdict("partial", "round_open", ()))
    second = _later(reading, 61, FundingVerdict("partial", "hour_open", _BOOKED))
    third = _later(reading, 62, FundingVerdict("partial", "round_open", _BOOKED[:1]))

    assert not await store_round_funding(repository, unaware, None)
    assert await _stored(repository, reading) == reading

    assert await store_round_funding(repository, second, reading)
    assert not await store_round_funding(repository, third, reading)
    assert await _stored(repository, reading) == second


@pytest.mark.parametrize("is_first", [True, False])
async def test_only_one_of_two_writers_wins(
    repository: SQLAlchemyRepository, reading: RoundFunding, is_first: bool
) -> None:
    """Two executors can overlap during a restart and write at the same moment.

    Given: A round without a stored reading, or with one that both executors have read.
    When: Both store their own reading at once.
    Then: One of them is told that it lost, and the row is the one of the winner.
    """
    if not is_first:
        assert await store_round_funding(repository, reading, None)
    earlier = None if is_first else reading
    writers = [
        _later(reading, minute, FundingVerdict("partial", "round_open", _BOOKED[:count]))
        for minute, count in ((1, 1), (2, 2))
    ]

    results = await asyncio.gather(
        *(store_round_funding(repository, writer, earlier) for writer in writers)
    )

    assert sorted(results) == [False, True]
    assert await _stored(repository, reading) == writers[results.index(True)]


async def test_complete_reading_is_final(
    repository: SQLAlchemyRepository, reading: RoundFunding
) -> None:
    """Nothing can follow after a complete reading.

    Given: A complete reading.
    When: A later one follows that was compared with it, whatever it says.
    Then: The complete one stays.
    """
    complete = replace(reading, verdict=FundingVerdict("complete", "", _BOOKED))
    assert await store_round_funding(repository, complete, None)

    for verdict in (FundingVerdict("partial", "balance_gap", ()), FundingVerdict("unassigned")):
        assert not await store_round_funding(repository, _later(complete, 1440, verdict), complete)

    assert await _stored(repository, reading) == complete


def _posting(**values: object) -> dict[str, object]:
    """Build the only booking of the stored reading as its row holds it."""
    stored = {"id": 901, "booked_at": _AT.isoformat(), "amount_usd": "-0.000400000000000001"}
    return stored | values


def _execution(**values: object) -> dict[str, object]:
    """Build an execution as a row holds it."""
    stored = {
        "id": "fill-alpha",
        "order_id": str(uuid7()),
        "side": "buy",
        "executed_at": _AT.isoformat(),
        "size": "0.0003",
        "price_usd": "94010.5",
        "fee_usd": "0.0141",
    }
    return stored | values


@pytest.mark.parametrize(
    ("damage", "error"),
    [
        ({"postings": [{"id": 1}]}, "KeyError"),
        ({"postings": [_posting(booked_at="noon")]}, "ValueError"),
        ({"postings": [_posting(booked_at="2026-08-24T18:00:00")]}, "ValueError"),
        ({"postings": [_posting(amount_usd="much")]}, "InvalidOperation"),
        ({"postings": [_posting(amount_usd="sNaN")]}, "ValueError"),
        ({"postings": [_posting(amount_usd="NaN")]}, "ValueError"),
        ({"postings": [_posting(amount_usd="Infinity")]}, "ValueError"),
        ({"postings": [_posting(amount_usd="9E+999999")] * 2}, "Overflow"),
        ({"postings": [_posting(amount_usd="-0.0005")]}, "ValueError"),
        ({"postings": None}, "ValueError"),
        ({"funding_usd": "sNaN"}, "ValueError"),
        ({"funding_usd": None}, "ValueError"),
        ({"executions": [None]}, "TypeError"),
        ({"executions": [_execution(executed_at="2026-08-24T18:00:00")]}, "ValueError"),
        ({"executions": [_execution(size="NaN")]}, "ValueError"),
        ({"executions": [_execution(price_usd="Infinity")]}, "ValueError"),
        ({"executions": [_execution(fee_usd="sNaN")]}, "ValueError"),
    ],
)
async def test_damaged_row_counts_as_missing(
    repository: SQLAlchemyRepository,
    reading: RoundFunding,
    damage: dict[str, object],
    error: str,
) -> None:
    """One row that can't be read may not hide the readings of all the other rounds.

    Given: Two stored readings, one of which has got a booking or an execution without its
        values, with values that are none or that nobody can add up, with a time that has no
        zone, or with a sum that isn't the one of its bookings.
    When: Both are loaded.
    Then: Only the other one comes back, and the log names the damaged one.
    """
    damaged = replace(reading, round_public_id=str(uuid7()))
    for stored in (reading, damaged):
        assert await store_round_funding(repository, stored, None)
    model = FuturesKeeperRoundFunding
    async with repository.session() as session:
        await session.execute(
            update(model).where(model.round_public_id == damaged.round_public_id).values(**damage)
        )
        await session.commit()
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(message.record["message"]), level="WARNING")
    try:
        found = await load_round_fundings(
            repository, [reading.round_public_id, damaged.round_public_id]
        )
    finally:
        logger.remove(sink)

    assert found == {reading.round_public_id: reading}
    assert messages == [f"Futures funding: row {damaged.round_public_id} is damaged: {error}"]


@pytest.mark.parametrize(
    "values",
    [
        {"status": "final"},
        {"status": "complete", "funding_usd": None},
        {"status": "unassigned", "funding_usd": "0.1"},
    ],
)
async def test_database_refuses_an_amount_that_contradicts_the_status(
    repository: SQLAlchemyRepository, reading: RoundFunding, values: dict[str, str | None]
) -> None:
    """A complete reading has an amount, and an unassigned one has none.

    Given: A row that says something else, or has an unknown status.
    When: It is written without the store.
    Then: The database refuses it.
    """
    row: dict[str, object] = {
        "round_public_id": reading.round_public_id,
        "wallet_public_id": reading.wallet_public_id,
        "instrument": reading.instrument,
        "account_digest": reading.account_digest,
        "reason": "",
        "covered_from": reading.covered_from,
        "covered_until": reading.covered_until,
        "observed_at": reading.observed_at,
    }
    async with repository.session() as session:
        with pytest.raises(IntegrityError):
            await session.execute(insert(FuturesKeeperRoundFunding).values(**row, **values))
