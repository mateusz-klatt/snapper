"""Verify the store of the futures target keeper on SQLite and PostgreSQL.

The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch database at the
current migration head. Every test has its own wallet and removes its rows.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from uuid import uuid7
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import first_keeper_pnl_gap
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.futures_target_keeper_store import load_wallet_records
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import FuturesKeeperRecord
from snapper.data.repository import SQLAlchemyRepository

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_DAY = date(2026, 12, 16)
_OPENED = datetime(2026, 12, 16, 9, 3, 0, 123456, ZoneInfo("Europe/Berlin"))


@dataclass(frozen=True, slots=True)
class _Database:
    """Two processes with the same database, and a scope that only this test uses."""

    first: SQLAlchemyRepository
    second: SQLAlchemyRepository
    scope: KeeperScope


@pytest.fixture(params=["sqlite", _POSTGRESQL])
async def database(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[_Database]:
    """Provide an empty SQLite file, or the PostgreSQL scratch database."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{(tmp_path / 'keeper.db').as_posix()}"
    else:
        parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        url = parsed.render_as_string(hide_password=False)
    first, second = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    if request.param == "sqlite":
        await first.create_all()
    scope = KeeperScope(str(uuid7()), "live", "ETH-USD-PERP")
    try:
        yield _Database(first, second, scope)
    finally:
        async with first.session() as session:
            await session.execute(
                delete(FuturesKeeperRecord).where(
                    FuturesKeeperRecord.wallet_public_id == scope.wallet_public_id
                )
            )
            await session.commit()
        await first.engine.dispose()
        await second.engine.dispose()


def _sent(scope: KeeperScope) -> KeeperRecord:
    """Return the record of an opening order."""
    return KeeperRecord(
        KeeperOrder(scope, _DAY, 0, "open", 1),
        SENT,
        TradeSideEnum.SELL,
        Decimal("0.015"),
        _OPENED,
        Decimal("1600.10"),
        reason="because of a test",
        ends_at=_OPENED + timedelta(hours=6),
    )


@pytest.mark.parametrize(
    ("schema", "table"),
    [
        (None, "futures_keeper_records"),
        ('Keeper"Tenant', '"Keeper""Tenant".futures_keeper_records'),
    ],
)
async def test_postgresql_journal_write_takes_nowait_lock_before_insert(
    schema: str | None, table: str
) -> None:
    """Exercise the ordinary PostgreSQL journal write without opening a connection.

    Given: A PostgreSQL session with a default or explicitly quoted schema.
    When: An ordinary keeper record is stored.
    Then: The row-exclusive lock precedes the insert and the commit follows both.
    """
    session = AsyncMock(spec=AsyncSession)
    dialect = postgresql.dialect()
    session.get_bind.return_value.dialect = dialect
    connection = Mock(spec=Connection, dialect=dialect)
    connection.schema_for_object.return_value = schema
    session.connection.return_value.sync_connection = connection
    session.scalars.return_value = Mock(all=Mock(return_value=[SENT]))
    repository = Mock(spec=SQLAlchemyRepository, session=MagicMock())
    repository.session.return_value.__aenter__.return_value = session
    record = _sent(KeeperScope(str(uuid7()), "live", "ETH-USD-PERP"))

    assert await store_records(repository, [record]) == 1

    calls = [call for call in session.method_calls if call[0] in {"execute", "scalars", "commit"}]
    assert [call[0] for call in calls] == ["execute", "scalars", "commit"]
    lock, insert, commit = calls
    assert str(lock.args[0]) == f"LOCK TABLE {table} IN ROW EXCLUSIVE MODE NOWAIT"
    connection.schema_for_object.assert_called_once_with(FuturesKeeperRecord.__table__)
    compiled = insert.args[0].compile(dialect=dialect)
    assert str(compiled).startswith("INSERT INTO futures_keeper_records ")
    assert str(compiled).endswith(
        "ON CONFLICT (client_order_id, event) DO NOTHING RETURNING futures_keeper_records.event"
    )
    assert compiled.params["client_order_id_m0"] == record.order.client_order_id
    assert compiled.params["event_m0"] == SENT
    assert commit.args == ()


async def test_keeper_pnl_gap_uses_effective_and_known_times(database: _Database) -> None:
    """Only a known filled live round can withhold P&L in its affected epoch.

    Given: A dry-run fill, an unfilled live order, and then a confirmed live fill.
    When: Reading across the fill and its later completion at two knowledge horizons.
    Then: The gap begins with the fill and remains until the next unaffected epoch.
    """
    repo = database.first
    wallet = database.scope.wallet_public_id
    sent = _sent(database.scope)
    dry_sent = _sent(replace(database.scope, mode="dry_run"))
    filled_at = _OPENED + timedelta(seconds=5)
    finished_at = _OPENED + timedelta(minutes=10)
    learned = datetime.now(UTC) + timedelta(minutes=1)
    live_fill = KeeperRecord(sent.order, ACCEPTED, sent.side, sent.size, filled_at, sent.price)
    dry_fill = replace(live_fill, order=dry_sent.order)
    await store_records(repo, [sent, dry_sent, dry_fill])
    assert await first_keeper_pnl_gap(repo, wallet, _OPENED, finished_at, learned) is None

    await store_records(repo, [live_fill])
    assert await load_wallet_records(repo, (wallet,), _DAY, "live", as_of=_OPENED) == {}
    visible = await load_wallet_records(repo, (wallet,), _DAY, "live", as_of=learned)
    assert visible == {database.scope: [sent, live_fill]}
    assert await first_keeper_pnl_gap(repo, wallet, _OPENED, _OPENED, learned) is None
    assert await first_keeper_pnl_gap(repo, wallet, _OPENED, finished_at, _OPENED) is None
    assert await first_keeper_pnl_gap(repo, wallet, _OPENED, finished_at, learned) == filled_at
    carried_at = filled_at + timedelta(minutes=1)
    assert await first_keeper_pnl_gap(repo, wallet, carried_at, finished_at, learned) == carried_at

    await store_records(
        repo, [KeeperRecord(sent.order, FINISHED, sent.side, Decimal(0), finished_at)]
    )
    assert await first_keeper_pnl_gap(repo, wallet, _OPENED, finished_at, learned) == filled_at
    assert await first_keeper_pnl_gap(repo, wallet, finished_at, finished_at, learned) is None


async def test_keeper_pnl_gap_counts_a_recovered_fill_after_finish(database: _Database) -> None:
    """A finished marker before activation cannot exclude a later native fill.

    Given: A round finished before activation and two fills received after that.
    When: Reading after the late receipt with one event on either side of activation.
    Then: The pre-activation fill is ignored and the later event makes P&L incomplete.
    """
    repo = database.first
    wallet = database.scope.wallet_public_id
    sent = _sent(database.scope)
    since = _OPENED + timedelta(minutes=5)
    until = since + timedelta(minutes=1)
    after_activation = since + timedelta(seconds=5)
    opening = KeeperRecord(
        sent.order, ACCEPTED, sent.side, sent.size, _OPENED + timedelta(seconds=1), sent.price
    )
    finished = KeeperRecord(
        sent.order, FINISHED, sent.side, Decimal(0), since - timedelta(seconds=10)
    )
    await store_records(repo, [sent, opening, finished])
    closing_order = replace(sent.order, purpose="close")
    earlier_fill = KeeperRecord(
        closing_order,
        f"{FILL_PREFIX}{uuid7()}",
        TradeSideEnum.BUY,
        sent.size,
        since - timedelta(seconds=5),
        sent.price,
    )
    await store_records(repo, [earlier_fill])
    before_later_receipt = datetime.now(UTC)
    later_fill = replace(
        earlier_fill, event=f"{FILL_PREFIX}{uuid7()}", happened_at=after_activation
    )
    await store_records(repo, [later_fill])
    assert await first_keeper_pnl_gap(repo, wallet, since, until, before_later_receipt) is None
    learned_later = datetime.now(UTC) + timedelta(minutes=1)
    assert await first_keeper_pnl_gap(repo, wallet, since, until, learned_later) == after_activation


async def test_records_come_back_unchanged(database: _Database) -> None:
    """Read every kind of record as it was stored.

    Given: The records of one round with a time zone, a long price, a fee and an ID that
        Kraken chose, one of another contract and one of another mode.
    When: Another process loads the live ones.
    Then: They are equal, oldest first and separate for each contract. The other mode has
        only its own.
    """
    scope = database.scope
    sent = _sent(scope)
    order = sent.order
    third = Decimal(4800) / Decimal("3.0003")
    second = timedelta(seconds=1)
    fill = f"{FILL_PREFIX}{uuid7()}"
    round_records = [
        sent,
        KeeperRecord(order, ACCEPTED, sent.side, Decimal("0.015"), _OPENED + second, third),
        KeeperRecord(
            order, fill, sent.side, Decimal("1E-3"), _OPENED + 2 * second, third, Decimal("0.0008")
        ),
        KeeperRecord(
            replace(order, purpose="close"),
            SENT,
            TradeSideEnum.BUY,
            Decimal("0.015"),
            _OPENED + 3 * second,
            reason="Kraken can't be read, " * 100,
        ),
        KeeperRecord(order, FINISHED, sent.side, Decimal(0), _OPENED + 4 * second),
    ]
    other = _sent(replace(scope, instrument="BTC-USD-PERP"))
    dry = _sent(replace(scope, mode="dry_run"))
    news = [*reversed(round_records), other, dry]
    assert await store_records(database.first, news) == len(news)
    live = await load_records(database.second, "live")
    assert live[scope] == round_records
    assert live[other.order.scope] == [other]
    assert dry.order.scope not in live
    assert (await load_records(database.second, "dry_run"))[dry.order.scope] == [dry]
    assert live[scope][0].happened_at.tzinfo == UTC


async def test_known_records_are_not_new(database: _Database) -> None:
    """Keep the first version of a record and count only new ones.

    Given: A stored order.
    When: It is stored again with another size and with its wallet in capital letters,
        together with an answer.
    Then: Only the answer is new, and the order still has its first size.
    """
    sent = _sent(database.scope)
    assert await store_records(database.first, [sent]) == 1
    assert await store_records(database.first, [sent]) == 0
    capitals = replace(database.scope, wallet_public_id=database.scope.wallet_public_id.upper())
    again = replace(sent, order=replace(sent.order, scope=capitals), size=Decimal(1))
    answer = replace(sent, event=EXPIRED, size=Decimal(0), price=None, ends_at=None)
    assert await store_records(database.second, [again, answer]) == 1
    records = (await load_records(database.first, "live"))[capitals]
    assert {(record.event, record.size) for record in records} == {
        (SENT, Decimal("0.015")),
        (EXPIRED, Decimal(0)),
    }


async def test_only_one_process_may_send_an_order(database: _Database) -> None:
    """Tell exactly one of two processes that its order is new.

    Given: Two processes with their own connections.
    When: Both store the same order at the same time, for 20 orders.
    Then: One of them gets 1 and the other 0, every time.
    """
    sent = _sent(database.scope)
    for number in range(1, 21):
        order = replace(sent, order=replace(sent.order, round_number=number))
        answers = await asyncio.gather(
            store_records(database.first, [order]), store_records(database.second, [order])
        )
        assert sorted(answers) == [0, 1]


async def test_refused_record_stores_nothing(database: _Database) -> None:
    """Raise when the database refuses a record, and keep none of the call.

    Given: A valid record and one that has no end.
    When: Both are stored in one call.
    Then: The caller gets the error, and nothing is stored.
    """
    sent = _sent(database.scope)
    endless = replace(sent, order=replace(sent.order, attempt=2), ends_at=None)
    with pytest.raises(IntegrityError):
        await store_records(database.first, [sent, endless])
    async with database.first.session() as session:
        rows = await session.scalars(
            select(FuturesKeeperRecord).where(
                FuturesKeeperRecord.wallet_public_id == database.scope.wallet_public_id
            )
        )
        assert rows.all() == []
