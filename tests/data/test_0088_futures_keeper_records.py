"""Verify the table of the futures target keeper on SQLite and PostgreSQL.

The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch database.
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import date
from datetime import datetime
from importlib import import_module
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection
from sqlalchemy import Table
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from snapper.data.models import FuturesKeeperRecord

_MIGRATION = import_module("snapper.data.migrations.versions.0088_futures_keeper_records")
_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_NOW = datetime(2026, 12, 16, 8, 3, tzinfo=UTC)


@contextmanager
def _connection(dialect: str) -> Iterator[Connection]:
    """Open an empty scratch schema that is rolled back at the end."""
    url = (
        "sqlite://"
        if dialect == "sqlite"
        else make_url(_PG_URL).set(drivername="postgresql+psycopg2")
    )
    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            if dialect == "postgresql":
                schema = f"keeper_{uuid7().hex}"
                connection.execute(text(f"CREATE SCHEMA {schema}"))
                connection.execute(text(f"SET search_path TO {schema}"))
            with Operations.context(MigrationContext.configure(connection)):
                yield connection
            transaction.rollback()
    finally:
        engine.dispose()


def _table() -> Table:
    """Return the modelled table."""
    table = FuturesKeeperRecord.__table__
    assert isinstance(table, Table)
    return table


def _row(**values: str | int | datetime | None) -> dict[str, object]:
    """Build the columns of one sent opening order, with some of them changed."""
    return {
        "client_order_id": str(uuid7()),
        "event": "sent",
        "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        "mode": "live",
        "instrument": "ETH-USD-PERP",
        "trading_day": date(2026, 12, 16),
        "round_number": 0,
        "purpose": "open",
        "attempt": 1,
        "side": "buy",
        "size": "0.015",
        "price": "1600",
        "fee": None,
        "reason": "because of a test",
        "ends_at": _NOW,
        "happened_at": _NOW,
        "recorded_at": _NOW,
    } | values


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_upgrade_matches_the_model(dialect: str) -> None:
    """Create exactly the modelled table.

    Given: An empty database.
    When: The revision runs twice.
    Then: Name, type, length, nullability and key of every column equal the model, and so do
        the names of the checks.
    """
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        _MIGRATION.upgrade()
        database = inspect(connection)
        table = _table()
        stored = {
            item["name"]: (item["type"].compile(connection.dialect), item["nullable"])
            for item in database.get_columns(table.name)
        }
        assert stored == {
            item.name: (item.type.compile(connection.dialect), item.nullable)
            for item in table.columns
        }
        key = database.get_pk_constraint(table.name)["constrained_columns"]
        assert key == [item.name for item in table.primary_key]
        checks = {item["name"] for item in database.get_check_constraints(table.name)}
        assert checks == {f"ck_{table.name}_{name}" for name in _MIGRATION._CHECKS}
        assert _MIGRATION.down_revision == "0087"


@pytest.mark.parametrize("source", ["migration", "model"])
@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_impossible_records_are_refused(dialect: str, source: str) -> None:
    """Refuse records that the keeper could not read back, and a second one of the same event.

    Given: The table, made by the migration or from the model.
    When: Valid and impossible records are inserted.
    Then: Every impossible one fails, and all valid ones are there.
    """
    valid = [
        _row(),
        _row(mode="dry_run", side="sell"),
        *(
            _row(event=event, ends_at=None)
            for event in ("accepted", "expired", "refused", "empty", "finished", "fill:a")
        ),
        _row(purpose="close", ends_at=None),
    ]
    impossible = [
        _row(mode="paper"),
        _row(purpose="hold"),
        _row(side="long"),
        _row(event="bought", ends_at=None),
        _row(event="refill:a", ends_at=None),
        _row(ends_at=None),
        _row(purpose="close"),
        _row(event="accepted"),
        _row(round_number=-1),
        _row(attempt=0),
        _row(client_order_id=str(valid[0]["client_order_id"])),
    ]
    with _connection(dialect) as connection:
        if source == "migration":
            _MIGRATION.upgrade()
        else:
            _table().create(connection)
        connection.execute(insert(FuturesKeeperRecord), valid)
        for row in impossible:
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(insert(FuturesKeeperRecord), [row])
        count = connection.scalar(text(f"SELECT count(*) FROM {_table().name}"))
        assert count == len(valid)


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_downgrade_keeps_every_record(dialect: str) -> None:
    """Refuse to forget an order.

    Given: The table with one record.
    When: The revision is taken back, before and after the record is deleted by hand.
    Then: It refuses first, and drops the table once it is empty.
    """
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        connection.execute(insert(FuturesKeeperRecord), [_row()])
        with pytest.raises(RuntimeError, match="Cannot downgrade while futures_keeper_records"):
            _MIGRATION.downgrade()
        assert connection.scalar(text(f"SELECT count(*) FROM {_table().name}")) == 1
        connection.execute(delete(FuturesKeeperRecord))
        _MIGRATION.downgrade()
        assert _table().name not in inspect(connection).get_table_names()
        _MIGRATION.upgrade()
        assert _table().name in inspect(connection).get_table_names()


def test_downgrade_locks_the_table_on_postgresql(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep writers out between the look into the table and its end, also without a database.

    Given: A connection to PostgreSQL that finds no record.
    When: The migration is taken back.
    Then: The table is locked before anybody looks into it, and is dropped after that.
    """
    calls: list[str] = []
    bind = MagicMock()
    bind.dialect.name = "postgresql"
    bind.execute.side_effect = lambda statement: calls.append(str(statement))
    bind.scalar.side_effect = lambda _statement: calls.append("look")
    operations = MagicMock()
    operations.get_bind.return_value = bind
    operations.drop_table.side_effect = lambda name: calls.append(f"drop {name}")
    monkeypatch.setattr(_MIGRATION, "op", operations)
    _MIGRATION.downgrade()
    assert calls == [
        "LOCK TABLE futures_keeper_records IN ACCESS EXCLUSIVE MODE",
        "look",
        "drop futures_keeper_records",
    ]
