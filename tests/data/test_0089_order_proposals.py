"""Verify the table of an assistant's proposals on SQLite and PostgreSQL.

The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch database.
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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

from snapper.data.models import OrderProposal

_MIGRATION = import_module("snapper.data.migrations.versions.0089_order_proposals")
_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_NOW = datetime(2026, 12, 24, 15, 20, tzinfo=UTC)
_USER = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"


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
                schema = f"proposals_{uuid7().hex}"
                connection.execute(text(f"CREATE SCHEMA {schema}"))
                connection.execute(text(f"SET search_path TO {schema}"))
            with Operations.context(MigrationContext.configure(connection)):
                yield connection
            transaction.rollback()
    finally:
        engine.dispose()


def _table() -> Table:
    """Return the modelled table."""
    table = OrderProposal.__table__
    assert isinstance(table, Table)
    return table


def _row(**values: str | float | datetime | None) -> dict[str, object]:
    """Build the columns of one waiting proposal, with some of them changed."""
    return {
        "public_id": str(uuid7()),
        "proposed_by_user_public_id": _USER,
        "client_id": "assistant",
        "idempotency_key": str(uuid7()),
        "owner_user_public_id": _USER,
        "wallet_public_id": _USER,
        "exchange": "paper",
        "instrument": "BTC-EUR",
        "instrument_public_id": _USER,
        "mode": "paper",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.001,
        "price": None,
        "stop_price": None,
        "leverage": None,
        "reduce_only": False,
        "post_only": False,
        "reason": "because of a test",
        "reference_price": 80000.0,
        "reference_price_at": _NOW,
        "replaces_public_id": None,
        "status": "waiting",
        "created_at": _NOW,
        "expires_at": _NOW + timedelta(minutes=10),
        "claimed_at": None,
        "decided_at": None,
        "decided_by_user_public_id": None,
        "refusal_code": None,
        "plan_public_id": None,
    } | values


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_upgrade_matches_the_model(dialect: str) -> None:
    """Create exactly the modelled table.

    Given: An empty database.
    When: The revision runs twice.
    Then: Name, type, length, nullability and key of every column equal the model, and so do
        the names of the checks and the columns of the indexes.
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
        indexes = {item["name"]: item["column_names"] for item in database.get_indexes(table.name)}
        assert indexes == {
            item.name: [column.name for column in item.columns] for item in table.indexes
        }
        unique = {item["name"] for item in database.get_indexes(table.name) if item["unique"]}
        assert unique == {item.name for item in table.indexes if item.unique}
        assert _MIGRATION.down_revision == "0088"


@pytest.mark.parametrize("source", ["migration", "model"])
@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_impossible_proposals_are_refused(dialect: str, source: str) -> None:
    """Refuse proposals whose outcome contradicts itself, and a second one with the same ID.

    Given: The table, made by the migration or from the model.
    When: Valid and impossible proposals are inserted.
    Then: Every impossible one fails, and all valid ones are there.
    """
    valid = [
        _row(),
        _row(mode="live", side="sell"),
        _row(status="confirming", claimed_at=_NOW),
        *(_row(status=status, decided_at=_NOW) for status in ("rejected", "withdrawn", "expired")),
        _row(status="confirmed", decided_at=_NOW, plan_public_id=_USER),
        _row(status="refused", decided_at=_NOW, refusal_code="proposal_price_moved"),
    ]
    impossible = [
        _row(mode="dry_run"),
        _row(side="long"),
        _row(status="open", decided_at=_NOW),
        _row(quantity=0.0),
        _row(order_type="iceberg"),
        _row(reference_price=0.0),
        _row(price=-1.0),
        _row(stop_price=0.0),
        _row(leverage=0),
        _row(status="confirming"),
        _row(status="confirming", claimed_at=_NOW, decided_at=_NOW),
        _row(expires_at=_NOW),
        _row(decided_at=_NOW),
        _row(status="rejected"),
        _row(status="confirmed", decided_at=_NOW),
        _row(plan_public_id=_USER),
        _row(status="refused", decided_at=_NOW),
        _row(refusal_code="proposal_price_moved"),
        _row(public_id=str(valid[0]["public_id"])),
        _row(idempotency_key=str(valid[0]["idempotency_key"])),
    ]
    with _connection(dialect) as connection:
        if source == "migration":
            _MIGRATION.upgrade()
        else:
            _table().create(connection)
        connection.execute(insert(OrderProposal), valid)
        for row in impossible:
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(insert(OrderProposal), [row])
        count = connection.scalar(text(f"SELECT count(*) FROM {_table().name}"))
        assert count == len(valid)


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_downgrade_keeps_every_proposal(dialect: str) -> None:
    """Refuse to forget who proposed an order.

    Given: The table with one proposal.
    When: The revision is taken back, before and after the proposal is deleted by hand.
    Then: It refuses first, and drops the table once it is empty.
    """
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        connection.execute(insert(OrderProposal), [_row()])
        with pytest.raises(RuntimeError, match="Cannot downgrade while order_proposals"):
            _MIGRATION.downgrade()
        assert connection.scalar(text(f"SELECT count(*) FROM {_table().name}")) == 1
        connection.execute(delete(OrderProposal))
        _MIGRATION.downgrade()
        assert _table().name not in inspect(connection).get_table_names()
        _MIGRATION.upgrade()
        assert _table().name in inspect(connection).get_table_names()


def test_downgrade_locks_the_table_on_postgresql(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep writers out between the look into the table and its end, also without a database.

    Given: A connection to PostgreSQL that finds no proposal.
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
        "LOCK TABLE order_proposals IN ACCESS EXCLUSIVE MODE",
        "look",
        "drop order_proposals",
    ]
