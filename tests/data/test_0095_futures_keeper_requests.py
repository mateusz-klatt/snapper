"""Verify migration 0095 for durable manual futures keeper requests on SQLite and PostgreSQL.

PostgreSQL cases run when ``SNAPPER_PG_WITNESS_URL`` names a scratch database.
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import date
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

from snapper.data.futures_keeper_request_model import FuturesKeeperRequest
from snapper.data.futures_keeper_request_schema import FUTURES_KEEPER_REQUEST_CHECKS

_MIGRATION = import_module("snapper.data.migrations.versions.0095_futures_keeper_requests")
_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_NOW = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
_DAY = date(2026, 12, 29)
_WALLET = "01975a8b-3c7d-7000-8000-000000000001"
_ACCOUNT = "01975a8b-3c7d-7000-8000-000000000010"
_CRED = "01975a8b-3c7d-7000-8000-000000000021"
_PROOF = "01975a8b-3c7d-7000-8000-000000000031"
_ACTOR = "01975a8b-3c7d-7000-8000-000000000041"
_SENT_CID = "01975a8b-3c7d-7000-8000-000000000051"


@contextmanager
def _connection(dialect: str) -> Iterator[Connection]:
    """Open an isolated scratch schema rolled back on exit."""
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
                schema = f"fkr_{uuid7().hex}"
                connection.execute(text(f"CREATE SCHEMA {schema}"))
                connection.execute(text(f"SET search_path TO {schema}"))
            with Operations.context(MigrationContext.configure(connection)):
                yield connection
            transaction.rollback()
    finally:
        engine.dispose()


def _table() -> Table:
    """Return the modelled table."""
    table = FuturesKeeperRequest.__table__
    assert isinstance(table, Table)
    return table


def _open_row(**values: object) -> dict[str, object]:
    """Build one valid queued manual open row with optional overrides."""
    return {
        "public_id": str(uuid7()),
        "parent_open_public_id": None,
        "wallet_public_id": _WALLET,
        "native_account_id": _ACCOUNT,
        "environment": "production",
        "credential_public_id": _CRED,
        "credential_timestamp": _NOW - timedelta(minutes=10),
        "identity_proof_public_id": _PROOF,
        "identity_proof_digest": "a" * 64,
        "requested_by_user_public_id": _ACTOR,
        "mode": "live",
        "instrument": "BTC-USD-PERP",
        "action": "open",
        "idempotency_key": str(uuid7()),
        "side": "buy",
        "size": "0.0002",
        "reference_price": "90000",
        "reference_price_at": _NOW,
        "trading_day": None,
        "round_number": None,
        "first_sent_client_order_id": None,
        "status": "queued",
        "refusal_code": None,
        "created_at": _NOW,
        "expires_at": _NOW + timedelta(minutes=5),
        "claimed_at": None,
        "resolved_at": None,
    } | values


def _close_row(parent_id: str, **values: object) -> dict[str, object]:
    """Build one valid queued child close row bound to ``parent_id``."""
    return {
        "public_id": str(uuid7()),
        "parent_open_public_id": parent_id,
        "wallet_public_id": _WALLET,
        "native_account_id": _ACCOUNT,
        "environment": "production",
        "credential_public_id": _CRED,
        "credential_timestamp": _NOW - timedelta(minutes=10),
        "identity_proof_public_id": _PROOF,
        "identity_proof_digest": "a" * 64,
        "requested_by_user_public_id": _ACTOR,
        "mode": "live",
        "instrument": "BTC-USD-PERP",
        "action": "close",
        "idempotency_key": str(uuid7()),
        "side": None,
        "size": None,
        "reference_price": None,
        "reference_price_at": None,
        "trading_day": _DAY,
        "round_number": 1,
        "first_sent_client_order_id": _SENT_CID,
        "status": "queued",
        "refusal_code": None,
        "created_at": _NOW,
        "expires_at": None,
        "claimed_at": None,
        "resolved_at": None,
    } | values


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_upgrade_matches_the_model(dialect: str) -> None:
    """Create exactly the modelled table, constraints, and indexes.

    Given: An empty scratch database or PostgreSQL schema.
    When: Revision 0095 runs twice idempotently.
    Then: Columns, nullability, PK, CHECKs, indexes, and uniqueness match the ORM model.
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
        assert checks == {f"ck_{table.name}_{name}" for name in FUTURES_KEEPER_REQUEST_CHECKS}
        indexes = {item["name"]: item["column_names"] for item in database.get_indexes(table.name)}
        assert indexes == {
            item.name: [column.name for column in item.columns] for item in table.indexes
        }
        unique = {item["name"] for item in database.get_indexes(table.name) if item["unique"]}
        assert unique == {item.name for item in table.indexes if item.unique}
        assert _MIGRATION.down_revision == "0093"


@pytest.mark.parametrize("source", ["migration", "model"])
@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_impossible_requests_and_partial_uniques_are_refused(dialect: str, source: str) -> None:
    """Refuse contradictory states and competing active opens or closes at the DB boundary.

    Given: The table built from migration 0095 or the ORM model.
    When: Valid open/close rows and every impossible combination are inserted.
    Then: Every invalid or colliding row raises IntegrityError while valid rows persist.
    """
    open_active = _open_row(
        status="open",
        claimed_at=_NOW,
        trading_day=_DAY,
        round_number=1,
        first_sent_client_order_id=_SENT_CID,
    )
    parent_id = str(open_active["public_id"])
    close_active = _close_row(parent_id, status="queued")
    open_closed = _open_row(
        status="closed",
        claimed_at=_NOW,
        resolved_at=_NOW,
        trading_day=_DAY,
        round_number=2,
        first_sent_client_order_id=str(uuid7()),
    )
    open_refused = _open_row(
        status="refused",
        refusal_code="strategy_conflict",
        resolved_at=_NOW,
    )
    valid = [open_active, close_active, open_closed, open_refused]

    impossible = [
        _open_row(environment="paper"),
        _open_row(mode="paper"),
        _open_row(action="cancel"),
        _open_row(instrument="SOL-USD-PERP"),
        _open_row(status="unknown"),
        _open_row(side=None),
        _open_row(parent_open_public_id=parent_id),
        _open_row(status="open", claimed_at=_NOW),
        _open_row(status="claimed"),
        _open_row(status="queued", resolved_at=_NOW),
        _open_row(status="expired"),
        _open_row(status="refused", resolved_at=_NOW),
        _open_row(status="queued", refusal_code="strategy_conflict"),
        _open_row(expires_at=_NOW),
        _open_row(identity_proof_digest="short"),
        _open_row(idempotency_key="   "),
        _open_row(trading_day=_DAY, round_number=0, first_sent_client_order_id=_SENT_CID),
        _open_row(trading_day=_DAY, round_number=1, first_sent_client_order_id=None),
        _close_row(parent_id, status="open", claimed_at=_NOW),
        _close_row(parent_id, side="sell"),
        _close_row(parent_id, trading_day=None, round_number=None, first_sent_client_order_id=None),
        _open_row(wallet_public_id=str(uuid7()), status="queued"),
        _close_row(parent_id, status="queued"),
        _open_row(
            native_account_id=str(uuid7()),
            idempotency_key=str(open_active["idempotency_key"]),
        ),
    ]

    with _connection(dialect) as connection:
        if source == "migration":
            _MIGRATION.upgrade()
        else:
            _table().create(connection)
        connection.execute(insert(FuturesKeeperRequest), valid)
        for row in impossible:
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(insert(FuturesKeeperRequest), [row])
        count = connection.scalar(text(f"SELECT count(*) FROM {_table().name}"))
        assert count == len(valid)


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_downgrade_refuses_while_non_empty_and_drops_when_empty(dialect: str) -> None:
    """Protect recorded manual keeper requests from silent schema rollback.

    Given: Revision 0095 upgraded with one request row.
    When: Downgrade is attempted before and after deleting the row.
    Then: Non-empty downgrade raises RuntimeError, and empty downgrade drops cleanly.
    """
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        connection.execute(insert(FuturesKeeperRequest), [_open_row()])
        with pytest.raises(RuntimeError, match="Cannot downgrade while futures_keeper_requests"):
            _MIGRATION.downgrade()
        assert connection.scalar(text(f"SELECT count(*) FROM {_table().name}")) == 1
        connection.execute(delete(FuturesKeeperRequest))
        _MIGRATION.downgrade()
        assert _table().name not in inspect(connection).get_table_names()
        _MIGRATION.upgrade()
        assert _table().name in inspect(connection).get_table_names()


def test_downgrade_locks_table_on_postgresql(monkeypatch: pytest.MonkeyPatch) -> None:
    """Take ACCESS EXCLUSIVE lock before checking emptiness on PostgreSQL.

    Given: A mocked PostgreSQL migration bind returning empty table.
    When: Downgrade runs.
    Then: LOCK TABLE precedes the emptiness check and drop_table.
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
        "LOCK TABLE futures_keeper_requests IN ACCESS EXCLUSIVE MODE",
        "look",
        "drop futures_keeper_requests",
    ]
