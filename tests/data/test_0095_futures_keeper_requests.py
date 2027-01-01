"""Verify migration 0095 for durable manual futures keeper requests on SQLite and PostgreSQL.

PostgreSQL cases run when ``SNAPPER_PG_WITNESS_URL`` names a scratch database.
"""

import os
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection
from sqlalchemy import Table
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import event
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from snapper.data.futures_keeper_request_schema import FUTURES_KEEPER_REQUEST_CHECKS
from snapper.data.models import FuturesKeeperRequest

_MIGRATION = import_module("snapper.data.migrations.versions.0095_futures_keeper_requests")
_BROWSER = import_module("snapper.data.migrations.versions.0103_futures_keeper_browser_open")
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
    """Build one valid queued manual open row on a fresh unoccupied account slot."""
    return {
        "public_id": str(uuid7()),
        "parent_open_public_id": None,
        "wallet_public_id": _WALLET,
        "native_account_id": str(uuid7()),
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
        "opened_at": None,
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
        "opened_at": None,
        "resolved_at": None,
    } | values


def _assert_check_constraint(exc: IntegrityError, dialect: str, expected: str) -> None:
    """Assert the exact named CHECK constraint failed on both PostgreSQL and SQLite."""
    orig = exc.orig
    if dialect == "postgresql":
        diag = getattr(orig, "diag", None)
        assert diag is not None
        assert diag.constraint_name == expected
    else:
        assert f"CHECK constraint failed: {expected}" in str(orig)


def _assert_unique_constraint(exc: IntegrityError, dialect: str, expected: str) -> None:
    """Assert the expected UNIQUE index failed on PostgreSQL and SQLite."""
    orig = exc.orig
    if dialect == "postgresql":
        diag = getattr(orig, "diag", None)
        assert diag is not None
        assert diag.constraint_name == expected
    else:
        assert "UNIQUE constraint failed" in str(orig)


def test_fresh_process_registers_model_in_base_and_alembic_metadata() -> None:
    """Verify a fresh Python interpreter registers ``futures_keeper_requests`` without importing the store.

    Given: A brand-new Python subprocess that imports only ``snapper.data.models`` and
        ``snapper.data.repository``.
    When: ``Base.metadata.tables`` and ``SQLAlchemyRepository.create_all`` are inspected.
    Then: ``futures_keeper_requests`` is registered on ``Base.metadata`` and created automatically.
    """
    script = (
        "import asyncio, tempfile; from pathlib import Path; "
        "from snapper.data.models import Base; "
        "from snapper.data.repository import SQLAlchemyRepository; "
        "assert 'futures_keeper_requests' in Base.metadata.tables; "
        "import sqlalchemy as sa; "
        "tmp = tempfile.mkdtemp(); "
        "db = Path(tmp) / 'boot.db'; "
        "repo = SQLAlchemyRepository(f'sqlite+aiosqlite:///{db.as_posix()}'); "
        "asyncio.run(repo.create_all()); "
        "eng = sa.create_engine(f'sqlite:///{db.as_posix()}'); "
        "assert 'futures_keeper_requests' in sa.inspect(eng).get_table_names(); "
        "eng.dispose()"
    )
    repo_root = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root / "src")
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_upgrade_matches_the_model(dialect: str) -> None:
    """Create exactly the modelled table, constraints, and indexes.

    Given: An empty scratch database or PostgreSQL schema.
    When: Revision 0095 runs twice idempotently and the browser revision adds its fields.
    Then: Columns, nullability, PK, CHECKs, indexes, and uniqueness match the ORM model.
    """
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        _MIGRATION.upgrade()
        _BROWSER.upgrade()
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
        assert _MIGRATION.down_revision == "0094"


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_browser_columns_serve_an_older_writer_and_can_be_removed(dialect: str) -> None:
    """Let an image that doesn't know the browser columns work on them, and take them away again.

    Given: A durable request stored before the browser revision.
    When: The revision is applied, a request is stored without naming its columns, and the
        revision is rolled back.
    Then: Both requests have false flags, and both receipts outlive the rollback.
    """
    stored = text(
        "SELECT public_id, browser_open, close_blocked FROM futures_keeper_requests "
        "ORDER BY public_id"
    )
    with _connection(dialect) as connection:
        _MIGRATION.upgrade()
        receipts = [_open_row(), _open_row()]
        connection.execute(insert(_table()).values(**receipts[0]))
        _BROWSER.upgrade()
        connection.execute(insert(_table()).values(**receipts[1]))
        expected = sorted(str(receipt["public_id"]) for receipt in receipts)
        rows = connection.execute(stored).all()
        assert [(str(row[0]), bool(row[1]), bool(row[2])) for row in rows] == [
            (public_id, False, False) for public_id in expected
        ]
        _BROWSER.downgrade()
        names = {column["name"] for column in inspect(connection).get_columns(_table().name)}
        assert "browser_open" not in names and "close_blocked" not in names
        kept = connection.scalars(text("SELECT public_id FROM futures_keeper_requests"))
        assert sorted(str(public_id) for public_id in kept) == expected


@pytest.mark.parametrize("source", ["migration", "model"])
@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_each_check_constraint_fails_by_name_on_fresh_slots(dialect: str, source: str) -> None:
    """Prove every CHECK constraint rejects invalid or NULL-masked rows on unoccupied slots.

    Given: The table built from migration 0095 or the ORM model with one open parent row.
    When: Each invalid row is inserted on a fresh unused account slot and key.
    Then: Every invalid row fails with the exact expected named CHECK constraint (never
        passing via SQL UNKNOWN or masked by an unrelated UNIQUE index).
    """
    parent_open = _open_row(
        native_account_id=_ACCOUNT,
        status="open",
        claimed_at=_NOW,
        opened_at=_NOW,
        trading_day=_DAY,
        round_number=1,
        first_sent_client_order_id=_SENT_CID,
    )
    parent_id = str(parent_open["public_id"])
    check_cases: list[tuple[str, dict[str, object]]] = [
        ("ck_futures_keeper_requests_environment", _open_row(environment="paper")),
        ("ck_futures_keeper_requests_mode", _open_row(mode="paper")),
        ("ck_futures_keeper_requests_action", _open_row(action="cancel")),
        ("ck_futures_keeper_requests_instrument", _open_row(instrument="SOL-USD-PERP")),
        (
            "ck_futures_keeper_requests_status",
            _close_row(parent_id, status="unknown", claimed_at=_NOW),
        ),
        ("ck_futures_keeper_requests_open_shape", _open_row(side=None)),
        ("ck_futures_keeper_requests_open_shape", _open_row(side="hold")),
        ("ck_futures_keeper_requests_open_shape", _open_row(parent_open_public_id=parent_id)),
        ("ck_futures_keeper_requests_close_shape", _close_row(parent_id, side="sell")),
        (
            "ck_futures_keeper_requests_close_not_open",
            _close_row(parent_id, status="open", claimed_at=_NOW),
        ),
        (
            "ck_futures_keeper_requests_round_tuple",
            _open_row(trading_day=_DAY, round_number=None, first_sent_client_order_id=str(uuid7())),
        ),
        (
            "ck_futures_keeper_requests_round_tuple",
            _open_row(trading_day=_DAY, round_number=0, first_sent_client_order_id=str(uuid7())),
        ),
        (
            "ck_futures_keeper_requests_round_required",
            _open_row(status="open", claimed_at=_NOW, opened_at=_NOW),
        ),
        (
            "ck_futures_keeper_requests_round_required",
            _close_row(
                parent_id, trading_day=None, round_number=None, first_sent_client_order_id=None
            ),
        ),
        ("ck_futures_keeper_requests_claimed_at", _open_row(status="claimed")),
        (
            "ck_futures_keeper_requests_opened_at",
            _open_row(
                status="refused",
                refusal_code="bad",
                claimed_at=_NOW,
                opened_at=_NOW,
                resolved_at=_NOW,
                trading_day=_DAY,
                round_number=1,
                first_sent_client_order_id=str(uuid7()),
            ),
        ),
        (
            "ck_futures_keeper_requests_opened_at",
            _open_row(
                status="open",
                claimed_at=_NOW,
                opened_at=None,
                trading_day=_DAY,
                round_number=1,
                first_sent_client_order_id=str(uuid7()),
            ),
        ),
        ("ck_futures_keeper_requests_resolved_at", _open_row(status="queued", resolved_at=_NOW)),
        ("ck_futures_keeper_requests_resolved_at", _open_row(status="expired")),
        ("ck_futures_keeper_requests_refusal_code", _open_row(status="refused", resolved_at=_NOW)),
        (
            "ck_futures_keeper_requests_refusal_code",
            _open_row(status="refused", refusal_code="   ", resolved_at=_NOW),
        ),
        ("ck_futures_keeper_requests_expiry", _open_row(expires_at=_NOW)),
        ("ck_futures_keeper_requests_proof_digest", _open_row(identity_proof_digest="short")),
        ("ck_futures_keeper_requests_idempotency_key", _open_row(idempotency_key="   ")),
    ]

    with _connection(dialect) as connection:
        if source == "migration":
            _MIGRATION.upgrade()
        else:
            _table().create(connection)
        connection.execute(insert(FuturesKeeperRequest), [parent_open])
        for expected_name, bad_row in check_cases:
            with pytest.raises(IntegrityError) as exc_info, connection.begin_nested():
                connection.execute(insert(FuturesKeeperRequest), [bad_row])
            _assert_check_constraint(exc_info.value, dialect, expected_name)
        assert connection.scalar(text(f"SELECT count(*) FROM {_table().name}")) == 1


@pytest.mark.parametrize("source", ["migration", "model"])
@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_partial_unique_indexes_reject_competing_rows(dialect: str, source: str) -> None:
    """Verify all four unique and partial-unique indexes reject colliding rows.

    Given: An active open row and its active child close row.
    When: Competing active open, competing active close, duplicate idempotency key,
        and duplicate open ``first_sent_client_order_id`` are inserted.
    Then: Every collision raises IntegrityError while non-competing terminal rows persist.
    """
    open_active = _open_row(
        native_account_id=_ACCOUNT,
        status="open",
        claimed_at=_NOW,
        opened_at=_NOW,
        trading_day=_DAY,
        round_number=1,
        first_sent_client_order_id=_SENT_CID,
    )
    parent_id = str(open_active["public_id"])
    close_active = _close_row(parent_id, status="queued")
    open_closed = _open_row(
        native_account_id=_ACCOUNT,
        status="closed",
        claimed_at=_NOW,
        opened_at=_NOW,
        resolved_at=_NOW,
        trading_day=_DAY,
        round_number=2,
        first_sent_client_order_id=str(uuid7()),
    )
    collisions = [
        (
            "uq_futures_keeper_requests_active_open",
            _open_row(native_account_id=_ACCOUNT, wallet_public_id=str(uuid7()), status="queued"),
        ),
        ("uq_futures_keeper_requests_active_close", _close_row(parent_id, status="queued")),
        (
            "uq_futures_keeper_requests_idempotency",
            _open_row(idempotency_key=str(open_active["idempotency_key"])),
        ),
        (
            "uq_futures_keeper_requests_open_first_sent",
            _open_row(
                status="claimed",
                claimed_at=_NOW,
                trading_day=_DAY,
                round_number=3,
                first_sent_client_order_id=_SENT_CID,
            ),
        ),
    ]
    with _connection(dialect) as connection:
        if source == "migration":
            _MIGRATION.upgrade()
        else:
            _table().create(connection)
        connection.execute(insert(FuturesKeeperRequest), [open_active, close_active, open_closed])
        for expected_name, colliding_row in collisions:
            with pytest.raises(IntegrityError) as exc_info, connection.begin_nested():
                connection.execute(insert(FuturesKeeperRequest), [colliding_row])
            _assert_unique_constraint(exc_info.value, dialect, expected_name)
        assert connection.scalar(text(f"SELECT count(*) FROM {_table().name}")) == 3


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


def test_sqlite_downgrade_reserves_write_lock_against_concurrent_insert(tmp_path: Path) -> None:
    """Prevent a concurrent SQLite writer from inserting between emptiness check and DROP.

    Given: Two real SQLite connections to one file with an upgraded empty 0095 table.
    When: Connection 1 runs ``downgrade`` and pauses after acquiring the write lock,
        while connection 2 tries to insert a row with zero busy timeout.
    Then: Connection 2 fails with ``database is locked``, proving downgrade holds the
        SQLite RESERVED write lock across the emptiness check and DROP.
    """
    db_file = tmp_path / "downgrade_race.db"
    engine = create_engine(f"sqlite:///{db_file.as_posix()}")
    second = sqlite3.connect(db_file.as_posix(), timeout=0.0, isolation_level=None)
    saw_select_under_lock = False

    def verify_locked(_conn: object, _cursor: object, statement: str, *_: object) -> None:
        """Assert a second writer hits database-locked before the emptiness select runs."""
        nonlocal saw_select_under_lock
        if "SELECT " in statement.upper():
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                second.execute("BEGIN IMMEDIATE")
            saw_select_under_lock = True

    try:
        with engine.begin() as conn, Operations.context(MigrationContext.configure(conn)):
            _MIGRATION.upgrade()
        event.listen(engine, "before_cursor_execute", verify_locked)
        with engine.begin() as conn, Operations.context(MigrationContext.configure(conn)):
            _MIGRATION.downgrade()
        event.remove(engine, "before_cursor_execute", verify_locked)
        assert saw_select_under_lock is True
        assert _table().name not in inspect(engine).get_table_names()
    finally:
        if event.contains(engine, "before_cursor_execute", verify_locked):
            event.remove(engine, "before_cursor_execute", verify_locked)
        second.close()
        engine.dispose()


def test_downgrade_locks_and_isolation_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PostgreSQL READ COMMITTED + ACCESS EXCLUSIVE lock and SQLite tx guard.

    Given: Mocked PostgreSQL and SQLite migration binds.
    When: Downgrade runs under valid and invalid transaction/isolation states.
    Then: PostgreSQL requires READ COMMITTED and locks before scanning, and SQLite
        refuses autocommit downgrade without an active write transaction.
    """
    calls: list[str] = []
    pg_bind = MagicMock()
    pg_bind.dialect.name = "postgresql"
    pg_bind.get_isolation_level.return_value = "READ COMMITTED"
    pg_bind.execute.side_effect = lambda statement: calls.append(str(statement))
    pg_bind.scalar.side_effect = lambda _statement: calls.append("look")
    operations = MagicMock()
    operations.get_bind.return_value = pg_bind
    operations.drop_table.side_effect = lambda name: calls.append(f"drop {name}")
    monkeypatch.setattr(_MIGRATION, "op", operations)
    _MIGRATION.downgrade()
    assert calls == [
        "LOCK TABLE futures_keeper_requests IN ACCESS EXCLUSIVE MODE",
        "look",
        "drop futures_keeper_requests",
    ]

    pg_bind.get_isolation_level.return_value = "REPEATABLE READ"
    with pytest.raises(RuntimeError, match="READ COMMITTED"):
        _MIGRATION.downgrade()

    sqlite_bind = MagicMock()
    sqlite_bind.dialect.name = "sqlite"
    sqlite_bind.connection.driver_connection.in_transaction = False
    operations.get_bind.return_value = sqlite_bind
    with pytest.raises(RuntimeError, match="write transaction"):
        _MIGRATION.downgrade()
