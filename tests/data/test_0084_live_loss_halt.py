"""Verify migration 0084 seeds the limit, guards anchors and matches the models."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection
from sqlalchemy import Table
from sqlalchemy import create_engine
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from snapper.core.live_loss_risk import LIVE_WALLET_LOSS_LIMIT_DESCRIPTION
from snapper.core.live_loss_risk import LIVE_WALLET_LOSS_LIMIT_EUR
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossOutage
from snapper.data.models import LiveLossSample
from snapper.data.models import Setting

_MIGRATION = import_module("snapper.data.migrations.versions.0084_live_loss_halt")
_GENERATIONS = import_module("snapper.data.migrations.versions.0085_live_loss_generations")
_MODELS: tuple[type[Base], ...] = (
    LiveLossAnchor,
    LiveLossSample,
    LiveLossFunding,
    LiveLossOutage,
)
_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)


@contextmanager
def _connection(dialect: str) -> Iterator[Connection]:
    """Open a scratch database that is rolled back at the end."""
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
                schema = f"loss_{uuid7().hex}"
                connection.execute(text(f"CREATE SCHEMA {schema}"))
                connection.execute(text(f"SET search_path TO {schema}"))
            with Operations.context(MigrationContext.configure(connection)):
                yield connection
            transaction.rollback()
    finally:
        engine.dispose()


def _anchor(**values: str | datetime) -> dict[str, object]:
    """Build one anchor version."""
    now = datetime.now(UTC)
    return {
        "public_id": str(uuid7()),
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "timestamp": now,
        "known_to": KNOWN_TO_MAX,
        "anchor_id": str(uuid7()),
        "wallet_id": "wallet",
        "account_id": "account",
        "kind": "seal",
        "equity_eur": "100",
        "sample_id": str(uuid7()),
        "budget_started_at": now,
        "ledger_through": now,
        "holdings": {},
        "reason": "test",
        "actor_kind": "owner",
        "actor": "owner",
    } | values


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_upgrade_matches_the_models_and_seeds_fifty(dialect: str) -> None:
    """Create exactly the modelled tables and the default limit.

    Given: An empty database with the settings table.
    When: Revisions 0084 and 0085 each run twice.
    Then: Columns, nullability and index names equal the models, and one 50 EUR limit exists.
    """
    with _connection(dialect) as connection:
        Setting.__table__.create(connection)
        _MIGRATION.upgrade()
        _MIGRATION.upgrade()
        _GENERATIONS.upgrade()
        _GENERATIONS.upgrade()
        database = inspect(connection)
        for model in _MODELS:
            table = model.__table__
            assert isinstance(table, Table)
            stored = {item["name"]: item["nullable"] for item in database.get_columns(table.name)}
            assert stored == {item.name: item.nullable for item in table.columns}
            indexes = {item["name"] for item in database.get_indexes(table.name)}
            assert {index.name for index in table.indexes} <= indexes
        policy = connection.execute(Setting.__table__.select()).one()
        assert (policy.key, policy.value, policy.category, policy.description) == (
            LIVE_WALLET_LOSS_LIMIT_EUR,
            "50",
            "risk",
            LIVE_WALLET_LOSS_LIMIT_DESCRIPTION,
        )
        assert (policy.is_encrypted, policy.known_to) == (False, KNOWN_TO_MAX)


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_one_open_anchor_per_account_and_no_downgrade_with_one(dialect: str) -> None:
    """Keep every anchor, also a closed one, across a rollback attempt.

    Given: An empty schema that downgrades cleanly and is applied again.
    When: An anchor exists, a second open one is added and a downgrade runs.
    Then: The second one is refused, a closed version still blocks, and nothing is dropped.
    """
    with _connection(dialect) as connection:
        Setting.__table__.create(connection)
        _MIGRATION.upgrade()
        _MIGRATION.downgrade()
        assert not set(_MIGRATION._TABLES) & set(inspect(connection).get_table_names())
        _MIGRATION.upgrade()
        connection.execute(insert(LiveLossAnchor), [_anchor()])
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(insert(LiveLossAnchor), [_anchor()])
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(insert(LiveLossAnchor), [_anchor(account_id="b", kind="other")])
        connection.execute(insert(LiveLossAnchor), [_anchor(account_id="b")])
        connection.execute(LiveLossAnchor.__table__.update().values(known_to=datetime.now(UTC)))
        with pytest.raises(RuntimeError, match="Cannot downgrade while live_loss_anchors"):
            _MIGRATION.downgrade()
        assert set(_MIGRATION._TABLES) <= set(inspect(connection).get_table_names())


def test_postgresql_downgrade_locks_every_table_before_the_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the emptiness check under the exclusive lock.

    Given: A PostgreSQL connection with a retained anchor.
    When: An operator downgrades.
    Then: All tables are locked, anchors first, before the check, and none is dropped.
    """
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    bind.scalar.return_value = 1
    operations = MagicMock(get_bind=MagicMock(return_value=bind))
    monkeypatch.setattr(_MIGRATION, "op", operations)
    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        _MIGRATION.downgrade()
    assert [entry[0] for entry in bind.mock_calls] == ["execute"] * 4 + ["scalar"]
    assert [str(entry.args[0]) for entry in bind.execute.call_args_list] == [
        f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE" for table in _MIGRATION._TABLES
    ]
    assert _MIGRATION._TABLES[0] == "live_loss_anchors"
    operations.drop_table.assert_not_called()


@pytest.mark.parametrize("dialect", ["sqlite", _POSTGRESQL])
def test_generations_backfill_and_collapse(dialect: str) -> None:
    """Scope existing outage steps to the open budget and collapse them on downgrade.

    Given: An outage step from 0084 and an open anchor of its wallet.
    When: 0085 upgrades, a step of a later budget is added and 0085 downgrades.
    Then: The old step takes the open budget, and the downgrade keeps one row per step.
    """
    with _connection(dialect) as connection:
        Setting.__table__.create(connection)
        _MIGRATION.upgrade()
        anchor = _anchor()
        connection.execute(insert(LiveLossAnchor), [anchor])
        sample_id, now = str(uuid7()), datetime.now(UTC).isoformat()
        step = {
            "sample_id": sample_id,
            "step": "latched",
            "wallet_id": "wallet",
            "recorded_at": now,
        }
        connection.execute(
            text(
                "INSERT INTO live_loss_outages (sample_id, step, wallet_id, recorded_at) "
                "VALUES (:sample_id, :step, :wallet_id, :recorded_at)"
            ),
            step,
        )
        _GENERATIONS.upgrade()
        rows = connection.execute(LiveLossOutage.__table__.select()).all()
        assert [(row.sample_id, row.budget_id) for row in rows] == [
            (sample_id, anchor["sample_id"])
        ]
        connection.execute(
            insert(LiveLossOutage),
            [{**step, "recorded_at": datetime.now(UTC), "budget_id": sample_id}],
        )
        _GENERATIONS.downgrade()
        database = inspect(connection)
        assert "budget_id" not in {
            item["name"] for item in database.get_columns("live_loss_outages")
        }
        assert "reference_sample_id" not in {
            item["name"] for item in database.get_columns("live_loss_funding")
        }
        assert connection.execute(text("SELECT COUNT(*) FROM live_loss_outages")).scalar() == 1
        _GENERATIONS.upgrade()


def test_postgresql_outage_swap_keeps_the_original_key_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rename the staged primary key so later migrations find the usual name.

    Given: A PostgreSQL connection, where the rename runs only on that dialect.
    When: 0085 swaps the staged outage table in.
    Then: It drops the old table, renames the staged one and renames its key.
    """
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    operations = MagicMock(get_bind=MagicMock(return_value=bind))
    monkeypatch.setattr(_GENERATIONS, "op", operations)
    _GENERATIONS._replace_outages()
    operations.drop_table.assert_called_once_with(_GENERATIONS._OUTAGES)
    operations.rename_table.assert_called_once_with(_GENERATIONS._STAGING, _GENERATIONS._OUTAGES)
    operations.execute.assert_called_once_with(
        f"ALTER INDEX {_GENERATIONS._STAGING}_pkey RENAME TO {_GENERATIONS._OUTAGES}_pkey"
    )
