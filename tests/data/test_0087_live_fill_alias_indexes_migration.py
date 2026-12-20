"""Verify native fill alias index declarations and repeatable DDL boundaries."""

from importlib import import_module
from unittest.mock import MagicMock
from unittest.mock import call

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects.postgresql import dialect as postgres_dialect

from snapper.data.models import VenueEvent

_MIGRATION = import_module("snapper.data.migrations.versions.0087_live_fill_alias_indexes")
_TABLE = "venue_events"
_SCHEMA = "trade_data"
_EXEC = "ix_venue_events_fill_shard_exec"
_TRADE = "ix_venue_events_fill_shard_trade"
_COLUMNS = {_EXEC: ("shard_key", "exec_id"), _TRADE: ("shard_key", "trade_id")}
_PREDICATE = "event_type = 'fill_observed'"


def _postgres_operations(
    monkeypatch: pytest.MonkeyPatch, scalar_results: tuple[str | None, ...]
) -> MagicMock:
    """Record PostgreSQL Alembic operations with the supplied catalog results."""
    operations = MagicMock()
    connection = operations.get_bind.return_value
    connection.dialect = postgres_dialect()
    connection.scalar.side_effect = scalar_results
    monkeypatch.setattr(_MIGRATION, "op", operations)
    return operations


def _assert_bounded_autocommit(operations: MagicMock) -> None:
    """Verify the concurrent DDL transaction boundary and restored timeouts."""
    block = operations.get_context.return_value.autocommit_block
    block.assert_called_once_with()
    block.return_value.__enter__.assert_called_once_with()
    block.return_value.__exit__.assert_called_once()
    assert operations.execute.call_args_list == [
        call("SET lock_timeout = '5s'"),
        call("SET statement_timeout = '15min'"),
        call("RESET statement_timeout"),
        call("RESET lock_timeout"),
    ]


@pytest.mark.parametrize("first_state", [None, "valid"], ids=["missing", "valid"])
def test_postgresql_upgrade_reuses_or_builds_an_index_and_repairs_invalid_remnants(
    monkeypatch: pytest.MonkeyPatch, first_state: str | None
) -> None:
    """Build both indexes and replace an invalid concurrent build in its own schema.

    Given: The execution index is missing or valid, and the trade index is invalid.
    When: The upgrade runs against PostgreSQL catalog state.
    Then: Only the invalid index is dropped, both indexes are verified, and DDL is bounded.
    """
    operations = _postgres_operations(
        monkeypatch, (_SCHEMA, first_state, "valid", "invalid", "valid")
    )

    _MIGRATION.upgrade()

    _assert_bounded_autocommit(operations)
    assert operations.drop_index.call_args_list == [
        call(
            _TRADE, table_name=_TABLE, schema=_SCHEMA, postgresql_concurrently=True, if_exists=True
        )
    ]
    ddl = [entry for entry in operations.method_calls if entry[0] in ("create_index", "drop_index")]
    assert [(entry[0], entry.args[0]) for entry in ddl] == [
        ("create_index", _EXEC),
        ("drop_index", _TRADE),
        ("create_index", _TRADE),
    ]
    for entry in operations.create_index.call_args_list:
        name, table, columns = entry.args
        assert table == _TABLE and tuple(columns) == _COLUMNS[name]
        assert entry.kwargs["schema"] == _SCHEMA
        assert entry.kwargs["postgresql_concurrently"] is True
        assert entry.kwargs["if_not_exists"] is True
        assert str(entry.kwargs["postgresql_where"]) == _PREDICATE
    schema_lookup, *index_lookups = operations.get_bind.return_value.scalar.call_args_list
    assert schema_lookup.args[1] == {"table": _TABLE}
    assert "to_regclass(:table)" in str(schema_lookup.args[0])
    assert [entry.args[1] for entry in index_lookups] == [
        {"table": _TABLE, "name": name} for name in (_EXEC, _EXEC, _TRADE, _TRADE)
    ]
    assert "c.relnamespace = t.relnamespace" in str(index_lookups[0].args[0])


@pytest.mark.parametrize("final_state", [None, "invalid"], ids=["missing", "invalid"])
def test_postgresql_upgrade_fails_if_the_rebuilt_index_is_unusable(
    monkeypatch: pytest.MonkeyPatch, final_state: str | None
) -> None:
    """Keep the migration pending when the required index is still unusable.

    Given: The catalog still shows the rebuilt execution index as missing or invalid.
    When: The upgrade verifies the result of its concurrent build.
    Then: It raises before building the trade index and restores both timeouts.
    """
    operations = _postgres_operations(monkeypatch, (_SCHEMA, "invalid", final_state))

    with pytest.raises(RuntimeError, match=f"Index {_EXEC} is not valid"):
        _MIGRATION.upgrade()

    _assert_bounded_autocommit(operations)
    operations.create_index.assert_called_once()
    assert operations.create_index.call_args.args[0] == _EXEC


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_postgresql_refuses_index_ddl_when_venue_event_schema_is_unknown(
    monkeypatch: pytest.MonkeyPatch, direction: str
) -> None:
    """Avoid touching an index from a different relation on the search path.

    Given: PostgreSQL cannot resolve a schema for the venue events table.
    When: Either direction tries to manipulate the native alias indexes.
    Then: No index DDL runs and both settings are restored.
    """
    operations = _postgres_operations(monkeypatch, (None,))

    with pytest.raises(RuntimeError, match="Cannot resolve schema of venue_events"):
        getattr(_MIGRATION, direction)()

    _assert_bounded_autocommit(operations)
    operations.create_index.assert_not_called()
    operations.drop_index.assert_not_called()


def test_postgresql_downgrade_drops_only_the_two_target_indexes_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow PostgreSQL downgrade to resume after either index is already gone.

    Given: A resolvable venue events table.
    When: The alias indexes are removed.
    Then: Both drops are concurrent, schema-qualified, and tolerant of absence.
    """
    operations = _postgres_operations(monkeypatch, (_SCHEMA,))

    _MIGRATION.downgrade()

    _assert_bounded_autocommit(operations)
    assert operations.drop_index.call_args_list == [
        call(name, table_name=_TABLE, schema=_SCHEMA, postgresql_concurrently=True, if_exists=True)
        for name in (_EXEC, _TRADE)
    ]
    operations.create_index.assert_not_called()


def _sqlite_indexes(connection: sa.Connection) -> dict[str, tuple[tuple[str, ...], str]]:
    """Read the physical column order and predicates of the two alias indexes."""
    return {
        index["name"]: (tuple(index["column_names"]), str(index["dialect_options"]["sqlite_where"]))
        for index in sa.inspect(connection).get_indexes(_TABLE)
        if index["name"] in _COLUMNS
    }


def test_sqlite_alias_indexes_match_the_model_and_round_trip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Create and remove only the declared partial indexes on SQLite.

    Given: A venue event table with data and an unrelated shard index.
    When: Upgrade and downgrade run twice, followed by a fresh upgrade.
    Then: The two indexes match the model and neither the row nor the existing index is removed.
    """
    model_indexes = {
        index.name: (
            tuple(column.name for column in index.columns),
            str(index.dialect_options["sqlite"]["where"]),
        )
        for index in VenueEvent.__table__.indexes
        if index.name in _COLUMNS
    }
    assert model_indexes == {name: (columns, _PREDICATE) for name, columns in _COLUMNS.items()}
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE venue_events (shard_key TEXT, exec_id TEXT, trade_id TEXT, event_type TEXT)"
            )
            connection.exec_driver_sql("CREATE INDEX shard_lookup ON venue_events (shard_key)")
            connection.exec_driver_sql(
                "INSERT INTO venue_events VALUES ('test-shard', 'E1', 'T1', 'fill_observed')"
            )
            monkeypatch.setattr(
                _MIGRATION, "op", Operations(MigrationContext.configure(connection))
            )
            _MIGRATION.upgrade()
            _MIGRATION.upgrade()
            assert _sqlite_indexes(connection) == model_indexes
            _MIGRATION.downgrade()
            _MIGRATION.downgrade()
            assert {index["name"] for index in sa.inspect(connection).get_indexes(_TABLE)} == {
                "shard_lookup"
            }
            _MIGRATION.upgrade()
            assert _sqlite_indexes(connection) == model_indexes
            assert connection.exec_driver_sql("SELECT exec_id FROM venue_events").scalar() == "E1"
    finally:
        engine.dispose()
