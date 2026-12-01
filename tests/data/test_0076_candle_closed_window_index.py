"""Verify the closed candle index DDL and window access path."""

from datetime import UTC
from datetime import datetime
from io import StringIO
from pathlib import Path

import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import TZDateTime
from tests.data.conftest import make_alembic_config

_TABLE = "candles"
_INDEX = "ix_candle_closed_window"
_COLUMNS = ["instrument_public_id", "timeframe", "known_to"]
_SQLITE_PREDICATE = "known_to <> '9999-12-31 23:59:59.000000'"


def _assert_sqlite_index(engine: sa.Engine) -> None:
    """Verify the migrated and ORM definitions index the same SQLite rows."""
    indexes = {index["name"]: index for index in sa.inspect(engine).get_indexes(_TABLE)}
    migrated = indexes[_INDEX]
    assert migrated["column_names"] == _COLUMNS
    assert not migrated["unique"]
    assert str(migrated["dialect_options"]["sqlite_where"]) == _SQLITE_PREDICATE
    declared = next(index for index in Candle.__table__.indexes if index.name == _INDEX)
    assert list(declared.columns.keys()) == _COLUMNS
    assert not declared.unique
    assert str(declared.dialect_options["sqlite"]["where"]) == _SQLITE_PREDICATE


def test_0076_sqlite_index_survives_migration_round_trip(migrated_db_path: Path) -> None:
    """Upgrade and downgrade only the closed-version lookup index."""
    db_url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(db_url)
    engine = sa.create_engine(db_url)
    try:
        _assert_sqlite_index(engine)
        command.downgrade(config, "0075")
        names = {index["name"] for index in sa.inspect(engine).get_indexes(_TABLE)}
        assert _INDEX not in names
        assert "ix_candle_instrument_open" in names
        assert "uq_candle_itf_open" in names
        command.upgrade(config, "0076")
        _assert_sqlite_index(engine)
    finally:
        engine.dispose()


def test_0076_postgresql_ddl_matches_orm_definition() -> None:
    """Render the migration's bounded parent create and drop without a live database."""
    output = StringIO()
    config = Config("alembic.ini", output_buffer=output)
    config.set_main_option("sqlalchemy.url", "postgresql://")
    command.upgrade(config, "0075:0076", sql=True)
    command.downgrade(config, "0076:0075", sql=True)
    ddl = output.getvalue()

    declared = next(index for index in Candle.__table__.indexes if index.name == _INDEX)
    compiled = str(CreateIndex(declared).compile(dialect=postgresql.dialect()))
    assert compiled == (
        f"CREATE INDEX {_INDEX} ON {_TABLE} (instrument_public_id, timeframe, known_to) "
        "WHERE known_to <> TIMESTAMPTZ '9999-12-31 23:59:59+00:00'"
    )
    assert f"{compiled};" in ddl
    assert f"DROP INDEX {_INDEX};" in ddl
    assert ddl.count("SET LOCAL lock_timeout = '5s';") == 2
    assert ddl.count("SET LOCAL statement_timeout = '30s';") == 2


def test_0076_sqlite_archive_window_scans_known_to_range(migrated_db_path: Path) -> None:
    """Plan PR #476's bound window predicates and audit CSV ordering."""
    explain = sa.text("""
        EXPLAIN QUERY PLAN SELECT * FROM candles
        WHERE instrument_public_id = :instrument_id AND timeframe = :timeframe
          AND known_to != :sentinel AND known_to >= :since AND known_to < :until
        ORDER BY open_at, timestamp
        """).bindparams(
        sa.bindparam("sentinel", KNOWN_TO_MAX, type_=TZDateTime()),
        sa.bindparam("since", datetime(2026, 11, 16, tzinfo=UTC), type_=TZDateTime()),
        sa.bindparam("until", datetime(2026, 11, 23, tzinfo=UTC), type_=TZDateTime()),
    )
    engine = sa.create_engine(f"sqlite:///{migrated_db_path}")
    try:
        with engine.connect() as connection:
            rows = connection.execute(explain, {"instrument_id": "test", "timeframe": "1m"})
            assert any(
                f"SEARCH candles USING INDEX {_INDEX} "
                "(instrument_public_id=? AND timeframe=? AND known_to>? AND known_to<?)" in row[3]
                for row in rows
            )
    finally:
        engine.dispose()
