"""Migration coverage for first-class process-run operator provenance."""

from pathlib import Path

import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from snapper.data.models import ProcessRun

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_TABLE = "process_runs"
_ACTIVE = "9999-12-31 23:59:59.000000"
_STARTED = "2026-08-02 08:00:00.000000"
_RUN = "0000face-0000-7000-8000-000000000044"
_WALLET = "0000face-0000-7000-8000-0000000000e1"


def _config(db_url: str) -> Config:
    """Build Alembic configuration for one throwaway SQLite database."""
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", db_url)
    return config


def _column_fingerprint(engine: sa.Engine) -> list[tuple[str, str, bool]]:
    """Return process-run column names, types, and nullability."""
    return sorted(
        (str(column["name"]), str(column["type"]), bool(column["nullable"]))
        for column in sa.inspect(engine).get_columns(_TABLE)
    )


def _index_fingerprint(engine: sa.Engine) -> list[tuple[str, tuple[str, ...], bool]]:
    """Return process-run index names, columns, and uniqueness."""
    return sorted(
        (
            str(index["name"]),
            tuple(str(column) for column in index["column_names"]),
            bool(index["unique"]),
        )
        for index in sa.inspect(engine).get_indexes(_TABLE)
    )


def _insert_legacy_run(engine: sa.Engine) -> None:
    """Insert one pre-0044 run carrying only the existing wallet provenance."""
    statement = sa.text(
        "INSERT INTO process_runs ("
        "public_id, process_name, wallet_public_id, role, lifecycle, status, "
        "parameters, result, error, tags, started_at, completed_at, session_id, "
        "sequence_id, timestamp, known_to) VALUES ("
        ":public_id, 'strategy_legacy', :wallet_public_id, 'strategy', "
        "'long_running', 'succeeded', NULL, NULL, NULL, NULL, :started_at, "
        ":started_at, :session_id, 1, :started_at, :known_to)"
    )
    with engine.begin() as connection:
        connection.execute(
            statement,
            {
                "public_id": _RUN,
                "wallet_public_id": _WALLET,
                "started_at": _STARTED,
                "session_id": "0000face-0000-7000-8000-0000000000d1",
                "known_to": _ACTIVE,
            },
        )


def test_0044_preserves_legacy_rows_and_round_trips_schema(
    migrated_db_path: Path,
) -> None:
    """Upgrade preserves history as NULL provenance and downgrade preserves rows."""
    db_url = f"sqlite:///{migrated_db_path}"
    config = _config(db_url)
    command.downgrade(config, "0043")
    engine = sa.create_engine(db_url)
    _insert_legacy_run(engine)

    command.upgrade(config, "0044")
    columns = {column["name"]: column for column in sa.inspect(engine).get_columns(_TABLE)}
    assert columns["operator_public_id"]["nullable"] is True
    assert "ix_process_runs_operator_public_id" in {
        index["name"] for index in sa.inspect(engine).get_indexes(_TABLE)
    }
    with engine.connect() as connection:
        row = connection.execute(
            sa.text(
                "SELECT operator_public_id, wallet_public_id FROM process_runs "
                "WHERE public_id = :public_id"
            ),
            {"public_id": _RUN},
        ).one()
    assert row == (None, _WALLET)

    command.downgrade(config, "0043")
    assert "operator_public_id" not in {
        column["name"] for column in sa.inspect(engine).get_columns(_TABLE)
    }
    with engine.connect() as connection:
        assert (
            connection.execute(
                sa.text("SELECT COUNT(*) FROM process_runs WHERE public_id = :public_id"),
                {"public_id": _RUN},
            ).scalar_one()
            == 1
        )
    engine.dispose()


def test_0044_schema_matches_process_run_model(
    migrated_db_path: Path,
    tmp_path: Path,
) -> None:
    """Alembic and ORM agree on the complete process-run column contract."""
    migrated_url = f"sqlite:///{migrated_db_path}"
    migrated_engine = sa.create_engine(migrated_url)

    model_engine = sa.create_engine(f"sqlite:///{tmp_path / 'model.db'}")
    ProcessRun.__table__.create(model_engine)

    assert _column_fingerprint(migrated_engine) == _column_fingerprint(model_engine)
    assert _index_fingerprint(migrated_engine) == _index_fingerprint(model_engine)
    migrated_engine.dispose()
    model_engine.dispose()
