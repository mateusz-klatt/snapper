"""Schema coverage for the one-shot round-trip journal."""

from datetime import UTC
from datetime import datetime
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import IntegrityError

from snapper.data.models import OneshotRoundtripJournal

_AT = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

_TABLE = "oneshot_roundtrip_journal"
_REVISION = "0076"
_PREVIOUS = "0075"


def _config(path: Path) -> Config:
    """Point Alembic at one isolated SQLite file."""
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", f"sqlite:///{path}")
    return config


def _names(engine: sa.Engine) -> set[str]:
    """Return reflected table names."""
    return set(sa.inspect(engine).get_table_names())


def _insert(connection: sa.Connection, **overrides: object) -> None:
    """Insert one journal row, applying overrides over a valid buy claim."""
    row: dict[str, object] = {
        "strategy_name": "roundtrip-a",
        "phase": "buy_sent",
        "outcome": None,
        "incident_reason": None,
        "exchange": "kraken",
        "instrument": "BTC-EUR",
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "operator_public_id": "00000000-0000-7000-8000-000000000002",
        "quantity_text": "0.00006",
        "max_order_base_qty_text": "0.00006",
        "buy_signal_public_id": "00000000-0000-7000-8000-000000000003",
        "buy_deadline": _AT,
        "buy_command_public_id": None,
        "buy_execution_public_id": None,
        "buy_checkpoint_watermark": None,
        "sell_signal_public_id": None,
        "exit_deadline": None,
        "sell_command_public_id": None,
        "credential_public_id": "00000000-0000-7000-8000-000000000004",
        "credential_timestamp": _AT,
        "proven_long_text": None,
        "created_at": _AT,
        "updated_at": _AT,
    }
    row.update(overrides)
    table = OneshotRoundtripJournal.__table__
    connection.execute(sa.insert(table).values(**row))


def _accept(engine: sa.Engine, **overrides: object) -> None:
    """Insert one valid journal row."""
    with engine.begin() as connection:
        _insert(connection, **overrides)


def _reject(engine: sa.Engine, **overrides: object) -> None:
    """Insert one journal row and require the database to reject it."""
    with pytest.raises(IntegrityError):
        _accept(engine, **overrides)


def _proof() -> dict[str, object]:
    """Return the buy proof required after the buy fills."""
    return {
        "buy_command_public_id": "00000000-0000-7000-8000-0000000000aa",
        "buy_execution_public_id": "00000000-0000-7000-8000-0000000000dd",
        "buy_checkpoint_watermark": 7,
        "proven_long_text": "0.00006",
        "exit_deadline": _AT,
    }


def test_0076_journal_round_trip_and_checks(migrated_db_path: Path) -> None:
    """Verify journal checks, exact values, and a downgrade that refuses claims.

    Given: An isolated SQLite database upgraded to the current head.
    When: Valid and invalid rows are inserted, values are read back, and downgrade runs.
    Then: Duplicate names and each broken check are rejected, decimal text and
        timezone-aware deadlines round-trip, downgrade refuses while rows exist, and
        downgrade of an empty table removes it.
    """
    engine = sa.create_engine(f"sqlite:///{migrated_db_path}")
    config = _config(migrated_db_path)
    proof = _proof()
    sell = {
        "sell_signal_public_id": "00000000-0000-7000-8000-0000000000bb",
        "sell_command_public_id": "00000000-0000-7000-8000-0000000000cc",
    }
    try:
        assert _TABLE in _names(engine)
        columns = {column["name"] for column in sa.inspect(engine).get_columns(_TABLE)}
        assert {"incident_reason", "buy_signal_public_id", "buy_execution_public_id"} <= columns
        uniques = sa.inspect(engine).get_unique_constraints(_TABLE)
        assert any(item["column_names"] == ["strategy_name"] for item in uniques)
        _accept(engine, strategy_name="roundtrip-buy")
        _accept(engine, strategy_name="roundtrip-filled", phase="buy_filled", **proof)
        _accept(engine, strategy_name="roundtrip-sell", phase="sell_sent", **proof, **sell)
        _accept(engine, strategy_name="roundtrip-incident", phase="done", outcome="incident")
        _accept(
            engine,
            strategy_name="roundtrip-success",
            phase="done",
            outcome="success",
            **proof,
            **sell,
        )
        _reject(engine, strategy_name="roundtrip-buy")
        _reject(engine, strategy_name="bad-phase", phase="unknown")
        _reject(engine, strategy_name="bad-done-null", phase="done")
        _reject(engine, strategy_name="bad-done-outcome", phase="done", outcome="nope")
        _reject(engine, strategy_name="bad-empty-qty", quantity_text="")
        _reject(engine, strategy_name="bad-empty-cap", max_order_base_qty_text="")
        _reject(engine, strategy_name="bad-filled", phase="buy_filled")
        for field in (
            "buy_command_public_id",
            "buy_execution_public_id",
            "buy_checkpoint_watermark",
            "proven_long_text",
            "exit_deadline",
        ):
            broken = dict(proof)
            broken[field] = None
            _reject(engine, strategy_name=f"bad-{field}", phase="buy_filled", **broken)
        _reject(engine, strategy_name="bad-sell-phase", phase="sell_sent", **sell)
        _reject(
            engine,
            strategy_name="bad-success-sell",
            phase="done",
            outcome="success",
            **proof,
            sell_signal_public_id=sell["sell_signal_public_id"],
        )
        _reject(
            engine,
            strategy_name="bad-sell-signal",
            phase="done",
            outcome="incident",
            sell_command_public_id=sell["sell_command_public_id"],
        )
        _reject(
            engine,
            strategy_name="bad-sell-deadline",
            phase="done",
            outcome="incident",
            sell_signal_public_id=sell["sell_signal_public_id"],
            sell_command_public_id=sell["sell_command_public_id"],
        )
        with engine.connect() as connection:
            loaded = connection.execute(
                sa.select(OneshotRoundtripJournal.__table__).where(
                    OneshotRoundtripJournal.strategy_name == "roundtrip-success"
                )
            ).one()
        assert loaded.quantity_text == "0.00006"
        assert loaded.max_order_base_qty_text == "0.00006"
        assert loaded.buy_deadline == _AT
        assert loaded.exit_deadline == _AT
        assert loaded.buy_deadline.tzinfo is not None
        with pytest.raises(RuntimeError, match="downgrade refused"):
            command.downgrade(config, _PREVIOUS)
        assert _TABLE in _names(engine)
        with engine.begin() as connection:
            connection.execute(sa.delete(OneshotRoundtripJournal.__table__))
        command.downgrade(config, _PREVIOUS)
        assert _TABLE not in _names(engine)
        command.upgrade(config, _REVISION)
        assert _TABLE in _names(engine)
    finally:
        engine.dispose()
