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


def test_0076_journal_round_trip_and_checks(migrated_db_path: Path) -> None:
    """Verify the journal exists at head, drops on downgrade, and enforces its checks.

    Given: An isolated SQLite database upgraded to the current head.
    When: The journal is reflected, a bad phase is inserted, and the revision is downgraded.
    Then: The table and unique strategy name exist, the bad phase is rejected, and
        downgrade to the previous revision removes the table.
    """
    engine = sa.create_engine(f"sqlite:///{migrated_db_path}")
    config = _config(migrated_db_path)
    try:
        assert _TABLE in _names(engine)
        columns = {column["name"] for column in sa.inspect(engine).get_columns(_TABLE)}
        assert "incident_reason" in columns
        assert "buy_signal_public_id" in columns
        uniques = sa.inspect(engine).get_unique_constraints(_TABLE)
        assert any(item["column_names"] == ["strategy_name"] for item in uniques)
        with engine.begin() as connection:
            _insert(connection)
            with pytest.raises(IntegrityError):
                _insert(connection, strategy_name="roundtrip-b", phase="unknown")
        command.downgrade(config, _PREVIOUS)
        assert _TABLE not in _names(engine)
        command.upgrade(config, _REVISION)
        assert _TABLE in _names(engine)
    finally:
        engine.dispose()
