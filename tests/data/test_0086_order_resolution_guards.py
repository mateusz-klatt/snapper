"""Verify migration 0086 adds the order-resolution tables and refuses to drop evidence."""

from datetime import UTC
from datetime import datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionGuard

_TABLES = ("order_resolution_guards", "order_resolution_facts", "order_booked_fills")
_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"


def _booked() -> dict[str, str | float | datetime]:
    """Return one booked-fill row."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "client_order_id": "cid-1",
        "exec_key": "T1",
        "quantity": 1.0,
        "shard_key": "kraken.BTC-USD.live.aaaaaaaaaaaa",
        "booked_at": datetime.now(UTC),
    }


@pytest.mark.parametrize("table", ["guard", "fill"])
def test_order_resolution_migration_cycles_and_guards_evidence(
    migrated_db_path: Path, table: str
) -> None:
    """The migration creates the unique booking key and refuses to drop rows.

    Given: a database migrated to head,
    When: a row is written, a duplicate booking attempted and a downgrade tried,
    Then: the duplicate fails, the downgrade refuses while rows exist, and an
        empty schema downgrades and upgrades cleanly.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    revision = ScriptDirectory.from_config(config).get_revision("0086")
    assert revision is not None and isinstance(revision.down_revision, str)
    parent = revision.down_revision
    engine = create_engine(url)
    try:
        assert set(_TABLES) <= set(inspect(engine).get_table_names())
        with engine.begin() as connection:
            if table == "fill":
                connection.execute(insert(OrderBookedFill).values(_booked()))
            else:
                connection.execute(
                    insert(OrderResolutionGuard).values(
                        wallet_public_id=_WALLET,
                        exchange="kraken",
                        client_order_id="cid-1",
                        generation=0,
                        instrument="BTC-USD",
                        side="buy",
                        quantity=1.0,
                        opened_at=datetime.now(UTC),
                    )
                )
        if table == "fill":
            with pytest.raises(IntegrityError), engine.begin() as connection:
                connection.execute(insert(OrderBookedFill).values(_booked()))
        with pytest.raises(RuntimeError, match="has rows"):
            command.downgrade(config, parent)
        with engine.begin() as connection:
            connection.execute(delete(OrderBookedFill))
            connection.execute(delete(OrderResolutionGuard))
        command.downgrade(config, parent)
        assert not set(_TABLES) & set(inspect(engine).get_table_names())
        command.upgrade(config, "0086")
        assert set(_TABLES) <= set(inspect(engine).get_table_names())
    finally:
        engine.dispose()
