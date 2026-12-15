"""Migration tests for the trade command wallet, market and side index."""

from collections.abc import Iterator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy import event

from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from tests.data.conftest import make_alembic_config
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET

_INDEX = "ix_trade_commands_wallet_market_side"
_TABLE = "trade_commands"
_COLUMNS = ("wallet_public_id", "exchange", "instrument", "side")


def _index_shape(engine: sa.Engine) -> tuple[tuple[str, ...], bool] | None:
    """Return the migrated index columns and uniqueness, or None when absent."""
    for index in sa.inspect(engine).get_indexes(_TABLE):
        if index["name"] == _INDEX:
            return tuple(str(name) for name in index["column_names"]), bool(index["unique"])
    return None


@pytest.fixture
def migrated(migrated_db_path: Path) -> Iterator[tuple[sa.Engine, Config]]:
    """Provide a private database migrated through the current head."""
    db_url = f"sqlite:///{migrated_db_path}"
    engine = sa.create_engine(db_url, future=True)
    try:
        yield engine, make_alembic_config(db_url)
    finally:
        engine.dispose()


def test_0084_creates_the_index(migrated: tuple[sa.Engine, Config]) -> None:
    """The head schema carries the non-unique wallet, market and side index."""
    engine, _ = migrated
    assert _index_shape(engine) == (_COLUMNS, False)


def test_0084_model_declares_the_migrated_index() -> None:
    """The ORM table declares the same index, so both schema sources agree."""
    declared = {
        index.name: tuple(column.name for column in index.columns)
        for index in TradeCommand.__table__.indexes
    }
    assert declared[_INDEX] == _COLUMNS


def test_0084_downgrade_and_upgrade_round_trip(migrated: tuple[sa.Engine, Config]) -> None:
    """Downgrade removes only the new index and upgrade restores its shape."""
    engine, config = migrated
    command.downgrade(config, "0083")
    names = {index["name"] for index in sa.inspect(engine).get_indexes(_TABLE)}
    assert _INDEX not in names
    assert "ix_trade_commands_client_order_id" in names
    command.upgrade(config, "0084")
    assert _index_shape(engine) == (_COLUMNS, False)


async def test_0084_sibling_scan_reads_the_index(migrated_db_path: Path) -> None:
    """Plan the real sibling query on the migrated schema.

    Given: The head-migrated schema.
    When: The live halt sibling scan runs and SQLite explains its statement.
    Then: The trade commands are read through the new index.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{migrated_db_path}")
    captured: list[tuple[str, Sequence[object]]] = []

    def capture(
        _conn: sa.Connection,
        _cursor: object,
        statement: str,
        parameters: Sequence[object],
        _context: object,
        _executemany: bool,
    ) -> None:
        """Keep the sibling statement and its parameters."""
        if "trade_commands" in statement and "venue_events" in statement:
            captured.append((statement, parameters))

    event.listen(repository.engine.sync_engine, "before_cursor_execute", capture)
    try:
        async with repository.session() as session:
            scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, 0)
            claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
            assert claim.quantity == 0
            statement, parameters = captured[-1]
            connection = await session.connection()
            plan = await connection.exec_driver_sql(
                f"EXPLAIN QUERY PLAN {statement}", tuple(parameters)
            )
            details = " ".join(str(row[-1]) for row in plan)
    finally:
        await repository.engine.dispose()
    assert _INDEX in details
