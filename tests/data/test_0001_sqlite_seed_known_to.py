"""Regression tests for SQLite seeded ``known_to`` format in migration 0001."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from importlib.util import module_from_spec
from importlib.util import spec_from_file_location
from pathlib import Path
from types import ModuleType

import pytest
from sqlalchemy import create_engine
from sqlalchemy import inspect
from sqlalchemy import select
from sqlalchemy import text

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository

_MIGRATION_0001_PATH = (
    Path(__file__).resolve().parents[2]
    / "src"
    / "snapper"
    / "data"
    / "migrations"
    / "versions"
    / "0001_init.py"
)


def _load_0001_module() -> ModuleType:
    """Load migration 0001 directly so its bind helper can be unit-tested."""
    spec = spec_from_file_location("migration_0001_init_for_test", _MIGRATION_0001_PATH)
    assert spec is not None and spec.loader is not None
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_bind_datetime_literal_matches_sqlite_orm_and_preserves_postgres() -> None:
    """Format SQLite literals as naive UTC with microseconds and keep PG aware.

    Given: Aware UTC and non-UTC timestamps, including ``KNOWN_TO_MAX``,
    When: ``_bind_datetime_literal`` formats them for ``sqlite`` and ``postgresql``,
    Then: SQLite receives ``YYYY-MM-DD HH:MM:SS.ffffff`` without an offset and
        PostgreSQL receives the original aware ``datetime`` object.
    """
    mod = _load_0001_module()
    non_utc = datetime(2026, 12, 17, 11, 30, 0, tzinfo=timezone(timedelta(hours=2)))

    assert mod._bind_datetime_literal(KNOWN_TO_MAX, "sqlite") == "9999-12-31 23:59:59.000000"
    assert mod._bind_datetime_literal(non_utc, "sqlite") == "2026-12-17 09:30:00.000000"
    assert mod._bind_datetime_literal(KNOWN_TO_MAX, "postgresql") is KNOWN_TO_MAX


def test_freshly_migrated_sqlite_database_has_no_offset_known_to_rows(
    migrated_db_path: Path,
) -> None:
    """Ensure every table in a migrated SQLite DB stores offset-free ``known_to``.

    Given: A SQLite database upgraded from scratch to Alembic head,
    When: Every table carrying a ``known_to`` column is scanned via raw SQL,
    Then: No row contains a timezone offset (``+`` or ``Z``) in ``known_to``,
        and all seeded symbol catalog rows store ``9999-12-31 23:59:59.000000``.
    """
    engine = create_engine(f"sqlite:///{migrated_db_path}")
    try:
        inspector = inspect(engine)
        tables_with_known_to = [
            table
            for table in inspector.get_table_names()
            if any(col["name"] == "known_to" for col in inspector.get_columns(table))
        ]
        assert {"symbols", "symbol_aliases", "symbol_exchange_capabilities"}.issubset(
            tables_with_known_to
        )
        with engine.connect() as conn:
            for table in tables_with_known_to:
                bad_rows = conn.execute(
                    text(
                        f'SELECT known_to FROM "{table}" '
                        "WHERE known_to LIKE '%+%' OR known_to LIKE '%Z'"
                    )
                ).fetchall()
                assert bad_rows == [], f"table {table} has offset known_to values: {bad_rows}"

            for table, expected_count in (
                ("symbols", 11),
                ("symbol_aliases", 36),
                ("symbol_exchange_capabilities", 20),
            ):
                rows = conn.execute(
                    text(f'SELECT known_to, created_at, timestamp FROM "{table}"')
                ).fetchall()
                assert len(rows) == expected_count
                for known_to, created_at, timestamp in rows:
                    assert known_to == "9999-12-31 23:59:59.000000"
                    assert "+" not in str(created_at) and "Z" not in str(created_at)
                    assert "+" not in str(timestamp) and "Z" not in str(timestamp)
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_migrated_sqlite_recovers_open_order_for_seeded_symbol(
    migrated_db_path: Path,
) -> None:
    """Recover an open order on a seeded symbol through ``known_to == KNOWN_TO_MAX``.

    Given: A freshly migrated SQLite database with an open order on seeded ``BTC-EUR``,
    When: ``Symbol.known_to == KNOWN_TO_MAX`` and ``get_active_orders_for_recovery`` run,
    Then: Both match the seeded ``BTC-EUR`` symbol and recover the open order.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{migrated_db_path}")
    try:
        now = datetime.now(UTC)
        async with repo.session() as session:
            btc_symbol = (
                await session.execute(
                    select(Symbol).where(
                        Symbol.native_symbol == "BTC-EUR",
                        Symbol.known_to == KNOWN_TO_MAX,
                    )
                )
            ).scalar_one()

        _, instrument_public_id = await repo.ensure_instrument(
            symbol_public_id=btc_symbol.public_id,
            exchange="kraken",
            session_id="test-642",
            sequence_id=1,
            timestamp=now,
        )
        _, order_public_id = await repo.insert_order(
            instrument_public_id=instrument_public_id,
            exchange_order_id="O642-OPEN-1",
            client_order_id="cli-642-1",
            created_at=now,
            side="buy",
            order_type="limit",
            status="open",
            size=0.01,
            price=80000.0,
            mode="paper",
            wallet_public_id="00000000-0000-7000-8000-000000000642",
            timestamp=now,
            session_id="test-642",
            sequence_id=2,
        )

        recovered = await repo.get_active_orders_for_recovery(exchange="kraken", as_of=now)

        assert [order["public_id"] for order in recovered] == [order_public_id]
        assert recovered[0]["instrument"] == "BTC-EUR"
    finally:
        await repo.engine.dispose()
