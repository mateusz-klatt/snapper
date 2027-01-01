"""Verify durable deferred diagnostics using the additive migration."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from importlib import import_module
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data.margin_cash_refusal import MarginCashCaptureRefusal
from snapper.data.margin_cash_refusal import load_margin_cash_capture_refusals
from snapper.data.margin_cash_refusal import record_margin_cash_capture_refusal

_MIGRATION = import_module("snapper.data.migrations.versions.0101_margin_cash_capture_refusals")
_TABLE = "portfolio_margin_cash_capture_refusals"
_WALLET = "019b6b27-a700-7000-8000-000000000001"
_OTHER_WALLET = "019b6b27-a700-7000-8000-000000000002"
_FIRST = MarginCashCaptureRefusal(
    wallet_public_id=_WALLET,
    verdict_observation_id=10,
    method_config_revision_id=20,
    account_state_id=30,
    evaluated_at=datetime(2026, 12, 30, 12, 0, tzinfo=UTC),
    reason="trade_balance_unavailable",
)


@pytest.fixture
async def sessions(tmp_path: Path) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Provide fresh sessions on a database with the deployed migration schema."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'capture-refusal.db'}")

    def upgrade(connection: sa.Connection) -> None:
        """Create the additive diagnostic table from the migration definition."""
        with Operations.context(MigrationContext.configure(connection)):
            _MIGRATION.upgrade()

    try:
        async with engine.begin() as connection:
            await connection.run_sync(upgrade)
        yield async_sessionmaker(engine)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_newest_attempt_replaces_diagnostic_and_retries_preserve_it(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Persist only the latest deferred capture for each wallet.

    Given: A committed diagnostic for a wallet's still-authoritative verdict.
    When: An older attempt, a replay, and a distinct newer attempt are written in that order.
    Then: The replay leaves all fields intact and the newer attempt replaces the full diagnostic.
    """
    async with sessions.begin() as writer:
        await record_margin_cash_capture_refusal(writer, _FIRST)
    async with sessions.begin() as writer:
        await record_margin_cash_capture_refusal(
            writer, replace(_FIRST, account_state_id=29, reason="balances_unavailable")
        )
        await record_margin_cash_capture_refusal(
            writer, replace(_FIRST, reason="open_orders_unavailable")
        )
    async with sessions() as reader:
        assert await load_margin_cash_capture_refusals(reader, [_WALLET]) == {_WALLET: _FIRST}

    offset = timezone(timedelta(hours=2))
    newest = replace(
        _FIRST,
        verdict_observation_id=11,
        method_config_revision_id=21,
        account_state_id=31,
        evaluated_at=_FIRST.evaluated_at.astimezone(offset) + timedelta(seconds=1),
        reason="open_orders_unavailable",
    )
    async with sessions.begin() as writer:
        await record_margin_cash_capture_refusal(writer, newest)
    async with sessions() as reader:
        result = await load_margin_cash_capture_refusals(reader, [_WALLET])
        assert result == {_WALLET: newest}
        assert result[_WALLET].evaluated_at.tzinfo is UTC


@pytest.mark.asyncio
async def test_postgresql_upsert_replaces_only_a_newer_wallet_attempt() -> None:
    """Keep the monotonic write condition in the PostgreSQL statement.

    Given: A reconciliation transaction on PostgreSQL.
    When: It records a deferred capture refusal.
    Then: The statement conflicts by wallet and updates only for a newer account state.
    """
    session = AsyncMock(spec=AsyncSession)
    session.get_bind.return_value.dialect = postgresql.dialect()

    await record_margin_cash_capture_refusal(session, _FIRST)

    assert session.execute.await_count == 1
    statement = session.execute.await_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (wallet_public_id) DO UPDATE" in sql
    assert f"WHERE excluded.account_state_id > {_TABLE}.account_state_id" in sql
    session.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_reads_keep_wallet_scope_and_skip_empty_selection(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Return only the already-selected wallets in a shared read.

    Given: Two committed diagnostics on different wallets.
    When: A reader selects both, selects just one, or has no wallets in scope.
    Then: A batched read is restricted to that scope and an empty scope makes no query.
    """
    other = replace(_FIRST, wallet_public_id=_OTHER_WALLET, reason="balances_unavailable")
    async with sessions.begin() as writer:
        await record_margin_cash_capture_refusal(writer, _FIRST)
        await record_margin_cash_capture_refusal(writer, other)
    async with sessions() as reader:
        assert await load_margin_cash_capture_refusals(reader, {_WALLET, _OTHER_WALLET}) == {
            _WALLET: _FIRST,
            _OTHER_WALLET: other,
        }
        assert await load_margin_cash_capture_refusals(reader, [_OTHER_WALLET]) == {
            _OTHER_WALLET: other
        }
    empty_reader = AsyncMock(spec=AsyncSession)
    assert await load_margin_cash_capture_refusals(empty_reader, []) == {}
    empty_reader.scalars.assert_not_awaited()


@pytest.mark.asyncio
async def test_diagnostic_rolls_back_with_wallet_transaction(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Preserve caller-controlled transaction ownership.

    Given: A new deferred diagnostic flushed in the reconciliation transaction.
    When: The caller rolls back that transaction.
    Then: A new session reads no diagnostic for the wallet.
    """
    async with sessions() as writer:
        await record_margin_cash_capture_refusal(writer, _FIRST)
        await writer.flush()
        await writer.rollback()
    async with sessions() as reader:
        assert await load_margin_cash_capture_refusals(reader, [_WALLET]) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["", "x" * 65], ids=["empty", "overlong"])
async def test_migration_bounds_the_reason_string(
    sessions: async_sessionmaker[AsyncSession], reason: str
) -> None:
    """Apply the diagnostic length bound on SQLite as well as native VARCHAR backends.

    Given: The deployed schema and a refusal whose reason length falls outside its bound.
    When: The caller attempts to commit the diagnostic.
    Then: The database rejects it and the wallet remains free of diagnostic rows.
    """
    with pytest.raises(sa.exc.IntegrityError, match="ck_margin_cash_capture_refusal_reason"):
        async with sessions.begin() as writer:
            await record_margin_cash_capture_refusal(writer, replace(_FIRST, reason=reason))
    async with sessions() as reader:
        assert await load_margin_cash_capture_refusals(reader, [_WALLET]) == {}


def test_downgrade_removes_only_diagnostics() -> None:
    """Ensure the additive migration never rewrites verdict data.

    Given: A database with an existing reconciliation observation.
    When: Revision 0101 is upgraded and downgraded.
    Then: Only the diagnostics table is removed and the observation is preserved.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE portfolio_reconciliation_observations (id INTEGER PRIMARY KEY)"
            )
            connection.exec_driver_sql(
                "INSERT INTO portfolio_reconciliation_observations (id) VALUES (10)"
            )
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
                assert sa.inspect(connection).has_table(_TABLE)
                _MIGRATION.downgrade()
            assert not sa.inspect(connection).has_table(_TABLE)
            assert (
                connection.exec_driver_sql(
                    "SELECT id FROM portfolio_reconciliation_observations"
                ).scalar_one()
                == 10
            )
    finally:
        engine.dispose()
