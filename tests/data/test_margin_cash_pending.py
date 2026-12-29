"""Tests for deferred promotion evidence from a live Kraken cash observation."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.core.json_types import JsonObject
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingCapture
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_pending import list_eligible_margin_cash_pending

_START = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_COMPLETE = _START + timedelta(seconds=20)
_NEXT_PASS = _START + timedelta(minutes=4)
_DEADLINE = _START + timedelta(minutes=5)


def _scope() -> MarginCashPendingScope:
    """Build the exact wallet, classification and native credential revision."""
    return MarginCashPendingScope(
        wallet_public_id=str(uuid7()),
        method_config_public_id=str(uuid7()),
        method_config_revision_id=3,
        account_scope="native-kraken-account",
        credential_public_id=str(uuid7()),
        credential_timestamp=_START - timedelta(days=1),
    )


def _capture(scope: MarginCashPendingScope) -> MarginCashPendingCapture:
    """Build one raw account attempt without claiming absence of liabilities."""
    return MarginCashPendingCapture(
        public_id=str(uuid7()),
        scope=scope,
        venue_account_state_id=107,
        venue_account_state_public_id=str(uuid7()),
        venue_account_observation_id=109,
        started_at=_START,
        completed_at=_COMPLETE,
        authoritative_until=_DEADLINE,
        watermark_before=101,
        watermark_after=101,
        raw_evidence={"balances": {"ZEUR": {"balance": "10.0000"}}, "orders": []},
    )


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Isolate the pending table and always dispose the scratch database.

    Args:
        tmp_path: Scratch directory owned by this test.

    Yields:
        Session backed by an isolated SQLite file.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'margin-capture.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(PortfolioMarginCashPendingCapture.__table__.create)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_capture_is_not_visible_as_ready_until_a_later_wire_end(
    session: AsyncSession,
) -> None:
    """Recover the same immutable capture once a later receipt can cover it.

    Given: A committed candidate with its original account authority deadline.
    When: Ledger windows end before or exactly at capture completion.
    Then: The later window can select the capture until its original deadline.
    """
    scope = _scope()
    capture = _capture(scope)
    async with session.begin():
        assert await append_margin_cash_pending(session, capture)
        assert not await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_START, now=_COMPLETE, limit=1
        )

    async with session.begin():
        ready = await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_COMPLETE, now=_NEXT_PASS, limit=1
        )
        assert ready == [capture]
        assert not await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_COMPLETE, now=_DEADLINE + timedelta(seconds=1), limit=1
        )
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_COMPLETE, now=_DEADLINE, limit=1
        ) == [capture]


@pytest.mark.asyncio
async def test_exact_capture_retry_does_not_replace_original(session: AsyncSession) -> None:
    """Keep immutable evidence when the same candidate ID is retried.

    Given: A candidate and two retries sharing its public ID.
    When: One retry reorders JSON keys and the other changes a watermark.
    Then: The exact replay is accepted and the altered evidence is rejected.
    """
    scope = _scope()
    capture = _capture(scope)
    with_keys_reordered = replace(
        capture, raw_evidence={"orders": [], "balances": {"ZEUR": {"balance": "10.0000"}}}
    )
    different = replace(capture, watermark_after=capture.watermark_after + 1)
    async with session.begin():
        assert await append_margin_cash_pending(session, capture)
        assert not await append_margin_cash_pending(session, with_keys_reordered)
        with pytest.raises(ValueError, match="different evidence"):
            await append_margin_cash_pending(session, different)

    async with session.begin():
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=2
        ) == [capture]


@pytest.mark.asyncio
async def test_eligible_selection_pins_every_scope_and_limits_oldest_first(
    session: AsyncSession,
) -> None:
    """Apply the query limit after full evidence scope matching.

    Given: Two eligible captures and candidates from foreign scopes.
    When: The current scope requests one or more eligible captures.
    Then: Foreign account, wallet, config and credential candidates are excluded.
    """
    scope = _scope()
    oldest = _capture(scope)
    newer = replace(_capture(scope), completed_at=_COMPLETE + timedelta(seconds=5))
    foreign_scopes = (
        replace(scope, wallet_public_id=str(uuid7())),
        replace(scope, method_config_public_id=str(uuid7())),
        replace(scope, method_config_revision_id=scope.method_config_revision_id + 1),
        replace(scope, account_scope="different-native-account"),
        replace(scope, credential_public_id=str(uuid7())),
        replace(scope, credential_timestamp=scope.credential_timestamp + timedelta(seconds=1)),
    )
    async with session.begin():
        for capture in (newer, oldest, *map(_capture, foreign_scopes)):
            assert await append_margin_cash_pending(session, capture)
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=1
        ) == [oldest]
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=50
        ) == [oldest, newer]
        assert not await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=0
        )


@pytest.mark.asyncio
async def test_pending_storage_requires_transaction_and_never_commits(
    session: AsyncSession,
) -> None:
    """Keep all candidate writes within the caller's transaction.

    Given: A session without an active transaction.
    When: Storage is called before beginning and then inside a rolled-back transaction.
    Then: Outside calls fail and rollback removes the candidate.
    """
    scope = _scope()
    capture = _capture(scope)
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await append_margin_cash_pending(session, capture)
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=1
        )

    await session.begin()
    assert await append_margin_cash_pending(session, capture)
    await session.rollback()
    async with session.begin():
        assert not await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=1
        )


@pytest.mark.asyncio
async def test_postgresql_append_uses_exact_conflict_key() -> None:
    """Keep the same native retry key on PostgreSQL.

    Given: A PostgreSQL-bound session with an active caller transaction.
    When: The append is compiled and executed by the mock.
    Then: It uses the public ID conflict target and leaves commit to the caller.
    """
    capture = _capture(_scope())
    session = AsyncMock(spec=AsyncSession)
    session.in_transaction.return_value = True
    session.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    session.scalar.return_value = capture.public_id
    assert await append_margin_cash_pending(session, capture)
    statement = session.scalar.await_args.args[0]
    assert "ON CONFLICT (public_id) DO NOTHING" in str(
        statement.compile(dialect=postgresql.dialect())
    )
    session.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_pending_insert_refuses_unknown_database_dialect() -> None:
    """Require backend support for atomic conflict handling.

    Given: An active transaction on an unsupported SQL dialect.
    When: A candidate is appended.
    Then: The operation fails before inserting evidence.
    """
    session = AsyncMock(spec=AsyncSession)
    session.in_transaction.return_value = True
    session.get_bind.return_value = SimpleNamespace(dialect=SimpleNamespace(name="unsupported"))
    with pytest.raises(NotImplementedError, match="unsupported"):
        await append_margin_cash_pending(session, _capture(_scope()))


def test_pending_dataclasses_validate_and_canonicalize_provenance() -> None:
    """Normalize capture identity and preserve causal evidence boundaries.

    Given: An original capture with valid identity and timing.
    When: Aliased, naive, inverted, or unscoped variants are constructed.
    Then: Equivalent times and IDs normalize and invalid evidence is rejected.
    """
    scope = _scope()
    original = _capture(scope)
    alternate_zone = timezone(timedelta(hours=2))
    capture = replace(
        original,
        public_id=original.public_id.upper(),
        started_at=original.started_at.astimezone(alternate_zone),
    )
    assert capture == original
    assert capture.started_at.tzinfo == UTC

    with pytest.raises(ValueError, match="live Kraken Spot"):
        replace(scope, exchange=cast(Literal["kraken"], "kraken_futures"))
    with pytest.raises(ValueError, match="native account identity"):
        replace(scope, account_scope=" account ")
    with pytest.raises(ValueError, match="integer boundary"):
        replace(original, watermark_after=100)
    with pytest.raises(ValueError, match="integer boundary"):
        replace(original, venue_account_observation_id=True)
    with pytest.raises(ValueError, match="timezone aware"):
        replace(original, started_at=_START.replace(tzinfo=None))
    with pytest.raises(ValueError, match="invalid capture interval"):
        replace(original, authoritative_until=_START)


@pytest.mark.asyncio
async def test_pending_capture_rejects_non_object_and_nonfinite_evidence(
    session: AsyncSession,
) -> None:
    """Reject corrupt JSON-shaped account evidence at the storage boundary.

    Given: Non-object, nonfinite, and valid evidence variants.
    When: They are written or injected directly into a scratch row.
    Then: Invalid writes and corrupted reads fail closed.
    """
    capture = _capture(_scope())
    async with session.begin():
        with pytest.raises(ValueError, match="JSON object"):
            await append_margin_cash_pending(
                session, replace(capture, raw_evidence=cast(JsonObject, []))
            )
        with pytest.raises(ValueError, match="Out of range"):
            await append_margin_cash_pending(
                session, replace(capture, raw_evidence={"total": float("inf")})
            )
        assert await append_margin_cash_pending(session, capture)
        await session.execute(
            sa.update(PortfolioMarginCashPendingCapture).values(raw_evidence_json="[]")
        )
        with pytest.raises(RuntimeError, match="Stored margin cash pending evidence"):
            await list_eligible_margin_cash_pending(
                session, capture.scope, wire_end_at=_COMPLETE, now=_NEXT_PASS, limit=1
            )


def test_pending_migration_roundtrip_matches_model(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify the independent pending-table migration and model agree.

    Given: A disposable database and the 0096 Alembic operations.
    When: The migration upgrades and then downgrades that database.
    Then: Its columns and constraints match the model and the table is removed.
    """
    migration = import_module("snapper.data.migrations.versions.0096_margin_cash_writer_evidence")
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(conn)))
            migration.upgrade()
            table = PortfolioMarginCashPendingCapture.__table__
            inspector = sa.inspect(conn)
            assert {column["name"] for column in inspector.get_columns(table.name)} == set(
                table.columns.keys()
            )
            assert {index["name"] for index in inspector.get_indexes(table.name)} == {
                index.name for index in table.indexes
            }
            assert {check["name"] for check in inspector.get_check_constraints(table.name)} == {
                constraint.name
                for constraint in table.constraints
                if isinstance(constraint, sa.CheckConstraint)
            }
            migration.downgrade()
            assert not sa.inspect(conn).has_table(table.name)
    finally:
        engine.dispose()
