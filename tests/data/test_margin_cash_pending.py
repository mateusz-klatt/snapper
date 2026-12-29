"""Tests for deferred promotion evidence from a live Kraken cash observation."""

from collections.abc import AsyncIterator
from collections.abc import Iterator
from contextlib import contextmanager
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
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.core.json_types import JsonObject
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingDisposition
from snapper.data.margin_cash_pending import MarginCashPendingDispositionConflictError
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import _values
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_pending import install_margin_cash_pending_capture_guards
from snapper.data.margin_cash_pending import list_eligible_margin_cash_pending
from snapper.data.margin_cash_pending import list_expired_margin_cash_pending
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_pending import record_margin_cash_pending_disposition
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_OBSERVATION_CERTIFICATE_FK
from snapper.data.margin_cash_verdict_schema import downgrade_margin_cash_verdict_schema
from snapper.data.models import Base
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerWindowObservation
from tests.data.test_margin_cash_verdict_schema import _observation
from tests.data.test_margin_cash_verdict_schema import _state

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
            await conn.run_sync(PortfolioMarginCashPendingDisposition.__table__.create)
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
async def test_eligible_selection_pins_every_scope_and_limits_newest_first(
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
        ) == [newer]
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=50
        ) == [newer, oldest]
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
        await session.execute(
            sa.insert(PortfolioMarginCashPendingCapture).values(
                {**_values(capture), "raw_evidence_json": "[]"}
            )
        )
        with pytest.raises(RuntimeError, match="Stored margin cash pending evidence"):
            await list_eligible_margin_cash_pending(
                session, capture.scope, wire_end_at=_COMPLETE, now=_NEXT_PASS, limit=1
            )


@contextmanager
def sqlite_legacy_cash_writer_layout() -> Iterator[Connection]:
    """Build the real predecessor tables and install one legacy margin verdict.

    Yields:
        SQLite connection with the revision immediately before writer migration 0094.
    """
    predecessor_tables = (
        PortfolioReconciliationMethodConfig.__table__,
        VenueLedgerWindowObservation.__table__,
        PortfolioMarginCashCut.__table__,
        PortfolioMarginCashCertificate.__table__,
        PortfolioReconciliationObservation.__table__,
        PortfolioReconciliationState.__table__,
    )
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql("PRAGMA foreign_keys=ON")
            Base.metadata.create_all(conn, tables=predecessor_tables)
            with Operations.context(MigrationContext.configure(conn)):
                downgrade_margin_cash_verdict_schema()
            observation = sa.Table(
                PortfolioReconciliationObservation.__tablename__, sa.MetaData(), autoload_with=conn
            )
            state = sa.Table(
                PortfolioReconciliationState.__tablename__, sa.MetaData(), autoload_with=conn
            )
            conn.execute(observation.insert(), _observation("error"))
            conn.execute(state.insert(), _state("error"))
            yield conn
    finally:
        engine.dispose()


def test_pending_migration_roundtrip_matches_model() -> None:
    """Verify that the integrated writer migration preserves the legacy placeholder.

    Given: The real legacy margin verdict, receipts, and cut evidence tables.
    When: Migration 0094 upgrades and then downgrades that database.
    Then: The pending table matches its model and the historical verdict survives both steps.
    """
    migration = import_module("snapper.data.migrations.versions.0094_margin_cash_writer_evidence")
    with sqlite_legacy_cash_writer_layout() as conn, Operations.context(
        MigrationContext.configure(conn)
    ):
        observation_name = PortfolioReconciliationObservation.__tablename__
        migration.upgrade()
        table = PortfolioMarginCashPendingCapture.__table__
        inspector = sa.inspect(conn)
        assert inspector.has_table("portfolio_margin_cash_loan_baselines")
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
        assert set(
            conn.scalars(
                sa.text(
                    "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = :name"
                ),
                {"name": table.name},
            )
        ) == {
            "margin_pending_capture_update_guard",
            "margin_pending_capture_delete_guard",
            "margin_pending_capture_insert_guard",
        }
        for name in (table.name, PortfolioMarginCashPendingDisposition.__tablename__):
            sqlite_ddl = conn.scalar(
                sa.text("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = :name"),
                {"name": name},
            )
            assert "WITHOUT ROWID" in sqlite_ddl
        assert MARGIN_CASH_OBSERVATION_CERTIFICATE_FK in {
            key["name"] for key in inspector.get_foreign_keys(observation_name)
        }
        migration.downgrade()
        assert not sa.inspect(conn).has_table(table.name)
        assert not sa.inspect(conn).has_table("portfolio_margin_cash_loan_baselines")
        assert not sa.inspect(conn).get_foreign_keys(observation_name)
        restored = sa.Table(observation_name, sa.MetaData(), autoload_with=conn)
        assert conn.scalar(sa.select(restored.c.evaluation_status)) == "error"


@pytest.mark.asyncio
async def test_terminal_disposition_is_idempotent_and_excludes_settled_candidate(
    session: AsyncSession,
) -> None:
    """Keep terminal decisions durable whilst leaving the original candidate intact.

    Given: Two fresh candidates of different ages in one wallet.
    When: The newest is settled and then retried with both exact and different evidence.
    Then: The exact retry succeeds idempotently and the oldest candidate can proceed.
    """
    scope = _scope()
    older = _capture(scope)
    newest = replace(_capture(scope), completed_at=_COMPLETE + timedelta(seconds=1))
    outcome = MarginCashPendingDisposition(newest.public_id, "settled", "cut_settled", _NEXT_PASS)
    async with session.begin():
        assert await append_margin_cash_pending(session, older)
        assert await append_margin_cash_pending(session, newest)
        assert await record_margin_cash_pending_disposition(
            session, scope.wallet_public_id, outcome
        )
        assert not await record_margin_cash_pending_disposition(
            session, scope.wallet_public_id, outcome
        )
        with pytest.raises(
            MarginCashPendingDispositionConflictError, match="different disposition"
        ):
            await record_margin_cash_pending_disposition(
                session, scope.wallet_public_id, replace(outcome, reason="different")
            )
        assert await list_eligible_margin_cash_pending(
            session, scope, wire_end_at=_NEXT_PASS, now=_NEXT_PASS, limit=1
        ) == [older]
        assert await session.get(PortfolioMarginCashPendingCapture, newest.public_id) is not None


@pytest.mark.asyncio
async def test_expired_dispositions_include_old_revisions_and_keep_audit_evidence(
    session: AsyncSession,
) -> None:
    """Audit expired candidates across revisions under the same wallet lock.

    Given: An expired candidate from an old credential and a still-fresh candidate.
    When: The wallet records the expired candidate's first terminal outcome.
    Then: The original candidate and its reason remain and the expired queue excludes it.
    """
    current = _scope()
    old = replace(current, credential_public_id=str(uuid7()))
    expired = _capture(old)
    fresh = replace(_capture(current), authoritative_until=_DEADLINE + timedelta(minutes=1))
    different_wallet = _capture(_scope())
    now = _DEADLINE + timedelta(seconds=1)
    async with session.begin():
        for item in (expired, fresh, different_wallet):
            assert await append_margin_cash_pending(session, item)
        assert not await list_expired_margin_cash_pending(
            session, current.wallet_public_id, now=_DEADLINE, limit=10
        )
        assert not await list_expired_margin_cash_pending(
            session, current.wallet_public_id, now=now, limit=0
        )
        assert await list_expired_margin_cash_pending(
            session, current.wallet_public_id, now=now, limit=10
        ) == [expired]
        outcome = MarginCashPendingDisposition(
            expired.public_id, "expired", "cut_account_evidence_expired", now
        )
        assert await record_margin_cash_pending_disposition(
            session, current.wallet_public_id, outcome
        )
        assert not await list_expired_margin_cash_pending(
            session, current.wallet_public_id, now=now, limit=10
        )
        recorded = await session.get(PortfolioMarginCashPendingDisposition, expired.public_id)
        assert recorded is not None
        assert (recorded.status, recorded.reason, recorded.processed_at) == (
            "expired",
            "cut_account_evidence_expired",
            now,
        )


@pytest.mark.asyncio
async def test_disposition_refuses_wrong_wallet_and_temporal_status(session: AsyncSession) -> None:
    """Ensure disposition scope and timing cannot rewrite the capture's original authority.

    Given: One persisted candidate and a valid refusal for it.
    When: A foreign wallet or inconsistent terminal clock is supplied.
    Then: Neither invalid decision becomes audit evidence.
    """
    scope = _scope()
    candidate = _capture(scope)
    outcome = MarginCashPendingDisposition(candidate.public_id, "refused", "quiet_band", _NEXT_PASS)
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await record_margin_cash_pending_disposition(session, scope.wallet_public_id, outcome)
    async with session.begin():
        assert await append_margin_cash_pending(session, candidate)
        with pytest.raises(ValueError, match="no candidate in this wallet"):
            await record_margin_cash_pending_disposition(session, str(uuid7()), outcome)
        with pytest.raises(ValueError, match="candidate time bounds"):
            await record_margin_cash_pending_disposition(
                session, scope.wallet_public_id, replace(outcome, processed_at=_START)
            )
        with pytest.raises(ValueError, match="candidate time bounds"):
            await record_margin_cash_pending_disposition(
                session, scope.wallet_public_id, replace(outcome, status="expired")
            )
        with pytest.raises(ValueError, match="candidate time bounds"):
            await record_margin_cash_pending_disposition(
                session,
                scope.wallet_public_id,
                replace(outcome, processed_at=_DEADLINE + timedelta(seconds=1)),
            )
        assert await record_margin_cash_pending_disposition(
            session, scope.wallet_public_id, outcome
        )


def test_disposition_requires_a_terminal_status_and_nonempty_reason() -> None:
    """Require a recognizable auditable terminal decision.

    Given: A candidate identifier and a processing clock.
    When: A disposition omits its rationale or supplies a non-terminal state.
    Then: It cannot be recorded by the append-only disposition store.
    """
    public_id = str(uuid7())
    with pytest.raises(ValueError, match="requires a reason"):
        MarginCashPendingDisposition(public_id, "expired", "   ", _DEADLINE)
    with pytest.raises(ValueError, match="Invalid margin cash pending disposition status"):
        MarginCashPendingDisposition(public_id, "pending", "no evidence", _DEADLINE)


def test_capture_guard_ddl_protects_postgresql_evidence_in_replica_mode() -> None:
    """Install the shared PostgreSQL mutation guard for both mutation paths.

    Given: The PostgreSQL dialect on the pending capture table.
    When: The pending capture triggers are installed.
    Then: Row changes and truncations are blocked even in replica mode.
    """
    connection = MagicMock(spec=Connection)
    connection.dialect = postgresql.dialect()
    install_margin_cash_pending_capture_guards(connection)
    table = PortfolioMarginCashPendingCapture.__tablename__
    function = "margin_cash_reject_evidence_mutation"
    assert [str(call.args[0]) for call in connection.execute.call_args_list[1:]] == [
        (
            f"CREATE TRIGGER margin_pending_capture_row_guard BEFORE UPDATE OR DELETE ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER margin_pending_capture_row_guard",
        (
            f"CREATE TRIGGER margin_pending_capture_statement_guard BEFORE TRUNCATE ON {table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER margin_pending_capture_statement_guard",
    ]
    assert f"CREATE OR REPLACE FUNCTION {function}()" in str(
        connection.execute.call_args_list[0].args[0]
    )


def test_capture_guard_ddl_rejects_an_unsupported_dialect() -> None:
    """Refuse to install pending capture storage without mutation protection.

    Given: A dialect with no capture mutation guards.
    When: The pending capture trigger installation is requested.
    Then: Installation fails before issuing any DDL.
    """
    connection = MagicMock(spec=Connection)
    connection.dialect = SimpleNamespace(name="unsupported")
    with pytest.raises(NotImplementedError, match="guards are unsupported"):
        install_margin_cash_pending_capture_guards(connection)
    connection.execute.assert_not_called()


@pytest.mark.asyncio
async def test_capture_sqlite_triggers_preserve_original_evidence(session: AsyncSession) -> None:
    """Block direct changes and replacements of a stored pending capture.

    Given: A durable capture and SQLite with implicit replacement deletes unguarded.
    When: Direct writes try to overwrite, delete or replace the capture.
    Then: Each write fails and the exact original evidence remains available.
    """
    candidate = _capture(_scope())
    model = PortfolioMarginCashPendingCapture
    async with session.begin():
        await session.execute(sa.text("PRAGMA recursive_triggers = OFF"))
        assert await append_margin_cash_pending(session, candidate)
        changed = _values(replace(candidate, raw_evidence={"tampered": True}))
        mutations = (
            sa.update(model).values(raw_evidence_json=changed["raw_evidence_json"]),
            sa.delete(model),
            sa.insert(model).prefix_with("OR REPLACE").values(changed),
        )
        for operation in mutations:
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                await session.execute(operation)
        table = model.__tablename__
        columns = ", ".join(changed)
        values = ", ".join(":replacement_id" if name == "public_id" else name for name in changed)
        with pytest.raises(sa.exc.OperationalError, match="no column named rowid"):
            await session.execute(
                sa.text(
                    f"INSERT OR REPLACE INTO {table} (rowid, {columns}) "
                    f"SELECT rowid, {values} FROM {table}"
                ),
                {"replacement_id": str(uuid7())},
            )
        assert await load_margin_cash_pending(session, candidate.public_id) == candidate


@pytest.mark.asyncio
async def test_disposition_sqlite_trigger_preserves_first_decision(session: AsyncSession) -> None:
    """Block direct UPDATE, DELETE and SQLite REPLACE of a recorded disposition.

    Given: A candidate with a stored terminal refusal.
    When: Direct writes try to overwrite or delete the disposition.
    Then: The SQLite guards preserve the original terminal evidence.
    """
    scope = _scope()
    candidate = _capture(scope)
    outcome = MarginCashPendingDisposition(candidate.public_id, "refused", "quiet_band", _NEXT_PASS)
    async with session.begin():
        assert await append_margin_cash_pending(session, candidate)
        assert await record_margin_cash_pending_disposition(
            session, scope.wallet_public_id, outcome
        )
        model = PortfolioMarginCashPendingDisposition
        mutations = (
            sa.update(model).values(reason="new"),
            sa.delete(model),
            sa.insert(model)
            .prefix_with("OR REPLACE")
            .values(
                pending_capture_public_id=candidate.public_id,
                status="refused",
                reason="new",
                processed_at=_NEXT_PASS,
            ),
        )
        for operation in mutations:
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                await session.execute(operation)
        recorded = await session.get(model, candidate.public_id)
        assert recorded is not None and recorded.reason == "quiet_band"


@pytest.mark.asyncio
async def test_disposition_refuses_unknown_database_dialect() -> None:
    """Require SQLite or PostgreSQL atomic conflict support for terminal dispositions.

    Given: A valid candidate and no recorded disposition on an unsupported SQL dialect.
    When: Recording the terminal disposition is attempted.
    Then: The operation fails closed with NotImplementedError before issuing an insert.
    """
    scope = _scope()
    candidate = _capture(scope)
    outcome = MarginCashPendingDisposition(
        candidate.public_id, "settled", "cut_settled", _NEXT_PASS
    )
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.in_transaction.return_value = True
    mock_session.get_bind.return_value = SimpleNamespace(
        dialect=SimpleNamespace(name="unsupported")
    )
    mock_session.get.side_effect = [
        SimpleNamespace(
            wallet_public_id=scope.wallet_public_id,
            completed_at=candidate.completed_at,
            authoritative_until=candidate.authoritative_until,
        ),
        None,
    ]
    with pytest.raises(NotImplementedError, match="unsupported"):
        await record_margin_cash_pending_disposition(mock_session, scope.wallet_public_id, outcome)


@pytest.mark.asyncio
@pytest.mark.parametrize("same_winner", [True, False])
async def test_postgresql_disposition_competing_winner_replays_or_conflicts(
    same_winner: bool,
) -> None:
    """Load and compare the winning disposition after a concurrent PostgreSQL insert race.

    Given: A PostgreSQL transaction whose disposition insert conflicts with a concurrent writer.
    When: Loading the winning disposition returns an identical or different decision.
    Then: Identical decisions return False and conflicting decisions raise ConflictError.

    Args:
        same_winner: Whether the winning disposition matches the attempted outcome.
    """
    scope = _scope()
    candidate = _capture(scope)
    outcome = MarginCashPendingDisposition(
        candidate.public_id, "settled", "cut_settled", _NEXT_PASS
    )
    winner = SimpleNamespace(
        status=outcome.status,
        reason=outcome.reason if same_winner else "different_reason",
        processed_at=outcome.processed_at,
    )
    winner_result = MagicMock()
    winner_result.one.return_value = winner
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.in_transaction.return_value = True
    mock_session.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    mock_session.get.side_effect = [
        SimpleNamespace(
            wallet_public_id=scope.wallet_public_id,
            completed_at=candidate.completed_at,
            authoritative_until=candidate.authoritative_until,
        ),
        None,
    ]
    mock_session.scalar.return_value = None
    mock_session.scalars.return_value = winner_result

    if same_winner:
        assert not await record_margin_cash_pending_disposition(
            mock_session, scope.wallet_public_id, outcome
        )
    else:
        with pytest.raises(
            MarginCashPendingDispositionConflictError, match="different disposition"
        ):
            await record_margin_cash_pending_disposition(
                mock_session, scope.wallet_public_id, outcome
            )

    statement = mock_session.scalar.await_args.args[0]
    compiled = str(statement.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (pending_capture_public_id) DO NOTHING" in compiled
    mock_session.commit.assert_not_awaited()
