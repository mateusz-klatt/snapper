"""Verify the immutable loan evidence link to an exact certified cash cut."""

from collections.abc import AsyncIterator
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid7

import pytest
from sqlalchemy import Column
from sqlalchemy import MetaData
from sqlalchemy import String
from sqlalchemy import Table
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data.margin_cash_cut_loan_store import MarginCashCreditLine
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import PortfolioMarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import _install_guards
from snapper.data.margin_cash_cut_loan_store import append_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_cut_loan_store import create_margin_cash_cut_loan_evidence_schema
from snapper.data.margin_cash_cut_loan_store import drop_margin_cash_cut_loan_evidence_schema
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import create_margin_cash_loan_baseline_schema
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.models import Base
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueLedgerWindowObservation
from tests.data.test_margin_cash_loan_baseline import _NOW
from tests.data.test_margin_cash_loan_baseline import _RAW_ACCOUNT
from tests.data.test_margin_cash_loan_baseline import _baseline
from tests.data.test_margin_cash_opening_store import _cut
from tests.data.test_margin_cash_opening_store import _method

_CUT_TABLES = (
    PortfolioReconciliationMethodConfig.__table__,
    VenueLedgerWindowObservation.__table__,
    PortfolioMarginCashCut.__table__,
)


@pytest.fixture
async def session() -> AsyncIterator[AsyncSession]:
    """Use isolated cash-cut, baseline, and link tables with real foreign keys.

    Yields:
        Session backed by a disposable in-memory database.
    """
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("PRAGMA foreign_keys = ON")
            await conn.exec_driver_sql("PRAGMA recursive_triggers = OFF")
            await conn.run_sync(lambda sync: Base.metadata.create_all(sync, tables=_CUT_TABLES))
            await conn.run_sync(create_margin_cash_loan_baseline_schema)
            await conn.run_sync(create_margin_cash_cut_loan_evidence_schema)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


async def _evidence(session: AsyncSession) -> MarginCashCutLoanEvidence:
    """Persist the parent cut and witnessed baseline under the test transaction."""
    cut = await _cut(session, await _method(session), 1, "1000")
    scope = MarginCashLoanBaselineScope(
        cut.wallet_public_id,
        kraken_spot_loan_account_hash(_RAW_ACCOUNT),
        cut.credential_public_id,
        cut.credential_timestamp,
    )
    baseline = _baseline(scope)
    assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
    return MarginCashCutLoanEvidence(cut.public_id, baseline.public_id, "a" * 64, "zero")


@pytest.mark.parametrize("classification", ["zero", "not_reported"])
async def test_exact_link_round_trip_and_replay(
    session: AsyncSession, classification: MarginCashCreditLine
) -> None:
    """Append and retrieve one immutable cut loan link across transaction boundaries.

    Given: A persisted cut and a witnessed baseline.
    When: The exact link is appended twice and queried by canonical cut identity.
    Then: The stored link agrees with both writes and rejects conflicting evidence.
    """
    async with session.begin():
        evidence = replace(await _evidence(session), trade_balance_credit_line=classification)
        assert await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id) is None
        assert await append_margin_cash_cut_loan_evidence(session, evidence) == evidence
        assert await append_margin_cash_cut_loan_evidence(session, evidence) == evidence
        with pytest.raises(ValueError, match="different loan evidence"):
            await append_margin_cash_cut_loan_evidence(
                session, replace(evidence, native_history_ref="b" * 64)
            )
    async with session.begin():
        assert (
            await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id.upper())
            == evidence
        )


async def test_link_requires_both_referenced_records(session: AsyncSession) -> None:
    """Check both foreign keys using the real parent schema.

    Given: A valid cut, a valid dated baseline, and unused identities.
    When: A link uses a missing cut or a missing baseline.
    Then: The database rejects both writes.
    """
    async with session.begin():
        evidence = await _evidence(session)
        for missing in (
            replace(evidence, cut_public_id=str(uuid7())),
            replace(evidence, baseline_public_id=str(uuid7())),
        ):
            with pytest.raises(IntegrityError, match="FOREIGN KEY constraint failed"):
                async with session.begin_nested():
                    await append_margin_cash_cut_loan_evidence(session, missing)


async def test_database_guards_link_and_denies_lossy_downgrade(session: AsyncSession) -> None:
    """Keep the association immutable even for direct SQL and SQLite REPLACE.

    Given: One durable cut link in a table without hidden row identities.
    When: Direct writes or a downgrade attempt to change or remove the link.
    Then: Every destructive action is refused and the original row stays readable.
    """
    async with session.begin():
        evidence = await _evidence(session)
        await append_margin_cash_cut_loan_evidence(session, evidence)
        model = PortfolioMarginCashCutLoanEvidence
        definition = await session.scalar(
            text("SELECT sql FROM sqlite_master WHERE name = :name").bindparams(
                name=model.__tablename__
            )
        )
        assert "WITHOUT ROWID" in definition
        updates = (
            delete(model),
            update(model).values(native_history_ref="b" * 64),
            insert(model)
            .prefix_with("OR REPLACE")
            .values(
                cut_public_id=evidence.cut_public_id,
                baseline_public_id=evidence.baseline_public_id,
                native_history_ref="b" * 64,
                trade_balance_credit_line="zero",
            ),
        )
        for statement in updates:
            with pytest.raises(IntegrityError, match="append-only"):
                async with session.begin_nested():
                    await session.execute(statement)
        connection = await session.connection()
        with pytest.raises(RuntimeError, match="loan evidence exists"):
            await connection.run_sync(drop_margin_cash_cut_loan_evidence_schema)
        assert await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id) == evidence


async def test_invalid_metadata_fails_at_value_and_schema_boundaries(session: AsyncSession) -> None:
    """Refuse malformed digests and unverified credit classifications.

    Given: Valid parent identities and two malformed link metadata values.
    When: Values reach the typed boundary and direct database inserts.
    Then: Neither boundary accepts those values.
    """
    async with session.begin():
        evidence = await _evidence(session)
        with pytest.raises(ValueError, match="lowercase SHA-256"):
            replace(evidence, native_history_ref="g" * 64)
        with pytest.raises(ValueError, match="credit line classification"):
            replace(evidence, trade_balance_credit_line="positive")
        for digest, classification, check_name in (
            ("g" * 64, "zero", "history_digest"),
            ("F" * 64, "zero", "history_digest"),
            ("a" * 63, "zero", "history_digest"),
            ("a" * 64, "positive", "credit_line"),
        ):
            with pytest.raises(IntegrityError, match=check_name):
                async with session.begin_nested():
                    await session.execute(
                        insert(PortfolioMarginCashCutLoanEvidence).values(
                            cut_public_id=evidence.cut_public_id,
                            baseline_public_id=evidence.baseline_public_id,
                            native_history_ref=digest,
                            trade_balance_credit_line=classification,
                        )
                    )


async def test_caller_can_roll_back_link_before_dropping_empty_schema(
    session: AsyncSession,
) -> None:
    """The caller owns the persistent transaction and can remove an unused table.

    Given: Two committed parents and a separately staged link.
    When: The caller rolls back the link transaction.
    Then: No link persists and the empty table can be dropped cleanly.
    """
    async with session.begin():
        evidence = await _evidence(session)
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await append_margin_cash_cut_loan_evidence(session, evidence)
    await session.begin()
    await append_margin_cash_cut_loan_evidence(session, evidence)
    await session.rollback()
    async with session.begin():
        assert await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id) is None
        connection = await session.connection()
        await connection.run_sync(drop_margin_cash_cut_loan_evidence_schema)
        present = await connection.run_sync(
            lambda sync: inspect(sync).has_table(PortfolioMarginCashCutLoanEvidence.__tablename__)
        )
        assert not present


def test_postgres_guards_include_truncate_and_replica_mode() -> None:
    """Inspect PostgreSQL guard DDL without opening a network connection.

    Given: A PostgreSQL migration connection with the shared trigger function.
    When: Guards are installed on the cut loan evidence table.
    Then: Both row mutations and truncation fail, including under replica mode.
    """
    connection = Mock(spec=Connection, dialect=postgresql.dialect())
    _install_guards(None, connection)
    statements = [str(call.args[0]) for call in connection.execute.call_args_list]
    assert any("BEFORE UPDATE OR DELETE" in sql and "FOR EACH ROW" in sql for sql in statements)
    assert any("BEFORE TRUNCATE" in sql and "FOR EACH STATEMENT" in sql for sql in statements)
    assert sum("ENABLE ALWAYS TRIGGER" in sql for sql in statements) == 2


def test_cut_link_revision_schema_ignores_evolving_model(monkeypatch: pytest.MonkeyPatch) -> None:
    """Preserve the revision 0094 link columns and foreign keys as the model evolves.

    Given: A future ORM table shape with different columns.
    When: The original schema helpers create and remove the empty link table.
    Then: The exact 0094 column names and foreign keys remain present until downgrade.
    """
    table_name = PortfolioMarginCashCutLoanEvidence.__tablename__
    evolved_table = Table(table_name, MetaData(), Column("future_only", String))
    monkeypatch.setattr(PortfolioMarginCashCutLoanEvidence, "__table__", evolved_table)
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            Base.metadata.create_all(conn, tables=_CUT_TABLES)
            create_margin_cash_loan_baseline_schema(conn)
            create_margin_cash_cut_loan_evidence_schema(conn)
            inspector = inspect(conn)
            assert tuple(column["name"] for column in inspector.get_columns(table_name)) == (
                "cut_public_id",
                "baseline_public_id",
                "native_history_ref",
                "trade_balance_credit_line",
            )
            assert {
                foreign_key["referred_table"]
                for foreign_key in inspector.get_foreign_keys(table_name)
            } == {
                "portfolio_margin_cash_cuts",
                "portfolio_margin_cash_loan_baselines",
            }
            drop_margin_cash_cut_loan_evidence_schema(conn)
            assert not inspect(conn).has_table(table_name)
    finally:
        engine.dispose()


async def test_guards_and_storage_reject_unsupported_dialects() -> None:
    """Refuse to install guards or persist cut loan links on unsupported dialects.

    Given: A connection and an open transaction targeting an unsupported SQL dialect.
    When: Guard installation and link append are attempted.
    Then: Both fail closed with NotImplementedError before mutating the database.
    """
    connection = Mock(spec=Connection, dialect=SimpleNamespace(name="unsupported"))
    with pytest.raises(NotImplementedError, match="guards unsupported"):
        _install_guards(None, connection)
    connection.execute.assert_not_called()

    evidence = MarginCashCutLoanEvidence(str(uuid7()), str(uuid7()), "a" * 64, "zero")
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.in_transaction.return_value = True
    mock_session.get.return_value = None
    mock_session.get_bind.return_value = SimpleNamespace(
        dialect=SimpleNamespace(name="unsupported")
    )
    with pytest.raises(NotImplementedError, match="storage unsupported"):
        await append_margin_cash_cut_loan_evidence(mock_session, evidence)


@pytest.mark.parametrize("same_winner", [True, False])
async def test_postgresql_concurrent_winner_replays_or_conflicts(same_winner: bool) -> None:
    """Re-read the winning row when PostgreSQL ON CONFLICT DO NOTHING loses a race.

    Given: A PostgreSQL transaction whose initial lookup saw no row and whose insert lost a race.
    When: Re-reading finds either the identical evidence or conflicting evidence.
    Then: Identical evidence replays cleanly while conflicting evidence raises ValueError.

    Args:
        same_winner: Whether the winning row matches the attempted evidence.
    """
    evidence = MarginCashCutLoanEvidence(str(uuid7()), str(uuid7()), "a" * 64, "zero")
    winning_ref = evidence.native_history_ref if same_winner else "b" * 64
    winning_row = SimpleNamespace(
        cut_public_id=evidence.cut_public_id,
        baseline_public_id=evidence.baseline_public_id,
        native_history_ref=winning_ref,
        trade_balance_credit_line=evidence.trade_balance_credit_line,
    )
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.in_transaction.return_value = True
    mock_session.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    mock_session.get.side_effect = [None, winning_row]
    mock_session.scalar.return_value = None

    if same_winner:
        assert await append_margin_cash_cut_loan_evidence(mock_session, evidence) == evidence
    else:
        with pytest.raises(ValueError, match="different loan evidence"):
            await append_margin_cash_cut_loan_evidence(mock_session, evidence)

    statement = mock_session.scalar.await_args.args[0]
    compiled = str(statement.compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (cut_public_id) DO NOTHING" in compiled
    mock_session.commit.assert_not_awaited()
