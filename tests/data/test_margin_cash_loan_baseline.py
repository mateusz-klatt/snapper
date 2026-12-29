"""Tests for independently witnessed Kraken loan-page baseline storage."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import _install_loan_baseline_guards
from snapper.data.margin_cash_loan_baseline import _values
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import create_margin_cash_loan_baseline_schema
from snapper.data.margin_cash_loan_baseline import drop_margin_cash_loan_baseline_schema
from snapper.data.margin_cash_loan_baseline import get_latest_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import get_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash

_NOW = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_RAW_ACCOUNT = "AA99SNAPTEST1234"
_OTHER_ACCOUNT = "AA00DIFFTEST5678"


def _scope() -> MarginCashLoanBaselineScope:
    """Build the verified wallet, opaque account digest and exact credential revision."""
    return MarginCashLoanBaselineScope(
        wallet_public_id=str(uuid7()),
        account_hash=kraken_spot_loan_account_hash(_RAW_ACCOUNT),
        credential_public_id=str(uuid7()),
        credential_timestamp=_NOW - timedelta(days=1),
    )


def _baseline(
    scope: MarginCashLoanBaselineScope, observed_at: datetime = _NOW
) -> MarginCashLoanBaseline:
    """Build agreeing, named witnesses with a small observation gap."""
    return MarginCashLoanBaseline(
        public_id=str(uuid7()),
        scope=scope,
        observed_at=observed_at,
        first_witness=MarginCashLoanWitness(
            witness_name="first-reviewer",
            witness_ref="record-a",
            account_hash=scope.account_hash,
            observed_at=observed_at - timedelta(minutes=2),
            flexline_loans_absent=True,
            onchain_loans_absent=True,
            snapshot_digest="1" * 64,
        ),
        second_witness=MarginCashLoanWitness(
            witness_name="second-reviewer",
            witness_ref="record-b",
            account_hash=scope.account_hash,
            observed_at=observed_at,
            flexline_loans_absent=True,
            onchain_loans_absent=True,
            snapshot_digest="2" * 64,
        ),
    )


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Build a database containing only the baseline storage tables.

    Args:
        tmp_path: Isolated scratch directory owned by this test.

    Yields:
        A disposable SQLAlchemy session for baseline storage.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'loan-baseline.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(create_margin_cash_loan_baseline_schema)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


def test_account_hash_is_stable_across_display_spellings() -> None:
    """Keep the original Kraken account identifier outside the stored key.

    Given: One supported public account ID and variations in display whitespace and case.
    When: Independent witnesses normalize and hash each spelling.
    Then: Equivalent spellings share a digest and malformed identifiers are rejected.
    """
    digest = kraken_spot_loan_account_hash(_RAW_ACCOUNT)
    assert digest == "39ab771faa8719d6e4b1b087e86daf736e3e7af60c65bb07f5fcc9fb6d4bfd4e"
    assert digest == kraken_spot_loan_account_hash(_RAW_ACCOUNT.lower())
    assert digest == kraken_spot_loan_account_hash(" aa99 snap\tTEST\u00a01234 ")
    assert digest != kraken_spot_loan_account_hash(_OTHER_ACCOUNT)
    assert _RAW_ACCOUNT not in digest
    for invalid in (
        "",
        "BA99SNAPTEST1234",
        "AA99-SNAP-TEST-1234",
        "AA99SNAPTEST123",
        "AA99SNAPTEſT1234",
    ):
        with pytest.raises(ValueError, match="native Kraken account"):
            kraken_spot_loan_account_hash(invalid)
    with pytest.raises(ValueError, match="canonical account hash"):
        replace(_scope(), account_hash=_RAW_ACCOUNT)


def test_witnesses_require_independent_names_refs_and_matching_account() -> None:
    """Reject duplicate or unrelated evidence before it reaches the storage boundary.

    Given: Two witnesses who affirm both Kraken Pro loan pages.
    When: A purported second witness reuses a name, reference or different account.
    Then: None of those variants can establish a baseline.
    """
    baseline = _baseline(_scope())
    second = baseline.second_witness
    first = baseline.first_witness
    for repeated in (
        replace(second, witness_name=first.witness_name.upper()),
        replace(second, witness_ref=first.witness_ref.upper()),
    ):
        with pytest.raises(ValueError, match="independent named witnesses"):
            replace(baseline, second_witness=repeated)
    foreign = replace(second, account_hash=kraken_spot_loan_account_hash(_OTHER_ACCOUNT))
    with pytest.raises(ValueError, match="different account"):
        replace(baseline, second_witness=foreign)
    with pytest.raises(ValueError, match="different account"):
        replace(baseline, first_witness=replace(first, account_hash=foreign.account_hash))
    with pytest.raises(ValueError, match="affirm no active Flexline"):
        replace(second, flexline_loans_absent=False)
    with pytest.raises(ValueError, match="affirm no active Onchain Borrow"):
        replace(second, onchain_loans_absent=False)
    with pytest.raises(ValueError, match="source must be the Kraken Pro loan pages"):
        replace(second, source="other")
    for invalid_digest in ("a" * 63, "g" * 64, "A" * 64):
        with pytest.raises(ValueError, match="lowercase SHA-256 snapshot digest"):
            replace(second, snapshot_digest=invalid_digest)
    with pytest.raises(ValueError, match="Invalid margin cash loan baseline witness"):
        replace(second, witness_ref="record\nwith newline")


def test_witness_clocks_bound_same_observation_and_loaded_credential() -> None:
    """Preserve the exact recent baseline boundary across witness order and timezone aliases.

    Given: Two independent witness observations from the same credential.
    When: The observations are stale, naive, before key creation, or supplied out of order.
    Then: Invalid evidence is rejected and equivalent clocks normalize to the same baseline.
    """
    baseline = _baseline(_scope())
    first, second = baseline.first_witness, baseline.second_witness
    reversed_pair = replace(
        baseline,
        observed_at=baseline.observed_at.astimezone(timezone(timedelta(hours=2))),
        first_witness=second,
        second_witness=first,
    )
    assert reversed_pair == baseline
    older_scope = replace(baseline.scope, credential_timestamp=_NOW - timedelta(days=2))
    final_eligible_pair = replace(
        baseline,
        scope=older_scope,
        first_witness=replace(first, observed_at=_NOW - timedelta(hours=24)),
    )
    assert final_eligible_pair.second_witness.observed_at == _NOW
    with pytest.raises(ValueError, match="timestamps are stale"):
        replace(
            baseline,
            scope=older_scope,
            first_witness=replace(first, observed_at=_NOW - timedelta(hours=24, microseconds=1)),
        )
    with pytest.raises(ValueError, match="timestamps are stale"):
        replace(baseline, observed_at=_NOW + timedelta(seconds=1))
    with pytest.raises(ValueError, match="timestamps are stale"):
        replace(baseline, scope=replace(baseline.scope, credential_timestamp=_NOW))
    with pytest.raises(ValueError, match="timezone aware"):
        replace(second, observed_at=_NOW.replace(tzinfo=None))


@pytest.mark.asyncio
async def test_baseline_append_and_uuid_read_never_store_raw_account(session: AsyncSession) -> None:
    """Keep an immutable, retrievable pair of witness references.

    Given: A recent matching witness pair and its opaque native account digest.
    When: The baseline is written and retried with exact or altered evidence.
    Then: Only one immutable row exists and it contains no raw account identifier.
    """
    baseline = _baseline(_scope())
    async with session.begin():
        assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
        assert not await append_margin_cash_loan_baseline(
            session, baseline, now=_NOW + timedelta(days=1)
        )
        with pytest.raises(ValueError, match="reused for different evidence"):
            await append_margin_cash_loan_baseline(
                session,
                replace(
                    baseline,
                    second_witness=replace(baseline.second_witness, witness_ref="new-reference"),
                ),
                now=_NOW,
            )
    async with session.begin():
        assert await get_margin_cash_loan_baseline(session, baseline.public_id.upper()) == baseline
        assert await get_margin_cash_loan_baseline(session, str(uuid7())) is None
        row = (await session.execute(sa.select(PortfolioMarginCashLoanBaseline.__table__))).one()
        assert _RAW_ACCOUNT not in repr(row)
        assert row._mapping["account_hash"] == baseline.scope.account_hash
        assert row._mapping["first_snapshot_digest"] == baseline.first_witness.snapshot_digest
        assert row._mapping["second_snapshot_digest"] == baseline.second_witness.snapshot_digest
        assert row._mapping["first_flexline_loans_absent"] is True
        assert row._mapping["second_onchain_loans_absent"] is True


@pytest.mark.asyncio
async def test_scoped_latest_read_is_bounded_by_credential_and_evidence_window(
    session: AsyncSession,
) -> None:
    """Read only matching baseline evidence available at the requested cutoff.

    Given: Observations from several revisions and accounts on the same wallet.
    When: The exact account and credential are read with inclusive time limits.
    Then: Only eligible matching history is returned and unavailable evidence stays empty.
    """
    scope = _scope()
    first = _baseline(scope)
    second_at = _NOW + timedelta(minutes=3)
    second = _baseline(scope, second_at)
    foreign_scopes = (
        replace(scope, wallet_public_id=str(uuid7())),
        replace(scope, account_hash=kraken_spot_loan_account_hash(_OTHER_ACCOUNT)),
        replace(scope, credential_public_id=str(uuid7())),
        replace(scope, credential_timestamp=scope.credential_timestamp + timedelta(seconds=1)),
    )
    async with session.begin():
        for item in (first, second, *(_baseline(foreign, second_at) for foreign in foreign_scopes)):
            assert await append_margin_cash_loan_baseline(session, item, now=second_at)
        assert (
            await get_latest_margin_cash_loan_baseline(
                session, scope, at_or_before=_NOW, not_before=_NOW
            )
            == first
        )
        assert (
            await get_latest_margin_cash_loan_baseline(
                session, scope, at_or_before=second_at, not_before=_NOW
            )
            == second
        )
        assert (
            await get_latest_margin_cash_loan_baseline(
                session, scope, at_or_before=second_at, not_before=second_at + timedelta(seconds=1)
            )
            is None
        )


@pytest.mark.asyncio
async def test_new_stale_and_future_observations_are_rejected(session: AsyncSession) -> None:
    """Block fresh acceptance of invalid witness time boundaries.

    Given: An unrecorded baseline with an exact observation instant.
    When: Receipt is too late or precedes the observation.
    Then: Both writes fail without changing storage.
    """
    baseline = _baseline(_scope())
    receipt_deadline = baseline.first_witness.observed_at + timedelta(hours=24)
    async with session.begin():
        for now in (receipt_deadline + timedelta(microseconds=1), _NOW - timedelta(seconds=1)):
            with pytest.raises(ValueError, match="stale or future"):
                await append_margin_cash_loan_baseline(session, baseline, now=now)
        assert await get_margin_cash_loan_baseline(session, baseline.public_id) is None
        assert await append_margin_cash_loan_baseline(session, baseline, now=receipt_deadline)


@pytest.mark.asyncio
async def test_baseline_storage_requires_transaction_and_never_commits(
    session: AsyncSession,
) -> None:
    """Leave lifetime of new evidence to the caller's wallet transaction.

    Given: A valid baseline and no open transaction.
    When: The caller attempts an outside write and then rolls back an inside write.
    Then: The outside write fails and the rollback leaves no witness row.
    """
    baseline = _baseline(_scope())
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
    await session.begin()
    assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
    await session.rollback()
    async with session.begin():
        assert await get_margin_cash_loan_baseline(session, baseline.public_id) is None


@pytest.mark.asyncio
async def test_sqlite_guards_refuse_mutation_and_downgrade_with_evidence(
    session: AsyncSession,
) -> None:
    """Physically protect independently witnessed loan baselines.

    Given: A persisted baseline with two witnesses.
    When: Direct writes and schema rollback attempt to remove or overwrite it.
    Then: The answers remain immutable and downgrade refuses to erase them.
    """
    baseline = _baseline(_scope())
    async with session.begin():
        assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
        table = PortfolioMarginCashLoanBaseline.__table__
        stored = (await session.execute(sa.select(table))).mappings().one()
        for statement in (
            sa.update(table).values(first_witness_name="changed"),
            sa.delete(table),
            sa.insert(table).prefix_with("OR REPLACE").values(**dict(stored)),
        ):
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                await session.execute(statement)
        connection = await session.connection()
        with pytest.raises(RuntimeError, match="Cannot downgrade"):
            await connection.run_sync(drop_margin_cash_loan_baseline_schema)
        assert await get_margin_cash_loan_baseline(session, baseline.public_id) == baseline


def test_baseline_revision_schema_ignores_evolving_model(monkeypatch: pytest.MonkeyPatch) -> None:
    """Create and drop the durable 0094 schema independently of current model metadata.

    Given: A future model layout that differs from the original baseline table.
    When: Migration helpers create and then drop the empty revision 0094 schema.
    Then: Both operations use the original layout without requiring the future columns.
    """
    table_name = PortfolioMarginCashLoanBaseline.__tablename__
    original_columns = tuple(PortfolioMarginCashLoanBaseline.__table__.c.keys())
    evolved_table = sa.Table(table_name, sa.MetaData(), sa.Column("future_only", sa.String))
    monkeypatch.setattr(PortfolioMarginCashLoanBaseline, "__table__", evolved_table)
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            create_margin_cash_loan_baseline_schema(conn)
            migrated_columns = tuple(
                column["name"] for column in sa.inspect(conn).get_columns(table_name)
            )
            assert migrated_columns == original_columns
            drop_margin_cash_loan_baseline_schema(conn)
            assert not sa.inspect(conn).has_table(table_name)
    finally:
        engine.dispose()


def test_postgresql_baseline_installs_shared_function_before_its_triggers() -> None:
    """Make metadata creation independent of when the cash cut table is created.

    Given: The standalone baseline table and a PostgreSQL DDL connection.
    When: SQLAlchemy creates that table before any cash cuts.
    Then: The shared rejection function precedes both always-enabled mutation guards.
    """
    statements: list[str] = []

    def record(statement: object, *args: object, **kwargs: object) -> None:
        """Collect SQL in the order the model emits it."""
        statements.append(str(statement))

    connection = sa.create_mock_engine("postgresql://", record)
    PortfolioMarginCashLoanBaseline.__table__.create(connection)
    table = PortfolioMarginCashLoanBaseline.__tablename__
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    function_ddl = (
        f"CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN RAISE EXCEPTION USING "
        "MESSAGE = 'margin cash evidence is append-only: ' || TG_OP || ' forbidden', "
        "ERRCODE = 'raise_exception', TABLE = TG_TABLE_NAME; RETURN NULL; END; $$"
    )
    assert statements[statements.index(function_ddl) :] == [
        function_ddl,
        (
            f"CREATE TRIGGER {table}_reject_mutation BEFORE UPDATE OR DELETE ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {table}_reject_mutation",
        (
            f"CREATE TRIGGER {table}_reject_truncate BEFORE TRUNCATE ON {table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {table}_reject_truncate",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrent_insert", [False, True])
async def test_postgresql_append_uses_public_id_as_atomic_conflict_key(
    concurrent_insert: bool,
) -> None:
    """Compile the PostgreSQL retry boundary without contacting a server.

    Given: A PostgreSQL transaction where another writer may store the same baseline first.
    When: The storage operation submits its insert.
    Then: It arbitrates by the baseline ID and verifies the winner after a concurrent insert.
    """
    baseline = _baseline(_scope())
    session = AsyncMock(spec=AsyncSession)
    session.in_transaction.return_value = True
    session.get.return_value = None
    session.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    session.scalar.return_value = None if concurrent_insert else baseline.public_id
    session.scalars.return_value = MagicMock()
    session.scalars.return_value.one.return_value = PortfolioMarginCashLoanBaseline(
        **_values(baseline)
    )
    assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW) is (
        not concurrent_insert
    )
    statement = session.scalar.await_args.args[0]
    assert "ON CONFLICT (public_id) DO NOTHING" in str(
        statement.compile(dialect=postgresql.dialect())
    )
    session.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_loan_baseline_refuses_a_backend_without_guards() -> None:
    """Require both physical guard installation and an atomic insert on a supported backend.

    Given: A database dialect without either baseline mechanism.
    When: Schema creation or persistence requests baseline support.
    Then: No DDL or insert is submitted on that backend.
    """
    connection = MagicMock(spec=Connection)
    connection.dialect = SimpleNamespace(name="unsupported")
    with pytest.raises(NotImplementedError, match="guards are unsupported"):
        _install_loan_baseline_guards(None, connection)
    connection.execute.assert_not_called()

    session = AsyncMock(spec=AsyncSession)
    session.in_transaction.return_value = True
    session.get.return_value = None
    session.get_bind.return_value = connection
    with pytest.raises(NotImplementedError, match="storage is unsupported"):
        await append_margin_cash_loan_baseline(session, _baseline(_scope()), now=_NOW)
    session.scalar.assert_not_awaited()


@pytest.mark.asyncio
async def test_loan_baseline_database_requires_both_flags_for_both_witnesses(
    session: AsyncSession,
) -> None:
    """Reject direct inserts that omit either Kraken Pro page observation.

    Given: A stored baseline with two witnesses and their protected evidence digests.
    When: A different public ID is inserted with one negative flag or an invalid digest shape.
    Then: The standalone database constraints reject the incomplete evidence.
    """
    baseline = _baseline(_scope())
    model = PortfolioMarginCashLoanBaseline
    async with session.begin():
        assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
        row = (await session.execute(sa.select(model.__table__))).mappings().one()
        changes = (
            ("first_flexline_loans_absent", False, "flexline_absent"),
            ("second_flexline_loans_absent", False, "flexline_absent"),
            ("first_onchain_loans_absent", False, "onchain_absent"),
            ("second_onchain_loans_absent", False, "onchain_absent"),
            ("first_snapshot_digest", "1" * 63, "snapshot_digests"),
            ("second_snapshot_digest", "A" * 64, "snapshot_digests"),
        )
        for field, altered, expected in changes:
            with pytest.raises(sa.exc.IntegrityError, match=expected):
                await session.execute(
                    sa.insert(model).values(**{**row, "public_id": str(uuid7()), field: altered})
                )
