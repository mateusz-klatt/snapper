"""Regressions for first-seen native ledger postings at exact cash boundaries."""

import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data.margin_cash_lineage_types import MarginCashCredentialRevision
from snapper.data.margin_cash_lineage_types import MarginCashCutLineage
from snapper.data.margin_cash_lineage_types import MarginCashTerminalReceipt
from snapper.data.margin_cash_native_authority import _POSTGRESQL_LATE_POSTING_SQL
from snapper.data.margin_cash_native_authority import CertifiedNativeInterval
from snapper.data.margin_cash_native_authority import CertifiedNativeScope
from snapper.data.margin_cash_native_authority import _any_native_cursor_receipt
from snapper.data.margin_cash_native_authority import margin_cash_has_late_postings
from snapper.data.margin_cash_native_authority import margin_cash_interval_has_late_postings
from snapper.data.margin_cash_native_authority import margin_cash_intervals_have_late_postings
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import ledger_entry_insert

_NOW = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_WALLET = str(uuid7())
_OTHER_WALLET = str(uuid7())
_CREDENTIAL = MarginCashCredentialRevision(str(uuid7()), _WALLET, "kraken", "api_key_secret", _NOW)
_OPENING = str(uuid7())


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Use isolated tables for persisted receipt and posting identities.

    Args:
        tmp_path: Scratch directory for one disposable database.

    Yields:
        Async session running against the new tables.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'ledger-authority.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(VenueLedgerEntry.__table__.create)
            await conn.run_sync(VenueLedgerWindowObservation.__table__.create)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


def _receipt(
    *, later: bool, wallet_public_id: str = _WALLET, native: bool = True
) -> VenueLedgerWindowObservation:
    """Build a successful native receipt, or a legacy receipt when requested."""
    start = _NOW + timedelta(seconds=int(later))
    return VenueLedgerWindowObservation(
        observation_id=str(uuid7()),
        wallet_public_id=wallet_public_id,
        exchange="kraken",
        mode="live",
        window_start=100,
        window_end=205,
        first_offset=0,
        next_offset=0,
        received_count=1,
        evidence_status=None,
        started_at=start,
        completed_at=start + timedelta(milliseconds=100),
        pages_json=json.dumps({"format": "kraken_native_cursor_v1", "pages": []} if native else []),
    )


def _cut(receipt: VenueLedgerWindowObservation, cutoff: Decimal) -> MarginCashCutLineage:
    """Build a validated cut shape without importing the full writer."""
    return MarginCashCutLineage(
        public_id=str(uuid7()),
        wallet_public_id=_WALLET,
        account_scope="synthetic-test-account",
        opening_generation_public_id=_OPENING,
        method_config_revision_id=1,
        credential=_CREDENTIAL,
        venue_account_state_public_id=str(uuid7()),
        venue_account_observation_id=1,
        terminal_receipt_id=receipt.observation_id,
        terminal_receipt=MarginCashTerminalReceipt(
            receipt.observation_id,
            receipt.wallet_public_id,
            receipt.exchange,
            receipt.mode,
            receipt.window_start,
            receipt.window_end,
            receipt.evidence_status,
        ),
        cutoff=cutoff,
        source_watermark=0,
        source_chain_tip="synthetic-test-chain-tip",
    )


def _posting(
    receipt: VenueLedgerWindowObservation,
    timestamp: str,
    venue_ledger_id: str,
    row_shape: tuple[str, str, str] = ("deposit", "", "currency"),
) -> VenueLedgerInsertRow:
    """Build a new posting with decimal text and the pass's first-seen identity."""
    ledger_type, subtype, aclass = row_shape
    return {
        "wallet_public_id": receipt.wallet_public_id,
        "exchange": receipt.exchange,
        "mode": receipt.mode,
        "venue_ledger_id": venue_ledger_id,
        "refid": "test-venue-reference",
        "ledger_time_text": timestamp,
        "ledger_type": ledger_type,
        "subtype": subtype,
        "aclass": aclass,
        "asset": "ZEUR",
        "amount_text": "1.00",
        "fee_text": "0.00",
        "balance_text": "1.00",
        "observed_at": receipt.completed_at,
        "observation_id": receipt.observation_id,
    }


@pytest.mark.parametrize(
    ("timestamp", "invalidates"),
    [
        ("99.99999999999999999999", False),
        ("100", False),
        ("100.00000000000000000001", True),
        ("200.50000000000000000000", True),
        ("200.50000000000000000001", False),
        ("204", False),
        ("NaN", True),
        ("broken", True),
        ("100e0", True),
        ("9" * 65, True),
    ],
)
async def test_exact_late_posting_interval(
    session: AsyncSession, timestamp: str, invalidates: bool
) -> None:
    """Compare exact stored timestamps from a later successful native pass.

    Given: A proven cash interval and a later same-wallet native posting.
    When: Its first-seen timestamp is tested against that interval.
    Then: The exact fractional bounds and malformed evidence determine authority.
    """
    anchor = _receipt(later=False)
    terminal = _receipt(later=False)
    later = _receipt(later=True)
    session.add_all([anchor, terminal, later])
    await session.execute(ledger_entry_insert("sqlite", [_posting(later, timestamp, "new")]))
    assert (
        await margin_cash_has_late_postings(
            session, _cut(anchor, Decimal(110)), _cut(terminal, Decimal("200.5")), terminal
        )
        is invalidates
    )


async def test_repeat_postings_keep_the_original_receipt(session: AsyncSession) -> None:
    """Ignore a later appearance of a posting already present at the closing pass.

    Given: The original posting and its exact retry under a later healthy receipt.
    When: Append-only posting storage handles the duplicate.
    Then: Only its first observation is considered for late invalidation.
    """
    terminal = _receipt(later=False)
    later = _receipt(later=True)
    session.add_all([terminal, later])
    await session.execute(ledger_entry_insert("sqlite", [_posting(terminal, "160", "repeated")]))
    await session.execute(ledger_entry_insert("sqlite", [_posting(later, "160", "repeated")]))
    assert not await margin_cash_has_late_postings(
        session, _cut(terminal, Decimal(110)), _cut(terminal, Decimal(200)), terminal
    )


async def test_foreign_wallet_and_non_native_pass_do_not_invalidate(session: AsyncSession) -> None:
    """Require both a matching ledger scope and native-format receipt.

    Given: Foreign native and same-wallet legacy passes after a closing receipt.
    When: Both passes contain otherwise relevant postings.
    Then: Neither posting changes the authority of the certified native interval.
    """
    terminal = _receipt(later=False)
    foreign = _receipt(later=True, wallet_public_id=_OTHER_WALLET)
    legacy = _receipt(later=True, native=False)
    session.add_all([terminal, foreign, legacy])
    await session.execute(
        ledger_entry_insert(
            "sqlite", [_posting(foreign, "160", "foreign"), _posting(legacy, "160", "legacy")]
        )
    )
    assert not await margin_cash_has_late_postings(
        session, _cut(terminal, Decimal(110)), _cut(terminal, Decimal(200)), terminal
    )


@pytest.mark.parametrize(
    ("row_shape", "timestamp", "invalidates"),
    [
        (("derivativesfuturestrade", "", "currency"), "110", False),
        (("derivativesfuturestrade", "", "currency"), "160", False),
        (("derivativesfundingratechange", "", "currency"), "160", False),
        (("derivativesflexconversion", "", "currency"), "200.5", False),
        (("derivativesfuturestrade", "spotfromfutures", "currency"), "160", True),
        (("derivativesfuturestrade", "", "tokenized_asset"), "160", True),
        (("derivativesfuturestrade", "", "currency"), "NaN", True),
        (("derivativescrossexchangetransfer", "", "currency"), "160", True),
        (("transfer", "", "currency"), "160", True),
    ],
)
async def test_late_futures_results_do_not_invalidate_spot_interval(
    session: AsyncSession,
    row_shape: tuple[str, str, str],
    timestamp: str,
    invalidates: bool,
) -> None:
    """Ignore valid currency futures results with empty subtype while refusing other shapes.

    Given: A certified Spot interval and a later native pass containing one derivatives posting.
    When: Late posting invalidation runs across inclusive and exclusive interval bounds.
    Then: Valid futures results leave Spot authority intact, whereas non-empty subtype,
        non-currency aclass, transfers, or bad times revoke it.

    Args:
        session: Isolated SQLite session for receipt and entry tables.
        row_shape: Tuple of native Kraken (ledger_type, subtype, aclass) fields.
        timestamp: Native decimal or malformed timestamp text on the late posting.
        invalidates: Whether the posting must revoke the certified Spot interval.
    """
    ledger_type, subtype, aclass = row_shape
    anchor = _receipt(later=False)
    terminal = _receipt(later=False)
    later = _receipt(later=True)
    session.add_all([anchor, terminal, later])
    await session.execute(
        ledger_entry_insert(
            "sqlite",
            [_posting(later, timestamp, "late-row", (ledger_type, subtype, aclass))],
        )
    )
    assert (
        await margin_cash_has_late_postings(
            session, _cut(anchor, Decimal(110)), _cut(terminal, Decimal("200.5")), terminal
        )
        is invalidates
    )
    assert (
        await margin_cash_interval_has_late_postings(
            session,
            terminal,
            start=Decimal(110),
            end=Decimal("200.5"),
            include_start=True,
        )
        is invalidates
    )


@pytest.mark.asyncio
async def test_postgres_query_extracts_native_format_from_json_text() -> None:
    """Exercise PostgreSQL native-format JSON cast and single-pass SQL sweep dispatch.

    Given:
        A mocked PostgreSQL async session and certified native intervals.
    When:
        ``margin_cash_intervals_have_late_postings`` and ``_any_native_cursor_receipt`` run
        under the PostgreSQL dialect.
    Then:
        The SQL sweep uses exact numeric casting guarded by malformed-text checks, defers
        ``pages_json`` JSON casting to suspect receipts, and maps scalar results to booleans.
    """
    sql = _POSTGRESQL_LATE_POSTING_SQL.text
    assert "CAST(r.pages_json AS json) ->> 'format'" in sql
    assert "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING" in sql
    assert "CAST(e.ledger_time_text AS numeric)" in sql

    scope = CertifiedNativeScope(_WALLET, "kraken", "live")
    interval = CertifiedNativeInterval(_NOW, Decimal(100), Decimal(200), include_start=True)
    mock_session = AsyncMock(spec=AsyncSession)
    mock_session.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    mock_session.scalar.side_effect = [None, 1, None]

    assert not await margin_cash_intervals_have_late_postings(mock_session, scope, (interval,))
    assert await margin_cash_intervals_have_late_postings(mock_session, scope, (interval,))
    assert not await _any_native_cursor_receipt(mock_session, scope, {str(uuid7())}, "postgresql")
    receipt_stmt = mock_session.scalar.call_args_list[2].args[0]
    compiled = str(receipt_stmt.compile(dialect=postgresql.dialect()))
    assert "CAST(venue_ledger_window_observations.pages_json AS JSON) ->>" in compiled


@pytest.mark.asyncio
async def test_batched_intervals_single_pass_and_empty_short_circuit(
    session: AsyncSession,
) -> None:
    """Scan later native postings once across many certified intervals and handle empty inputs.

    Given:
        Ten certified native intervals with increasing receipt timestamps, harmless earlier
        and subsequent legitimate postings, a derivatives posting, and an exact boundary row.
    When:
        ``margin_cash_intervals_have_late_postings`` runs for empty intervals, clean intervals,
        and a late fractional witness boundary hit.
    Then:
        Empty intervals emit zero SQL, ten intervals emit one SQL statement, harmless and
        derivatives rows pass, and the exact witness boundary hit returns True.
    """
    scope = CertifiedNativeScope(_WALLET, "kraken", "live")
    statements: list[str] = []

    def _record_sql(_conn: object, _cursor: object, statement: str, *_args: object) -> None:
        """Count SQL queries emitted while scanning native postings."""
        statements.append(statement)

    sync_engine = session.get_bind()
    event.listen(sync_engine, "before_cursor_execute", _record_sql)
    try:
        assert not await margin_cash_intervals_have_late_postings(session, scope, ())
        assert not statements

        intervals = tuple(
            CertifiedNativeInterval(
                terminal_started_at=_NOW + timedelta(seconds=index * 100),
                start=(
                    Decimal(f"{1000 + index * 100}.25")
                    if index == 0
                    else Decimal(1000 + index * 100)
                ),
                end=Decimal(1090 + index * 100),
                include_start=index == 0,
            )
            for index in range(10)
        )
        later = _receipt(later=True)
        later.started_at = _NOW + timedelta(seconds=1500)
        later.completed_at = later.started_at + timedelta(milliseconds=100)
        async with session.begin():
            session.add(later)
            await session.flush()
            for idx, (stamp, shape) in enumerate(
                (
                    ("999.99", ("deposit", "", "currency")),
                    ("2500.00", ("trade", "tradespot", "currency")),
                    ("1250.00", ("derivativesfuturestrade", "", "currency")),
                )
            ):
                await session.execute(
                    ledger_entry_insert("sqlite", [_posting(later, stamp, f"ok-{idx}", shape)])
                )

            statements.clear()
            assert not await margin_cash_intervals_have_late_postings(session, scope, intervals)
            assert len(statements) == 1

            non_native = _receipt(later=True, native=False)
            non_native.started_at = _NOW + timedelta(seconds=1600)
            non_native.completed_at = non_native.started_at + timedelta(milliseconds=100)
            session.add(non_native)
            await session.flush()
            await session.execute(
                ledger_entry_insert(
                    "sqlite",
                    [
                        _posting(
                            non_native, "bad-stamp", "non-native-bad", ("deposit", "", "currency")
                        )
                    ],
                )
            )
            assert not await margin_cash_intervals_have_late_postings(session, scope, intervals)

            await session.execute(
                ledger_entry_insert(
                    "sqlite",
                    [_posting(later, "1000.25", "exact-witness", ("deposit", "", "currency"))],
                )
            )
            statements.clear()
            assert await margin_cash_intervals_have_late_postings(session, scope, intervals)
            assert len(statements) == 2
    finally:
        event.remove(sync_engine, "before_cursor_execute", _record_sql)
