"""Exercise two real Kraken Spot cash processing cycles through SQLite."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_cut_loan_store import append_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from tests.data.test_margin_cash_verdict_store import _account_observation
from tests.data.test_margin_cash_verdict_store import _account_state
from tests.data.test_margin_cash_verdict_store import _seed_scope
from tests.data.test_venue_ledger_repository import _cursor

_CATALOG = MarginCashAssetCatalog(
    native_assets={
        "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4, "status": "enabled"},
    },
    native_pairs={},
)
_BALANCES = '{"ZEUR":{"balance":"10.0000","hold_trade":"0.0000"}}'


@dataclass(frozen=True, slots=True)
class _Run:
    """The active wallet and a real recent timeline with original bus session identity."""

    repository: SQLAlchemyRepository
    scope: MarginCashPendingScope
    origin: datetime
    baseline_id: str
    evaluation_session_id: str


@dataclass(frozen=True, slots=True)
class _Cycle:
    """Relative times and exact attempt identity for a complete native pass."""

    attempt: int
    account_read: int
    logical_start: int
    end: int


@dataclass(frozen=True, slots=True)
class _RecordedCycle:
    """A durable pending capture and the collector receipt that can resolve it."""

    pending: MarginCashPendingCapture
    receipt: MarginLedgerPass


async def _baseline(session: AsyncSession, scope: MarginCashPendingScope, origin: datetime) -> str:
    """Commit two independent loan-page references before either balance capture."""
    account_hash = kraken_spot_loan_account_hash(scope.account_scope)
    observed_at = origin + timedelta(seconds=18)
    baseline = MarginCashLoanBaseline(
        str(uuid7()),
        MarginCashLoanBaselineScope(
            scope.wallet_public_id,
            account_hash,
            scope.credential_public_id,
            scope.credential_timestamp,
        ),
        observed_at,
        MarginCashLoanWitness(
            "witness-a",
            "record-a",
            account_hash,
            origin + timedelta(seconds=10),
            True,
            True,
            "a" * 64,
        ),
        MarginCashLoanWitness(
            "witness-b", "record-b", account_hash, observed_at, True, True, "b" * 64
        ),
    )
    assert await append_margin_cash_loan_baseline(session, baseline, now=observed_at)
    return baseline.public_id


@pytest.fixture
async def run(tmp_path: Path) -> AsyncIterator[_Run]:
    """Create a real repository and an active Kraken scope with existing loan witnesses.

    Args:
        tmp_path: Scratch directory for this repository's SQLite database.

    Yields:
        Repository and timeline recent enough for its real write clock.
    """
    repository = SQLAlchemyRepository(
        f"sqlite+aiosqlite:///{tmp_path / 'margin-cash-processing.db'}"
    )
    try:
        await repository.create_all()
        origin = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=270)
        async with repository.session() as session, session.begin():
            scope = await _seed_scope(session, origin)
            baseline_id = await _baseline(session, scope, origin)
        yield _Run(repository, scope, origin, baseline_id, str(uuid7()))
    finally:
        await repository.engine.dispose()


async def _retain(
    run: _Run, cycle: _Cycle, prior: _RecordedCycle | None
) -> MarginCashPendingCapture:
    """Append the actual observation, temporal account state, and raw capture."""
    scope = run.scope
    read_at = run.origin + timedelta(seconds=cycle.account_read, microseconds=125_000)
    authority = read_at + timedelta(minutes=5)
    async with run.repository.session() as session, session.begin():
        if prior is not None:
            old = await session.get(VenueAccountState, prior.pending.venue_account_state_id)
            assert old is not None
            old.known_to = read_at
            await session.flush()
        account = _account_state(cycle.attempt, read_at, authority, known_to=KNOWN_TO_MAX)
        session.add_all([_account_observation(account), account])
        await session.flush()
        capture = MarginCutCapture(
            wallet_public_id=scope.wallet_public_id,
            scope=NativeLedgerScope(
                scope.account_scope,
                scope.credential_public_id,
                scope.credential_timestamp.isoformat(),
            ),
            watermark_before=0,
            watermark_after=0,
            started_at=read_at + timedelta(seconds=1),
            completed_at=read_at + timedelta(seconds=5),
            balances_json=_BALANCES,
            trade_balance=KrakenTradeBalance("10.00", "10.00", "0", "0", "0", "0", None, "0.00"),
            position_ids=(),
            order_ids=(),
        )
        pending = prepare_pending_margin_cash_capture(
            capture,
            scope,
            MarginCashCaptureAttempt(
                str(uuid7()),
                account.id,
                account.public_id,
                account.current_attempt_observation_id,
                authority,
            ),
        )
        assert await append_margin_cash_pending(session, pending)
    return pending


async def _ledger_receipt(
    run: _Run, cycle: _Cycle, prior: _RecordedCycle | None
) -> MarginLedgerPass:
    """Publish a genuine terminal native page via the ledger store and current cursor."""
    scope = run.scope
    native = VenueLedgerNativeScope(
        scope.account_scope, scope.credential_public_id, scope.credential_timestamp
    )
    started_at = run.origin + timedelta(seconds=cycle.end + 61)
    requested_at = started_at + timedelta(milliseconds=10)
    completed_at = requested_at + timedelta(milliseconds=100)
    terminal_id = str(uuid7())
    logical_start = int(run.origin.timestamp()) + cycle.logical_start
    wire_end = int(run.origin.timestamp()) + cycle.end
    writer_window = VenueLedgerNativeWindowRead(
        start_second=logical_start - 1,
        end_second=wire_end,
        logical_start_second=logical_start,
        completed_at=completed_at,
        scope=native,
        resume_token=None,
        next_token=None,
        pages=(VenueLedgerNativePageRead(None, None, (), requested_at, completed_at),),
        expected_previous_observation_id=(
            prior.receipt.observation_id if prior is not None else None
        ),
    )
    cursor = replace(
        _cursor(second=wire_end, as_of=run.origin, session_id=run.evaluation_session_id),
        wallet_public_id=scope.wallet_public_id,
        boundary_watermark=0,
        reported_count=None,
        ingested_count=0,
        pass_started_at=started_at,
        observed_at=completed_at,
        observation_id=terminal_id,
        trade_balance_json=None,
        trade_balance_observed_at=None,
        window_read=writer_window,
    )
    assert await run.repository.commit_venue_ledger_pass((), cursor) == 0
    return MarginLedgerPass(terminal_id, native, wire_end, None, started_at, completed_at)


async def _record_cycle(
    run: _Run, cycle: _Cycle, prior: _RecordedCycle | None = None
) -> _RecordedCycle:
    """Persist a capture before the corresponding later settled ledger read."""
    return _RecordedCycle(
        await _retain(run, cycle, prior), await _ledger_receipt(run, cycle, prior)
    )


async def _process(
    run: _Run, receipt: MarginLedgerPass, pending_public_id: str, sequence: int
) -> MarginCashProcessingResult:
    """Invoke the application through its real repository writer and read source."""
    return await process_margin_cash_receipt(
        run.repository,
        run.scope.wallet_public_id,
        receipt,
        pending_capture_public_id=pending_public_id,
        evaluated_at=receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=sequence,
        asset_catalog=_CATALOG,
    )


async def _assert_opening(run: _Run, first: _RecordedCycle) -> None:
    """Check that the opening linked its witnesses and leaves verdict state empty."""
    pending_id = first.pending.public_id
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == pending_id
        opened = await session.get(PortfolioMarginCashCut, pending_id)
        assert opened is not None and opened.is_opening
        assert opened.terminal_receipt_id == first.receipt.observation_id
        link = await get_margin_cash_cut_loan_evidence(session, pending_id)
        assert link is not None and link.baseline_public_id == run.baseline_id
        disposition = await session.get(PortfolioMarginCashPendingDisposition, pending_id)
        assert disposition is not None and disposition.status == "settled"
        assert await session.scalar(select(PortfolioReconciliationState.id)) is None


async def _assert_closing_evidence(run: _Run, first: _RecordedCycle, last: _RecordedCycle) -> None:
    """Check both immutable links, the matched certificate, and settled dispositions."""
    opening_id, closing_id = first.pending.public_id, last.pending.public_id
    async with run.repository.session() as session, session.begin():
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert (certificate.opening_cut_public_id, certificate.closing_cut_public_id) == (
            opening_id,
            closing_id,
        )
        assert certificate.evaluation_status == "matched"
        assert certificate.authoritative_until == last.pending.authoritative_until
        closing = await session.get(PortfolioMarginCashCut, closing_id)
        assert closing is not None and not closing.is_opening
        assert (closing.opening_generation_public_id, closing.terminal_receipt_id) == (
            opening_id,
            last.receipt.observation_id,
        )
        opening_link = await get_margin_cash_cut_loan_evidence(session, opening_id)
        closing_link = await get_margin_cash_cut_loan_evidence(session, closing_id)
        assert opening_link is not None and closing_link is not None
        assert opening_link.baseline_public_id == closing_link.baseline_public_id == run.baseline_id
        assert opening_link.native_history_ref != closing_link.native_history_ref
        assert (
            opening_link.trade_balance_credit_line
            == closing_link.trade_balance_credit_line
            == "zero"
        )
        with pytest.raises(ValueError, match="different loan evidence"):
            await append_margin_cash_cut_loan_evidence(
                session, replace(closing_link, native_history_ref=opening_link.native_history_ref)
            )
        dispositions = (await session.scalars(select(PortfolioMarginCashPendingDisposition))).all()
        assert {row.pending_capture_public_id: row.status for row in dispositions} == {
            opening_id: "settled",
            closing_id: "settled",
        }


async def _assert_pending_isolation(run: _Run, last: _RecordedCycle, state_id: int) -> None:
    """Refuse a missing pending identity even when another eligible capture exists."""
    other = replace(last.pending, public_id=str(uuid7()))
    async with run.repository.session() as session, session.begin():
        assert await append_margin_cash_pending(session, other)
    missing = await _process(run, last.receipt, str(uuid7()), 3)
    assert missing == MarginCashProcessingResult("incomplete", "eligible_cash_capture_missing")
    async with run.repository.session() as session, session.begin():
        assert await load_margin_cash_pending(session, other.public_id) == other
        assert await session.get(PortfolioMarginCashPendingDisposition, other.public_id) is None
        assert await session.get(PortfolioMarginCashCut, other.public_id) is None
        assert (await session.scalars(select(PortfolioReconciliationState.id))).one() == state_id


async def test_two_cycles_publish_an_authoritative_match_for_the_exact_pending_id(
    run: _Run,
) -> None:
    """Reconcile two independent quiet Spot captures using continuous native evidence.

    Given: Two account attempts, native terminal pages, and the same dated witnesses.
    When: The exact pending IDs are processed through the fenced repository writer.
    Then: The stored opening and closing yield an authoritative matched view, and a
        later missing ID cannot consume another candidate or overwrite the verdict.
    """
    first = await _record_cycle(run, _Cycle(1, account_read=90, logical_start=0, end=105))
    assert await _process(
        run, first.receipt, first.pending.public_id, 1
    ) == MarginCashProcessingResult("opening_recorded")
    await _assert_opening(run, first)

    last = await _record_cycle(run, _Cycle(2, account_read=180, logical_start=105, end=195), first)
    result = await _process(run, last.receipt, last.pending.public_id, 2)
    assert result.status == "matched", result.reason
    assert result.reconciliation_state_id is not None
    await _assert_closing_evidence(run, first, last)

    await _assert_pending_isolation(run, last, result.reconciliation_state_id)
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    assert (
        authority.opening_is_current
        and authority.credential_is_current
        and authority.source_is_current
    )
    assert authority.lineage.opening.public_id == first.pending.public_id
    assert authority.lineage.closing.public_id == last.pending.public_id
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert view.evaluation_status == view.effective_status == "matched"
    assert view.is_authoritative
    assert view.anchor_public_id == first.pending.public_id
    assert view.venue_account_observation_id == last.pending.venue_account_observation_id
    assert view.expected == {"assets": {"ZEUR": {"total": "10.0000"}}}
    assert view.actual == {"assets": {"ZEUR": {"total": "10.0000", "ledger_total": "10.0000"}}}
