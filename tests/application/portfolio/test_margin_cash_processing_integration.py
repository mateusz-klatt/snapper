"""Exercise two real Kraken Spot cash processing cycles through SQLite."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data import repository as repository_module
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
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueAccountAttemptRow
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from tests.data.test_margin_cash_verdict_store import _account_observation
from tests.data.test_margin_cash_verdict_store import _account_state
from tests.data.test_margin_cash_verdict_store import _seed_scope
from tests.data.test_venue_ledger_repository import _cursor
from tests.data.test_venue_ledger_repository import _entry

_CATALOG = MarginCashAssetCatalog(
    native_assets={
        "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4, "status": "enabled"},
    },
    native_pairs={},
    normalized_currency_codes={"ZEUR": "EUR"},
)
_BALANCE_TOTAL = "10.0000"
_AUTHORITY = timedelta(minutes=5)


@dataclass(frozen=True, slots=True)
class _Run:
    """The active wallet and a real recent timeline with original bus session identity."""

    repository: SQLAlchemyRepository
    scope: MarginCashPendingScope
    origin: datetime
    baseline_id: str
    evaluation_session_id: str


@dataclass(frozen=True, slots=True)
class _Posting:
    """One native posting and its final per-asset balance within a cycle."""

    second: int
    balance: str
    ledger_type: str = "trade"
    subtype: str = "tradespot"
    asset: str = "ZEUR"


@dataclass(frozen=True, slots=True)
class _Cycle:
    """Relative times and exact attempt identity for a complete native pass."""

    attempt: int
    account_read: int
    logical_start: int
    end: int
    native_total: str = _BALANCE_TOTAL
    observed_total: str = _BALANCE_TOTAL
    posting: _Posting | None = None
    postings: tuple[_Posting, ...] = ()
    extra_balances: dict[str, dict[str, str]] | None = None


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
    authority = read_at + _AUTHORITY
    async with run.repository.session() as session, session.begin():
        account = await _store_ordinary_account(
            session, cycle.attempt, read_at, cycle.observed_total, prior
        )
        total = cycle.native_total
        native_balances: dict[str, dict[str, str]] = {
            "ZEUR": {"balance": total, "hold_trade": "0.0000"},
            **(cycle.extra_balances or {}),
        }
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
            balances_json=json.dumps(native_balances, sort_keys=True),
            trade_balance=KrakenTradeBalance(total, total, "0", "0", "0", "0", None, "0.00"),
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


async def _store_ordinary_account(
    session: AsyncSession,
    attempt: int,
    read_at: datetime,
    observed_total: str,
    prior: _RecordedCycle | None,
) -> VenueAccountState:
    """Persist the normalized account snapshot and its immutable observation together."""
    if prior is not None:
        old = await session.get(VenueAccountState, prior.pending.venue_account_state_id)
        assert old is not None
        old.known_to = read_at
        await session.flush()
    account = _account_state(attempt, read_at, read_at + _AUTHORITY, known_to=KNOWN_TO_MAX)
    account.balances_json = _ordinary_balances(observed_total)
    session.add_all([_account_observation(account), account])
    await session.flush()
    return account


def _ordinary_balances(observed_total: str) -> str:
    """Use the same normalized EUR payload before and after the raw cut."""
    total = float(observed_total)
    return json.dumps(
        [
            {
                "currency": "EUR",
                "total": total,
                "free": total,
                "used": 0.0,
                "total_decimal": observed_total,
            }
        ]
    )


def _ordinary_attempt(
    run: _Run, sequence: int, read_at: datetime, observed_total: str, positions: str = "[]"
) -> VenueAccountAttemptRow:
    """Submit a later balance and position observation through the normal account writer."""
    return {
        "wallet_public_id": run.scope.wallet_public_id,
        "exchange": run.scope.exchange,
        "mode": run.scope.mode,
        "balance_status": "observed",
        "position_status": "observed",
        "valuation_status": "native_only",
        "balances_json": _ordinary_balances(observed_total),
        "open_positions_json": positions,
        "balance_observed_at": read_at,
        "position_observed_at": read_at,
        "authoritative_until": read_at + _AUTHORITY,
        "error": None,
        "session_id": run.evaluation_session_id,
        "sequence_id": sequence,
        "bus_time": read_at,
    }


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
    requested_postings = cycle.postings or ((cycle.posting,) if cycle.posting is not None else ())
    entries = _native_entries(run, requested_postings, terminal_id, completed_at)
    writer_window = VenueLedgerNativeWindowRead(
        start_second=logical_start - 1,
        end_second=wire_end,
        logical_start_second=logical_start,
        completed_at=completed_at,
        scope=native,
        resume_token=None,
        next_token=None,
        pages=(VenueLedgerNativePageRead(None, None, entries, requested_at, completed_at),),
        expected_previous_observation_id=(
            prior.receipt.observation_id if prior is not None else None
        ),
    )
    cursor = replace(
        _cursor(second=wire_end, as_of=run.origin, session_id=run.evaluation_session_id),
        wallet_public_id=scope.wallet_public_id,
        boundary_watermark=0,
        reported_count=None,
        ingested_count=len(entries),
        pass_started_at=started_at,
        observed_at=completed_at,
        observation_id=terminal_id,
        trade_balance_json=None,
        trade_balance_observed_at=None,
        window_read=writer_window,
    )
    assert await run.repository.commit_venue_ledger_pass(entries, cursor) == len(entries)
    return MarginLedgerPass(terminal_id, native, wire_end, None, started_at, completed_at)


def _native_entries(
    run: _Run,
    postings: tuple[_Posting, ...],
    terminal_id: str,
    completed_at: datetime,
) -> tuple[VenueLedgerInsertRow, ...]:
    """Build native page rows using the same scope and clock as the terminal receipt."""
    rows: list[VenueLedgerInsertRow] = []
    for posting in postings:
        entry = _entry(str(uuid7()), "1.0000", terminal_id)
        entry["wallet_public_id"] = run.scope.wallet_public_id
        entry["ledger_time_text"] = str(int(run.origin.timestamp()) + posting.second)
        entry["observed_at"] = completed_at
        entry["ledger_type"] = posting.ledger_type
        entry["subtype"] = posting.subtype
        entry["asset"] = posting.asset
        entry["balance_text"] = posting.balance
        rows.append(entry)
    return tuple(rows)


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


async def test_promoted_checkpoint_prepares_and_reverifies_a_close_after_the_initial_day(
    run: _Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use a promoted checkpoint for both preparation and the fenced proof callback.

    Given: Two committed cash cuts separated by a continuous 21-hour native history.
    When: The exact matched close is promoted and the next cut arrives after 25 hours.
    Then: The closing write uses the promoted receipt and preserves the original dated link.
    """
    wallet = run.scope.wallet_public_id
    current_time = run.origin

    class CashClock(datetime):
        """Use the retained cycle clock inside the application and repository writer."""

        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            """Return the active captured instant in the requested timezone."""
            return (
                current_time.astimezone(tz) if tz is not None else current_time.replace(tzinfo=None)
            )

    monkeypatch.setattr(margin_cash_processing, "datetime", CashClock)
    monkeypatch.setattr(repository_module, "datetime", CashClock)
    first = await _record_cycle(run, _Cycle(1, 90, 0, 105))
    current_time = first.receipt.observed_at + timedelta(seconds=1)
    assert (
        await _process(run, first.receipt, first.pending.public_id, 1)
    ).status == "opening_recorded"
    checkpoint_end = 21 * 3600
    candidate = await _record_cycle(run, _Cycle(2, checkpoint_end - 15, 105, checkpoint_end), first)
    current_time = candidate.receipt.observed_at + timedelta(seconds=1)
    result = await _process(run, candidate.receipt, candidate.pending.public_id, 2)
    assert result.status == "matched", result.reason
    assert result.evaluation is not None
    certificate_id = result.evaluation.get("margin_certificate_public_id")
    assert certificate_id is not None
    async with run.repository.session() as session, session.begin():
        checkpoint = await get_margin_cash_opening_head(session, wallet)
        assert (
            checkpoint is not None
            and checkpoint.opening_cut_public_id == candidate.pending.public_id
        )

    final_end = 25 * 3600
    final = await _record_cycle(
        run, _Cycle(3, final_end - 15, checkpoint_end, final_end), candidate
    )
    current_time = final.receipt.observed_at + timedelta(seconds=1)
    request = margin_cash_processing._Processing(
        run.repository,
        wallet,
        final.receipt,
        current_time,
        {
            "pending_capture_public_id": final.pending.public_id,
            "evaluated_at": final.receipt.observed_at,
            "evaluation_session_id": run.evaluation_session_id,
            "evaluation_sequence_id": 3,
        },
        _CATALOG,
    )
    prepared = await margin_cash_processing._prepare(request)
    assert isinstance(prepared, margin_cash_processing._PreparedVerdict)
    assert prepared.evidence.certificate["opening_cut_public_id"] == candidate.pending.public_id
    assert prepared.evidence.certificate["evaluation_status"] == "matched"
    assert prepared.evidence.loan_evidence.baseline_public_id == run.baseline_id
    async with run.repository.session() as session, session.begin():
        verified = await prepared.evidence.reverify(session, final.pending, current_time)
    assert verified.loan_evidence == prepared.evidence.loan_evidence
    assert verified.native_manifest_ref == prepared.evidence.certificate["native_manifest_ref"]
    await run.repository.record_certified_margin_cash_verdict(
        prepared.evaluation, prepared.evidence
    )
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    view = build_portfolio_reconciliation_view(context, current_time)
    assert view.effective_status == "matched" and view.is_authoritative
    assert view.anchor_public_id == candidate.pending.public_id
    assert view.venue_account_observation_id == final.pending.venue_account_observation_id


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

    replay = await _process(run, last.receipt, last.pending.public_id, 2)
    assert replay == MarginCashProcessingResult(
        "matched", reconciliation_state_id=result.reconciliation_state_id, replayed=True
    )
    conflict = await _process(run, last.receipt, last.pending.public_id, 3)
    assert conflict == MarginCashProcessingResult("incomplete", "cash_capture_already_disposed")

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


@pytest.mark.parametrize(
    ("observed_total", "opens_position", "agrees"),
    [(_BALANCE_TOTAL, False, True), ("20.0000", False, False), (_BALANCE_TOTAL, True, False)],
    ids=("equal-successor", "balance-history", "position-history"),
)
async def test_later_observations_preserve_or_demote_existing_cash_certificate(
    run: _Run, observed_total: str, opens_position: bool, agrees: bool
) -> None:
    """Keep the matched verdict's original authority conditional on later account evidence.

    Given: A stored authoritative match with its original closing observation and deadline.
    When: The next observation agrees, or contradicts the cut before the original balances return.
    Then: Direct agreement preserves the deadline and an observed contradiction keeps the
        original match non-authoritative even after a later observation agrees.
    """
    wallet = run.scope.wallet_public_id
    first = await _record_cycle(run, _Cycle(1, 90, 0, 105))
    assert await _process(
        run, first.receipt, first.pending.public_id, 1
    ) == MarginCashProcessingResult("opening_recorded")
    last = await _record_cycle(run, _Cycle(2, 180, 105, 195), first)
    matched = await _process(run, last.receipt, last.pending.public_id, 2)
    assert matched.status == "matched", matched.reason
    (before,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    now = run.origin + timedelta(seconds=270)
    original_view = build_portfolio_reconciliation_view(before, now)
    assert original_view.is_authoritative
    assert original_view.authoritative_until == last.pending.authoritative_until
    assert before["state"] is not None and before["state"]["current_evaluation_status"] == "matched"

    read_at = run.origin + timedelta(seconds=262)
    restored_at = read_at + timedelta(seconds=1)
    assert last.receipt.observed_at < read_at < restored_at < now < last.pending.authoritative_until
    assert read_at + _AUTHORITY > last.pending.authoritative_until
    positions = "[]"
    if opens_position:
        positions = json.dumps(
            [
                {
                    "symbol": "BTC-EUR",
                    "side": "buy",
                    "size": 0.001,
                    "entry_price": 50000.0,
                    "mark_price": 50000.0,
                    "unrealized_pnl": 0.0,
                    "unrealized_funding": 0.0,
                    "timestamp": read_at.isoformat(),
                }
            ]
        )
    attempts = [_ordinary_attempt(run, 3, read_at, observed_total, positions)]
    if not agrees:
        attempts.append(_ordinary_attempt(run, 4, restored_at, _BALANCE_TOTAL))

    for attempt in attempts:
        await run.repository.record_venue_account_snapshot(attempt)
        (after,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
        account = after["account_state"]
        assert account["timestamp"] == attempt["bus_time"]
        async with run.repository.session() as session:
            observation = await session.get(
                VenueAccountObservation, account["current_attempt_observation_id"]
            )
            assert observation is not None and observation.timestamp == attempt["bus_time"]
            assert observation.balances_json == account["balances_json"] == attempt["balances_json"]
            assert (
                observation.open_positions_json
                == account["open_positions_json"]
                == attempt["open_positions_json"]
            )
        assert after["state"] == before["state"]
        view = build_portfolio_reconciliation_view(after, now)
        assert view.is_authoritative is agrees
        if agrees:
            assert view.effective_status == "matched"
            assert view.venue_account_observation_id == last.pending.venue_account_observation_id
            assert view.authoritative_until == last.pending.authoritative_until
        else:
            assert view.evaluation_status == view.effective_status == "incomplete"
            assert view.error == "margin_cash_authority_unavailable"


async def test_witnessed_unlisted_spot_posting_refuses_opening_with_unknown_asset(
    run: _Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse an opening whose witnessed Spot history includes an unlisted asset posting.

    Given: A quiet opening capture with a delisted zero BalanceEx row and an earlier witnessed
        Spot trade posting in that unlisted asset ending at zero before the quiet band.
    When: process_margin_cash_receipt evaluates the opening candidate.
    Then: It refuses the opening with unknown_asset without recording an opening head.

    Args:
        run: Isolated SQLite repository and active Kraken Spot credential scope.
        monkeypatch: Pytest monkeypatch fixture aligning the processing clock.
    """
    wallet = run.scope.wallet_public_id
    delisted_zero = {"XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"}}
    current_time = run.origin

    class CashClock(datetime):
        """Use the retained cycle clock inside the application and repository writer."""

        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            """Return the active captured instant in the requested timezone."""
            return (
                current_time.astimezone(tz) if tz is not None else current_time.replace(tzinfo=None)
            )

    monkeypatch.setattr(margin_cash_processing, "datetime", CashClock)
    monkeypatch.setattr(repository_module, "datetime", CashClock)

    refused_cycle = await _record_cycle(
        run,
        _Cycle(
            1,
            90,
            0,
            105,
            postings=(_Posting(25, "0.0000000000", asset="XOLD"),),
            extra_balances=delisted_zero,
        ),
    )
    current_time = refused_cycle.receipt.observed_at + timedelta(seconds=1)
    refused = await process_margin_cash_receipt(
        run.repository,
        wallet,
        refused_cycle.receipt,
        pending_capture_public_id=refused_cycle.pending.public_id,
        evaluated_at=refused_cycle.receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=1,
        asset_catalog=_CATALOG,
    )
    assert refused == MarginCashProcessingResult("incomplete", "unknown_asset")
    async with run.repository.session() as session, session.begin():
        assert await get_margin_cash_opening_head(session, wallet) is None


async def test_delisted_zero_and_futures_results_open_match_and_promote_checkpoint(
    run: _Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Open, match, and promote across futures rounds with a delisted zero balance.

    Given: A Kraken Spot account whose BalanceEx includes a delisted zero row and whose Spot
        ledger receives futures-wallet ZUSD postings across opening, match, and promotion.
    When: Clean opening, 21h, and 25h cuts are processed with futures rows inside and outside
        quiet bands.
    Then: The cuts record the opening, match, promote the checkpoint, and match again.

    Args:
        run: Isolated SQLite repository and active Kraken Spot credential scope.
        monkeypatch: Pytest monkeypatch fixture advancing the processing clock across hours.
    """
    wallet = run.scope.wallet_public_id
    catalog = MarginCashAssetCatalog(
        native_assets={
            **_CATALOG.native_assets,
            "ZUSD": {"aclass": "currency", "altname": "USD", "decimals": 4, "status": "enabled"},
        },
        native_pairs={},
        normalized_currency_codes={"ZEUR": "EUR", "ZUSD": "USD"},
    )
    delisted_zero = {"XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"}}
    current_time = run.origin

    class CashClock(datetime):
        """Use the retained cycle clock inside the application and repository writer."""

        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            """Return the active captured instant in the requested timezone."""
            return (
                current_time.astimezone(tz) if tz is not None else current_time.replace(tzinfo=None)
            )

    monkeypatch.setattr(margin_cash_processing, "datetime", CashClock)
    monkeypatch.setattr(repository_module, "datetime", CashClock)

    first = await _record_cycle(
        run,
        _Cycle(
            1,
            90,
            0,
            105,
            postings=(
                _Posting(
                    50, "45.0000", ledger_type="derivativesfuturestrade", subtype="", asset="ZUSD"
                ),
            ),
            extra_balances=delisted_zero,
        ),
    )
    current_time = first.receipt.observed_at + timedelta(seconds=1)
    opened = await process_margin_cash_receipt(
        run.repository,
        wallet,
        first.receipt,
        pending_capture_public_id=first.pending.public_id,
        evaluated_at=first.receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=1,
        asset_catalog=catalog,
    )
    assert opened == MarginCashProcessingResult("opening_recorded")

    checkpoint_end = 21 * 3600
    second = await _record_cycle(
        run,
        _Cycle(
            2,
            checkpoint_end - 15,
            105,
            checkpoint_end,
            postings=(
                _Posting(
                    600,
                    "45.2500",
                    ledger_type="derivativesflexconversion",
                    subtype="",
                    asset="ZUSD",
                ),
                _Posting(
                    900, "44.9000", ledger_type="derivativesfuturestrade", subtype="", asset="ZUSD"
                ),
                _Posting(
                    checkpoint_end - 12,
                    "44.8900",
                    ledger_type="derivativesfundingratechange",
                    subtype="",
                    asset="ZUSD",
                ),
            ),
            extra_balances=delisted_zero,
        ),
        first,
    )
    current_time = second.receipt.observed_at + timedelta(seconds=1)
    matched = await process_margin_cash_receipt(
        run.repository,
        wallet,
        second.receipt,
        pending_capture_public_id=second.pending.public_id,
        evaluated_at=second.receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=2,
        asset_catalog=catalog,
    )
    assert matched.status == "matched", matched.reason
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, wallet)
        assert head is not None and head.opening_cut_public_id == second.pending.public_id

    final_end = 25 * 3600
    third = await _record_cycle(
        run,
        _Cycle(
            3,
            final_end - 15,
            checkpoint_end,
            final_end,
            postings=(
                _Posting(
                    checkpoint_end + 120,
                    "45.1000",
                    ledger_type="derivativesfuturestrade",
                    subtype="",
                    asset="ZUSD",
                ),
            ),
            extra_balances=delisted_zero,
        ),
        second,
    )
    current_time = third.receipt.observed_at + timedelta(seconds=1)
    continued = await process_margin_cash_receipt(
        run.repository,
        wallet,
        third.receipt,
        pending_capture_public_id=third.pending.public_id,
        evaluated_at=third.receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=3,
        asset_catalog=catalog,
    )
    assert continued.status == "matched", continued.reason
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    view = build_portfolio_reconciliation_view(context, current_time)
    assert view.effective_status == "matched" and view.is_authoritative
    assert view.anchor_public_id == second.pending.public_id
