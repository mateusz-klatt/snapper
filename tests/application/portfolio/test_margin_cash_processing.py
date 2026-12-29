"""Exercise Kraken cash processor refusals with durable or deliberately damaged evidence."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_cut_verification import VerifiedMarginCashCut
from snapper.application.portfolio.margin_cash_cut_verification import (
    verify_persisted_margin_cash_cut,
)
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.data import repository as repository_module
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from tests.application.portfolio.test_margin_cash_processing_integration import _CATALOG
from tests.application.portfolio.test_margin_cash_processing_integration import _baseline
from tests.application.portfolio.test_margin_cash_processing_integration import _Cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _Posting
from tests.application.portfolio.test_margin_cash_processing_integration import _process
from tests.application.portfolio.test_margin_cash_processing_integration import _record_cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _RecordedCycle
from tests.application.portfolio.test_margin_cash_processing_integration import _Run
from tests.application.portfolio.test_margin_cash_processing_integration import run as _run_fixture

run = _run_fixture
_LEDGER_TIME = datetime(2025, 1, 1, tzinfo=UTC)
_EARLY_PASS = _LEDGER_TIME - timedelta(seconds=1)
_RECEIPT = MarginLedgerPass(
    str(uuid7()),
    VenueLedgerNativeScope("synthetic-account", str(uuid7()), _EARLY_PASS),
    int(_LEDGER_TIME.timestamp()) - 61,
    None,
    _EARLY_PASS,
    _LEDGER_TIME,
)
_EMPTY_CATALOG = MarginCashAssetCatalog({}, {}, {"ZEUR": "EUR"})


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("ledger_backlog", "ledger_backlog"),
        ("Private exchange failure", "cash_receipt_processing_failed"),
    ],
)
async def test_unavailable_evidence_short_circuits_repository(status: str, reason: str) -> None:
    """Refuse an unusable receipt before opening a database session.

    Given: A native collector refusal.
    When: The receipt is presented to the processor.
    Then: The processor returns a safe reason without opening a repository session.
    """
    repository = MagicMock(spec=SQLAlchemyRepository)
    result = await process_margin_cash_receipt(
        repository,
        str(uuid7()),
        replace(_RECEIPT, evidence_status=status),
        pending_capture_public_id=str(uuid7()),
        evaluated_at=_LEDGER_TIME,
        evaluation_session_id=str(uuid7()),
        evaluation_sequence_id=1,
        asset_catalog=_CATALOG,
    )
    assert result == MarginCashProcessingResult("incomplete", reason)
    repository.session.assert_not_called()


async def test_missing_asset_catalog_only_allows_an_exact_committed_replay(run: _Run) -> None:
    """Refuse a new cash verdict when no trusted native asset catalog is available.

    Given: No committed cut for the supplied pending ID and no market metadata.
    When: The processor checks whether an existing historical result can be replayed.
    Then: It refuses a new evaluation without publishing an opening or closing verdict.
    """
    result = await process_margin_cash_receipt(
        run.repository,
        run.scope.wallet_public_id,
        _RECEIPT,
        pending_capture_public_id=str(uuid7()),
        evaluated_at=_LEDGER_TIME,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=1,
    )
    assert result == MarginCashProcessingResult("incomplete", "native_cash_asset_catalog_missing")


@pytest.mark.parametrize(
    ("evaluated_at", "pass_started_at", "sequence", "reason"),
    [
        (_LEDGER_TIME.replace(tzinfo=None), _EARLY_PASS, 1, "invalid_cash_evaluation_clock"),
        (datetime(9999, 1, 1, tzinfo=UTC), _EARLY_PASS, 1, "invalid_cash_evaluation_clock"),
        (_EARLY_PASS, _EARLY_PASS, 1, "cash_evaluation_predates_receipt"),
        (_LEDGER_TIME, _LEDGER_TIME + timedelta(seconds=1), 1, "invalid_cash_receipt_clock"),
        (_LEDGER_TIME, _EARLY_PASS, 0, "invalid_cash_evaluation_sequence"),
    ],
)
async def test_invalid_bus_or_receipt_identity_cannot_read_or_publish(
    evaluated_at: datetime, pass_started_at: datetime, sequence: int, reason: str
) -> None:
    """Reject evidence that is out of event order or lacks a valid evaluation identity.

    Given: An unset timezone, a contradictory event clock, or an invalid sequence.
    When: The processor validates the receipt's bus coordinates.
    Then: It preserves the specific refusal and performs no repository reads.
    """
    repository = MagicMock(spec=SQLAlchemyRepository)
    result = await process_margin_cash_receipt(
        repository,
        str(uuid7()),
        replace(_RECEIPT, pass_started_at=pass_started_at),
        pending_capture_public_id=str(uuid7()),
        evaluated_at=evaluated_at,
        evaluation_session_id=str(uuid7()),
        evaluation_sequence_id=sequence,
        asset_catalog=_CATALOG,
    )
    assert result == MarginCashProcessingResult("incomplete", reason)
    repository.session.assert_not_called()


@pytest.fixture
async def first(run: _Run) -> _RecordedCycle:
    """Retain one capture and its native receipt without publishing an opening."""
    return await _record_cycle(run, _Cycle(1, account_read=90, logical_start=0, end=105))


async def _assert_unpublished(run: _Run, pending_id: str) -> None:
    """Check that neither reconciliation nor a terminal candidate write occurred."""
    async with run.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, pending_id) is None
        assert await session.get(PortfolioMarginCashPendingDisposition, pending_id) is None
        assert await session.scalar(select(PortfolioReconciliationState.id)) is None


@pytest.mark.parametrize(
    ("defect", "reason"),
    [
        ("missing_method", "cash_reconciliation_method_missing"),
        ("other_native_scope", "eligible_cash_capture_missing"),
        ("expired", "cash_capture_expired"),
        ("short_window", "cash_capture_beyond_receipt"),
        ("unknown_asset", "unknown_asset"),
    ],
)
async def test_invalid_opening_candidate_is_not_consumed(
    run: _Run, first: _RecordedCycle, defect: str, reason: str
) -> None:
    """Check current method scope, original candidate timing, and native asset coverage.

    Given: A retained candidate and one missing scope, timing, or catalog requirement.
    When: The candidate is selected by its exact pending ID.
    Then: No cash cut, verdict, or terminal disposition is written.
    """
    receipt, pending = first.receipt, first.pending
    wallet = run.scope.wallet_public_id
    catalog = _CATALOG
    if defect == "missing_method":
        wallet = str(uuid7())
    elif defect == "other_native_scope":
        receipt = replace(receipt, scope=replace(receipt.scope, account_id="another-account"))
    elif defect == "expired":
        pending = replace(pending, public_id=str(uuid7()), authoritative_until=pending.completed_at)
        async with run.repository.session() as session, session.begin():
            assert await append_margin_cash_pending(session, pending)
    elif defect == "short_window":
        receipt = replace(receipt, window_end_second=int(pending.started_at.timestamp()))
    elif defect == "unknown_asset":
        catalog = _EMPTY_CATALOG
    result = await process_margin_cash_receipt(
        run.repository,
        wallet,
        receipt,
        pending_capture_public_id=pending.public_id,
        evaluated_at=receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=1,
        asset_catalog=catalog,
    )
    assert result == MarginCashProcessingResult("incomplete", reason)
    await _assert_unpublished(run, pending.public_id)


async def test_opening_rejects_contradictory_normalized_and_native_balances(run: _Run) -> None:
    """Refuse to establish an opening from mutually contradictory balance readings.

    Given: A verified quiet band and an ordinary account total independent of BalanceEx.
    When: Those two readings give different amounts for the same EUR balance.
    Then: The exact contradiction is reported without writing an opening or disposition.
    """
    first = await _record_cycle(run, _Cycle(1, 90, 0, 105, observed_total="12.5000"))
    result = await _process(run, first.receipt, first.pending.public_id, 1)
    assert result == MarginCashProcessingResult("incomplete", "cash_account_native_totals_disagree")
    await _assert_unpublished(run, first.pending.public_id)


async def test_opening_rejects_contradictory_witnessed_ledger_balance(run: _Run) -> None:
    """Check the exact latest witnessed ledger balance before writing an opening.

    Given: Ordinary account and BalanceEx agreement after an earlier settled native posting.
    When: The final ledger balance for the same asset contradicts the captured total.
    Then: The valid page and quiet band cannot authorize an opening or consume the candidate.
    """
    first = await _record_cycle(run, _Cycle(1, 90, 0, 105, posting=_Posting(20, "12.5000")))
    result = await _process(run, first.receipt, first.pending.public_id, 1)
    assert result == MarginCashProcessingResult(
        "incomplete", "cash_opening_ledger_balance_mismatch"
    )
    await _assert_unpublished(run, first.pending.public_id)


async def test_replay_of_a_disposed_opening_cannot_write_again(
    run: _Run, first: _RecordedCycle
) -> None:
    """Leave the original opening generation and its terminal disposition intact.

    Given: A certified opening that settled the candidate's pending record.
    When: Processing receives the same candidate and native receipt again.
    Then: The existing opening remains the head and no verdict is created.
    """
    pending_id = first.pending.public_id
    assert await _process(run, first.receipt, pending_id, 1) == MarginCashProcessingResult(
        "opening_recorded"
    )
    replay = await _process(run, first.receipt, pending_id, 1)
    assert replay == MarginCashProcessingResult("opening_recorded", replayed=True)
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == pending_id
        assert await session.scalar(select(PortfolioReconciliationState.id)) is None


@pytest.mark.parametrize("checks_before_interruption", [0, 1, 2])
async def test_order_interruption_aborts_before_or_inside_the_writer(
    run: _Run, first: _RecordedCycle, checks_before_interruption: int
) -> None:
    """Refuse at prepare, at the pinned proof start, and after the pinned proof.

    Given: A valid opening candidate and an order interrupt at one of three checkpoints.
    When: The processor moves from preparation through fenced proof construction.
    Then: It reports the interrupt and leaves no evidence or disposition behind.
    """
    interrupted = MagicMock(side_effect=[False] * checks_before_interruption + [True])
    result = await process_margin_cash_receipt(
        run.repository,
        run.scope.wallet_public_id,
        first.receipt,
        pending_capture_public_id=first.pending.public_id,
        evaluated_at=first.receipt.observed_at,
        evaluation_session_id=run.evaluation_session_id,
        evaluation_sequence_id=1,
        asset_catalog=_CATALOG,
        order_interrupted=interrupted,
    )
    assert result == MarginCashProcessingResult("incomplete", "order_interrupted_capture")
    assert interrupted.call_count == checks_before_interruption + 1
    await _assert_unpublished(run, first.pending.public_id)


@pytest.mark.parametrize(
    ("defect", "reason"),
    [("leading_gap", "window_chain_gap"), ("margin_posting", "unattributed_trade_legs")],
)
async def test_valid_cut_cannot_publish_without_complete_comparison(
    run: _Run, first: _RecordedCycle, defect: str, reason: str
) -> None:
    """Require continuous history and a fill for every posting even with a valid cut.

    Given: A current closing cut with a history gap or a margin posting without its fill.
    When: The processor compares it against its historical opening.
    Then: The closing remains unconsumed and the comparison refusal is returned.
    """
    assert await _process(
        run, first.receipt, first.pending.public_id, 1
    ) == MarginCashProcessingResult("opening_recorded")
    if defect == "leading_gap":
        async with run.repository.session() as session, session.begin():
            await _baseline(session, run.scope, run.origin + timedelta(seconds=110))
        cycle = _Cycle(2, 180, 110, 195)
    else:
        cycle = _Cycle(2, 180, 105, 195, posting=_Posting(110, "10.9900", "margin", ""))
    last = await _record_cycle(run, cycle, first)
    result = await _process(run, last.receipt, last.pending.public_id, 2)
    assert result == MarginCashProcessingResult("incomplete", reason)
    await _assert_unpublished(run, last.pending.public_id)


async def test_committed_closing_returns_evaluation_for_drift_routing(
    run: _Run, first: _RecordedCycle
) -> None:
    """Return the persisted bus identity and mismatch evidence after a closing commits.

    Given: Two certified cuts with different balances and no intervening movements.
    When: The closing verdict commits using a new bus sequence.
    Then: Its result carries the persisted evaluation coordinates and exact difference data.
    """
    assert await _process(
        run, first.receipt, first.pending.public_id, 1
    ) == MarginCashProcessingResult("opening_recorded")
    last = await _record_cycle(
        run, _Cycle(2, 180, 105, 195, native_total="10.0001", observed_total="10.0001"), first
    )
    result = await _process(run, last.receipt, last.pending.public_id, 2)
    assert (result.status, result.reason) == ("mismatched", "closing_balance_mismatch")
    assert result.reconciliation_state_id is not None
    evaluation = result.evaluation
    assert evaluation is not None and evaluation["evaluation_status"] == "mismatched"
    assert evaluation["session_id"] == run.evaluation_session_id
    assert evaluation["sequence_id"] == 2
    async with run.repository.session() as session:
        state = await session.get(PortfolioReconciliationState, result.reconciliation_state_id)
        assert state is not None and state.difference_json == evaluation["difference_json"]


@pytest.mark.parametrize(
    ("defect", "reason"),
    [
        ("missing_loan_link", "cash_opening_evidence_missing"),
        ("wrong_scope", "cash_opening_scope_changed"),
        ("invalid_cutoff", "invalid_cash_opening_cutoff"),
    ],
)
async def test_damaged_historical_opening_cannot_anchor_cash(
    run: _Run, first: _RecordedCycle, defect: str, reason: str
) -> None:
    """Inject storage corruption at the historical reader without altering append-only tables.

    Given: An opening with a missing loan link, changed scope, or noncanonical cutoff.
    When: The historical reader reconstructs it for an ensuing comparison.
    Then: It rejects the specific corruption before exposing an opening cut.
    """
    pending = first.pending
    assert await _process(run, first.receipt, pending.public_id, 1) == MarginCashProcessingResult(
        "opening_recorded"
    )
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        row = await session.get(PortfolioMarginCashCut, pending.public_id)
        loan = await get_margin_cash_cut_loan_evidence(session, pending.public_id)
        assert head is not None and row is not None and loan is not None
        session.expunge(row)
    scope = run.scope
    if defect == "wrong_scope":
        scope = replace(scope, account_scope="different-account")
    elif defect == "invalid_cutoff":
        row.cutoff_text = f"0{row.cutoff_text}"
    session_stub = MagicMock(spec=AsyncSession)
    session_stub.get.return_value = row
    with (
        patch.object(margin_cash_processing, "load_margin_cash_pending", return_value=pending),
        patch.object(
            margin_cash_processing,
            "get_margin_cash_cut_loan_evidence",
            return_value=None if defect == "missing_loan_link" else loan,
        ),
        pytest.raises(RuntimeError, match=reason),
    ):
        await margin_cash_processing._opening(session_stub, head, scope)


def test_unproven_native_history_cannot_receive_a_manifest_digest() -> None:
    """Keep the manifest boundary fail-closed for invalid upstream proofs.

    Given: A failed native history proof without a diagnostic reason.
    When: Receipt evidence is presented to the manifest builder.
    Then: The builder reports unproven history and creates no digest.
    """
    history = NativeWindowProof(False, None, str(uuid7()), "kraken", "live")
    with pytest.raises(RuntimeError, match="cash_native_history_unproven"):
        margin_cash_processing._manifest(history)


async def test_opening_write_timeout_holds_second_check_and_succeeds_after_release(
    run: _Run, first: _RecordedCycle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Holding the writer's pinned recheck past the limit returns cash_write_timed_out cleanly.

    Given: ``MARGIN_CASH_WRITE_TIMEOUT_S`` set to 50 ms and the writer's second
        check (``pin=True``) held on an event.
    When: Processing attempts to write the opening, times out, and then retries
        once the event is released.
    Then: The first attempt returns ``cash_write_timed_out`` with one warning
        naming ``write_opening`` and ``TimeoutError`` and leaves no opening,
        and the retry records ``opening_recorded``.
    """
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated_verify(
        session: AsyncSession,
        pending: MarginCashPendingCapture,
        receipt: MarginLedgerPass,
        *,
        now: datetime,
        pin: bool = False,
    ) -> VerifiedMarginCashCut:
        if pin and not release.is_set():
            entered.set()
            await release.wait()
        return await verify_persisted_margin_cash_cut(session, pending, receipt, now=now, pin=pin)

    monkeypatch.setattr(margin_cash_processing, "verify_persisted_margin_cash_cut", gated_verify)
    monkeypatch.setattr(repository_module, "MARGIN_CASH_WRITE_TIMEOUT_S", 0.05)
    warnings: list[str] = []
    sink_id = logger.add(warnings.append, level="WARNING", format="{message}")
    try:
        timed_out = await _process(run, first.receipt, first.pending.public_id, 1)
    finally:
        logger.remove(sink_id)

    assert entered.is_set()
    assert timed_out == MarginCashProcessingResult("incomplete", "cash_write_timed_out")
    assert [entry.strip() for entry in warnings] == [
        "Kraken cash receipt processing timed out at write_opening (TimeoutError)"
    ]
    await _assert_unpublished(run, first.pending.public_id)

    release.set()
    monkeypatch.setattr(repository_module, "MARGIN_CASH_WRITE_TIMEOUT_S", 10.0)
    retried = await _process(run, first.receipt, first.pending.public_id, 2)
    assert retried == MarginCashProcessingResult("opening_recorded")
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == first.pending.public_id


async def test_hidden_exception_logs_type_and_step_without_exception_text(
    run: _Run, first: _RecordedCycle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unclassified writer failure logs only the step and exception type, never its text.

    Given: An opening write that raises ``RuntimeError`` with sensitive exception text.
    When: ``process_margin_cash_receipt`` handles the failure.
    Then: It returns ``cash_receipt_processing_failed`` and logs one warning
        naming ``write_opening`` and ``RuntimeError`` without the exception text.
    """
    monkeypatch.setattr(
        run.repository,
        "record_certified_margin_cash_opening",
        AsyncMock(side_effect=RuntimeError("sensitive internal detail 98765")),
    )
    warnings: list[str] = []
    sink_id = logger.add(warnings.append, level="WARNING", format="{message}")
    try:
        result = await _process(run, first.receipt, first.pending.public_id, 1)
    finally:
        logger.remove(sink_id)

    assert result == MarginCashProcessingResult("incomplete", "cash_receipt_processing_failed")
    assert [entry.strip() for entry in warnings] == [
        "Kraken cash receipt processing failed at write_opening (RuntimeError)"
    ]
    assert all("sensitive" not in entry and "98765" not in entry for entry in warnings)
    await _assert_unpublished(run, first.pending.public_id)
