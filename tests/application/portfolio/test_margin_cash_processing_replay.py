"""Read exact committed Spot cash results from real repository history."""

import json
from dataclasses import replace
from datetime import timedelta
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.application.portfolio.margin_cash_processing_replay import MarginCashCommittedReplay
from snapper.application.portfolio.margin_cash_processing_replay import MarginCashReplayEvent
from snapper.application.portfolio.margin_cash_processing_replay import (
    load_margin_cash_committed_replay,
)
from snapper.data.margin_cash_cut_loan_store import PortfolioMarginCashCutLoanEvidence
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerWindowObservation
from tests.application.portfolio.test_margin_cash_processing_integration import _Cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _process
from tests.application.portfolio.test_margin_cash_processing_integration import _record_cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _RecordedCycle
from tests.application.portfolio.test_margin_cash_processing_integration import _Run
from tests.application.portfolio.test_margin_cash_processing_integration import run as _run_fixture

run = _run_fixture


def _event(run: _Run, cycle: _RecordedCycle, sequence_id: int) -> MarginCashReplayEvent:
    """Use exactly the original event identity sent by the fixture's processor."""
    return MarginCashReplayEvent(run.evaluation_session_id, sequence_id, cycle.receipt.observed_at)


async def _commit_opening(run: _Run) -> _RecordedCycle:
    """Commit an opening from real account observations and a verified native pass."""
    first = await _record_cycle(run, _Cycle(1, account_read=62, logical_start=0, end=69))
    result = await _process(run, first.receipt, first.pending.public_id, 1)
    assert result.status == "opening_recorded", result.reason
    return first


def _closing_cycle(total: str = "10.0000") -> _Cycle:
    """Provide a second independently observed balance inside the test clock."""
    return _Cycle(2, 130, 69, 136, native_total=total, observed_total=total)


@pytest.mark.parametrize(
    ("total", "reason"), [("10.0000", None), ("11.0000", "closing_balance_mismatch")]
)
async def test_exact_replay_returns_historical_state_after_a_later_verdict(
    run: _Run, total: str, reason: str | None
) -> None:
    """Resolve original committed results without publishing another observation.

    Given: A committed opening and two closing verdicts with distinct historical state rows.
    When: The exact opening and earlier closing inputs are read as replays.
    Then: The stored outcome, reason and original state ID are recovered without writes.
    """
    first = await _commit_opening(run)
    second = await _record_cycle(run, _closing_cycle(total), first)
    earlier = await _process(run, second.receipt, second.pending.public_id, 2)
    expected_status = "matched" if reason is None else "mismatched"
    assert (earlier.status, earlier.reason) == (expected_status, reason)
    assert earlier.reconciliation_state_id is not None
    third = await _record_cycle(run, _Cycle(3, 197, 136, 203), second)
    later = await _process(run, third.receipt, third.pending.public_id, 3)
    assert later.status == "matched", later.reason
    assert later.reconciliation_state_id != earlier.reconciliation_state_id
    async with run.repository.session() as session, session.begin():
        opening = await load_margin_cash_committed_replay(
            session, first.pending, first.receipt, _event(run, first, 1)
        )
        replay = await load_margin_cash_committed_replay(
            session, second.pending, second.receipt, _event(run, second, 2)
        )
        assert opening == MarginCashCommittedReplay("opening_recorded", None)
        assert replay == MarginCashCommittedReplay(
            expected_status, earlier.reconciliation_state_id, reason
        )
        assert await session.scalar(select(func.count(PortfolioReconciliationObservation.id))) == 2
        assert await session.scalar(select(func.count(PortfolioReconciliationState.id))) == 2
        current = select(PortfolioReconciliationState.id).where(
            PortfolioReconciliationState.known_to == KNOWN_TO_MAX
        )
        assert await session.scalar(current) == later.reconciliation_state_id


async def test_unsettled_or_different_event_receipt_or_capture_is_not_a_replay(run: _Run) -> None:
    """Protect the committed result from another candidate, event, or native receipt.

    Given: An uncommitted candidate followed by one genuinely committed closing verdict.
    When: The replay inputs change the event, raw observation, or receipt for that cut.
    Then: None of those variants returns the stored verdict.
    """
    first = await _commit_opening(run)
    second = await _record_cycle(run, _closing_cycle(), first)
    event = _event(run, second, 2)
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(session, second.pending, second.receipt, event)
            is None
        )
    assert (await _process(run, second.receipt, second.pending.public_id, 2)).status == "matched"
    async with run.repository.session() as session, session.begin():
        for variant in (
            replace(event, session_id=str(uuid7())),
            replace(event, session_id="invalid"),
            replace(event, sequence_id=1),
            replace(event, sequence_id=0),
            replace(event, evaluated_at=event.evaluated_at + timedelta(microseconds=1)),
            replace(event, evaluated_at=event.evaluated_at.replace(tzinfo=None)),
        ):
            assert (
                await load_margin_cash_committed_replay(
                    session, second.pending, second.receipt, variant
                )
                is None
            )
        for receipt in (
            first.receipt,
            replace(second.receipt, observation_id=str(uuid7())),
            replace(second.receipt, window_end_second=second.receipt.window_end_second - 1),
            replace(second.receipt, evidence_status="ledger_cursor_gap"),
            replace(
                second.receipt, scope=replace(second.receipt.scope, account_id="another-account")
            ),
            replace(
                second.receipt,
                pass_started_at=second.receipt.pass_started_at - timedelta(seconds=1),
            ),
        ):
            assert (
                await load_margin_cash_committed_replay(session, second.pending, receipt, event)
                is None
            )
        altered = replace(
            second.pending, raw_evidence={**second.pending.raw_evidence, "order_ids": ["new"]}
        )
        assert (
            await load_margin_cash_committed_replay(session, altered, second.receipt, event) is None
        )


async def test_replay_rejects_a_corrupted_terminal_payload(run: _Run) -> None:
    """Require the original stored terminal evidence even on a read-only retry.

    Given: A genuinely published opening and a terminal receipt with corrupted local data.
    When: The original opening inputs are offered again.
    Then: Changed native scope and malformed stored JSON each withhold the prior result.
    """
    first = await _commit_opening(run)
    event = _event(run, first, 1)
    async with run.repository.session() as session, session.begin():
        receipt = await session.get(VenueLedgerWindowObservation, first.receipt.observation_id)
        assert receipt is not None
        payload = json.loads(receipt.pages_json)
        payload["scope"]["account_id"] = "foreign-account"
        receipt.pages_json = json.dumps(payload)
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(session, first.pending, first.receipt, event)
            is None
        )
        receipt = await session.get(VenueLedgerWindowObservation, first.receipt.observation_id)
        assert receipt is not None
        receipt.pages_json = "{}"
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(session, first.pending, first.receipt, event)
            is None
        )


@pytest.mark.parametrize(
    ("table", "guard"),
    [
        (PortfolioMarginCashCutLoanEvidence, "margin_cash_cut_loan_delete_guard"),
        (
            PortfolioMarginCashOpeningTransition,
            "portfolio_margin_cash_opening_transitions_reject_delete",
        ),
    ],
)
async def test_opening_replay_requires_its_complete_durable_links(
    run: _Run,
    table: type[PortfolioMarginCashCutLoanEvidence] | type[PortfolioMarginCashOpeningTransition],
    guard: str,
) -> None:
    """Simulate partial restoration of certified opening evidence on disposable SQLite.

    Given: A committed opening whose loan link or activation transition is removed.
    When: The exact original receipt and pending identity are retried.
    Then: The incomplete durable result remains unavailable to replay.
    """
    first = await _commit_opening(run)
    async with run.repository.session() as session, session.begin():
        await session.execute(text(f"DROP TRIGGER {guard}"))
        await session.execute(delete(table))
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(
                session, first.pending, first.receipt, _event(run, first, 1)
            )
            is None
        )


@pytest.mark.parametrize("closing", [False, True])
async def test_committed_cut_cannot_replay_with_a_different_disposition(
    run: _Run, closing: bool
) -> None:
    """Require the actual settled disposition for the respective cut kind.

    Given: A known committed cut with an inconsistent restored disposition reason.
    When: That exact previous event is loaded for replay.
    Then: The inconsistent disposition prevents returning the committed result.
    """
    cut = await _commit_opening(run)
    sequence = 1
    if closing:
        cut = await _record_cycle(run, _closing_cycle(), cut)
        sequence = 2
        assert (
            await _process(run, cut.receipt, cut.pending.public_id, sequence)
        ).status == "matched"
    async with run.repository.session() as session, session.begin():
        await session.execute(text("DROP TRIGGER margin_pending_disposition_update_guard"))
        disposition = PortfolioMarginCashPendingDisposition
        await session.execute(
            update(disposition)
            .where(disposition.pending_capture_public_id == cut.pending.public_id)
            .values(reason="another_disposition")
        )
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(
                session, cut.pending, cut.receipt, _event(run, cut, sequence)
            )
            is None
        )


@pytest.mark.parametrize("differences", ["[]", '{"reason":"closing_balance_mismatch"}'])
async def test_closing_replay_rejects_malformed_or_conflicting_result_details(
    run: _Run, differences: str
) -> None:
    """Refuse malformed persisted details or a mismatch reason on a match.

    Given: Real closing evidence whose restored difference metadata is invalid.
    When: Its exact original event is replayed.
    Then: The invalid stored result cannot be reconstructed as a prior match.
    """
    first = await _commit_opening(run)
    second = await _record_cycle(run, _closing_cycle(), first)
    assert (await _process(run, second.receipt, second.pending.public_id, 2)).status == "matched"
    async with run.repository.session() as session, session.begin():
        await session.execute(
            update(PortfolioReconciliationObservation).values(difference_json=differences)
        )
    async with run.repository.session() as session, session.begin():
        assert (
            await load_margin_cash_committed_replay(
                session, second.pending, second.receipt, _event(run, second, 2)
            )
            is None
        )
