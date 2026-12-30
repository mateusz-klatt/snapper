"""Check ambiguous Kraken Spot verdict writes against the durable SQLite replay path."""

import asyncio
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing as processing
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.data import repository as repository_module
from snapper.data.margin_cash_verdict_store import MarginCashVerdictWrite
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from tests.application.portfolio import test_margin_cash_processing as checks
from tests.application.portfolio import test_margin_cash_processing_integration as cash

run = cash.run
first = checks.first


@pytest.fixture
async def closing(run: cash._Run, first: cash._RecordedCycle) -> cash._RecordedCycle:
    """Commit a real opening and retain the closing capture and its settled receipt."""
    opening = await cash._process(run, first.receipt, first.pending.public_id, 1)
    assert opening == MarginCashProcessingResult("opening_recorded")
    return await cash._record_cycle(run, cash._Cycle(2, 180, 105, 195), first)


@pytest.mark.parametrize("lost_reply", [0, 1, 2])
async def test_verdict_timeout_preserves_one_prepared_identity(
    run: cash._Run, closing: cash._RecordedCycle, lost_reply: int
) -> None:
    """Recover a timeout on either side of the actual verdict commit.

    Given: An opening and a matching closing cut with a complete ledger window.
    When: The first write times out before commit or loses its reply just after commit.
    Then: The same evidence is retried once or replayed without another publication.
    """
    attempts: list[tuple[PortfolioReconciliationEvaluationRow, MarginCashVerdictWrite]] = []
    write = run.repository.record_certified_margin_cash_verdict

    async def unreliable(
        evaluation: PortfolioReconciliationEvaluationRow, evidence: MarginCashVerdictWrite
    ) -> int:
        attempts.append((evaluation, evidence))
        if lost_reply == 1 or len(attempts) > 1:
            state_id = await write(evaluation, evidence)
            if lost_reply == 0:
                return state_id
        raise TimeoutError("verdict reply unavailable")

    with (
        patch.object(run.repository, "record_certified_margin_cash_verdict", new=unreliable),
        patch.object(processing, "_prepare", wraps=processing._prepare) as prepare,
    ):
        result = await cash._process(run, closing.receipt, closing.pending.public_id, 2)
    prepare.assert_awaited_once()
    assert result.status == "matched", result.reason
    assert result.replayed is bool(lost_reply)
    evaluation, evidence = attempts[0]
    assert len(attempts) == (1 if lost_reply == 1 else 2)
    if len(attempts) == 2:
        assert attempts[1][0] is evaluation and attempts[1][1] is evidence
    assert result.evaluation == (None if lost_reply else evaluation)
    async with run.repository.session() as session:
        state_id = (await session.scalars(select(PortfolioReconciliationState.id))).one()
        observation = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert result.reconciliation_state_id == state_id
        assert observation.session_id == run.evaluation_session_id
        assert observation.sequence_id == 2
        assert observation.margin_certificate_public_id == evidence.certificate["public_id"]
        assert certificate.public_id == observation.margin_certificate_public_id
        assert certificate.closing_cut_public_id == closing.pending.public_id
        assert certificate.authoritative_until == closing.pending.authoritative_until


async def test_stalled_verdict_transaction_rolls_back_before_retry(
    run: cash._Run, closing: cash._RecordedCycle
) -> None:
    """Cancel a fully flushed SQLite verdict inside the real writer timeout.

    Given: A matching closing cut with a real ledger receipt and an active opening.
    When: The first transaction stalls after writing the state and before commit.
    Then: Cancellation rolls back its evidence and one fresh transaction commits the match.
    """
    write = run.repository._write_portfolio_reconciliation
    cancelled = asyncio.Event()

    async def stall_once(
        session: AsyncSession,
        evaluation: PortfolioReconciliationEvaluationRow,
        margin_evidence: MarginCashVerdictWrite,
    ) -> int:
        if cancelled.is_set():
            await checks._assert_unpublished(run, closing.pending.public_id)
        state_id = await write(session, evaluation, margin_evidence)
        if not cancelled.is_set():
            assert session.in_transaction()
            assert await session.get(PortfolioReconciliationState, state_id) is not None
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
        return state_id

    with (
        patch.object(repository_module, "MARGIN_CASH_WRITE_TIMEOUT_S", 2.0),
        patch.object(
            run.repository, "_write_portfolio_reconciliation", side_effect=stall_once
        ) as attempts,
    ):
        async with asyncio.timeout(30):
            result = await cash._process(run, closing.receipt, closing.pending.public_id, 2)
    assert cancelled.is_set() and attempts.await_count == 2
    assert attempts.await_args_list[0].args[0] is not attempts.await_args_list[1].args[0]
    assert result.status == "matched" and not result.replayed
    assert result.evaluation is not None
    async with run.repository.session() as session:
        state_id = (await session.scalars(select(PortfolioReconciliationState.id))).one()
        observation = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert state_id == result.reconciliation_state_id
        assert observation.margin_certificate_public_id == certificate.public_id
        assert certificate.closing_cut_public_id == closing.pending.public_id


@pytest.mark.parametrize(
    ("failure", "attempts", "reason"),
    [
        ("repeated", 2, "cash_write_timed_out"),
        ("interrupted", 1, "order_interrupted_capture"),
        ("budget", 1, "cash_write_timed_out"),
    ],
)
async def test_verdict_retry_stops_at_order_freshness_or_attempt_limit(
    run: cash._Run, closing: cash._RecordedCycle, failure: str, attempts: int, reason: str
) -> None:
    """Bound retries to quiet accounts with enough remaining evidence lifetime.

    Given: A prepared closing verdict whose first write does not commit.
    When: An order starts, the write budget exceeds freshness or the second write times out.
    Then: No further write runs and the candidate remains unconsumed.
    """
    calls = 0

    async def time_out(
        evaluation: PortfolioReconciliationEvaluationRow, evidence: MarginCashVerdictWrite
    ) -> int:
        nonlocal calls
        calls += 1
        raise TimeoutError("verdict write unavailable")

    budget = 600.0 if failure == "budget" else repository_module.MARGIN_CASH_WRITE_TIMEOUT_S
    with (
        patch.object(repository_module, "MARGIN_CASH_WRITE_TIMEOUT_S", budget),
        patch.object(run.repository, "record_certified_margin_cash_verdict", new=time_out),
    ):
        result = await processing.process_margin_cash_receipt(
            run.repository,
            run.scope.wallet_public_id,
            closing.receipt,
            pending_capture_public_id=closing.pending.public_id,
            evaluated_at=closing.receipt.observed_at,
            evaluation_session_id=run.evaluation_session_id,
            evaluation_sequence_id=2,
            asset_catalog=cash._CATALOG,
            order_interrupted=lambda: failure == "interrupted" and calls > 0,
        )
    assert calls == attempts
    assert result == MarginCashProcessingResult("incomplete", reason)
    await checks._assert_unpublished(run, closing.pending.public_id)
