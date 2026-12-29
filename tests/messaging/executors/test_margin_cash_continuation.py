"""Follow the original Kraken account and loan evidence across several cash checkpoints."""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_poll
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data import repository as repository_module
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_lineage_types import MarginCashCertificateLineage
from snapper.data.margin_cash_loan_baseline import get_margin_cash_loan_baseline
from snapper.data.margin_cash_opening_store import MarginCashOpeningConflictError
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import MarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import advance_margin_cash_matched_checkpoint
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationObservation
from tests.application.portfolio import test_margin_cash_processing_integration as cash
from tests.application.portfolio import test_margin_cash_processing_postgresql as postgres
from tests.data import test_margin_cash_verdict_store as fixtures
from tests.helpers.frozen_time import freeze_time_around_running_loop
from tests.messaging.executors.test_margin_cash_two_polls import _configured_executor
from tests.messaging.executors.test_margin_cash_two_polls import _opening

seeded_wallet = cash.run
cash_verdict = fixtures.verdict
cash_postgres = postgres.postgres_run
_SIX_HOURS = 6 * 3600


async def _published(run: cash._Run, anchor: str) -> MarginCashCertificateLineage:
    """Check that the result still refers to the opening used in the actual comparison."""
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert view.effective_status == "matched", view.error
    assert view.is_authoritative and view.anchor_public_id == anchor
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    lineage = authority.lineage
    assert lineage.opening.public_id == anchor
    assert view.authoritative_until == lineage.authoritative_until
    return lineage


async def _next_anchor(
    run: cash._Run, comparison: MarginCashCertificateLineage, *, due: bool
) -> str:
    """Require a new opening to inherit the exact proven closing rather than new evidence."""
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None
        if not due:
            assert head.opening_cut_public_id == comparison.opening.public_id
            return head.opening_cut_public_id
        assert head.previous_opening_cut_public_id == comparison.opening.public_id
        anchor_id = head.opening_cut_public_id
        closing = comparison.closing
        assert anchor_id == closing.public_id
        promoted = await session.get(PortfolioMarginCashCut, anchor_id)
        assert promoted is not None and not promoted.is_opening
        proof = await load_margin_cash_opening_promotion(session, promoted)
        assert proof is not None and proof.source_certificate_public_id == comparison.public_id
        assert promoted.account_scope == closing.account_scope
        assert promoted.credential_public_id == run.scope.credential_public_id
        assert promoted.credential_timestamp == run.scope.credential_timestamp
        assert promoted.terminal_receipt_id == closing.terminal_receipt_id
        assert promoted.venue_account_observation_id == closing.venue_account_observation_id
        assert promoted.venue_account_state_public_id == closing.venue_account_state_public_id
        assert promoted.source_watermark == closing.source_watermark
        assert promoted.source_chain_tip == closing.source_chain_tip
        assert promoted.cutoff_text == str(closing.cutoff)
        evidence = await get_margin_cash_cut_loan_evidence(session, anchor_id)
        assert evidence is not None and evidence.baseline_public_id == run.baseline_id
        return anchor_id


async def _continuous_day(run: cash._Run) -> None:
    """Use real account reads, retained ledger receipts, publication and read models."""
    await cash._ledger_receipt(run, cash._Cycle(0, account_read=0, logical_start=0, end=30), None)
    service, client = _configured_executor(run)
    start = run.origin + timedelta(seconds=120, microseconds=125_000)
    offsets = (
        200,
        _SIX_HOURS - 200,
        _SIX_HOURS,
        _SIX_HOURS + 200,
        2 * _SIX_HOURS,
        3 * _SIX_HOURS,
        4 * _SIX_HOURS,
        4 * _SIX_HOURS + 200,
    )
    with (
        freeze_time_around_running_loop(start) as clock,
        patch.object(margin_cash_poll, "asyncio", wraps=asyncio) as poll_loop,
        patch.object(margin_cash_poll, "margin_cash_asset_catalog", return_value=cash._CATALOG),
        patch.object(service, "_schedule_account_state_changed"),
        patch.object(service, "_schedule_portfolio_drift_notification") as drift,
    ):
        poll_loop.sleep = AsyncMock(side_effect=clock.tick)
        assert await service._observe_account_once()
        anchor = await _opening(run)
        for seconds in offsets:
            clock.move_to(start + timedelta(seconds=seconds))
            assert await service._observe_account_once()
            lineage = await _published(run, anchor)
            anchor = await _next_anchor(run, lineage, due=seconds % _SIX_HOURS == 0)
        assert drift.call_count == len(offsets) + 1
        assert client.read_venue_ledger_cursor_page.await_count == len(offsets) + 1
    async with run.repository.session() as session, session.begin():
        baseline = await get_margin_cash_loan_baseline(session, run.baseline_id)
        assert baseline is not None and baseline.observed_at == run.origin + timedelta(seconds=18)
        assert len((await session.scalars(select(PortfolioMarginCashOpeningTransition))).all()) == 5
        evaluations = select(PortfolioReconciliationObservation.evaluation_status).order_by(
            PortfolioReconciliationObservation.id
        )
        assert list(await session.scalars(evaluations)) == ["incomplete"] + ["matched"] * len(
            offsets
        )


async def test_executor_keeps_its_original_loan_evidence_across_a_day(
    seeded_wallet: cash._Run,
) -> None:
    """Check the six-hour checkpoint cadence without making a new external loan observation.

    Given: A verified opening, two dated witnesses and a quiet Kraken account.
    When: An executor observes continuous settled ledger windows through the next day.
    Then: Every full comparison remains valid and exactly four new openings carry the same basis.
    """
    await _continuous_day(seeded_wallet)


async def test_postgresql_keeps_current_cash_authority_across_a_day(
    cash_postgres: cash._Run,
) -> None:
    """Recheck the complete executor path with PostgreSQL transactions and triggers.

    Given: A private PostgreSQL schema backed by the normal wallet and collector code.
    When: The executor spans more than a day with four independently matched checkpoint cuts.
    Then: Every read returns the actual closing evidence without refreshing the loan witness.
    """
    held: list[str] = []

    async def observe_checkpoint(
        session: AsyncSession,
        scope: MarginCashOpeningScope,
        *,
        certificate_public_id: str,
        now: datetime,
    ) -> MarginCashOpeningTransition | None:
        """Observe the writer after the transition flush and before its enclosing commit."""
        transition = await advance_margin_cash_matched_checkpoint(
            session, scope, certificate_public_id=certificate_public_id, now=now
        )
        if transition is not None:
            async with cash_postgres.repository.session() as reader, reader.begin():
                previous = await get_margin_cash_opening_head(reader, scope.wallet_public_id)
                assert previous is not None
                assert previous.opening_cut_public_id == transition.previous_opening_cut_public_id
                assert (
                    await reader.get(PortfolioMarginCashCertificate, certificate_public_id) is None
                )
                acquired = await reader.scalar(
                    text(
                        "SELECT pg_try_advisory_xact_lock(hashtext('execution_annulment'), hashtext(:scope))"
                    ),
                    {"scope": f"{scope.wallet_public_id}|kraken|live"},
                )
                assert acquired is False
                held.append(transition.opening_cut_public_id)
        return transition

    with patch.object(
        repository_module, "advance_margin_cash_matched_checkpoint", observe_checkpoint
    ):
        await _continuous_day(cash_postgres)
    assert len(held) == len(set(held)) == 4


async def test_failed_promotion_rolls_back_the_result_and_does_not_repeat_on_replay(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Check that the checkpoint, evidence and publication share a transaction.

    Given: A verified candidate for a fresh match.
    When: Advancing the opening fails after the verdict was flushed.
    Then: The entire attempt rolls back and one subsequent successful write can be replayed silently.
    """
    repo, evaluation, evidence = (
        cash_verdict.repository,
        cash_verdict.evaluation,
        cash_verdict.evidence,
    )
    with (
        patch.object(
            repository_module,
            "advance_margin_cash_matched_checkpoint",
            side_effect=MarginCashOpeningConflictError("changed predecessor"),
        ) as move,
        pytest.raises(RuntimeError, match="cash_checkpoint_conflict"),
    ):
        await repo.record_certified_margin_cash_verdict(evaluation, evidence)
    move.assert_awaited_once()
    async with repo.session() as session:
        assert await session.get(PortfolioMarginCashCut, cash_verdict.pending.public_id) is None
        assert await session.scalar(select(PortfolioMarginCashCertificate.public_id)) is None
        assert await session.scalar(select(PortfolioReconciliationObservation.id)) is None
    with patch.object(
        repository_module,
        "advance_margin_cash_matched_checkpoint",
        wraps=advance_margin_cash_matched_checkpoint,
    ) as attempt:
        state = await repo.record_certified_margin_cash_verdict(evaluation, evidence)
        assert await repo.record_certified_margin_cash_verdict(evaluation, evidence) == state
        attempt.assert_awaited_once()


async def test_unpromoted_closing_cannot_seed_a_later_execution_prefix(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Do not treat an arbitrary retained closing cut as a checkpoint.

    Given: A genuine matched cut whose age did not justify promotion.
    When: A writer proposes it as the predecessor for a new comparison.
    Then: The wallet transaction rejects the unproven execution prefix.
    """
    repo = cash_verdict.repository
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    closing = cash_verdict.evidence.closing
    async with repo.live_wallet_writer(closing["wallet_public_id"]) as session:
        with pytest.raises(RuntimeError, match="cash_checkpoint_source_revoked"):
            await repo._require_margin_cash_execution_prefix(session, closing, closing["public_id"])


async def test_promoted_checkpoint_can_seed_a_later_execution_prefix(
    seeded_wallet: cash._Run,
) -> None:
    """Accept a valid promoted checkpoint as the predecessor of a later opening prefix.

    Given: A live wallet with a promoted non-opening margin cash checkpoint whose
        ancestry sources remain current.
    When: ``_require_margin_cash_execution_prefix`` validates a cut referencing that
        checkpoint with ``check_checkpoint_sources=True``.
    Then: The check succeeds without raising ``cash_checkpoint_source_revoked``.
    """
    await _continuous_day(seeded_wallet)
    repo = seeded_wallet.repository
    wallet_id = seeded_wallet.scope.wallet_public_id
    async with repo.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, wallet_id)
        assert head is not None
        promoted = await session.get(PortfolioMarginCashCut, head.opening_cut_public_id)
        assert promoted is not None and not promoted.is_opening
        cut_row = {
            "public_id": promoted.public_id,
            "wallet_public_id": wallet_id,
            "exchange": "kraken",
            "mode": "live",
            "account_scope": promoted.account_scope,
            "credential_public_id": promoted.credential_public_id,
            "credential_timestamp": promoted.credential_timestamp,
            "terminal_receipt_id": promoted.terminal_receipt_id,
            "venue_account_observation_id": promoted.venue_account_observation_id,
            "venue_account_state_public_id": promoted.venue_account_state_public_id,
            "source_watermark": promoted.source_watermark,
            "source_chain_tip": promoted.source_chain_tip,
            "cutoff_text": promoted.cutoff_text,
            "is_opening": False,
        }
    async with repo.live_wallet_writer(wallet_id) as session:
        await repo._require_margin_cash_execution_prefix(
            session, cut_row, head.opening_cut_public_id
        )
