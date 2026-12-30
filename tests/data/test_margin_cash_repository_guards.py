"""Exercise the fenced Kraken cash writer and the shared reconciliation read path."""

from dataclasses import replace
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import insert
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import _incomplete
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_verdict_store import MarginCashVerdictWrite
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from tests.data import test_margin_cash_loan_witness_writer as loan_writer
from tests.data.test_margin_cash_verdict_store import _assert_verdict_rolled_back
from tests.data.test_margin_cash_verdict_store import _change_current_sources
from tests.data.test_margin_cash_verdict_store import _PreparedVerdict
from tests.data.test_margin_cash_verdict_store import verdict as _verdict_fixture
from tests.data.test_margin_cash_verdict_store_guards import _opening_write

verdict = _verdict_fixture
loan_repository = loan_writer.repository


async def test_superseded_verdict_cannot_consume_the_capture(
    verdict: _PreparedVerdict,
) -> None:
    """Reject old evidence even when its certificate would otherwise be valid.

    Given: A prepared verdict predating a committed weak observation in the same session.
    When: The certified writer finally acquires the wallet lock.
    Then: The later observation remains the sole result and no certificate is appended.
    """
    repo = verdict.repository
    evaluation = verdict.evaluation
    candidate = verdict.pending
    newer = MarginCashFallback(
        candidate.scope.wallet_public_id,
        candidate.venue_account_state_id,
        evaluation["session_id"],
        evaluation["sequence_id"] + 1,
        candidate.scope.method_config_public_id,
        candidate.scope.method_config_revision_id,
        "ledger_backlog",
    )
    await repo.record_portfolio_reconciliation(_incomplete(newer, evaluation["bus_time"]))
    with pytest.raises(RuntimeError, match="newer observation superseded"):
        await repo.record_certified_margin_cash_verdict(evaluation, verdict.evidence)
    async with repo.session() as session:
        latest = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        assert latest.sequence_id == newer.sequence_id and latest.error == newer.reason
        assert await session.scalar(select(PortfolioMarginCashCertificate)) is None
        assert await session.get(PortfolioMarginCashPendingDisposition, candidate.public_id) is None


async def test_failed_lineage_load_preserves_account_context_without_authority(
    verdict: _PreparedVerdict,
) -> None:
    """Confine a failed certificate lookup to the reconciliation view.

    Given: A committed match for the current Spot account.
    When: The persisted certificate cannot be reconstructed at read time.
    Then: The account remains readable while the reconciliation has no authority.
    """
    repo = verdict.repository
    evaluation = verdict.evaluation
    await repo.record_certified_margin_cash_verdict(evaluation, verdict.evidence)
    async with repo.session() as session, session.begin():
        receipt = await session.get(
            VenueLedgerWindowObservation, verdict.evidence.closing["terminal_receipt_id"]
        )
        assert receipt is not None
        receipt.pages_json = "truncated-json"
    (context,) = await repo.get_portfolio_reconciliation_read_contexts(
        [evaluation["wallet_public_id"]]
    )
    assert context["account_state"]["wallet_public_id"] == evaluation["wallet_public_id"]
    assert context["margin_authority"] is None
    view = build_portfolio_reconciliation_view(context, evaluation["bus_time"])
    assert view.effective_status == "corrupt" and not view.is_authoritative


async def test_margin_certificate_requires_the_matching_certified_writer(
    verdict: _PreparedVerdict,
) -> None:
    """Require the exact certificate from the dedicated cash writer.

    Given: A complete closing proposal for a live wallet.
    When: A caller uses the general writer or substitutes a different certificate ID.
    Then: Neither request can consume the pending capture or publish a verdict.
    """
    repo = verdict.repository
    with pytest.raises(RuntimeError, match="requires the certified cash writer"):
        await repo.record_portfolio_reconciliation(verdict.evaluation)
    wrong = verdict.evaluation.copy()
    wrong["margin_certificate_public_id"] = str(uuid7())
    with pytest.raises(RuntimeError, match="does not match the prepared writer evidence"):
        await repo.record_certified_margin_cash_verdict(wrong, verdict.evidence)
    await _assert_verdict_rolled_back(verdict)


@pytest.mark.parametrize("repeat_failure", [False, True])
async def test_margin_cash_writer_retries_one_integrity_race_in_a_fresh_transaction(
    verdict: _PreparedVerdict, repeat_failure: bool
) -> None:
    """Exercise the certified writer after a late conflict on the first attempt.

    Given: The first transaction encounters a constraint failure after staging the verdict.
    When: The writer retries with the same certificate and closing evidence.
    Then: One verdict commits on success or the second failure leaves no evidence behind.
    """
    repo = verdict.repository
    original = repo._write_portfolio_reconciliation
    sessions: list[AsyncSession] = []

    async def race(
        session: AsyncSession,
        evaluation: PortfolioReconciliationEvaluationRow,
        evidence: MarginCashVerdictWrite,
    ) -> int:
        """Trigger the append-only guard by inserting the staged certificate twice."""
        sessions.append(session)
        assert evidence is verdict.evidence
        state_id = await original(session, evaluation, evidence)
        if len(sessions) == 1 or repeat_failure:
            await session.execute(
                insert(PortfolioMarginCashCertificate).values(**evidence.certificate)
            )
        return state_id

    with patch.object(repo, "_write_portfolio_reconciliation", side_effect=race):
        if repeat_failure:
            with pytest.raises(IntegrityError, match="replacement forbidden"):
                await repo.record_certified_margin_cash_verdict(
                    verdict.evaluation, verdict.evidence
                )
            await _assert_verdict_rolled_back(verdict)
        else:
            committed = await repo.record_certified_margin_cash_verdict(
                verdict.evaluation, verdict.evidence
            )
            async with repo.session() as reader:
                state = (await reader.scalars(select(PortfolioReconciliationState))).one()
                event = (await reader.scalars(select(PortfolioReconciliationObservation))).one()
                assert state.id == committed and state.current_observation_id == event.id
                assert (
                    event.margin_certificate_public_id == verdict.evidence.certificate["public_id"]
                )
    assert len(sessions) == 2 and sessions[0] is not sessions[1]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("route", "requires the exact live Kraken Spot scope"),
        ("paper", "requires a live wallet"),
        ("credential", "credential for this cash opening has changed"),
    ],
)
async def test_cash_opening_requires_live_wallet_and_original_credential(
    verdict: _PreparedVerdict, change: str, reason: str
) -> None:
    """Check the route and persisted wallet identity before accepting an opening.

    Given: A pending capture gathered on a live Kraken account.
    When: A caller changes the route, selects a paper wallet or the credential rotates.
    Then: The opening is refused without consuming the pending candidate.
    """
    repo = verdict.repository
    write = _opening_write(verdict)
    if change == "route":
        write.opening["mode"] = "paper"
    elif change == "paper":
        write.opening["wallet_public_id"] = str(uuid7())
        async with repo.session() as session, session.begin():
            session.add(
                Wallet(
                    public_id=write.opening["wallet_public_id"],
                    label="synthetic-paper-cash",
                    is_paper=True,
                    session_id=verdict.evaluation["session_id"],
                    sequence_id=1,
                    timestamp=verdict.evaluation["bus_time"],
                    known_to=KNOWN_TO_MAX,
                )
            )
    else:
        await _change_current_sources(verdict, "credential")
    with pytest.raises(RuntimeError, match=reason):
        await repo.record_certified_margin_cash_opening(write)
    await _assert_verdict_rolled_back(verdict)


async def test_cash_prefix_requires_the_named_opening(verdict: _PreparedVerdict) -> None:
    """Refuse an unknown opening before appending any closing evidence.

    Given: The account has a valid opening but the certificate names a different one.
    When: The writer loads the previously proven execution prefix.
    Then: The unknown opening cannot stand in for the existing one.
    """
    certificate = verdict.evidence.certificate.copy()
    certificate["opening_cut_public_id"] = str(uuid7())
    with pytest.raises(RuntimeError, match="opening prefix is missing or foreign"):
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, replace(verdict.evidence, certificate=certificate)
        )
    await _assert_verdict_rolled_back(verdict)


async def test_cash_prefix_requires_the_committed_chain_tip(verdict: _PreparedVerdict) -> None:
    """Reject a changed tip even when no further execution has committed.

    Given: The closing watermark still matches the wallet but its tip has changed.
    When: The writer compares the closing evidence with the stored execution chain.
    Then: The changed tip invalidates the verdict and nothing is published.
    """
    closing = verdict.evidence.closing.copy()
    closing["source_chain_tip"] = "0" * 64
    assert closing["source_chain_tip"] != verdict.opening["source_chain_tip"]
    with pytest.raises(RuntimeError, match="execution chain has changed"):
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, replace(verdict.evidence, closing=closing)
        )
    await _assert_verdict_rolled_back(verdict)


@pytest.mark.parametrize("verdict", [2], indirect=True)
async def test_cash_prefix_rejects_a_gap_before_the_latest_execution(
    verdict: _PreparedVerdict,
) -> None:
    """Verify that the last sequence alone cannot establish continuity.

    Given: The closing watermark is two but only the second execution exists.
    When: The writer folds the range following the opening.
    Then: The missing first fill produces a bounded error and the verdict rolls back.
    """
    at = verdict.evaluation["bus_time"]
    async with verdict.repository.session() as session, session.begin():
        session.add(
            Execution(
                order_public_id=str(uuid7()),
                wallet_public_id=verdict.pending.scope.wallet_public_id,
                exchange="kraken",
                mode="live",
                scope_sequence=2,
                side="buy",
                status="filled",
                price=1.0,
                size=1.0,
                fee=0.0,
                fee_asset="EUR",
                executed_at=at,
                session_id=str(uuid7()),
                sequence_id=2,
                timestamp=at,
                known_to=KNOWN_TO_MAX,
            )
        )
    with pytest.raises(RuntimeError, match="execution source is incomplete") as caught:
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, verdict.evidence
        )
    assert isinstance(caught.value.__cause__, ExecutionChainError)
    await _assert_verdict_rolled_back(verdict)


@pytest.mark.parametrize("naive_revision", [False, True])
async def test_loan_inspection_and_recording_require_aware_clocks(
    loan_repository: SQLAlchemyRepository, naive_revision: bool
) -> None:
    """Protect both command paths from ambiguous timestamps.

    Given: Either the credential revision or command clock has no timezone.
    When: An operator tries to inspect the scope and record observations.
    Then: Both operations refuse the clock and the witness store stays empty.
    """
    credential, revision_at = loan_writer._REVISION
    now = loan_writer._NOW
    if naive_revision:
        revision_at = revision_at.replace(tzinfo=None)
    else:
        now = now.replace(tzinfo=None)
    revision = credential, revision_at
    wallet = loan_writer._WALLET
    with pytest.raises(ValueError, match="requires timezone-aware clocks"):
        await loan_repository.inspect_kraken_spot_loan_scope(wallet, revision, now=now)
    with pytest.raises(ValueError, match="requires timezone-aware clocks"):
        await loan_repository.record_kraken_spot_loan_witnesses(
            wallet, revision, loan_writer._witnesses(), now=now
        )
    assert await loan_writer._persisted_ids(loan_repository) == []


async def test_closed_margin_method_prevents_loan_witness_recording(
    loan_repository: SQLAlchemyRepository,
) -> None:
    """Reject a wallet whose Kraken margin reconciliation method has expired.

    Given: The live wallet and its credential remain active after its method closes.
    When: Two observations arrive for the original credential.
    Then: The repository refuses the operation before writing a new loan baseline.
    """
    async with loan_repository.session() as session, session.begin():
        method = (await session.scalars(select(PortfolioReconciliationMethodConfig))).one()
        method.known_to = loan_writer._NOW
    with pytest.raises(RuntimeError, match="require a configured live Kraken Spot wallet"):
        await loan_repository.record_kraken_spot_loan_witnesses(
            loan_writer._WALLET,
            loan_writer._REVISION,
            loan_writer._witnesses(),
            now=loan_writer._NOW,
        )
    assert await loan_writer._persisted_ids(loan_repository) == []
