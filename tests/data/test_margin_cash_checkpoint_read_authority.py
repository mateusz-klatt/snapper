"""Exercise Kraken cash checkpoint read authority on persisted SQLite evidence."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import advance_margin_cash_matched_checkpoint
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.repository import SQLAlchemyRepository
from tests.application.portfolio.test_margin_cash_processing_integration import _baseline
from tests.application.portfolio.test_margin_cash_processing_integration import _Cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _ledger_receipt
from tests.application.portfolio.test_margin_cash_processing_integration import _Posting
from tests.application.portfolio.test_margin_cash_processing_integration import _process
from tests.application.portfolio.test_margin_cash_processing_integration import _record_cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _RecordedCycle
from tests.application.portfolio.test_margin_cash_processing_integration import _retain
from tests.application.portfolio.test_margin_cash_processing_integration import _Run
from tests.data.test_margin_cash_verdict_store import _seed_scope

_SIX_HOURS = 21_600


@dataclass(frozen=True, slots=True)
class _Checkpoint:
    """The active promoted cut and its exact original matched certificate."""

    run: _Run
    original: _RecordedCycle
    promoted: _RecordedCycle
    certificate_id: str


async def _open_with_earlier_witness_receipt(run: _Run) -> _RecordedCycle:
    """Record an independent opening whose first witness predates its primary window."""
    leading = await _ledger_receipt(run, _Cycle(0, 0, 0, 30), None)
    opening = _Cycle(1, account_read=100, logical_start=30, end=115)
    pending = await _retain(run, opening, None)
    receipt = await _ledger_receipt(run, opening, _RecordedCycle(pending, leading))
    published_at = receipt.observed_at + timedelta(seconds=1)
    with (
        patch(
            "snapper.application.portfolio.margin_cash_processing.datetime", wraps=datetime
        ) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as repository_clock,
    ):
        app_clock.now.return_value = repository_clock.now.return_value = published_at
        result = await _process(run, receipt, pending.public_id, 1)
    assert result.status == "opening_recorded", result.reason
    return _RecordedCycle(pending, receipt)


async def _promote_if_needed(run: _Run, original: _RecordedCycle, promoted: _RecordedCycle) -> str:
    """Load the exact committed comparison and make it the current checkpoint."""
    scope = run.scope
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, scope.wallet_public_id)
        assert head is not None
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert certificate.opening_cut_public_id == original.pending.public_id
        assert certificate.closing_cut_public_id == promoted.pending.public_id
        if head.opening_cut_public_id == original.pending.public_id:
            head = await advance_margin_cash_matched_checkpoint(
                session,
                MarginCashOpeningScope(
                    scope.wallet_public_id,
                    scope.method_config_public_id,
                    scope.method_config_revision_id,
                ),
                certificate_public_id=certificate.public_id,
                now=datetime.now(UTC),
            )
        assert head is not None and head.opening_cut_public_id == promoted.pending.public_id
        return certificate.public_id


@pytest.fixture
async def checkpoint(tmp_path: Path) -> AsyncIterator[_Checkpoint]:
    """Prepare two genuine cash cycles at least six hours apart and promote their match.

    Args:
        tmp_path: Scratch directory for the isolated SQLite repository.

    Yields:
        The matched promotion and the original external witness scope.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'checkpoint-read.db'}")
    try:
        await repo.create_all()
        origin = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=_SIX_HOURS + 300)
        async with repo.session() as session, session.begin():
            scope = await _seed_scope(session, origin)
            baseline_id = await _baseline(session, scope, origin)
        run = _Run(repo, scope, origin, baseline_id, str(uuid7()))
        original = await _open_with_earlier_witness_receipt(run)
        promoted = await _record_cycle(
            run, _Cycle(2, _SIX_HOURS + 180, 115, _SIX_HOURS + 195), original
        )
        result = await _process(run, promoted.receipt, promoted.pending.public_id, 2)
        assert result.status == "matched", result.reason
        certificate_id = await _promote_if_needed(run, original, promoted)
        yield _Checkpoint(run, original, promoted, certificate_id)
    finally:
        await repo.engine.dispose()


async def test_immediate_promotion_preserves_only_the_original_match_deadline(
    checkpoint: _Checkpoint,
) -> None:
    """An exact matched promotion preserves the certificate only within its original authority.

    Given: The current checkpoint is the closing cut of the stored matched certificate.
    When: The read context is projected at and immediately after its original deadline.
    Then: The exact verdict remains authoritative through the boundary and then goes stale.
    """
    run = checkpoint.run
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    assert authority.lineage.public_id == checkpoint.certificate_id
    assert authority.lineage.opening.public_id == checkpoint.original.pending.public_id
    assert authority.lineage.closing.public_id == checkpoint.promoted.pending.public_id
    assert authority.opening_is_current and authority.source_is_current
    deadline = checkpoint.promoted.pending.authoritative_until
    at_deadline = build_portfolio_reconciliation_view(context, deadline)
    assert at_deadline.is_authoritative
    assert at_deadline.authoritative_until == deadline
    after_deadline = build_portfolio_reconciliation_view(
        context, deadline + timedelta(microseconds=1)
    )
    assert after_deadline.effective_status == "stale"
    assert not after_deadline.is_authoritative


@pytest.mark.parametrize(
    ("ledger_second", "retains"), [(9, True), (20, False)], ids=("before-witness", "witness-prefix")
)
async def test_promoted_match_detects_late_evidence_in_the_inherited_witness_interval(
    checkpoint: _Checkpoint, ledger_second: int, retains: bool
) -> None:
    """Check the inherited witness interval before the opening's quiet-band window.

    Given: A late native posting outside the normal comparison's lower wire bound.
    When: It lands before the dated witness or within the inherited witness interval.
    Then: The read preserves the former and revokes authority on the latter.
    """
    run = checkpoint.run
    await _ledger_receipt(
        run,
        _Cycle(3, 0, 5, _SIX_HOURS + 205, posting=_Posting(ledger_second, "10.0000")),
        checkpoint.promoted,
    )
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    assert authority.opening_is_current and authority.credential_is_current
    assert authority.source_is_current is retains
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert view.is_authoritative is retains
    assert view.effective_status == ("matched" if retains else "incomplete")


async def test_missing_opening_transitions_deny_read_authority(checkpoint: _Checkpoint) -> None:
    """Refuse the original match when its opening history is missing.

    Given: The restored certificate and cuts are present but both transitions are missing.
    When: The read path resolves the active opening for the original match.
    Then: The result cannot have current authority.
    """
    run = checkpoint.run
    transition = PortfolioMarginCashOpeningTransition
    async with run.repository.session() as session, session.begin():
        await session.execute(
            text("DROP TRIGGER portfolio_margin_cash_opening_transitions_reject_delete")
        )
        for cut_id in (
            checkpoint.promoted.pending.public_id,
            checkpoint.original.pending.public_id,
        ):
            await session.execute(
                delete(transition).where(transition.opening_cut_public_id == cut_id)
            )
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and not authority.opening_is_current
    assert not build_portfolio_reconciliation_view(context, datetime.now(UTC)).is_authoritative


@pytest.mark.parametrize("corruption", ["promotion", "inherited_witness"])
async def test_invalid_checkpoint_provenance_fails_closed(
    checkpoint: _Checkpoint, corruption: str
) -> None:
    """Handle contradictory restored evidence as read corruption.

    Given: A promotion whose matched certificate or inherited witness evidence was corrupted.
    When: The ordinary reconciliation view loads the current result.
    Then: It marks the read corrupt and withholds cash authority.
    """
    run = checkpoint.run
    async with run.repository.session() as session, session.begin():
        if corruption == "promotion":
            await session.execute(
                text("DROP TRIGGER portfolio_margin_cash_certificates_reject_update")
            )
            certificate = PortfolioMarginCashCertificate
            await session.execute(
                update(certificate)
                .where(certificate.public_id == checkpoint.certificate_id)
                .values(evaluation_status="mismatched")
            )
        else:
            await session.execute(
                text("DROP TRIGGER portfolio_margin_cash_loan_baselines_reject_update")
            )
            baseline = PortfolioMarginCashLoanBaseline
            invalid = "g" * 64
            await session.execute(
                update(baseline)
                .where(baseline.public_id == run.baseline_id)
                .values(
                    account_hash=invalid, first_account_hash=invalid, second_account_hash=invalid
                )
            )
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    assert context["margin_authority"] is None
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert view.effective_status == "corrupt"
    assert not view.is_authoritative
