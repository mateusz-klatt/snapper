"""Resolve an exact retry of a durably committed Kraken Spot cash result."""

import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Literal
from uuid import UUID

from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_receipt_proof import _MAX_RECEIPT_CHARS
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import get_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_verdict_store import _cut_row
from snapper.data.margin_cash_verdict_store import _pending_scope_matches_cut
from snapper.data.margin_cash_verdict_store import _read_terminal_scope
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerWindowObservation

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MISMATCH_REASONS = ("closing_balance_mismatch", "execution_ledger_mismatch")


@dataclass(frozen=True, slots=True)
class MarginCashReplayEvent:
    """The bus identity and original evaluation instant of a cash verdict."""

    session_id: str
    sequence_id: int
    evaluated_at: datetime


@dataclass(frozen=True, slots=True)
class MarginCashCommittedReplay:
    """The previously committed result, with its original historical state ID."""

    status: Literal["opening_recorded", "matched", "mismatched"]
    reconciliation_state_id: int | None
    reason: str | None = None


def _replay_clocks_match(
    pending: MarginCashPendingCapture,
    receipt: MarginLedgerPass,
    event: MarginCashReplayEvent,
    disposition: PortfolioMarginCashPendingDisposition,
) -> bool:
    """Check retry clocks against the original immutable capture and disposition."""
    if (
        type(receipt.window_end_second) is not int
        or receipt.evidence_status is not None
        or type(event.sequence_id) is not int
        or not 0 < event.sequence_id <= 2**63 - 1
        or any(
            clock.utcoffset() is None
            for clock in (receipt.pass_started_at, receipt.observed_at, event.evaluated_at)
        )
    ):
        return False
    earliest_end = (pending.completed_at - _EPOCH) // timedelta(seconds=1) + bool(
        pending.completed_at.microsecond
    )
    UUID(event.session_id)
    return (
        receipt.window_end_second >= earliest_end
        and pending.completed_at
        <= receipt.pass_started_at
        <= receipt.observed_at
        <= event.evaluated_at
        <= disposition.processed_at
        <= pending.authoritative_until
    )


async def _receipt_matches(
    session: AsyncSession, cut: PortfolioMarginCashCut, receipt: MarginLedgerPass
) -> bool:
    """Match immutable native receipt identity without consulting a newer cursor."""
    if cut.terminal_receipt_id != receipt.observation_id or cut.cutoff_text != str(
        receipt.window_end_second
    ):
        return False
    row = VenueLedgerWindowObservation
    terminal = await session.scalar(
        select(row).where(
            row.observation_id == cut.terminal_receipt_id,
            row.wallet_public_id == cut.wallet_public_id,
            row.exchange == cut.exchange,
            row.mode == cut.mode,
            row.window_end == receipt.window_end_second,
            row.evidence_status.is_(None),
            row.started_at == receipt.pass_started_at,
            row.completed_at == receipt.observed_at,
            func.length(row.pages_json) <= _MAX_RECEIPT_CHARS,
        )
    )
    expected = (cut.account_scope, cut.credential_public_id, cut.credential_timestamp)
    return (
        terminal is not None
        and _read_terminal_scope(terminal, require_pages=True) == expected
        and (
            receipt.scope.account_id,
            receipt.scope.credential_public_id,
            receipt.scope.credential_timestamp,
        )
        == expected
    )


async def _loan_matches(session: AsyncSession, pending: MarginCashPendingCapture) -> bool:
    """Bind the immutable dated loan witness to the captured account and credential."""
    loan = await get_margin_cash_cut_loan_evidence(session, pending.public_id)
    if loan is None:
        return False
    baseline = await get_margin_cash_loan_baseline(session, loan.baseline_public_id)
    scope = pending.scope
    return (
        baseline is not None
        and baseline.scope
        == MarginCashLoanBaselineScope(
            scope.wallet_public_id,
            kraken_spot_loan_account_hash(scope.account_scope),
            scope.credential_public_id,
            scope.credential_timestamp,
        )
        and baseline.observed_at <= pending.started_at
    )


async def _opening_replay(
    session: AsyncSession, cut: PortfolioMarginCashCut
) -> MarginCashCommittedReplay | None:
    """Resolve a historical opening activation by its persisted cut identity."""
    transition = await session.get(PortfolioMarginCashOpeningTransition, cut.public_id)
    if transition is None or (
        transition.wallet_public_id,
        transition.exchange,
        transition.mode,
        transition.method_config_public_id,
        transition.method_config_revision_id,
    ) != (
        cut.wallet_public_id,
        cut.exchange,
        cut.mode,
        cut.method_config_public_id,
        cut.method_config_revision_id,
    ):
        return None
    return MarginCashCommittedReplay("opening_recorded", None)


async def _closing_replay(
    session: AsyncSession,
    pending: MarginCashPendingCapture,
    cut: PortfolioMarginCashCut,
    event: MarginCashReplayEvent,
) -> MarginCashCommittedReplay | None:
    """Load the exact stored bus observation and its own historical state version."""
    observation = PortfolioReconciliationObservation
    certificate = PortfolioMarginCashCertificate
    state = PortfolioReconciliationState
    result = await session.execute(
        select(observation.evaluation_status, observation.difference_json, state.id)
        .join(certificate, certificate.public_id == observation.margin_certificate_public_id)
        .join(state, state.current_observation_id == observation.id)
        .where(
            observation.wallet_public_id == cut.wallet_public_id,
            observation.exchange == cut.exchange,
            observation.mode == cut.mode,
            observation.method == "margin_ledger_replay",
            observation.session_id == event.session_id,
            observation.sequence_id == event.sequence_id,
            observation.timestamp == event.evaluated_at,
            observation.venue_account_state_public_id == cut.venue_account_state_public_id,
            observation.venue_account_observation_id == cut.venue_account_observation_id,
            observation.source_watermark == cut.source_watermark,
            observation.source_chain_tip == cut.source_chain_tip,
            observation.account_authoritative_until == certificate.authoritative_until,
            observation.anchor_public_id == certificate.opening_cut_public_id,
            certificate.closing_cut_public_id == cut.public_id,
            certificate.opening_cut_public_id == cut.opening_generation_public_id,
            certificate.method_config_public_id == cut.method_config_public_id,
            certificate.authoritative_until == pending.authoritative_until,
            certificate.evaluation_status == observation.evaluation_status,
            state.wallet_public_id == observation.wallet_public_id,
            state.exchange == observation.exchange,
            state.mode == observation.mode,
            state.method == observation.method,
            state.session_id == observation.session_id,
            state.sequence_id == observation.sequence_id,
            state.current_evaluation_status == observation.evaluation_status,
        )
        .limit(2)
    )
    rows = result.all()
    if len(rows) != 1:
        return None
    status, differences, state_id = rows[0]
    document: object = json.loads(differences) if differences is not None else None
    if not isinstance(document, dict):
        return None
    reason = document.get("reason")
    if status == "matched" and reason is None:
        return MarginCashCommittedReplay("matched", state_id)
    if status == "mismatched" and isinstance(reason, str) and reason in _MISMATCH_REASONS:
        return MarginCashCommittedReplay("mismatched", state_id, reason)
    return None


async def load_margin_cash_committed_replay(
    session: AsyncSession,
    pending: MarginCashPendingCapture,
    receipt: MarginLedgerPass,
    event: MarginCashReplayEvent,
) -> MarginCashCommittedReplay | None:
    """Return the original committed cash result without evaluating or writing a replay.

    Opening activation is identified by its exact pending cut and native receipt.
    Closing verdicts additionally require the original persisted event identity.

    Args:
        session: Open caller-owned database transaction.
        pending: Exact retained capture originally selected by the processor.
        receipt: Native collector receipt supplied with this retry.
        event: Original bus evaluation identity and clock.

    Returns:
        The immutable prior result when its complete identity matches, otherwise None.
    """
    with session.no_autoflush:
        disposition = await session.get(PortfolioMarginCashPendingDisposition, pending.public_id)
        if disposition is None or disposition.status != "settled":
            return None
        try:
            if not _replay_clocks_match(pending, receipt, event, disposition):
                return None
            cut = await session.get(PortfolioMarginCashCut, pending.public_id)
            if (
                cut is None
                or not _pending_scope_matches_cut(pending, _cut_row(cut))
                or cut.source_watermark != pending.watermark_before
                or cut.source_watermark != pending.watermark_after
                or await load_margin_cash_pending(session, pending.public_id) != pending
                or not await _receipt_matches(session, cut, receipt)
                or not await _loan_matches(session, pending)
            ):
                return None
            if cut.is_opening:
                if (
                    disposition.reason != "margin_cash_opening_written"
                    or cut.opening_generation_public_id != cut.public_id
                ):
                    return None
                return await _opening_replay(session, cut)
            if disposition.reason != "margin_cash_certificate_written":
                return None
            return await _closing_replay(session, pending, cut, event)
        except ValueError:
            return None
