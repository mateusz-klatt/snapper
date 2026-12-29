"""Prepare and publish at most one cash cut from a retained Kraken Spot receipt."""

import hashlib
import json
import re
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Context
from decimal import Decimal
from decimal import DecimalException
from typing import Literal
from typing import NotRequired
from typing import TypedDict
from typing import Unpack
from uuid import NAMESPACE_URL
from uuid import UUID
from uuid import uuid5

from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_account_agreement import (
    check_margin_cash_account_agreement,
)
from snapper.application.portfolio.margin_cash_anchor_consistency import (
    check_margin_cash_opening_ledger_balances,
)
from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_certificate import CashCutCertificate
from snapper.application.portfolio.margin_cash_comparison import MarginCashComparisonCut
from snapper.application.portfolio.margin_cash_comparison import MarginCashComparisonRequest
from snapper.application.portfolio.margin_cash_comparison import compare_margin_cash
from snapper.application.portfolio.margin_cash_cut_verification import MarginCashContinuation
from snapper.application.portfolio.margin_cash_cut_verification import VerifiedMarginCashCut
from snapper.application.portfolio.margin_cash_cut_verification import (
    verify_continued_margin_cash_cut,
)
from snapper.application.portfolio.margin_cash_cut_verification import (
    verify_persisted_margin_cash_cut,
)
from snapper.application.portfolio.margin_cash_processing_replay import MarginCashReplayEvent
from snapper.application.portfolio.margin_cash_processing_replay import (
    load_margin_cash_committed_replay,
)
from snapper.application.portfolio.margin_cash_writer import restore_pending_margin_cash_capture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.core.json_types import JsonValue
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_execution_source import load_margin_cash_execution_source
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_opening_store import MarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.margin_cash_opening_store import margin_cash_checkpoint_sources_are_current
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_verdict_store import MarginCashOpeningWrite
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerification
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerifier
from snapper.data.margin_cash_verdict_store import MarginCashVerdictWrite
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow

_REASON = re.compile(r"[a-z][a-z0-9_]{0,95}")
_SETTLEMENT_DELAY = Decimal(60)


@dataclass(frozen=True, slots=True)
class MarginCashAssetCatalog:
    """Trusted native Assets responses and AssetPairs rows keyed by Snapper instrument."""

    native_assets: Mapping[str, JsonValue]
    native_pairs: Mapping[str, JsonValue]
    normalized_currency_codes: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class MarginCashProcessingResult:
    """The committed outcome, or a bounded reason why no cash verdict could be produced."""

    status: Literal["opening_recorded", "matched", "mismatched", "incomplete"]
    reason: str | None = None
    reconciliation_state_id: int | None = None
    evaluation: PortfolioReconciliationEvaluationRow | None = None
    replayed: bool = False


class _EvaluationOptions(TypedDict):
    """Keep the original event identity and explicitly supplied native market metadata."""

    evaluated_at: datetime
    evaluation_session_id: str
    evaluation_sequence_id: int
    pending_capture_public_id: str
    asset_catalog: NotRequired[MarginCashAssetCatalog | None]
    order_interrupted: NotRequired[Callable[[], bool]]


@dataclass(frozen=True, slots=True)
class _Processing:
    """One exact ledger pass, original event identity and processing clock."""

    repository: SQLAlchemyRepository
    wallet: str
    receipt: MarginLedgerPass
    now: datetime
    options: _EvaluationOptions
    catalog: MarginCashAssetCatalog


@dataclass(frozen=True, slots=True)
class _HistoricalOpening:
    """Retained independently certified opening and the local execution prefix it covered."""

    comparison_cut: MarginCashComparisonCut
    cutoff_at: datetime
    chain_tip: str
    continuation: MarginCashContinuation | None


@dataclass(frozen=True, slots=True)
class _PreparedVerdict:
    """Comparison, original bus identity and exact evidence to publish atomically."""

    evaluation: PortfolioReconciliationEvaluationRow
    evidence: MarginCashVerdictWrite
    reason: str | None


class _IncompleteProcessingError(RuntimeError):
    """A stable refusal for evidence that cannot authorize one cash cut."""


async def _candidate(session: AsyncSession, request: _Processing) -> MarginCashPendingCapture:
    """Read only the caller's exact undisposed capture in the active receipt scope."""
    config = PortfolioReconciliationMethodConfig
    revision = (
        await session.scalars(
            select(config).where(
                config.wallet_public_id == request.wallet,
                config.exchange == "kraken",
                config.mode == "live",
                where_current_revision(config.known_to),
                config.method == "margin_ledger_replay",
            )
        )
    ).one_or_none()
    if revision is None:
        raise _IncompleteProcessingError("cash_reconciliation_method_missing")
    receipt = request.receipt
    scope = MarginCashPendingScope(
        request.wallet,
        revision.public_id,
        revision.id,
        receipt.scope.account_id,
        receipt.scope.credential_public_id,
        receipt.scope.credential_timestamp,
    )
    pending = await load_margin_cash_pending(session, request.options["pending_capture_public_id"])
    if pending is None or pending.scope != scope:
        raise _IncompleteProcessingError("eligible_cash_capture_missing")
    if request.now > pending.authoritative_until:
        raise _IncompleteProcessingError("cash_capture_expired")
    if pending.completed_at > datetime.fromtimestamp(receipt.window_end_second, UTC):
        raise _IncompleteProcessingError("cash_capture_beyond_receipt")
    disposition = await session.get(PortfolioMarginCashPendingDisposition, pending.public_id)
    if disposition is not None:
        raise _IncompleteProcessingError("cash_capture_already_disposed")
    return pending


def _cut_row(
    pending: MarginCashPendingCapture,
    verified: VerifiedMarginCashCut,
    opening_id: str,
    chain_tip: str,
) -> MarginCashCutRow:
    """Bind the identical retained account attempt and original quiet-window cutoff."""
    scope, settled = pending.scope, verified.settled
    return {
        "public_id": pending.public_id,
        "wallet_public_id": scope.wallet_public_id,
        "exchange": scope.exchange,
        "mode": scope.mode,
        "method_config_public_id": scope.method_config_public_id,
        "method_config_revision_id": scope.method_config_revision_id,
        "opening_generation_public_id": opening_id,
        "account_scope": scope.account_scope,
        "credential_public_id": scope.credential_public_id,
        "credential_timestamp": scope.credential_timestamp,
        "venue_account_state_public_id": pending.venue_account_state_public_id,
        "venue_account_observation_id": pending.venue_account_observation_id,
        "terminal_receipt_id": settled.terminal_receipt_id,
        "cutoff_text": settled.cutoff_text,
        "source_watermark": settled.source_watermark,
        "source_chain_tip": chain_tip,
        "balances_json": verified.capture.balances_json,
        "is_opening": pending.public_id == opening_id,
    }


def _opening_capture_matches(
    row: PortfolioMarginCashCut, pending: MarginCashPendingCapture, scope: MarginCashPendingScope
) -> bool:
    """Protect the historical cut from being assembled with an unrelated stored observation."""
    return (
        pending.scope == scope
        and row.public_id == pending.public_id
        and (row.wallet_public_id, row.exchange, row.mode)
        == (scope.wallet_public_id, scope.exchange, scope.mode)
        and (row.method_config_public_id, row.method_config_revision_id)
        == (scope.method_config_public_id, scope.method_config_revision_id)
        and (row.account_scope, row.credential_public_id, row.credential_timestamp)
        == (scope.account_scope, scope.credential_public_id, scope.credential_timestamp)
        and row.venue_account_state_public_id == pending.venue_account_state_public_id
        and row.venue_account_observation_id == pending.venue_account_observation_id
        and row.source_watermark == pending.watermark_before == pending.watermark_after
        and row.balances_json == pending.raw_evidence.get("balances_json")
    )


async def _opening(
    session: AsyncSession, head: MarginCashOpeningTransition, scope: MarginCashPendingScope
) -> _HistoricalOpening:
    """Restore a distinct prior opening without extending its original authority."""
    cut_id = head.opening_cut_public_id
    row = await session.get(PortfolioMarginCashCut, cut_id)
    original = await load_margin_cash_pending(session, cut_id)
    loan = await get_margin_cash_cut_loan_evidence(session, cut_id)
    if row is None or original is None or loan is None or loan.cut_public_id != cut_id:
        raise _IncompleteProcessingError("cash_opening_evidence_missing")
    if not _opening_capture_matches(row, original, scope):
        raise _IncompleteProcessingError("cash_opening_scope_changed")
    cutoff = int(row.cutoff_text)
    if cutoff < 0 or str(cutoff) != row.cutoff_text:
        raise _IncompleteProcessingError("invalid_cash_opening_cutoff")
    promoted = await load_margin_cash_opening_promotion(session, row)
    if promoted is None and not (row.is_opening and row.opening_generation_public_id == cut_id):
        raise _IncompleteProcessingError("cash_checkpoint_provenance_unavailable")
    if not await margin_cash_checkpoint_sources_are_current(session, row):
        raise _IncompleteProcessingError("cash_checkpoint_source_revoked")
    capture = restore_pending_margin_cash_capture(original)
    cutoff_at = datetime.fromtimestamp(cutoff, UTC)
    return _HistoricalOpening(
        MarginCashComparisonCut(
            capture=capture,
            settled=SettledMarginCashCapture(
                terminal_receipt_id=row.terminal_receipt_id,
                cutoff_text=row.cutoff_text,
                source_watermark=row.source_watermark,
                authoritative_until=original.authoritative_until,
            ),
            loan_evidence=loan,
            cut_public_id=cut_id,
            attempt_id=str(original.venue_account_observation_id),
        ),
        cutoff_at,
        row.source_chain_tip,
        MarginCashContinuation(cutoff_at, row.terminal_receipt_id, loan) if promoted else None,
    )


async def _comparison_window(
    session: AsyncSession,
    request: _Processing,
    opening_at: datetime,
) -> NativeWindowProof:
    """Load a separately classified cash interval through the exact active receipt."""
    history = await load_margin_receipt_proof(
        session,
        request.wallet,
        request.receipt,
        settle_margin_seconds=_SETTLEMENT_DELAY,
        cash_since=opening_at,
    )
    if not history.certified:
        raise _IncompleteProcessingError(history.reason or "cash_native_history_unproven")
    return history


def _manifest(history: NativeWindowProof) -> str:
    """Bind exact receipt identities, logical boundaries and immutable posting text in input order."""
    if not history.certified:
        raise _IncompleteProcessingError(history.reason or "cash_native_history_unproven")
    postings = [
        [
            row.venue_ledger_id,
            row.observation_id,
            row.refid,
            row.ledger_time_text,
            row.ledger_type,
            row.subtype,
            row.aclass,
            row.asset,
            row.amount_text,
            row.fee_text,
            row.balance_text,
        ]
        for row in history.postings
    ]
    payload = json.dumps(
        [
            "snapper:kraken-margin-cash-manifest:v1",
            history.wallet_public_id,
            history.logical_start_second,
            history.wire_end_second,
            history.chain_terminal_ids,
            postings,
        ],
        separators=(",", ":"),
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _require_account_balance_agreement(
    catalog: MarginCashAssetCatalog, verified: VerifiedMarginCashCut
) -> None:
    """Use the retained ordinary balance reading to corroborate the exact BalanceEx cut."""
    actual = read_cash_balances(verified.capture.balances(), catalog.native_assets)
    if actual.reason is not None:
        raise _IncompleteProcessingError(actual.reason)
    reason = check_margin_cash_account_agreement(
        actual.balances, verified.account_balances_json, catalog.normalized_currency_codes
    )
    if reason is not None:
        raise _IncompleteProcessingError(reason)


def _require_opening_ledger_agreement(
    catalog: MarginCashAssetCatalog, verified: VerifiedMarginCashCut
) -> None:
    """Reject an opening contradicted by witnessed native account balances."""
    reason = check_margin_cash_opening_ledger_balances(
        verified.capture, verified.loan_history, native_assets=catalog.native_assets
    )
    if reason is not None:
        raise _IncompleteProcessingError(reason)


def _require_uninterrupted(request: _Processing) -> None:
    """Keep an interrupted account capture from publishing a cash cut."""
    interrupted = request.options.get("order_interrupted")
    if interrupted is not None and interrupted():
        raise _IncompleteProcessingError("order_interrupted_capture")


def _verifier(
    request: _Processing, opening: _HistoricalOpening | None = None
) -> MarginCashVerdictVerifier:
    """Build the same immutable primary and history proofs again under the writer's cursor pin."""

    async def verify(
        session: AsyncSession, pending: MarginCashPendingCapture, now: datetime
    ) -> MarginCashVerdictVerification:
        """Rebuild the claimed receipt using the original deadline and the real write clock."""
        _require_uninterrupted(request)
        continuation = opening.continuation if opening is not None else None
        if continuation is not None:
            verified = await verify_continued_margin_cash_cut(
                session, pending, request.receipt, continuation, now=now, pin=True
            )
            head = await get_margin_cash_opening_head(session, request.wallet)
            if head is None or await _opening(session, head, pending.scope) != opening:
                raise _IncompleteProcessingError("cash_checkpoint_opening_changed")
        else:
            verified = await verify_persisted_margin_cash_cut(
                session, pending, request.receipt, now=now, pin=True
            )
        _require_account_balance_agreement(request.catalog, verified)
        if opening is None:
            _require_opening_ledger_agreement(request.catalog, verified)
        history = (
            verified.loan_history
            if opening is None or continuation is not None
            else await _comparison_window(session, request, opening.cutoff_at)
        )
        evidence = MarginCashVerdictVerification(
            settled=verified.settled,
            loan_evidence=verified.loan_evidence,
            native_manifest_ref=_manifest(history),
        )
        _require_uninterrupted(request)
        return evidence

    return verify


async def _prepare_opening(
    request: _Processing, pending: MarginCashPendingCapture, verified: VerifiedMarginCashCut
) -> MarginCashOpeningWrite:
    """Create the first generation only, with the exact captured Spot execution prefix."""
    _require_opening_ledger_agreement(request.catalog, verified)
    tip = await request.repository.get_spot_execution_chain_tip(
        request.wallet,
        "kraken",
        "live",
        0,
        execution_chain_genesis(request.wallet, "kraken", "live"),
        verified.settled.source_watermark,
    )
    return MarginCashOpeningWrite(
        opening=_cut_row(pending, verified, pending.public_id, tip),
        settled=verified.settled,
        loan_evidence=verified.loan_evidence,
        expected_previous_opening_cut_public_id=None,
        reverify=_verifier(request),
    )


def _evaluation(
    request: _Processing,
    closing: MarginCashCutRow,
    certificate: MarginCashCertificateRow,
    comparison: CashCutCertificate,
) -> PortfolioReconciliationEvaluationRow:
    """Project exact decimal amounts to the existing reconciliation view without converting to float."""
    expected: dict[str, dict[str, str]] = {}
    actual: dict[str, dict[str, str]] = {}
    differences: dict[str, dict[str, str]] = {}
    tolerances: dict[str, dict[str, str]] = {}
    context = Context(prec=160)
    for row in comparison.comparisons:
        asset = row.asset.asset
        signed = context.subtract(row.expected, row.actual)
        ledger_delta = context.subtract(row.expected, row.ledger)
        expected[asset] = {"total": format(row.expected, "f")}
        actual[asset] = {"total": format(row.actual, "f"), "ledger_total": format(row.ledger, "f")}
        differences[asset] = {
            "signed_delta": format(signed, "f"),
            "absolute_delta": format(signed.copy_abs(), "f"),
            "ledger_signed_delta": format(ledger_delta, "f"),
            "status": "mismatched" if signed or ledger_delta else "matched",
        }
        tolerances[asset] = {"absolute_tolerance": "0", "comparison": "exact"}
    return {
        "wallet_public_id": request.wallet,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": certificate["evaluation_status"],
        "venue_account_state_public_id": closing["venue_account_state_public_id"],
        "venue_account_observation_id": closing["venue_account_observation_id"],
        "account_authoritative_until": certificate["authoritative_until"],
        "source_watermark_kind": "scope_sequence",
        "source_watermark": closing["source_watermark"],
        "source_chain_tip": closing["source_chain_tip"],
        "margin_certificate_public_id": certificate["public_id"],
        "anchor_public_id": certificate["opening_cut_public_id"],
        "expected_json": json.dumps({"assets": expected}, sort_keys=True),
        "actual_json": json.dumps({"assets": actual}, sort_keys=True),
        "difference_json": json.dumps(
            {"assets": differences, "reason": comparison.reason}, sort_keys=True
        ),
        "tolerance_json": json.dumps({"assets": tolerances}, sort_keys=True),
        "error": None,
        "session_id": request.options["evaluation_session_id"],
        "sequence_id": request.options["evaluation_sequence_id"],
        "bus_time": request.options["evaluated_at"],
    }


async def _prepare_verdict(
    session: AsyncSession,
    request: _Processing,
    pending: MarginCashPendingCapture,
    verified: VerifiedMarginCashCut,
    opening: _HistoricalOpening,
) -> _PreparedVerdict:
    """Compare exact retained sources outside the write transaction."""
    anchor = opening.comparison_cut
    opening_id = anchor.cut_public_id
    history = (
        verified.loan_history
        if opening.continuation is not None
        else await _comparison_window(session, request, opening.cutoff_at)
    )
    executions = await load_margin_cash_execution_source(
        session,
        wallet_public_id=request.wallet,
        opening_scope_sequence=anchor.settled.source_watermark,
        closing_scope_sequence=verified.settled.source_watermark,
        as_of=request.options["evaluated_at"],
    )
    comparison = compare_margin_cash(
        MarginCashComparisonRequest(
            opening=anchor,
            closing=MarginCashComparisonCut(
                verified.capture,
                verified.settled,
                verified.loan_evidence,
                pending.public_id,
                str(pending.venue_account_observation_id),
            ),
            native_window=history,
            executions=executions,
            native_assets=request.catalog.native_assets,
            native_pairs=request.catalog.native_pairs,
        )
    )
    if comparison.status == "incomplete":
        raise _IncompleteProcessingError(comparison.reason or "cash_comparison_unproven")
    tip = await request.repository.get_spot_execution_chain_tip(
        request.wallet,
        "kraken",
        "live",
        anchor.settled.source_watermark,
        opening.chain_tip,
        verified.settled.source_watermark,
    )
    closing = _cut_row(pending, verified, opening_id, tip)
    certificate: MarginCashCertificateRow = {
        "public_id": str(
            uuid5(NAMESPACE_URL, f"snapper:margin-cash:v1:{opening_id}:{pending.public_id}")
        ),
        "opening_cut_public_id": opening_id,
        "closing_cut_public_id": pending.public_id,
        "method_config_public_id": pending.scope.method_config_public_id,
        "native_manifest_ref": _manifest(history),
        "evaluation_status": comparison.status,
        "authoritative_until": verified.settled.authoritative_until,
    }
    return _PreparedVerdict(
        _evaluation(request, closing, certificate, comparison),
        MarginCashVerdictWrite(
            closing,
            certificate,
            verified.settled,
            verified.loan_evidence,
            _verifier(request, opening),
        ),
        comparison.reason,
    )


async def _prepare(request: _Processing) -> MarginCashOpeningWrite | _PreparedVerdict:
    """Prepare a first opening or a closing from distinct immutable account attempts."""
    _require_uninterrupted(request)
    async with request.repository.session() as session, session.begin():
        pending = await _candidate(session, request)
        head = await get_margin_cash_opening_head(session, request.wallet)
        opening = await _opening(session, head, pending.scope) if head is not None else None
        if opening is not None and opening.continuation is not None:
            verified = await verify_continued_margin_cash_cut(
                session, pending, request.receipt, opening.continuation, now=request.now, pin=False
            )
        else:
            verified = await verify_persisted_margin_cash_cut(
                session, pending, request.receipt, now=request.now, pin=False
            )
        _require_account_balance_agreement(request.catalog, verified)
        if opening is None:
            return await _prepare_opening(request, pending, verified)
        return await _prepare_verdict(session, request, pending, verified, opening)


def _validate_event(receipt: MarginLedgerPass, options: _EvaluationOptions, now: datetime) -> None:
    """Reject invalid event clocks and identifiers before preparing any writes."""
    evaluated_at = options["evaluated_at"]
    times = (evaluated_at, receipt.pass_started_at, receipt.observed_at)
    if any(clock.utcoffset() is None or clock > now for clock in times):
        raise _IncompleteProcessingError("invalid_cash_evaluation_clock")
    if evaluated_at < receipt.observed_at:
        raise _IncompleteProcessingError("cash_evaluation_predates_receipt")
    if receipt.pass_started_at > receipt.observed_at:
        raise _IncompleteProcessingError("invalid_cash_receipt_clock")
    sequence = options["evaluation_sequence_id"]
    if type(sequence) is not int or sequence <= 0:
        raise _IncompleteProcessingError("invalid_cash_evaluation_sequence")
    UUID(options["evaluation_session_id"])


async def _committed_replay(
    repository: SQLAlchemyRepository,
    wallet: str,
    receipt: MarginLedgerPass,
    options: _EvaluationOptions,
) -> MarginCashProcessingResult | None:
    """Return the same already consumed result without republishing its evaluation."""
    async with repository.session() as session, session.begin():
        pending = await load_margin_cash_pending(session, options["pending_capture_public_id"])
        if pending is None or pending.scope.wallet_public_id != wallet:
            return None
        replay = await load_margin_cash_committed_replay(
            session,
            pending,
            receipt,
            MarginCashReplayEvent(
                session_id=str(UUID(options["evaluation_session_id"])),
                sequence_id=options["evaluation_sequence_id"],
                evaluated_at=options["evaluated_at"],
            ),
        )
    if replay is None:
        return None
    return MarginCashProcessingResult(
        replay.status, replay.reason, replay.reconciliation_state_id, replayed=True
    )


def _reason(reason: str, *, step: str, error_type: str) -> str:
    """Return a stable diagnostic and log one warning for hidden failures without text."""
    if _REASON.fullmatch(reason):
        return reason
    logger.warning("Kraken cash receipt processing failed at {} ({})", step, error_type)
    return "cash_receipt_processing_failed"


async def process_margin_cash_receipt(
    repository: SQLAlchemyRepository,
    wallet_public_id: str,
    receipt: MarginLedgerPass,
    **options: Unpack[_EvaluationOptions],
) -> MarginCashProcessingResult:
    """Process a durable Kraken Spot receipt without network I/O or synthesized catalog data.

    Args:
        repository: Configured repository that owns fenced opening and verdict writes.
        wallet_public_id: Wallet whose pending observation and native ledger are to be bound.
        receipt: Exact reference returned by the native collector.
        **options: Exact pending_capture_public_id supplied by the caller, original
            evaluated_at, evaluation_session_id and evaluation_sequence_id, with an
            explicitly supplied trusted asset_catalog and optional order_interrupted guard.

    Returns:
        The committed opening or cash verdict, or an incomplete result with no publication.
    """
    if receipt.evidence_status is not None:
        return MarginCashProcessingResult(
            "incomplete",
            _reason(receipt.evidence_status, step="receipt_status", error_type="evidence_status"),
        )
    now = datetime.now(UTC)
    step = "validate_event"
    try:
        wallet = str(UUID(wallet_public_id))
        _validate_event(receipt, options, now)
        step = "replay"
        replay = await _committed_replay(repository, wallet, receipt, options)
        if replay is not None:
            return replay
        catalog = options.get("asset_catalog")
        if catalog is None:
            return MarginCashProcessingResult("incomplete", "native_cash_asset_catalog_missing")
        request = _Processing(repository, wallet, receipt, now, options, catalog)
        step = "prepare"
        prepared = await _prepare(request)
        if isinstance(prepared, MarginCashOpeningWrite):
            step = "write_opening"
            await repository.record_certified_margin_cash_opening(prepared)
            return MarginCashProcessingResult("opening_recorded")
        step = "write_verdict"
        state_id = await repository.record_certified_margin_cash_verdict(
            prepared.evaluation, prepared.evidence
        )
        return MarginCashProcessingResult(
            prepared.evidence.certificate["evaluation_status"],
            prepared.reason,
            state_id,
            prepared.evaluation,
        )
    except TimeoutError as exc:
        logger.warning(
            "Kraken cash receipt processing timed out at {} ({})",
            step,
            type(exc).__name__,
        )
        return MarginCashProcessingResult("incomplete", "cash_write_timed_out")
    except (
        RuntimeError,
        ValueError,
        DecimalException,
        ExecutionChainError,
        OverflowError,
        SQLAlchemyError,
    ) as exc:
        return MarginCashProcessingResult(
            "incomplete",
            _reason(str(exc), step=step, error_type=type(exc).__name__),
        )
