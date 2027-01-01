"""Prepare and publish at most one cash cut from a retained Kraken Spot receipt."""

import asyncio
import hashlib
import json
import re
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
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
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import OperationalError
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
from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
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
from snapper.application.portfolio.margin_cash_trade_group_binding import BoundSpotTradeGroups
from snapper.application.portfolio.margin_cash_trade_group_binding import bind_spot_trade_groups
from snapper.application.portfolio.margin_cash_trade_group_binding import spot_trade_group_gap
from snapper.application.portfolio.margin_cash_trade_group_binding import spot_trade_postings
from snapper.application.portfolio.margin_cash_trade_group_capture import SpotTradeGroupGap
from snapper.application.portfolio.margin_cash_writer import restore_pending_margin_cash_capture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data import repository as repository_module
from snapper.data.kraken_spot_trade_group_store import load_spot_trade_group_evidence
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_execution_source import load_margin_cash_execution_source
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_opening_store import MarginCashOpeningConflictError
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
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import Symbol
from snapper.data.models import where_current_revision
from snapper.data.repository import MARGIN_CASH_REOPEN_WITH_WINDOW
from snapper.data.repository import MARGIN_CASH_REOPEN_WITHOUT_WINDOW
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second

_REASON = re.compile(r"[a-z][a-z0-9_]{0,95}")
_SETTLEMENT_DELAY = Decimal(60)
_MAX_VERDICT_WRITES = 3
_POSTING_REFUSALS = frozenset({"unsupported_posting", "flexline_posting_unsupported"})
_INVALID_GROUP = "invalid_consolidated_trade_evidence"
_GROUP_REFUSALS = frozenset(
    {"ambiguous_trade_group", "inconsistent_trade_group", "unproven_trade_group"}
)
_REOPEN_WITH_WINDOW = MARGIN_CASH_REOPEN_WITH_WINDOW
_REOPEN_WITHOUT_WINDOW = MARGIN_CASH_REOPEN_WITHOUT_WINDOW
_PROCESSING_ERRORS = (
    RuntimeError,
    ValueError,
    DecimalException,
    ExecutionChainError,
    OverflowError,
    SQLAlchemyError,
)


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
    trade_group_gap: SpotTradeGroupGap | None = None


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


@dataclass(frozen=True, slots=True)
class _Reopening:
    """Keep the original refusal and expected predecessor through the fenced write."""

    previous_public_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class _PreparedOpening:
    """Prepared opening write plus its original refusal reason for replacement writes."""

    write: MarginCashOpeningWrite
    reopening_reason: str | None = None


@dataclass(frozen=True, slots=True)
class _ReopenFillCheck:
    """Evidence boundaries for verifying fills and native Spot legs since the first look."""

    previous: PortfolioMarginCashCut
    verified: VerifiedMarginCashCut
    witness: datetime
    first_look: Decimal
    postings: Sequence[VenueLedgerEntryRecord]


class _IncompleteProcessingError(RuntimeError):
    """A stable refusal for evidence that cannot authorize one cash cut."""


class _SpotTradeGroupLookupError(Exception):
    """Keep the original cut when native membership must be looked up."""

    def __init__(self, gap: SpotTradeGroupGap) -> None:
        """Return the private lookup request to the Spot evidence cycle."""
        super().__init__("unattributed_trade_legs")
        self.gap = gap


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
    cutoff_at = _opening_cutoff(row)
    promoted = await load_margin_cash_opening_promotion(session, row)
    if promoted is None and not (row.is_opening and row.opening_generation_public_id == cut_id):
        raise _IncompleteProcessingError("cash_checkpoint_provenance_unavailable")
    if not await margin_cash_checkpoint_sources_are_current(session, row):
        raise _IncompleteProcessingError("cash_checkpoint_source_revoked")
    capture = restore_pending_margin_cash_capture(original)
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


def _opening_cutoff(row: PortfolioMarginCashCut) -> datetime:
    """Parse the immutable whole-second coverage boundary.

    Args:
        row: Retained opening or promoted checkpoint cut.

    Returns:
        The cut's UTC boundary.

    Raises:
        ValueError: When the boundary is malformed.
        RuntimeError: When the boundary is not a canonical nonnegative integer.
    """
    cutoff = int(row.cutoff_text)
    if cutoff < 0 or str(cutoff) != row.cutoff_text:
        raise _IncompleteProcessingError("invalid_cash_opening_cutoff")
    return datetime.fromtimestamp(cutoff, UTC)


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


def _manifest(history: NativeWindowProof, trade_group_digest: str | None = None) -> str:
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
    fields = [
        "snapper:kraken-margin-cash-manifest:v1",
        history.wallet_public_id,
        history.logical_start_second,
        history.wire_end_second,
        history.chain_terminal_ids,
        postings,
    ]
    if trade_group_digest is not None:
        fields[0] = "snapper:kraken-margin-cash-manifest:v2"
        fields.append(trade_group_digest)
    payload = json.dumps(fields, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True, slots=True)
class _TradeGroupWindow:
    """The precise execution interval and its independently booked postings."""

    postings: tuple[VenueLedgerEntryRecord, ...]
    opening_time: Decimal
    closing_time: Decimal


def _trade_group_window(
    postings: tuple[VenueLedgerEntryRecord, ...], start: str, end: str
) -> _TradeGroupWindow:
    """Keep the half-open native window together with its scoped postings."""
    return _TradeGroupWindow(
        spot_trade_postings(postings, start, end), Decimal(start), Decimal(end)
    )


async def _trade_groups(
    session: AsyncSession,
    request: _Processing,
    scope: MarginCashPendingScope,
    executions: tuple[LocalCashExecutionRow, ...],
    window: _TradeGroupWindow,
) -> BoundSpotTradeGroups:
    """Read immutable membership for unresolved native trade references in this prefix."""
    local_refs = {fill.refid for fill in executions}
    refs = frozenset(
        row.refid
        for row in window.postings
        if row.ledger_type in {"trade", "margin"} and row.refid not in local_refs
    )
    try:
        proofs = await load_spot_trade_group_evidence(
            session, scope, refs, request.options["evaluated_at"]
        )
        if any(not window.opening_time < proof.time <= window.closing_time for proof in proofs):
            raise ValueError(_INVALID_GROUP)
        return bind_spot_trade_groups(proofs, executions, request.catalog.native_pairs)
    except (ValueError, DecimalException) as exc:
        raise _IncompleteProcessingError(_INVALID_GROUP) from exc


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


def _blocks_reopening(row: VenueLedgerEntryRecord) -> bool:
    """Identify movements excluded from a fresh Spot cash basis.

    Args:
        row: One certified native posting.

    Returns:
        Whether it is no plain Spot trade, no staking reward and no futures result.
    """
    return not (
        (row.ledger_type, row.subtype) == ("trade", "tradespot")
        or row.is_staking_reward
        or is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass)
    )


async def _reopen_executions(
    session: AsyncSession,
    request: _Processing,
    previous_watermark: int,
    closing_watermark: int,
) -> list[tuple[Execution, int | None, str | None, str | None, bool]]:
    """Read local executions in the interval with temporal order leverage and annulment flags.

    Args:
        session: Transaction reading the exact comparison scope.
        request: Receipt and original evaluation clock.
        previous_watermark: Exclusive previous opening watermark.
        closing_watermark: Inclusive closing capture watermark.

    Returns:
        Execution rows paired with temporal order leverage, side, native symbol, and annulment.
    """
    if closing_watermark <= previous_watermark:
        return []
    as_of = request.options["evaluated_at"]
    annulled = exists().where(
        or_(
            ExecutionAnnulment.target_execution_public_id == Execution.public_id,
            and_(
                ExecutionAnnulment.wallet_public_id == Execution.wallet_public_id,
                ExecutionAnnulment.exchange == Execution.exchange,
                ExecutionAnnulment.mode == Execution.mode,
                ExecutionAnnulment.scope_sequence == Execution.scope_sequence,
            ),
        )
    )
    rows = await session.execute(
        select(
            Execution,
            Order.leverage,
            Order.side,
            Symbol.native_symbol,
            annulled,
        )
        .select_from(Execution)
        .outerjoin(
            Order,
            and_(
                Order.public_id == Execution.order_public_id,
                Order.timestamp <= as_of,
                Order.known_to > as_of,
            ),
        )
        .outerjoin(
            Instrument,
            and_(
                Instrument.public_id == Order.instrument_public_id,
                Instrument.timestamp <= as_of,
                Instrument.known_to > as_of,
            ),
        )
        .outerjoin(
            Symbol,
            and_(
                Symbol.public_id == Instrument.symbol_public_id,
                Symbol.timestamp <= as_of,
                Symbol.known_to > as_of,
            ),
        )
        .where(
            Execution.wallet_public_id == request.wallet,
            Execution.exchange == "kraken",
            Execution.mode == "live",
            Execution.scope_sequence > previous_watermark,
            Execution.scope_sequence <= closing_watermark,
        )
        .order_by(Execution.scope_sequence)
    )
    return [(row[0], row[1], row[2], row[3], bool(row[4])) for row in rows.all()]


def _pair_assets(
    catalog: MarginCashAssetCatalog, native_symbol: str | None
) -> tuple[str, str] | None:
    """Resolve raw Kraken base and quote codes for one traded instrument."""
    if native_symbol is None:
        return None
    pair = catalog.native_pairs.get(native_symbol)
    if not isinstance(pair, dict):
        return None
    base, quote = pair.get("base"), pair.get("quote")
    if isinstance(base, str) and isinstance(quote, str):
        return base, quote
    return None


def _spot_legs_match(
    legs: Sequence[VenueLedgerEntryRecord],
    pair: tuple[str, str],
    side: str,
) -> bool:
    """Confirm exact two-leg plain Spot posting match with opposing signed amounts."""
    if len(legs) != 2:
        return False
    if len({Decimal(leg.ledger_time_text) for leg in legs}) != 1:
        return False
    first_leg, second_leg = legs[0], legs[1]
    base_code, quote_code = pair
    if first_leg.asset == base_code and second_leg.asset == quote_code:
        base_leg, quote_leg = first_leg, second_leg
    elif first_leg.asset == quote_code and second_leg.asset == base_code:
        base_leg, quote_leg = second_leg, first_leg
    else:
        return False
    base_amount, quote_amount = Decimal(base_leg.amount_text), Decimal(quote_leg.amount_text)
    if side == "buy":
        return base_amount > 0 and quote_amount < 0
    return base_amount < 0 and quote_amount > 0


async def _require_clean_reopen_fills(
    session: AsyncSession,
    request: _Processing,
    check: _ReopenFillCheck,
) -> None:
    """Require every local fill and native Spot trade since the first look to match cleanly.

    Args:
        session: Transaction reading the exact comparison scope.
        request: Receipt, evaluation clock and trusted asset catalogue.
        check: Predecessor, replacement proof, witness clock and native postings.

    Raises:
        _IncompleteProcessingError: When any leveraged fill, unproven fill time, missing or
            partial Spot leg, or unattributed native Spot trade appears since ``first_look``.
    """
    late_spot: dict[str, list[VenueLedgerEntryRecord]] = {}
    for row in check.postings:
        if Decimal(row.ledger_time_text) >= check.first_look and (
            row.ledger_type,
            row.subtype,
        ) == ("trade", "tradespot"):
            late_spot.setdefault(row.refid, []).append(row)
    executions = await _reopen_executions(
        session,
        request,
        check.previous.source_watermark,
        check.verified.settled.source_watermark,
    )
    matched_refids: set[str] = set()
    for execution, leverage, order_side, native_symbol, is_annulled in executions:
        refid = execution.exec_id
        in_late_spot = refid is not None and refid in late_spot
        if (
            execution.executed_at is not None
            and execution.executed_at < check.witness
            and not in_late_spot
        ):
            continue
        if (
            is_annulled
            or leverage is not None
            or refid is None
            or refid in matched_refids
            or execution.side not in ("buy", "sell")
            or order_side != execution.side
        ):
            raise _IncompleteProcessingError("cash_reopen_unattributed_fill")
        pair = _pair_assets(request.catalog, native_symbol)
        if pair is None or not _spot_legs_match(late_spot.get(refid, ()), pair, execution.side):
            raise _IncompleteProcessingError("cash_reopen_unattributed_fill")
        matched_refids.add(refid)
    if set(late_spot) != matched_refids:
        raise _IncompleteProcessingError("cash_reopen_unattributed_fill")


async def _reopen_window(
    session: AsyncSession,
    request: _Processing,
    previous: PortfolioMarginCashCut,
    verified: VerifiedMarginCashCut,
) -> NativeWindowProof:
    """Load complete receipt boundaries even when the posting classification refused.

    Args:
        session: Transaction reading the exact comparison scope.
        request: Receipt and original evaluation clock.
        previous: Opening or promoted checkpoint used for comparison.
        verified: Fresh opening proof and closing boundary.

    Returns:
        The retained comparison window and its exact postings.

    Raises:
        RuntimeError: When the receipts do not cover the blocked comparison.
    """
    history = await load_margin_receipt_proof(
        session,
        request.wallet,
        request.receipt,
        settle_margin_seconds=_SETTLEMENT_DELAY,
        cash_since=_opening_cutoff(previous),
    )
    if (
        (not history.certified and history.reason not in _POSTING_REFUSALS)
        or history.logical_start_second is None
        or history.logical_start_second > int(previous.cutoff_text)
        or history.wire_end_second != int(verified.settled.cutoff_text)
        or history.terminal_observation_id != verified.settled.terminal_receipt_id
    ):
        raise _IncompleteProcessingError("cash_reopen_comparison_window_unproven")
    return history


def _late_comparison_blocker(
    history: NativeWindowProof,
    start: int,
    first_look: Decimal,
) -> bool:
    """Identify a non-Spot native blocker in the closing interval at or after the first look.

    Args:
        history: Complete window through the exact closing cut.
        start: Exclusive opening cutoff.
        first_look: Exact Unix time of the first new loan observation.

    Returns:
        Whether the old interval contains a native blocker too recent for the new looks.
    """
    return any(
        Decimal(row.ledger_time_text) > start
        and Decimal(row.ledger_time_text) >= first_look
        and _blocks_reopening(row)
        for row in history.postings
    )


async def _verify_reopening(
    session: AsyncSession,
    request: _Processing,
    pending: MarginCashPendingCapture,
    reopening: _Reopening,
    *,
    pin: bool,
) -> VerifiedMarginCashCut:
    """Verify an independent cash opening with two fresh looks and clean history.

    Args:
        session: Read or fenced write transaction.
        request: Exact receipt, verification clock and asset catalogue.
        pending: Retained account capture for the replacement opening.
        reopening: Expected predecessor and first refusal.
        pin: Hold the native cursor through publication.

    Returns:
        The fresh opening proof with its new dated loan evidence.

    Raises:
        RuntimeError: The original refusal when replacement evidence cannot be verified.
    """
    verified = await verify_persisted_margin_cash_cut(
        session, pending, request.receipt, now=request.now, pin=pin
    )
    _require_account_balance_agreement(request.catalog, verified)
    previous = await session.get(PortfolioMarginCashCut, reopening.previous_public_id)
    if previous is None:
        raise _IncompleteProcessingError(reopening.reason)
    baseline = await request.repository.require_new_margin_cash_loan_baseline(
        session, previous.public_id, verified.loan_evidence.baseline_public_id
    )
    witness = baseline.first_witness.observed_at
    first_look = Decimal(f"{ledger_unix_second(witness)}.{witness.microsecond:06d}")
    previous_cutoff = ledger_unix_second(_opening_cutoff(previous))
    if first_look <= previous_cutoff:
        raise _IncompleteProcessingError(reopening.reason)
    postings = verified.loan_history.postings
    if reopening.reason in _REOPEN_WITH_WINDOW:
        history = await _reopen_window(session, request, previous, verified)
        if _late_comparison_blocker(history, previous_cutoff, first_look):
            raise _IncompleteProcessingError(reopening.reason)
        postings = history.postings
    if any(
        Decimal(row.ledger_time_text) >= first_look and _blocks_reopening(row)
        for row in verified.loan_history.postings
    ):
        raise _IncompleteProcessingError(reopening.reason)
    await _require_clean_reopen_fills(
        session,
        request,
        _ReopenFillCheck(previous, verified, witness, first_look, postings),
    )
    _require_opening_ledger_agreement(request.catalog, verified)
    return verified


def _verifier(
    request: _Processing,
    opening: _HistoricalOpening | None = None,
    trade_group_digest: str | None = None,
) -> MarginCashVerdictVerifier:
    """Build the immutable proofs again under the writer's cursor pin.

    Args:
        request: Exact receipt and original evaluation scope.
        opening: Historical opening for a closing comparison.
        trade_group_digest: Exact native group evidence used by a closing comparison.

    Returns:
        Verification callback using the fenced writer's current clock.
    """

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
        current_digest = None
        if opening is not None and trade_group_digest is not None:
            anchor = opening.comparison_cut.settled
            executions = await load_margin_cash_execution_source(
                session,
                wallet_public_id=request.wallet,
                opening_scope_sequence=anchor.source_watermark,
                closing_scope_sequence=verified.settled.source_watermark,
                as_of=request.options["evaluated_at"],
            )
            window = _trade_group_window(
                history.postings, anchor.cutoff_text, verified.settled.cutoff_text
            )
            bound = await _trade_groups(session, request, pending.scope, executions, window)
            current_digest = bound.source_digest
            if current_digest != trade_group_digest:
                raise _IncompleteProcessingError(_INVALID_GROUP)
        evidence = MarginCashVerdictVerification(
            settled=verified.settled,
            loan_evidence=verified.loan_evidence,
            native_manifest_ref=_manifest(history, current_digest),
        )
        _require_uninterrupted(request)
        return evidence

    return verify


def _reopening_verifier(
    request: _Processing, reopening: _Reopening, prepared: VerifiedMarginCashCut
) -> MarginCashVerdictVerifier:
    """Keep the original refusal if the replacement cannot be reverified under the pin.

    Args:
        request: Exact receipt and original evaluation scope.
        reopening: Expected predecessor and first refusal.
        prepared: Exact opening proof prepared before acquiring the writer fence.

    Returns:
        Verification callback using the fenced writer's current clock.
    """

    async def verify(
        session: AsyncSession, pending: MarginCashPendingCapture, now: datetime
    ) -> MarginCashVerdictVerification:
        """Recheck the same independent evidence inside the opening write.

        Args:
            session: Wallet-fenced transaction.
            pending: Exact retained capture for the replacement opening.
            now: Clock of the proposed publication.

        Returns:
            The evidence that still agrees with preparation.

        Raises:
            RuntimeError: The original refusal when the evidence has changed.
        """
        try:
            _require_uninterrupted(request)
            verified = await _verify_reopening(
                session, replace(request, now=now), pending, reopening, pin=True
            )
            if (verified.settled, verified.loan_evidence) != (
                prepared.settled,
                prepared.loan_evidence,
            ):
                raise _IncompleteProcessingError("cash_reopen_evidence_changed")
            _require_uninterrupted(request)
            return MarginCashVerdictVerification(
                verified.settled, verified.loan_evidence, _manifest(verified.loan_history)
            )
        except _PROCESSING_ERRORS as exc:
            raise _IncompleteProcessingError(reopening.reason) from exc

    return verify


async def _prepare_opening(
    request: _Processing,
    pending: MarginCashPendingCapture,
    verified: VerifiedMarginCashCut,
    *,
    reopening: _Reopening | None = None,
) -> MarginCashOpeningWrite:
    """Build an opening with the exact captured Spot execution prefix from genesis.

    Args:
        request: Scope and repository for local executions.
        pending: Retained account capture for this opening.
        verified: Verified opening balances and loan evidence.
        reopening: Original refusal and predecessor for an independent replacement.

    Returns:
        The new generation and the callback that revalidates it before publication.
    """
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
        expected_previous_opening_cut_public_id=(
            reopening.previous_public_id if reopening is not None else None
        ),
        reverify=(
            _verifier(request)
            if reopening is None
            else _reopening_verifier(request, reopening, verified)
        ),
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
    window = _trade_group_window(
        history.postings, anchor.settled.cutoff_text, verified.settled.cutoff_text
    )
    bound = await _trade_groups(session, request, pending.scope, executions, window)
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
            trade_groups=bound.groups,
        )
    )
    if comparison.status == "incomplete":
        if comparison.reason in {"unattributed_trade_legs", "zero_posted_amount"}:
            gap = spot_trade_group_gap(executions, window.postings, bound)
            if gap is not None:
                raise _SpotTradeGroupLookupError(SpotTradeGroupGap(pending.scope, *gap))
        reason = _INVALID_GROUP if comparison.reason in _GROUP_REFUSALS else comparison.reason
        raise _IncompleteProcessingError(reason or "cash_comparison_unproven")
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
        "native_manifest_ref": _manifest(history, bound.source_digest),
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
            _verifier(request, opening, bound.source_digest),
        ),
        comparison.reason,
    )


async def _prepare(request: _Processing) -> _PreparedOpening | _PreparedVerdict:
    """Prepare the next cut from distinct immutable account attempts.

    Args:
        request: Original evaluation event, native receipt and catalogue.

    Returns:
        A first opening, a closing verdict, or an independent replacement opening.

    Raises:
        RuntimeError: When the evidence is incomplete or operator review is required.
    """
    _require_uninterrupted(request)
    async with request.repository.session() as session, session.begin():
        pending = await _candidate(session, request)
        head = await get_margin_cash_opening_head(session, request.wallet)
        if head is None:
            verified = await verify_persisted_margin_cash_cut(
                session, pending, request.receipt, now=request.now, pin=False
            )
            _require_account_balance_agreement(request.catalog, verified)
            _require_opening_ledger_agreement(request.catalog, verified)
            return _PreparedOpening(await _prepare_opening(request, pending, verified))
        try:
            return await _prepare_comparison(session, request, pending, head)
        except _PROCESSING_ERRORS as exc:
            reason = str(exc)
            if reason not in _REOPEN_WITH_WINDOW and reason not in _REOPEN_WITHOUT_WINDOW:
                raise
        return await _prepare_reopening(
            session, request, pending, _Reopening(head.opening_cut_public_id, reason)
        )


async def _prepare_comparison(
    session: AsyncSession,
    request: _Processing,
    pending: MarginCashPendingCapture,
    head: MarginCashOpeningTransition,
) -> _PreparedVerdict:
    """Compare against the current opening using its original verification path.

    Args:
        session: Preparation session holding the retained observations.
        request: Exact receipt and original evaluation scope.
        pending: Retained account capture for the closing cut.
        head: Current opening or promoted checkpoint.

    Returns:
        The prepared matched or mismatched verdict.

    Raises:
        RuntimeError: When the historical opening or comparison cannot be proven.
    """
    opening = await _opening(session, head, pending.scope)
    if opening.continuation is not None:
        verified = await verify_continued_margin_cash_cut(
            session, pending, request.receipt, opening.continuation, now=request.now, pin=False
        )
    else:
        verified = await verify_persisted_margin_cash_cut(
            session, pending, request.receipt, now=request.now, pin=False
        )
    _require_account_balance_agreement(request.catalog, verified)
    return await _prepare_verdict(session, request, pending, verified, opening)


async def _prepare_reopening(
    session: AsyncSession,
    request: _Processing,
    pending: MarginCashPendingCapture,
    reopening: _Reopening,
) -> _PreparedOpening:
    """Preserve the comparison refusal unless a replacement is proven or review is required.

    Args:
        session: Preparation session holding the retained observations.
        request: Exact receipt and original evaluation scope.
        pending: Retained account capture for the replacement opening.
        reopening: Expected predecessor and original refusal.

    Returns:
        A verified replacement for the expected opening.

    Raises:
        RuntimeError: The first refusal or operator review requirement.
    """
    try:
        await request.repository.require_margin_cash_reopen_review_clear(
            session, request.wallet, reopening.previous_public_id
        )
    except RuntimeError as exc:
        raise _IncompleteProcessingError(str(exc)) from exc
    try:
        await request.repository.require_margin_cash_reopen_refusal_stored(
            session, request.wallet, reopening.previous_public_id
        )
        verified = await _verify_reopening(session, request, pending, reopening, pin=False)
        write = await _prepare_opening(request, pending, verified, reopening=reopening)
        return _PreparedOpening(write, reopening.reason)
    except _PROCESSING_ERRORS as exc:
        raise _IncompleteProcessingError(reopening.reason) from exc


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


async def _write_cash_verdict(
    request: _Processing, prepared: _PreparedVerdict
) -> MarginCashProcessingResult:
    """Resolve each failed transaction before retrying the same closing evidence.

    Look up the exact committed receipt outside the wallet fence. Only two
    successive timeouts qualify for a third write. Any database conflict
    limits the sequence to two attempts. Each writer rechecks the original
    evidence under the fence without extending its authority.
    """
    repository = request.repository
    attempt = 1
    limit = _MAX_VERDICT_WRITES
    while True:
        try:
            state_id = await repository.record_certified_margin_cash_verdict(
                prepared.evaluation, prepared.evidence, retry_conflicts=False
            )
            break
        except (TimeoutError, IntegrityError, OperationalError) as exc:
            budget = repository_module.MARGIN_CASH_WRITE_TIMEOUT_S
            async with asyncio.timeout(budget):
                replay = await _committed_replay(
                    repository, request.wallet, request.receipt, request.options
                )
            if replay is not None:
                return replay
            _require_uninterrupted(request)
            if not isinstance(exc, TimeoutError):
                limit = 2
            remaining = prepared.evidence.certificate["authoritative_until"] - datetime.now(UTC)
            if attempt >= limit or remaining.total_seconds() <= budget:
                raise
            attempt += 1
            logger.warning(
                "Kraken cash verdict unconfirmed ({}), starting attempt {}",
                type(exc).__name__,
                attempt,
            )
    return MarginCashProcessingResult(
        prepared.evidence.certificate["evaluation_status"],
        prepared.reason,
        state_id,
        prepared.evaluation,
    )


def _receipt_processing_failure(exc: Exception, step: str) -> MarginCashProcessingResult:
    """Keep the internal lookup request separate from publicly reported failures."""
    if isinstance(exc, _SpotTradeGroupLookupError):
        return MarginCashProcessingResult(
            "incomplete", "unattributed_trade_legs", trade_group_gap=exc.gap
        )
    if isinstance(exc, TimeoutError):
        logger.warning(
            "Kraken cash receipt processing timed out at {} ({})", step, type(exc).__name__
        )
        return MarginCashProcessingResult("incomplete", "cash_write_timed_out")
    return MarginCashProcessingResult(
        "incomplete",
        _reason(str(exc), step=step, error_type=type(exc).__name__),
    )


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
        if isinstance(prepared, _PreparedOpening):
            step = "write_opening"
            try:
                await repository.record_certified_margin_cash_opening(prepared.write)
            except MarginCashOpeningConflictError:
                raise
            except _PROCESSING_ERRORS as exc:
                if prepared.reopening_reason is not None and str(exc) != "operator_review_required":
                    raise _IncompleteProcessingError(prepared.reopening_reason) from exc
                raise
            return MarginCashProcessingResult("opening_recorded")
        step = "write_verdict"
        async with asyncio.timeout(
            2 * _MAX_VERDICT_WRITES * repository_module.MARGIN_CASH_WRITE_TIMEOUT_S
        ):
            return await _write_cash_verdict(request, prepared)
    except (_SpotTradeGroupLookupError, TimeoutError, *_PROCESSING_ERRORS) as exc:
        return _receipt_processing_failure(exc, step)
