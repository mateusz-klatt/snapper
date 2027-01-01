"""Compare the balances of two independently verified Kraken Spot cuts.

Trades with leverage can be part of the interval. ``margin_round_trips`` says which of them
can be compared. The leverage of a fill comes from its stored order. If it is wrong there, the
rows of the ledger don't fit to the fill, and the comparison refuses the interval.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from decimal import DecimalException

from snapper.application.portfolio.margin_cash_assets import CashAssetRequest
from snapper.application.portfolio.margin_cash_assets import prepare_cash_assets
from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_certificate import CashCertificateRequest
from snapper.application.portfolio.margin_cash_certificate import CashCutCertificate
from snapper.application.portfolio.margin_cash_certificate import CashCutInput
from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_certificate import certify_cash_cut
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_round_trips import LEVERAGE_TYPES
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_LEDGER_TIME = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_LIVE_SPOT = ("kraken", "live")


@dataclass(frozen=True, slots=True)
class MarginCashComparisonCut:
    """Keep a verified quiet capture and its exact, independently linked loan evidence."""

    capture: MarginCutCapture
    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence | None
    cut_public_id: str
    attempt_id: str


@dataclass(frozen=True, kw_only=True, slots=True)
class MarginCashComparisonRequest:
    """Supply trusted evidence for an exact live Spot comparison.

    Native postings arrive deduplicated and in the order that was proven.
    Executions cover the consecutive prefix between the two watermarks and
    carry the leverage of their stored orders.
    The assets and pair maps must come from the trusted native Kraken catalog.
    """

    opening: MarginCashComparisonCut
    closing: MarginCashComparisonCut
    native_window: NativeWindowProof
    executions: tuple[LocalCashExecutionRow, ...]
    native_assets: Mapping[str, JsonValue]
    native_pairs: Mapping[str, JsonValue]
    trade_groups: tuple[CashTradeGroup, ...] = ()


class _IncompleteCashComparisonError(ValueError):
    """A bounded refusal without raw amounts, account names or trade identifiers."""


def _require(proven: bool, reason: str) -> None:
    """Report one missing condition before the comparison is authorized."""
    if not proven:
        raise _IncompleteCashComparisonError(reason)


def _try_time(text: str) -> Decimal | None:
    """Return parsed exact nonnegative ledger second or None when malformed."""
    if isinstance(text, str) and len(text) <= 64 and _LEDGER_TIME.fullmatch(text) is not None:
        return Decimal(text)
    return None


def _time(text: str, *, reason: str = "invalid_decimal") -> Decimal:
    """Read an exact nonnegative ledger second without float conversion."""
    _require(
        isinstance(text, str) and len(text) <= 64 and _LEDGER_TIME.fullmatch(text) is not None,
        reason,
    )
    return Decimal(text)


def _posting_time(row: VenueLedgerEntryRecord, rollover_refs: frozenset[str]) -> Decimal:
    """Read a posting timestamp, classifying malformed rollover-related timestamps safely."""
    is_rollover_related = row.ledger_type == "rollover" or (
        row.ledger_type == "collateralconversion" and row.refid in rollover_refs
    )
    return _time(
        row.ledger_time_text,
        reason="margin_rollover_unproven" if is_rollover_related else "invalid_decimal",
    )


def _cut_balances(cut: MarginCashComparisonCut) -> JsonObject:
    """Bind the kept Spot capture and loan observations before reading inventory."""
    capture, settled, loan = cut.capture, cut.settled, cut.loan_evidence
    _require(
        loan is not None and loan.cut_public_id == cut.cut_public_id, "cash_loan_evidence_unproven"
    )
    _require(bool(settled.terminal_receipt_id), "native_window_boundary_missing")
    _require(
        type(settled.source_watermark) is int
        and type(capture.watermark_before) is int
        and type(capture.watermark_after) is int
        and 0 <= settled.source_watermark == capture.watermark_before == capture.watermark_after,
        "invalid_local_execution_watermark",
    )
    balances = capture.balances()
    _require(isinstance(balances, dict), "invalid_balance")
    _require(capture.flat_confirmed, "margin_not_excluded")
    _require(capture.open_orders_absent, "open_orders_not_excluded")
    _require(capture.credit_absent, "cash_loan_credit_not_excluded")
    return balances


def _require_window(request: MarginCashComparisonRequest, start: Decimal, end: Decimal) -> int:
    """Bind two settled snapshots to continuous logical coverage through the closing receipt."""
    opening, closing, native = request.opening, request.closing, request.native_window
    _require(start < end, "invalid_cut_order")
    _require(
        opening.cut_public_id != closing.cut_public_id
        and opening.attempt_id != closing.attempt_id
        and opening.settled.terminal_receipt_id != closing.settled.terminal_receipt_id,
        "cash_cut_identity_conflict",
    )
    _require(
        native.certified is True and native.reason is None,
        native.reason or "window_history_unproven",
    )
    _require(native.witness_since is None, "cash_replay_requires_full_classification")
    wallet = opening.capture.wallet_public_id
    _require(
        (native.wallet_public_id, native.exchange, native.mode) == (wallet, *_LIVE_SPOT)
        and closing.capture.wallet_public_id == wallet
        and native.scope == opening.capture.scope == closing.capture.scope,
        "account_scope_mismatch",
    )
    _require(
        type(native.wire_end_second) is int
        and native.wire_end_second == end
        and native.terminal_observation_id == closing.settled.terminal_receipt_id
        and native.chain_terminal_ids[-1:] == (closing.settled.terminal_receipt_id,),
        "cash_closing_receipt_mismatch",
    )
    wire_start, leading = native.wire_start_second, native.logical_start_second
    if (
        type(wire_start) is not int
        or type(leading) is not int
        or not 0 <= wire_start < leading <= start
    ):
        raise _IncompleteCashComparisonError("anchor_bucket_incomplete")
    return leading


def _interval_postings(
    request: MarginCashComparisonRequest, leading: int, start: Decimal, end: Decimal
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Keep the proven input order and refuse all but Spot trades and staking rewards."""
    postings: list[VenueLedgerEntryRecord] = []
    seen: set[str] = set()
    wallet = request.opening.capture.wallet_public_id
    leveraged_refs = frozenset(
        row.refid
        for row in request.executions
        if row.leverage is not None and row.refid is not None
    )
    rollover_refs = frozenset(
        row.refid
        for row in request.native_window.postings
        if row.ledger_type == "rollover"
        and (parsed := _try_time(row.ledger_time_text)) is not None
        and start < parsed <= end
    )
    for row in request.native_window.postings:
        _require(
            (row.wallet_public_id, row.exchange, row.mode) == (wallet, *_LIVE_SPOT),
            "foreign_posting",
        )
        _require(row.venue_ledger_id not in seen, "duplicate_posting")
        seen.add(row.venue_ledger_id)
        stamp = _posting_time(row, rollover_refs)
        _require(leading <= stamp <= end, "posting_outside_native_coverage")
        if stamp > start:
            if is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass):
                continue
            _require(
                (row.ledger_type, row.subtype) == ("trade", "tradespot")
                or row.ledger_type in LEVERAGE_TYPES
                or row.is_staking_reward
                or (bool(rollover_refs) and row.refid in leveraged_refs),
                "unsupported_posting",
            )
            postings.append(row)
    return tuple(postings)


def _require_execution_prefix(request: MarginCashComparisonRequest) -> None:
    """Check that the entire selected execution prefix is contiguous, scoped and exact."""
    start = request.opening.settled.source_watermark
    end = request.closing.settled.source_watermark
    _require(end - start == len(request.executions), "missing_executions")
    wallet = request.opening.capture.wallet_public_id
    for sequence, row in enumerate(request.executions, start + 1):
        _require(
            (row.wallet_public_id, row.exchange, row.mode) == (wallet, *_LIVE_SPOT), "foreign_fill"
        )
        _require(
            type(row.scope_sequence) is int and row.scope_sequence == sequence, "execution_gap"
        )
        _require(row.numeric_provenance == "venue_raw", "unproven_numeric_source")


def _cash_cut(cut: MarginCashComparisonCut, balances: tuple[CashBalance, ...]) -> CashCutInput:
    """Map validated cut facts to the existing cash-only certificate vocabulary.

    The certificate's liability flag means the local Spot credit and dated
    loan evidence was linked to this cut. It grants no claim about other
    products, accounts or later liabilities.
    """
    return CashCutInput(
        wallet_public_id=cut.capture.wallet_public_id,
        account_scope=cut.capture.scope.account_id,
        certificate_id=cut.cut_public_id,
        time_text=cut.settled.cutoff_text,
        source_watermark=cut.settled.source_watermark,
        balances=balances,
        attempt_id=cut.attempt_id,
        flat_confirmed=True,
        open_orders_absent=True,
        liabilities_absent=True,
        certified=True,
    )


def _certificate_request(request: MarginCashComparisonRequest) -> CashCertificateRequest:
    """Join verified cut and ledger evidence with the existing asset and replay adapters."""
    opening, closing = request.opening, request.closing
    before, after = _cut_balances(opening), _cut_balances(closing)
    start, end = _time(opening.settled.cutoff_text), _time(closing.settled.cutoff_text)
    leading = _require_window(request, start, end)
    postings = _interval_postings(request, leading, start, end)
    _require_execution_prefix(request)
    opening_balances = read_cash_balances(before, request.native_assets)
    closing_balances = read_cash_balances(after, request.native_assets)
    if reason := opening_balances.reason or closing_balances.reason:
        raise _IncompleteCashComparisonError(reason)
    assets = prepare_cash_assets(
        CashAssetRequest(
            native_assets=request.native_assets,
            native_pairs=request.native_pairs,
            opening_balances=opening_balances.balances,
            closing_balances=closing_balances.balances,
            executions=request.executions,
            postings=postings,
            trade_groups=request.trade_groups,
        )
    )
    evidence = assets.evidence
    if evidence is None:
        raise _IncompleteCashComparisonError(assets.reason or "cash_asset_evidence_unproven")
    return CashCertificateRequest(
        anchor=_cash_cut(opening, evidence.opening_balances),
        current=_cash_cut(closing, evidence.closing_balances),
        anchor_time_text=opening.settled.cutoff_text,
        current_time_text=closing.settled.cutoff_text,
        ledger_rows=postings,
        execution_rows=request.executions,
        instrument_assets=evidence.instrument_assets,
        fee_assets=evidence.fee_assets,
        posting_streams=evidence.posting_streams,
        window_history_proven=True,
        anchor_bucket_complete=True,
        anchor_flat_proven=True,
        current_flat_proven=True,
        interval_margin_free_proven=False,
        open_orders_absent=True,
        liabilities_absent=True,
        account_scope_proven=True,
        posting_rules=evidence.posting_rules,
        execution_leverage_proven=True,
        trade_groups=request.trade_groups,
    )


def compare_margin_cash(request: MarginCashComparisonRequest) -> CashCutCertificate:
    """Compare local Spot balances on exact, fully covered boundaries without I/O.

    Args:
        request: Verified cash cuts, covered native postings and local execution prefix.

    Returns:
        A cash certificate or a named incomplete result. A mismatch is available
        only once both sources can be compared on the same cash basis.
    """
    try:
        return certify_cash_cut(_certificate_request(request))
    except _IncompleteCashComparisonError as exc:
        reason = str(exc)
    except ValueError, DecimalException:
        reason = "invalid_cash_evidence"
    return CashCutCertificate(
        status="incomplete",
        reason=reason,
        anchor_certificate_id=request.opening.cut_public_id,
        current_certificate_id=request.closing.cut_public_id,
        anchor_attempt_id=request.opening.attempt_id,
        current_attempt_id=request.closing.attempt_id,
        source_watermark=request.closing.settled.source_watermark,
        venue_ledger_ids=(),
        comparisons=(),
    )
