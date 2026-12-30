"""Verify a retained account cut from its native Kraken receipts and loan observations."""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import TypedDict
from typing import Unpack

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_loan_proof import (
    verify_margin_cash_loan_observations,
)
from snapper.application.portfolio.margin_cash_writer import restore_pending_margin_cash_capture
from snapper.application.portfolio.margin_cash_writer import settle_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.data.margin_cash_cut_loan_store import MarginCashCreditLine
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import get_latest_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import get_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_snapshot
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second


@dataclass(frozen=True, slots=True)
class VerifiedMarginCashCut:
    """A settled cut with native evidence linking its original dated loan observation."""

    capture: MarginCutCapture
    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence
    loan_history: NativeWindowProof
    account_balances_json: str


@dataclass(frozen=True, slots=True)
class MarginCashContinuation:
    """The exact matched checkpoint and its immutable dated loan link."""

    opening_cutoff: datetime
    opening_terminal_id: str
    opening_loan: MarginCashCutLoanEvidence


class _ContinuationOptions(TypedDict):
    """Use the real verification clock and cursor pin for continuation."""

    now: datetime
    pin: bool


async def _quiet_cut(
    session: AsyncSession,
    pending: MarginCashPendingCapture,
    receipt: MarginLedgerPass,
    *,
    now: datetime,
    pin: bool,
) -> tuple[SettledMarginCashCapture, datetime, str]:
    """Prove and optionally pin the original ordinary read and its quiet window."""
    account = await require_margin_cash_bound_account_snapshot(session, pending, pin_current=pin)
    primary = await load_margin_receipt_proof(
        session, pending.scope.wallet_public_id, receipt, settle_margin_seconds=Decimal(60), pin=pin
    )
    result = settle_pending_margin_cash_capture(
        pending,
        primary,
        now=now,
        settle_margin_seconds=Decimal(60),
        account_quiet_since=account.observed_at,
    )
    if result.settled is None:
        raise RuntimeError(result.reason or "cash_primary_cut_unproven")
    return result.settled, account.observed_at, account.balances_json


def _baseline_scope(pending: MarginCashPendingCapture) -> MarginCashLoanBaselineScope:
    """Bind external observation identity to the exact cash account and loaded key."""
    return MarginCashLoanBaselineScope(
        pending.scope.wallet_public_id,
        kraken_spot_loan_account_hash(pending.scope.account_scope),
        pending.scope.credential_public_id,
        pending.scope.credential_timestamp,
    )


async def verify_persisted_margin_cash_cut(
    session: AsyncSession,
    pending: MarginCashPendingCapture,
    receipt: MarginLedgerPass,
    *,
    now: datetime,
    pin: bool,
) -> VerifiedMarginCashCut:
    """Rebuild the quiet-band and loan observation proofs from durable sources.

    Args:
        session: Read or fenced write transaction with the retained account and ledger receipts.
        pending: Exact persisted account capture being considered for a cash cut.
        receipt: Native collector receipt that closes both proofs.
        now: Actual processing clock, independent from the original account deadline.
        pin: Hold the collector's cursor until commit when publishing the verified result.

    Returns:
        The stored capture, exact cash cut and distinct dated loan evidence.

    Raises:
        RuntimeError: When the native history, capture or original account authority is unproven.
        ValueError: When durable evidence is malformed.
    """
    settled, quiet_since, balances = await _quiet_cut(session, pending, receipt, now=now, pin=pin)
    baseline = await get_latest_margin_cash_loan_baseline(
        session,
        _baseline_scope(pending),
        at_or_before=quiet_since,
        not_before=now - timedelta(hours=24),
    )
    if baseline is None:
        raise RuntimeError("cash_loan_baseline_missing")
    native = await load_margin_receipt_proof(
        session,
        pending.scope.wallet_public_id,
        receipt,
        settle_margin_seconds=Decimal(60),
        since=baseline.first_witness.observed_at,
    )
    capture = restore_pending_margin_cash_capture(pending)
    raw_credit_line = capture.trade_balance.cl
    loan = verify_margin_cash_loan_observations(
        capture,
        settled,
        native,
        baseline,
        credit_line_liability=Decimal(raw_credit_line) if raw_credit_line is not None else None,
    )
    if loan.proof is None:
        raise RuntimeError(loan.reason or "cash_loan_history_unproven")
    history_identity = json.dumps(
        [
            loan.proof.basis,
            loan.proof.baseline_public_id,
            loan.proof.cutoff_text,
            *native.chain_terminal_ids,
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    return VerifiedMarginCashCut(
        capture,
        settled,
        MarginCashCutLoanEvidence(
            cut_public_id=pending.public_id,
            baseline_public_id=loan.proof.baseline_public_id,
            native_history_ref=hashlib.sha256(history_identity).hexdigest(),
            trade_balance_credit_line=loan.proof.trade_balance_credit_line,
        ),
        native,
        balances,
    )


async def verify_continued_margin_cash_cut(
    session: AsyncSession,
    pending: MarginCashPendingCapture,
    receipt: MarginLedgerPass,
    continuation: MarginCashContinuation,
    **options: Unpack[_ContinuationOptions],
) -> VerifiedMarginCashCut:
    """Carry a matched checkpoint's dated loan evidence through one exact local cash interval.

    Args:
        session: Transaction that loaded the independently validated active checkpoint.
        pending: Exact retained new account capture for the closing cut.
        receipt: Native collector receipt that closes the quiet and comparison windows.
        continuation: Active checkpoint boundaries and original dated observation link.
        **options: The actual processing clock and whether to pin the cursor through commit.

    Returns:
        New local cash evidence linked to the original dated observation.

    Raises:
        RuntimeError: When the cut, checkpoint, local credit or native continuity cannot be proven.
        ValueError: When durable evidence is malformed.
    """
    settled, quiet_since, balances = await _quiet_cut(session, pending, receipt, **options)
    capture = restore_pending_margin_cash_capture(pending)
    original = continuation.opening_loan
    baseline = await get_margin_cash_loan_baseline(session, original.baseline_public_id)
    if baseline is None:
        raise RuntimeError("cash_loan_baseline_missing")
    if baseline.scope != _baseline_scope(pending):
        raise RuntimeError("cash_loan_baseline_scope_mismatch")
    opening_at = continuation.opening_cutoff
    if (
        opening_at.utcoffset() is None
        or opening_at.microsecond != 0
        or not baseline.observed_at < opening_at < quiet_since
    ):
        raise RuntimeError("cash_checkpoint_clock_mismatch")
    native = await load_margin_receipt_proof(
        session,
        pending.scope.wallet_public_id,
        receipt,
        settle_margin_seconds=Decimal(60),
        cash_since=opening_at,
    )
    if not native.certified:
        raise RuntimeError(native.reason or "cash_native_history_unproven")
    if native.chain_terminal_ids[:1] != (continuation.opening_terminal_id,):
        raise RuntimeError("cash_checkpoint_receipt_mismatch")
    opening_second = ledger_unix_second(opening_at)
    classification: MarginCashCreditLine = (
        "not_reported" if capture.trade_balance.cl is None else "zero"
    )
    history_identity = json.dumps(
        [
            "spot_cash_checkpoint_continuation_v1",
            original.cut_public_id,
            original.baseline_public_id,
            original.native_history_ref,
            opening_second,
            settled.cutoff_text,
            *native.chain_terminal_ids,
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    return VerifiedMarginCashCut(
        capture,
        settled,
        MarginCashCutLoanEvidence(
            cut_public_id=pending.public_id,
            baseline_public_id=original.baseline_public_id,
            native_history_ref=hashlib.sha256(history_identity).hexdigest(),
            trade_balance_credit_line=classification,
        ),
        native,
        balances,
    )
