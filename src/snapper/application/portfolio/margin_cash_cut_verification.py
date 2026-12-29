"""Verify a retained account cut from its native Kraken receipts and loan observations."""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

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
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import get_latest_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_snapshot


@dataclass(frozen=True, slots=True)
class VerifiedMarginCashCut:
    """The retained capture and both native proofs needed for a local cash cut."""

    capture: MarginCutCapture
    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence
    loan_history: NativeWindowProof
    account_balances_json: str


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
    account = await require_margin_cash_bound_account_snapshot(session, pending, pin_current=pin)
    quiet_since = account.observed_at
    wallet = pending.scope.wallet_public_id
    primary = await load_margin_receipt_proof(
        session, wallet, receipt, settle_margin_seconds=Decimal(60), pin=pin
    )
    result = settle_pending_margin_cash_capture(
        pending,
        primary,
        now=now,
        settle_margin_seconds=Decimal(60),
        account_quiet_since=quiet_since,
    )
    if result.settled is None:
        raise RuntimeError(result.reason or "cash_primary_cut_unproven")
    scope = MarginCashLoanBaselineScope(
        wallet,
        kraken_spot_loan_account_hash(pending.scope.account_scope),
        pending.scope.credential_public_id,
        pending.scope.credential_timestamp,
    )
    baseline = await get_latest_margin_cash_loan_baseline(
        session, scope, at_or_before=quiet_since, not_before=now - timedelta(hours=24)
    )
    if baseline is None:
        raise RuntimeError("cash_loan_baseline_missing")
    native = await load_margin_receipt_proof(
        session,
        wallet,
        receipt,
        settle_margin_seconds=Decimal(60),
        since=baseline.first_witness.observed_at,
    )
    capture = restore_pending_margin_cash_capture(pending)
    raw_credit_line = capture.trade_balance.cl
    loan = verify_margin_cash_loan_observations(
        capture,
        result.settled,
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
        capture=capture,
        settled=result.settled,
        loan_evidence=MarginCashCutLoanEvidence(
            cut_public_id=pending.public_id,
            baseline_public_id=loan.proof.baseline_public_id,
            native_history_ref=hashlib.sha256(history_identity).hexdigest(),
            trade_balance_credit_line=loan.proof.trade_balance_credit_line,
        ),
        loan_history=native,
        account_balances_json=account.balances_json,
    )
