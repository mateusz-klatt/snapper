"""Check the dated loan observations that support a local Kraken Spot cash cut."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Literal

from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_OBSERVATION_AGE_S = 86_400
_BORROW_POSTING_TYPES = frozenset(
    {
        "flexlinetransfer",
        "flexlineinterest",
        "credit",
        "credittransfer",
        "creditrepayment",
        "creditinterest",
        "consumerborrowwithdrawal",
        "defiearnborrowwithdrawal",
        "defiearnborrowdeposit",
    }
)


@dataclass(frozen=True, slots=True)
class MarginCashLoanObservationProof:
    """Record a local cash basis and its dated loan observations for this cut."""

    baseline_public_id: str
    native_chain_terminals: tuple[str, ...]
    cutoff_text: str
    trade_balance_credit_line: Literal["zero", "not_reported"]
    basis: Literal["spot_credit_and_loan_observation"] = "spot_credit_and_loan_observation"


@dataclass(frozen=True, slots=True)
class MarginCashLoanObservationCheck:
    """Keep a bounded local cash basis or the reason this cut lacks one."""

    proof: MarginCashLoanObservationProof | None
    reason: str | None


def _baseline_scope(capture: MarginCutCapture) -> MarginCashLoanBaselineScope:
    """Use the same account and loaded credential as the retained capture."""
    return MarginCashLoanBaselineScope(
        wallet_public_id=capture.wallet_public_id,
        account_hash=kraken_spot_loan_account_hash(capture.scope.account_id),
        credential_public_id=capture.scope.credential_public_id,
        credential_timestamp=datetime.fromisoformat(capture.scope.credential_timestamp),
    )


def _refused(reason: str) -> MarginCashLoanObservationCheck:
    """Keep an unproven cut incomplete."""
    return MarginCashLoanObservationCheck(proof=None, reason=reason)


def _check_native_history(
    capture: MarginCutCapture,
    settled: SettledMarginCashCapture,
    native: NativeWindowProof,
    first_witness_at: datetime,
) -> str | None:
    """Require trusted leading coverage through the exact closing receipt."""
    if not native.certified or native.flexline_ids or native.unsupported_ids:
        return native.reason or "cash_loan_history_unproven"
    if (
        (native.wallet_public_id, native.exchange, native.mode)
        != (capture.wallet_public_id, "kraken", "live")
        or native.scope != capture.scope
        or native.witness_since != first_witness_at
        or native.terminal_observation_id != settled.terminal_receipt_id
        or native.wire_end_second is None
        or str(native.wire_end_second) != settled.cutoff_text
        or native.chain_terminal_ids[-1:] != (settled.terminal_receipt_id,)
    ):
        return "cash_loan_history_cut_mismatch"
    elapsed = first_witness_at - _EPOCH
    witness_bucket = elapsed.days * 86_400 + elapsed.seconds
    if (
        native.logical_start_second is None
        or native.logical_start_second > witness_bucket
        or native.wire_end_second < witness_bucket
    ):
        return "cash_loan_history_starts_after_baseline"
    if native.wire_end_second - witness_bucket > _OBSERVATION_AGE_S:
        return "cash_loan_observation_expired"
    witness_stamp = Decimal(witness_bucket) + Decimal(elapsed.microseconds).scaleb(-6)
    if any(
        row.ledger_type in _BORROW_POSTING_TYPES and Decimal(row.ledger_time_text) >= witness_stamp
        for row in native.postings
    ):
        return "cash_loan_posting_seen"
    return None


def verify_margin_cash_loan_observations(
    capture: MarginCutCapture,
    settled: SettledMarginCashCapture,
    native_history: NativeWindowProof,
    baseline: MarginCashLoanBaseline | None,
    *,
    credit_line_liability: Decimal | None,
) -> MarginCashLoanObservationCheck:
    """Bind both dated venue observations and continuous history to an exact settled cut.

    Args:
        capture: Original Kraken private account read for this cut.
        settled: Cut certified from its primary closing receipt chain.
        native_history: Certified logical history from the witnesses through the cut.
        baseline: Scoped, durably stored evidence of both Kraken Pro loan observations.
        credit_line_liability: Kraken TradeBalance cl value from the capture, when reported.

    Returns:
        The dated cash basis or a reason to withhold it. Loan observations cover their
        original times and cannot establish the absence of later external debt.
    """
    if not capture.credit_absent or (
        credit_line_liability is not None
        and (not credit_line_liability.is_finite() or credit_line_liability != 0)
    ):
        return _refused("cash_loan_credit_not_excluded")
    if baseline is None:
        return _refused("cash_loan_baseline_missing")
    try:
        scope = _baseline_scope(capture)
    except ValueError:
        return _refused("cash_loan_baseline_scope_mismatch")
    if (baseline.scope.wallet_public_id, baseline.scope.account_hash) != (
        scope.wallet_public_id,
        scope.account_hash,
    ):
        return _refused("cash_loan_baseline_scope_mismatch")
    if baseline.scope != scope:
        return _refused("cash_loan_credential_changed")
    if capture.started_at.utcoffset() is None or baseline.observed_at > capture.started_at:
        return _refused("cash_loan_baseline_after_capture")
    refusal = _check_native_history(
        capture, settled, native_history, baseline.first_witness.observed_at
    )
    if refusal is not None:
        return _refused(refusal)
    return MarginCashLoanObservationCheck(
        proof=MarginCashLoanObservationProof(
            baseline_public_id=baseline.public_id,
            native_chain_terminals=native_history.chain_terminal_ids,
            cutoff_text=settled.cutoff_text,
            trade_balance_credit_line="not_reported" if credit_line_liability is None else "zero",
        ),
        reason=None,
    )
