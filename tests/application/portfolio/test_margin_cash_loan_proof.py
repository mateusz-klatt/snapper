"""Verify the explicit scope of Kraken Spot Flexline witnesses and history."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Literal

import pytest

from snapper.application.portfolio.margin_cash_loan_proof import MarginCashLoanObservationCheck
from snapper.application.portfolio.margin_cash_loan_proof import MarginCashLoanObservationProof
from snapper.application.portfolio.margin_cash_loan_proof import (
    verify_margin_cash_loan_observations,
)
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_START = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_WITNESSED = _START - timedelta(seconds=90, microseconds=125_000)
_END = _START + timedelta(seconds=5)
_WITNESS_SECOND = int((_WITNESSED - timedelta(seconds=3)).timestamp())
_END_SECOND = int(_END.timestamp())
_WALLET = "11111111-1111-4111-8111-111111111111"
_CREDENTIAL = "22222222-2222-4222-8222-222222222222"
_BASELINE_ID = "33333333-3333-4333-8333-333333333333"
_FIRST = "44444444-4444-4444-8444-444444444444"
_TERMINAL = "55555555-5555-4555-8555-555555555555"
_SCOPE = NativeLedgerScope("AA01111122223333", _CREDENTIAL, "2026-12-01T08:30:00+00:00")
_DIGEST = kraken_spot_loan_account_hash(_SCOPE.account_id)
_CAPTURE = MarginCutCapture(
    wallet_public_id=_WALLET,
    scope=_SCOPE,
    watermark_before=8,
    watermark_after=8,
    started_at=_START,
    completed_at=_END,
    balances_json='{"ZEUR":{"balance":"41.9475","hold_trade":"0.0000"}}',
    trade_balance=KrakenTradeBalance(eb="41.9", tb="41.9", m="0", n="0", c="0", v="0", ml=None),
    position_ids=(),
    order_ids=(),
)
_SETTLED = SettledMarginCashCapture(_TERMINAL, str(_END_SECOND), 8, _END + timedelta(seconds=300))
_HISTORY = NativeWindowProof(
    certified=True,
    reason=None,
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    scope=_SCOPE,
    wire_start_second=_WITNESS_SECOND - 1,
    logical_start_second=_WITNESS_SECOND,
    wire_end_second=_END_SECOND,
    terminal_observation_id=_TERMINAL,
    chain_terminal_ids=(_FIRST, _TERMINAL),
    witness_since=_WITNESSED - timedelta(seconds=3),
)
_BASELINE = MarginCashLoanBaseline(
    public_id=_BASELINE_ID,
    scope=MarginCashLoanBaselineScope(
        _WALLET, _DIGEST, _CREDENTIAL, datetime.fromisoformat(_SCOPE.credential_timestamp)
    ),
    observed_at=_WITNESSED,
    first_witness=MarginCashLoanWitness(
        "seat-a", "witness-a", _DIGEST, _WITNESSED - timedelta(seconds=3), True, True, "a" * 64
    ),
    second_witness=MarginCashLoanWitness(
        "seat-b", "witness-b", _DIGEST, _WITNESSED, True, True, "b" * 64
    ),
)


@pytest.mark.parametrize("cl, evidence", [(None, "not_reported"), (Decimal("0"), "zero")])
def test_flexline_scope_is_proven_from_an_explicit_baseline(
    cl: Decimal | None, evidence: Literal["not_reported", "zero"]
) -> None:
    """Record the original witness, all native terminals, and the reported credit.

    Given: Two witnesses near an exact boundary and retained logical ledger coverage.
    When: The liability check sees zero or an unavailable TradeBalance credit line.
    Then: The proof names its Flexline source and records what Kraken returned.
    """
    assert verify_margin_cash_loan_observations(
        _CAPTURE, _SETTLED, _HISTORY, _BASELINE, credit_line_liability=cl
    ) == MarginCashLoanObservationCheck(
        proof=MarginCashLoanObservationProof(
            _BASELINE_ID, (_FIRST, _TERMINAL), str(_END_SECOND), evidence
        ),
        reason=None,
    )


@pytest.mark.parametrize(
    "capture, cl",
    [
        (_CAPTURE, Decimal("0.0001")),
        (_CAPTURE, Decimal("-0.01")),
        (_CAPTURE, Decimal("NaN")),
        (replace(_CAPTURE, balances_json='{"ZEUR":{"balance":"1","credit_used":"1"}}'), None),
    ],
)
def test_credit_anomalies_veto_other_flexline_evidence(
    capture: MarginCutCapture, cl: Decimal | None
) -> None:
    """Block the cut even when its witness and native history agree.

    Given: The account reports credit, or TradeBalance returns a nonzero or invalid value.
    When: The liability check examines the cut.
    Then: No proof is issued.
    """
    check = verify_margin_cash_loan_observations(
        capture, _SETTLED, _HISTORY, _BASELINE, credit_line_liability=cl
    )

    assert check == MarginCashLoanObservationCheck(None, "cash_loan_credit_not_excluded")


@pytest.mark.parametrize(
    "capture, baseline, reason",
    [
        (_CAPTURE, None, "cash_loan_baseline_missing"),
        (
            replace(_CAPTURE, scope=replace(_SCOPE, account_id="AA01111122224444")),
            _BASELINE,
            "cash_loan_baseline_scope_mismatch",
        ),
        (
            replace(_CAPTURE, scope=replace(_SCOPE, credential_timestamp="invalid")),
            _BASELINE,
            "cash_loan_baseline_scope_mismatch",
        ),
        (
            replace(
                _CAPTURE,
                scope=replace(_SCOPE, credential_timestamp="2026-12-01T08:30:01+00:00"),
            ),
            _BASELINE,
            "cash_loan_credential_changed",
        ),
        (
            replace(_CAPTURE, started_at=_WITNESSED - timedelta(microseconds=1)),
            _BASELINE,
            "cash_loan_baseline_after_capture",
        ),
    ],
)
def test_baseline_must_bind_the_capture(
    capture: MarginCutCapture, baseline: MarginCashLoanBaseline | None, reason: str
) -> None:
    """Require both the account identity and the starting condition before the cut.

    Given: A missing, foreign, malformed, or later baseline.
    When: The same native ledger is presented alongside it.
    Then: Its witness does not authorize the cut.
    """
    check = verify_margin_cash_loan_observations(
        capture, _SETTLED, _HISTORY, baseline, credit_line_liability=None
    )

    assert check == MarginCashLoanObservationCheck(None, reason)


def test_loan_observations_expire_from_the_earlier_witness() -> None:
    """Keep the proof within its age budget even when native history is intact.

    Given: The cut is one second beyond the first witness's validity window.
    When: The primary closing cut and the full history have the same timestamp.
    Then: The later witness does not extend the earlier observation's authority.
    """
    end = _WITNESS_SECOND + 86_401
    native = replace(_HISTORY, wire_end_second=end)
    settled = replace(_SETTLED, cutoff_text=str(end))

    assert verify_margin_cash_loan_observations(
        _CAPTURE, settled, native, _BASELINE, credit_line_liability=None
    ) == MarginCashLoanObservationCheck(None, "cash_loan_observation_expired")


@pytest.mark.parametrize(
    "native, reason",
    [
        (replace(_HISTORY, certified=False, reason="window_chain_gap"), "window_chain_gap"),
        (replace(_HISTORY, flexline_ids=("FLE",)), "cash_loan_history_unproven"),
        (replace(_HISTORY, unsupported_ids=("NEW",)), "cash_loan_history_unproven"),
        (
            replace(_HISTORY, logical_start_second=_WITNESS_SECOND + 1),
            "cash_loan_history_starts_after_baseline",
        ),
        (
            replace(_HISTORY, logical_start_second=None),
            "cash_loan_history_starts_after_baseline",
        ),
        (replace(_HISTORY, mode="paper"), "cash_loan_history_cut_mismatch"),
        (replace(_HISTORY, scope=None), "cash_loan_history_cut_mismatch"),
        (replace(_HISTORY, terminal_observation_id=_FIRST), "cash_loan_history_cut_mismatch"),
        (replace(_HISTORY, wire_end_second=None), "cash_loan_history_cut_mismatch"),
        (replace(_HISTORY, wire_end_second=_END_SECOND - 1), "cash_loan_history_cut_mismatch"),
        (replace(_HISTORY, chain_terminal_ids=(_FIRST,)), "cash_loan_history_cut_mismatch"),
    ],
)
def test_native_history_must_cover_both_exact_boundaries(
    native: NativeWindowProof, reason: str
) -> None:
    """Require uninterrupted, in-scope, known posting coverage for this exact cut.

    Given: A native result with a gap, unsupported posting, or incorrect bounds.
    When: The liability check joins it to the recorded witness.
    Then: The witness alone cannot authorize the cut.
    """
    check = verify_margin_cash_loan_observations(
        _CAPTURE, _SETTLED, native, _BASELINE, credit_line_liability=None
    )

    assert check == MarginCashLoanObservationCheck(None, reason)


@pytest.mark.parametrize(
    ("offset_microseconds", "accepted"),
    [
        (-1, True),
        (0, False),
    ],
)
def test_borrow_posting_at_or_after_first_witness_refuses_loan_proof(
    offset_microseconds: int, accepted: bool
) -> None:
    """Block borrow-class postings from the exact first witness on, but no staking reward.

    Given: Certified native history carrying a credit-interest posting before or at the witness,
        and a staking reward after it.
    When: The liability check evaluates postings against the first witness instant.
    Then: The reward and a prior posting stay permitted while one at the witness instant is refused.

    Args:
        offset_microseconds: Microsecond delta from the first witness timestamp.
        accepted: Whether the loan proof should succeed at that timestamp.
    """
    witness_at = _BASELINE.first_witness.observed_at
    posting_at = witness_at + timedelta(microseconds=offset_microseconds)
    elapsed = posting_at - datetime(1970, 1, 1, tzinfo=UTC)
    stamp = Decimal(elapsed.days * 86_400 + elapsed.seconds) + Decimal(elapsed.microseconds).scaleb(
        -6
    )
    posting = VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id="L-CREDIT-1",
        refid="REF-CREDIT-1",
        ledger_time_text=str(stamp),
        ledger_type="creditinterest",
        subtype="",
        aclass="currency",
        asset="ZEUR",
        amount_text="-0.0100",
        fee_text="0.0000",
        balance_text="41.9375",
        observed_at=_END,
        observation_id=_TERMINAL,
    )
    reward = replace(
        posting,
        venue_ledger_id="L-REWARD-1",
        refid="REF-REWARD-1",
        ledger_time_text=str(_END_SECOND),
        ledger_type="staking",
        amount_text="0.0100",
        balance_text="41.9475",
    )
    native = replace(_HISTORY, postings=(posting, reward))

    check = verify_margin_cash_loan_observations(
        _CAPTURE, _SETTLED, native, _BASELINE, credit_line_liability=Decimal("0")
    )

    if accepted:
        assert check == MarginCashLoanObservationCheck(
            proof=MarginCashLoanObservationProof(
                _BASELINE_ID, (_FIRST, _TERMINAL), str(_END_SECOND), "zero"
            ),
            reason=None,
        )
    else:
        assert check == MarginCashLoanObservationCheck(None, "cash_loan_posting_seen")
