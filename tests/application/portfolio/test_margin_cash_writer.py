"""Verify retained Kraken cash captures against later immutable ledger evidence."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureSettlement
from snapper.application.portfolio.margin_cash_writer import SettledMarginCashCapture
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cash_writer import settle_margin_cash_capture
from snapper.application.portfolio.margin_cash_writer import settle_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.core.json_types import JsonObject
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_START = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_END = _START + timedelta(seconds=5)
_WIRE_START = int(_START.timestamp()) - 90
_WIRE_END = int(_END.timestamp()) + 1
_PAYLOAD_END = datetime.fromtimestamp(_WIRE_END, UTC)
_PAGE_REQUEST = _PAYLOAD_END + timedelta(seconds=60)
_NOW = _PAGE_REQUEST + timedelta(seconds=1)
_AUTHORITY = _END + timedelta(seconds=300)
_WALLET = "11111111-1111-4111-8111-111111111111"
_SCOPE = NativeLedgerScope(
    "AA11",
    "22222222-2222-4222-8222-222222222222",
    "2026-12-01T08:30:00+00:00",
)
_RECEIPT_ID = "33333333-3333-4333-8333-333333333333"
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
_PROOF = NativeWindowProof(
    certified=True,
    reason=None,
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    scope=_SCOPE,
    wire_start_second=_WIRE_START,
    logical_start_second=_WIRE_START,
    wire_end_second=_WIRE_END,
    terminal_observation_id=_RECEIPT_ID,
    first_requested_at=_PAGE_REQUEST,
    terminal_requested_at=_PAGE_REQUEST,
    chain_terminal_ids=(_RECEIPT_ID,),
)
_PENDING_SCOPE = MarginCashPendingScope(
    wallet_public_id=_WALLET,
    method_config_public_id="44444444-4444-4444-8444-444444444444",
    method_config_revision_id=1,
    account_scope=_SCOPE.account_id,
    credential_public_id=_SCOPE.credential_public_id,
    credential_timestamp=datetime.fromisoformat(_SCOPE.credential_timestamp),
)
_ATTEMPT = MarginCashCaptureAttempt(
    capture_public_id="55555555-5555-4555-8555-555555555555",
    venue_account_state_id=6,
    venue_account_state_public_id="66666666-6666-4666-8666-666666666666",
    venue_account_observation_id=7,
    authoritative_until=_AUTHORITY,
)


def _settle(
    capture: MarginCutCapture = _CAPTURE,
    proof: NativeWindowProof = _PROOF,
    *,
    authoritative_until: datetime = _AUTHORITY,
    now: datetime = _NOW,
) -> MarginCashCaptureSettlement:
    """Settle a capture with a stable clock, passing optional damaged evidence."""
    return settle_margin_cash_capture(
        capture,
        proof,
        authoritative_until=authoritative_until,
        now=now,
        settle_margin_seconds=Decimal(60),
    )


def test_later_receipt_retains_the_original_capture_deadline() -> None:
    """Use the exact later terminal and captured watermark without renewing authority.

    Given: A complete capture and a later settled receipt from the same credential.
    When: The writer verifies the quiet band.
    Then: The receipt seals the capture boundary with its original deadline.
    """
    assert _settle() == MarginCashCaptureSettlement(
        settled=SettledMarginCashCapture(
            terminal_receipt_id=_RECEIPT_ID,
            cutoff_text=str(_WIRE_END),
            source_watermark=8,
            authoritative_until=_AUTHORITY,
        ),
        reason=None,
    )
    assert _settle(now=_AUTHORITY).settled is not None
    assert _settle(now=_AUTHORITY + timedelta(microseconds=1)).reason == (
        "cut_account_evidence_expired"
    )
    assert (
        _settle(authoritative_until=_AUTHORITY + timedelta(seconds=1)).reason == "invalid_cut_clock"
    )
    assert (
        _settle(authoritative_until=_END - timedelta(microseconds=1)).reason == "invalid_cut_clock"
    )


def test_stitched_history_cannot_supply_the_closing_chain_quiet_band() -> None:
    """Use the closing chain's own physical start when settling a capture.

    Given: The stitched wire start includes rows older than the closing chain.
    When: The writer is asked to settle the capture from the stitched history.
    Then: The capture still requires a proof from the closing chain alone.
    """
    stitched = replace(
        _PROOF, chain_terminal_ids=("99999999-9999-4999-8999-999999999999", _RECEIPT_ID)
    )

    assert _settle(proof=stitched) == MarginCashCaptureSettlement(
        settled=None, reason="cut_primary_window_required"
    )


def _settle_with_bound_account_clock(earlier: datetime) -> MarginCashCaptureSettlement:
    """Verify a stored capture with the clock loaded from its account observation."""
    pending = prepare_pending_margin_cash_capture(_CAPTURE, _PENDING_SCOPE, _ATTEMPT)
    return settle_pending_margin_cash_capture(
        pending, _PROOF, now=_NOW, settle_margin_seconds=Decimal(60), account_quiet_since=earlier
    )


def test_quiet_band_covers_an_earlier_bound_account_observation() -> None:
    """Retain the real order and freshness of both reads.

    Given: The authoritative account components preceded the raw Kraken capture.
    When: The primary native chain covers both the earlier observation and later read.
    Then: The later receipt can settle while preserving the original deadline.
    """
    expected = _settle()

    assert _settle_with_bound_account_clock(_START - timedelta(seconds=5)) == expected
    assert expected.settled is not None
    assert expected.settled.authoritative_until == _AUTHORITY


@pytest.mark.parametrize(
    "earlier, reason",
    [
        (_START - timedelta(seconds=31), "cut_band_outside_window"),
        (_START.replace(tzinfo=None), "cut_invalid_bound_account_clock"),
        (_START + timedelta(microseconds=1), "cut_invalid_bound_account_clock"),
    ],
)
def test_bound_account_clock_cannot_invent_quiet_coverage(earlier: datetime, reason: str) -> None:
    """Reject a wrong or unproven account observation time.

    Given: A bound account clock outside the confirmed native capture interval.
    When: The writer tries to settle the later raw read.
    Then: It preserves the exact time order and withholds the cut.
    """
    assert _settle_with_bound_account_clock(earlier) == MarginCashCaptureSettlement(None, reason)


@pytest.mark.parametrize(
    ("proof", "reason"),
    [
        (replace(_PROOF, certified=False, reason="ledger_not_drained"), "ledger_not_drained"),
        (replace(_PROOF, certified=False), "native_window_unproven"),
        (
            replace(_PROOF, scope=replace(_SCOPE, account_id="another")),
            "native_window_scope_mismatch",
        ),
        (replace(_PROOF, scope=None), "native_window_scope_mismatch"),
        (
            replace(_PROOF, scope=replace(_SCOPE, credential_timestamp="2026-12-01T08:30:00")),
            "native_window_scope_mismatch",
        ),
        (
            replace(_PROOF, scope=replace(_SCOPE, credential_public_id="not-a-uuid")),
            "native_window_scope_mismatch",
        ),
        (
            replace(_PROOF, scope=replace(_SCOPE, credential_timestamp="2026-12-01T08:30:01Z")),
            "native_window_scope_mismatch",
        ),
        (replace(_PROOF, mode="paper"), "native_window_scope_mismatch"),
        (replace(_PROOF, wallet_public_id="another"), "native_window_scope_mismatch"),
        (replace(_PROOF, terminal_observation_id=None), "native_window_boundary_missing"),
        (replace(_PROOF, wire_start_second=None), "native_window_boundary_missing"),
        (replace(_PROOF, wire_end_second=None), "native_window_boundary_missing"),
        (replace(_PROOF, first_requested_at=None), "native_window_boundary_missing"),
        (replace(_PROOF, terminal_requested_at=None), "native_window_boundary_missing"),
        (replace(_PROOF, terminal_requested_at=_NOW.replace(tzinfo=None)), "invalid_cut_clock"),
        (replace(_PROOF, terminal_requested_at=_NOW + timedelta(seconds=1)), "invalid_cut_clock"),
        (replace(_PROOF, wire_end_second=int(_END.timestamp()) - 1), "cut_window_before_balance"),
    ],
)
def test_a_capture_waits_for_matching_immutable_ledger_evidence(
    proof: NativeWindowProof, reason: str
) -> None:
    """Refuse an early, incomplete, untrusted or foreign receipt.

    Given: The native receipt fails a scope, clock or coverage requirement.
    When: The writer attempts to settle the retained capture.
    Then: The receipt cannot become the cut's evidence.

    Args:
        proof: One invalid version of a later receipt.
        reason: Refusal code that keeps it out of the writer.
    """
    assert _settle(proof=proof) == MarginCashCaptureSettlement(settled=None, reason=reason)


@pytest.mark.parametrize(
    ("capture", "reason"),
    [
        (replace(_CAPTURE, watermark_after=9), "cut_local_prefix_moved"),
        (
            replace(_CAPTURE, watermark_before=-1, watermark_after=-1),
            "invalid_local_execution_watermark",
        ),
        (replace(_CAPTURE, started_at=_START.replace(tzinfo=None)), "invalid_cut_clock"),
        (replace(_CAPTURE, started_at=_END + timedelta(microseconds=1)), "invalid_cut_clock"),
        (replace(_CAPTURE, completed_at=_NOW + timedelta(microseconds=1)), "invalid_cut_clock"),
        (replace(_CAPTURE, position_ids=("position",)), "account_capture_position_not_flat"),
        (replace(_CAPTURE, order_ids=("order",)), "account_capture_open_orders_not_excluded"),
        (
            replace(
                _CAPTURE,
                balances_json='{"ZEUR":{"balance":"41.9475","hold_trade":"0","credit_used":"1"}}',
            ),
            "account_capture_credit_not_excluded",
        ),
    ],
)
def test_unstable_or_encumbered_capture_cannot_be_promoted(
    capture: MarginCutCapture, reason: str
) -> None:
    """Refuse a capture whose credentials measured a moving or nonflat account.

    Given: The account had a changing execution prefix, open position, order or credit exposure.
    When: The writer considers the original capture for cash reconciliation.
    Then: The capture receives the corresponding refusal reason.

    Args:
        capture: One invalid version of the account capture.
        reason: Refusal code that keeps it out of the writer.
    """
    assert _settle(capture=capture) == MarginCashCaptureSettlement(settled=None, reason=reason)


def test_quiet_band_includes_lower_overfetch_postings() -> None:
    """Include older overfetch in the quiet-band check.

    Given: A posting just before the balance read in the receipt's lower overfetch.
    When: The writer evaluates the complete native window.
    Then: The posting prevents a settled cut.
    """
    posting = VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id="posting",
        refid="trade",
        ledger_time_text=str(int(_START.timestamp()) - 1),
        ledger_type="trade",
        subtype="tradespot",
        aclass="currency",
        asset="ZEUR",
        amount_text="1.0000",
        fee_text="0.0000",
        balance_text="41.9475",
        observed_at=_PAGE_REQUEST,
        observation_id=_RECEIPT_ID,
    )
    proof = replace(
        _PROOF,
        logical_start_second=int(_START.timestamp()),
        overfetch_postings=(posting,),
    )
    assert _settle(proof=proof) == MarginCashCaptureSettlement(
        settled=None, reason="cut_not_quiescent"
    )


@pytest.mark.parametrize(
    ("ledger_type", "subtype", "aclass", "quiescent"),
    [
        ("derivativesfuturestrade", "", "currency", True),
        ("derivativesfundingratechange", "", "currency", True),
        ("derivativesflexconversion", "", "currency", True),
        ("derivativesfuturestrade", "spotfromfutures", "currency", False),
        ("derivativesfuturestrade", "", "tokenized_asset", False),
        ("derivativescrossexchangetransfer", "", "currency", False),
        ("transfer", "", "currency", False),
    ],
)
def test_quiet_band_ignores_futures_results_but_refuses_wallet_transfers(
    ledger_type: str, subtype: str, aclass: str, quiescent: bool
) -> None:
    """Allow currency futures-wallet results with empty subtype while refusing other shapes.

    Given: Postings of a derivatives or transfer shape inside both lower overfetch and read bounds.
    When: The writer settles the Spot balance capture against the native window proof.
    Then: Only exact currency futures results settle cleanly; non-empty subtype or transfers refuse.

    Args:
        ledger_type: Native Kraken ledger type placed inside the quiet band.
        subtype: Native Kraken ledger subtype placed inside the quiet band.
        aclass: Native Kraken asset class placed inside the quiet band.
        quiescent: Whether the Spot capture must still settle as quiescent.
    """
    overfetch_row = VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id="overfetch-row",
        refid="deriv-ref",
        ledger_time_text=str(int(_START.timestamp()) - 1),
        ledger_type=ledger_type,
        subtype=subtype,
        aclass=aclass,
        asset="ZUSD",
        amount_text="-0.0400",
        fee_text="0.0100",
        balance_text="25.0000",
        observed_at=_PAGE_REQUEST,
        observation_id=_RECEIPT_ID,
    )
    covered_row = replace(
        overfetch_row,
        venue_ledger_id="covered-row",
        ledger_time_text=str(int(_START.timestamp()) + 2),
    )
    proof = replace(
        _PROOF,
        logical_start_second=int(_START.timestamp()),
        overfetch_postings=(overfetch_row,),
        postings=(covered_row,),
    )
    result = _settle(proof=proof)
    if quiescent:
        assert result == _settle()
    else:
        assert result == MarginCashCaptureSettlement(settled=None, reason="cut_not_quiescent")


def test_persistable_capture_roundtrip_preserves_scope_clock_and_observation() -> None:
    """Keep enough evidence in a pending record to settle after a restart.

    Given: The account snapshot and its native credential from one capture.
    When: The pending payload is prepared and later passed to the settlement path.
    Then: The captured state revision, timing, balances, and receipt match the direct path.
    """
    pending = prepare_pending_margin_cash_capture(_CAPTURE, _PENDING_SCOPE, _ATTEMPT)
    assert pending.venue_account_state_id == _ATTEMPT.venue_account_state_id
    assert pending.venue_account_observation_id == _ATTEMPT.venue_account_observation_id
    assert pending.raw_evidence["balances_json"] == _CAPTURE.balances_json
    assert "open_inventory_v1" not in pending.raw_evidence
    assert pending.authoritative_until == _AUTHORITY
    assert (
        settle_pending_margin_cash_capture(
            pending, _PROOF, now=_NOW, settle_margin_seconds=Decimal(60)
        )
        == _settle()
    )


def test_equivalent_credential_time_offsets_preserve_exact_scope() -> None:
    """Match one credential instant across equivalent aware timestamp spellings.

    Given: The captured credential uses a UTC offset and the native proof uses Z.
    When: Stored canonical metadata and the native receipt are compared.
    Then: The captured wallet, credential identity, and receipt still agree.
    """
    offset_scope = replace(_SCOPE, credential_timestamp="2026-12-01T09:30:00+01:00")
    pending = prepare_pending_margin_cash_capture(
        replace(_CAPTURE, scope=offset_scope), _PENDING_SCOPE, _ATTEMPT
    )
    proof = replace(_PROOF, scope=replace(_SCOPE, credential_timestamp="2026-12-01T08:30:00Z"))
    assert (
        settle_pending_margin_cash_capture(
            pending, proof, now=_NOW, settle_margin_seconds=Decimal(60)
        )
        == _settle()
    )


@pytest.mark.parametrize(
    "scope",
    [
        replace(_PENDING_SCOPE, account_scope="foreign"),
        replace(_PENDING_SCOPE, wallet_public_id=_RECEIPT_ID),
    ],
)
def test_prepare_refuses_a_mismatched_capture_scope(scope: MarginCashPendingScope) -> None:
    """Keep a private read from crossing an account or credential boundary.

    Given: The account read and its proposed persistence scope disagree.
    When: The writer prepares the pending capture.
    Then: The foreign scope is rejected before anything is stored.

    Args:
        scope: Stored scope whose expected identity differs from the read.
    """
    with pytest.raises(ValueError, match="stored account scope"):
        prepare_pending_margin_cash_capture(_CAPTURE, scope, _ATTEMPT)


@pytest.mark.parametrize(
    "replacement",
    [
        {"balances_json": None},
        {"balances_json": "[]"},
        {"trade_balance_json": "invalid"},
        {"position_ids": None},
        {"order_ids": [False]},
    ],
)
def test_invalid_pending_payload_cannot_prove_absent_orders(replacement: JsonObject) -> None:
    """Reject missing or corrupted raw evidence instead of treating it as empty.

    Given: A durable capture is missing a required reply or contains malformed evidence.
    When: The writer restores it for settlement.
    Then: The capture cannot establish absent working orders or credit.

    Args:
        replacement: One invalid field copied into the persisted capture payload.
    """
    pending = prepare_pending_margin_cash_capture(_CAPTURE, _PENDING_SCOPE, _ATTEMPT)
    pending = replace(pending, raw_evidence={**pending.raw_evidence, **replacement})
    assert settle_pending_margin_cash_capture(
        pending, _PROOF, now=_NOW, settle_margin_seconds=Decimal(60)
    ) == MarginCashCaptureSettlement(settled=None, reason="invalid_stored_account_evidence")


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"position_ids": ("POS-OPEN-1",)}, "account_capture_position_not_flat"),
        ({"order_ids": ("ORD-OPEN-1",)}, "account_capture_open_orders_not_excluded"),
    ],
)
def test_persisted_open_position_and_order_identifiers_survive_restore(
    overrides: dict[str, tuple[str, ...]], reason: str
) -> None:
    """Preserve observed open position and order IDs across pending-capture persistence.

    Given: A pending capture persisted while an open position or working order existed.
    When: The stored capture is restored and evaluated for settlement after restart.
    Then: The restored identifiers block promotion with the matching encumbrance refusal.

    Args:
        overrides: Non-empty open position or order identifier fields on the capture.
        reason: Expected settlement refusal code after restoring the pending capture.
    """
    encumbered = replace(_CAPTURE, **overrides)
    pending = prepare_pending_margin_cash_capture(encumbered, _PENDING_SCOPE, _ATTEMPT)
    assert settle_pending_margin_cash_capture(
        pending, _PROOF, now=_NOW, settle_margin_seconds=Decimal(60)
    ) == MarginCashCaptureSettlement(settled=None, reason=reason)
