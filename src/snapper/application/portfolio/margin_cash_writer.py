"""Prepare and settle Kraken Spot cash captures before they can support a verdict.

The same-pass ledger stops before the private account capture. A capture must
therefore survive until a later receipt covers the complete quiet band. This
stage deliberately grants no cash verdict or loan-free proof.
"""

import json
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from uuid import UUID

from snapper.application.portfolio.account_status import ACCOUNT_FRESHNESS_CEILING_S
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import CutTimingInput
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_native_window import check_cut_timing
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.infrastructure.exchanges.kraken_ledger import parse_trade_balance_payload
from snapper.infrastructure.exchanges.kraken_ledger import trade_balance_text

_LIVE_SPOT: Final = ("kraken", "live")


@dataclass(frozen=True, slots=True)
class MarginCashCaptureAttempt:
    """The persisted account observation that owns the pending private read."""

    capture_public_id: str
    venue_account_state_id: int
    venue_account_state_public_id: str
    venue_account_observation_id: int
    authoritative_until: datetime


@dataclass(frozen=True, slots=True)
class MarginCashCaptureSettlement:
    """A permissible cut boundary or the reason the capture was not promoted."""

    settled: SettledMarginCashCapture | None
    reason: str | None


@dataclass(frozen=True, slots=True)
class _MarginCashCutClock:
    """Keep the original capture clocks distinct from the beginning of the quiet band."""

    authoritative_until: datetime
    now: datetime
    settle_margin_seconds: Decimal
    quiet_since: datetime


def _native_scope(scope: MarginCashPendingScope) -> NativeLedgerScope:
    """Recover the credential identity that the native ledger must prove."""
    return NativeLedgerScope(
        scope.account_scope, scope.credential_public_id, scope.credential_timestamp.isoformat()
    )


def _same_native_scope(left: NativeLedgerScope, right: NativeLedgerScope) -> bool:
    """Compare native account identity and the exact credential instant."""
    try:
        left_at = datetime.fromisoformat(left.credential_timestamp)
        right_at = datetime.fromisoformat(right.credential_timestamp)
        return (
            left.account_id == right.account_id
            and UUID(left.credential_public_id) == UUID(right.credential_public_id)
            and left_at.utcoffset() is not None
            and right_at.utcoffset() is not None
            and left_at == right_at
        )
    except ValueError:
        return False


def prepare_pending_margin_cash_capture(
    capture: MarginCutCapture,
    scope: MarginCashPendingScope,
    attempt: MarginCashCaptureAttempt,
) -> MarginCashPendingCapture:
    """Bind the raw private replies to an exact account observation for durable storage.

    Args:
        capture: Result of one private account-read attempt.
        scope: Exact current method and credential scope loaded for the attempt.
        attempt: Immutable account observation identity and original deadline.

    Returns:
        Pending evidence ready for insertion in the caller's transaction.

    Raises:
        ValueError: When the capture does not match the stored account scope.
    """
    if capture.wallet_public_id != scope.wallet_public_id or not _same_native_scope(
        capture.scope, _native_scope(scope)
    ):
        raise ValueError("Margin cash capture does not match the stored account scope")
    return MarginCashPendingCapture(
        public_id=attempt.capture_public_id,
        scope=scope,
        venue_account_state_id=attempt.venue_account_state_id,
        venue_account_state_public_id=attempt.venue_account_state_public_id,
        venue_account_observation_id=attempt.venue_account_observation_id,
        started_at=capture.started_at,
        completed_at=capture.completed_at,
        authoritative_until=attempt.authoritative_until,
        watermark_before=capture.watermark_before,
        watermark_after=capture.watermark_after,
        raw_evidence={
            "balances_json": capture.balances_json,
            "trade_balance_json": trade_balance_text(capture.trade_balance),
            "position_ids": list(capture.position_ids),
            "order_ids": list(capture.order_ids),
        },
    )


def _stored_identifiers(value: JsonValue) -> tuple[str, ...]:
    """Validate the persisted list of already observed venue identifiers."""
    if not isinstance(value, list):
        raise ValueError("Invalid stored account identifiers")
    identifiers: list[str] = []
    for identifier in value:
        if not isinstance(identifier, str) or not identifier:
            raise ValueError("Invalid stored account identifier")
        identifiers.append(identifier)
    return tuple(identifiers)


def restore_pending_margin_cash_capture(pending: MarginCashPendingCapture) -> MarginCutCapture:
    """Decode stored evidence without defaulting missing replies to absent orders or credit.

    Args:
        pending: Exact retained account read and its immutable wallet scope.

    Returns:
        The original private capture with both execution watermarks.

    Raises:
        ValueError: When the retained private replies cannot prove which account was read.
    """
    raw = pending.raw_evidence
    balances = raw.get("balances_json")
    trade_balance = raw.get("trade_balance_json")
    if not isinstance(balances, str) or not isinstance(trade_balance, str):
        raise ValueError("Missing stored Kraken account evidence")
    if not isinstance(json.loads(balances), dict):
        raise ValueError("Invalid stored balance envelope")
    return MarginCutCapture(
        wallet_public_id=pending.scope.wallet_public_id,
        scope=_native_scope(pending.scope),
        watermark_before=pending.watermark_before,
        watermark_after=pending.watermark_after,
        started_at=pending.started_at,
        completed_at=pending.completed_at,
        balances_json=balances,
        trade_balance=parse_trade_balance_payload(
            {"error": [], "result": json.loads(trade_balance)}
        ),
        position_ids=_stored_identifiers(raw.get("position_ids")),
        order_ids=_stored_identifiers(raw.get("order_ids")),
    )


def settle_pending_margin_cash_capture(
    pending: MarginCashPendingCapture,
    proof: NativeWindowProof,
    *,
    now: datetime,
    settle_margin_seconds: Decimal,
    account_quiet_since: datetime | None = None,
) -> MarginCashCaptureSettlement:
    """Apply a later ledger window to the saved evidence, including after a restart.

    Args:
        pending: Durable account capture bound to an immutable observation.
        proof: Settled native ledger evidence of the capture's quiet band.
        now: Clock of the proposed writer transaction.
        settle_margin_seconds: Required margin for the native window.
        account_quiet_since: Earliest authentic observation bound to this capture, when present.

    Returns:
        Exact cut boundary or a refusal that withholds authority.
    """
    try:
        capture = restore_pending_margin_cash_capture(pending)
    except ValueError:
        return _refused_capture("invalid_stored_account_evidence")
    quiet_since = account_quiet_since or capture.started_at
    if quiet_since.utcoffset() is None or quiet_since > capture.started_at:
        return _refused_capture("cut_invalid_bound_account_clock")
    return _settle_margin_cash_capture(
        capture,
        proof,
        _MarginCashCutClock(pending.authoritative_until, now, settle_margin_seconds, quiet_since),
    )


def _check_capture_authority(
    capture: MarginCutCapture, *, authoritative_until: datetime, now: datetime
) -> str | None:
    """Keep the original, bounded account authority when a later receipt arrives."""
    if any(
        clock.utcoffset() is None
        for clock in (capture.started_at, capture.completed_at, authoritative_until, now)
    ):
        return "invalid_cut_clock"
    maximum_age = timedelta(seconds=ACCOUNT_FRESHNESS_CEILING_S)
    if (
        capture.started_at > capture.completed_at
        or capture.completed_at > now
        or authoritative_until < capture.completed_at
        or authoritative_until - capture.completed_at > maximum_age
    ):
        return "invalid_cut_clock"
    if authoritative_until < now:
        return "cut_account_evidence_expired"
    return None


def _refused_capture(reason: str) -> MarginCashCaptureSettlement:
    """Keep an unsafe capture from becoming a cut."""
    return MarginCashCaptureSettlement(settled=None, reason=reason)


def _check_quiet_account_capture(capture: MarginCutCapture) -> str | None:
    """Separate an open position, a working order and unverified account credit."""
    if not capture.flat_confirmed:
        return "account_capture_position_not_flat"
    if not capture.open_orders_absent:
        return "account_capture_open_orders_not_excluded"
    if not capture.credit_absent:
        return "account_capture_credit_not_excluded"
    return None


def settle_margin_cash_capture(
    capture: MarginCutCapture,
    proof: NativeWindowProof,
    *,
    authoritative_until: datetime,
    now: datetime,
    settle_margin_seconds: Decimal,
) -> MarginCashCaptureSettlement:
    """Verify one retained Spot capture against a later settled native ledger window.

    The native proof must have been certified from the closing receipt chain
    alone for the exact credential revision. Establishing the quiet band here
    does not establish whether a loan existed before the band.

    Args:
        capture: Original account read with both local execution watermarks.
        proof: Later native receipt proof, including legal lower overfetch.
        authoritative_until: Original authority deadline of the stored capture.
        now: Clock of the proposed writer transaction.
        settle_margin_seconds: Required margin around the account read and receipt request.

    Returns:
        Exact terminal receipt and local prefix boundary, or a refusal reason.
    """
    return _settle_margin_cash_capture(
        capture,
        proof,
        _MarginCashCutClock(authoritative_until, now, settle_margin_seconds, capture.started_at),
    )


def _settle_margin_cash_capture(
    capture: MarginCutCapture, proof: NativeWindowProof, clock: _MarginCashCutClock
) -> MarginCashCaptureSettlement:
    """Check one complete account read and every posting in its native quiet band."""
    refusal = _check_capture_authority(
        capture, authoritative_until=clock.authoritative_until, now=clock.now
    )
    if refusal is not None:
        return _refused_capture(refusal)
    if not proof.certified:
        return _refused_capture(proof.reason or "native_window_unproven")
    if (
        (proof.exchange, proof.mode) != _LIVE_SPOT
        or proof.wallet_public_id != capture.wallet_public_id
        or proof.scope is None
        or not _same_native_scope(proof.scope, capture.scope)
    ):
        return _refused_capture("native_window_scope_mismatch")
    refusal = _check_quiet_account_capture(capture)
    if refusal is not None:
        return _refused_capture(refusal)
    start, end = proof.wire_start_second, proof.wire_end_second
    initial, terminal = proof.first_requested_at, proof.terminal_requested_at
    if (
        start is None
        or end is None
        or initial is None
        or terminal is None
        or not proof.terminal_observation_id
    ):
        return _refused_capture("native_window_boundary_missing")
    if proof.witness_since is not None or proof.chain_terminal_ids != (
        proof.terminal_observation_id,
    ):
        return _refused_capture("cut_primary_window_required")
    if terminal.utcoffset() is None or terminal > clock.now:
        return _refused_capture("invalid_cut_clock")
    if capture.watermark_before < 0 or capture.watermark_after < 0:
        return _refused_capture("invalid_local_execution_watermark")
    refusal = check_cut_timing(
        CutTimingInput(
            wire_start_second=start,
            wire_end_second=end,
            last_account_read_completed_at=capture.completed_at,
            balance_started_at=clock.quiet_since,
            first_requested_at=initial,
            terminal_requested_at=terminal,
            settle_margin_seconds=clock.settle_margin_seconds,
            watermark_before=capture.watermark_before,
            watermark_after=capture.watermark_after,
            posting_times_text=[
                row.ledger_time_text
                for row in (*proof.overfetch_postings, *proof.postings)
                if not is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass)
            ],
        )
    )
    if refusal is not None:
        return _refused_capture(refusal)
    return MarginCashCaptureSettlement(
        settled=SettledMarginCashCapture(
            terminal_receipt_id=proof.terminal_observation_id,
            cutoff_text=str(end),
            source_watermark=capture.watermark_after,
            authoritative_until=clock.authoritative_until,
        ),
        reason=None,
    )
