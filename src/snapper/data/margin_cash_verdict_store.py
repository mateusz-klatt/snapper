"""Resolve a Kraken cash certificate from immutable database evidence."""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from math import ceil
from typing import Literal
from typing import cast
from uuid import UUID

from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.account_status import ACCOUNT_FRESHNESS_CEILING_S
from snapper.application.portfolio.margin_cash_lineage import MarginCashCertificateLineage
from snapper.application.portfolio.margin_cash_lineage import MarginCashTerminalReceipt
from snapper.application.portfolio.margin_cash_lineage import margin_cash_certificate_lineage
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import append_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_lineage_types import MarginCashOpeningPromotion
from snapper.data.margin_cash_lineage_types import MarginCashReadAuthority
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_native_authority import margin_cash_has_late_postings
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import MarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import advance_margin_cash_opening
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.margin_cash_opening_store import margin_cash_checkpoint_sources_are_current
from snapper.data.margin_cash_opening_store import margin_cash_read_retains_opening
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingDisposition
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_pending import record_margin_cash_pending_disposition
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow


def _read_terminal_scope(
    receipt: VenueLedgerWindowObservation, *, require_pages: bool = False
) -> tuple[str, str, datetime]:
    """Decode the account and credential of a completed native receipt."""
    payload = json.loads(receipt.pages_json)
    if not isinstance(payload, dict) or payload.get("format") != "kraken_native_cursor_v1":
        raise ValueError("Invalid native margin receipt format")
    if "next_token" not in payload or payload["next_token"] is not None:
        raise ValueError("Native margin receipt is missing its terminal marker")
    pages = payload.get("pages")
    if require_pages and (not isinstance(pages, list) or not pages):
        raise ValueError("Native margin receipt contains no retained page")
    scope = payload.get("scope")
    if not isinstance(scope, dict):
        raise ValueError("Native margin receipt has no account scope")
    account, credential, clock = (
        scope.get("account_id"),
        scope.get("credential_public_id"),
        scope.get("credential_timestamp"),
    )
    if (
        not isinstance(account, str)
        or not isinstance(credential, str)
        or not isinstance(clock, str)
    ):
        raise ValueError("Native margin receipt contains invalid account scope")
    return account, str(UUID(credential)), datetime.fromisoformat(clock)


async def load_recent_margin_loan_baseline_scope(
    session: AsyncSession, wallet_public_id: str, now: datetime
) -> tuple[MarginCashLoanBaselineScope, datetime]:
    """Resolve the recent native account scope for an operator's loan witness record.

    Args:
        session: Caller-owned read or fenced write transaction.
        wallet_public_id: Exact live Spot wallet selected by the operator.
        now: Clock of the witness write attempt.

    Returns:
        The account digest, loaded credential identity and time of the native receipt.

    Raises:
        RuntimeError: When the current wallet lacks a recent usable receipt.
        ValueError: When the receipt has invalid scope.
    """
    receipt = await session.scalar(
        select(VenueLedgerWindowObservation)
        .where(
            VenueLedgerWindowObservation.wallet_public_id == wallet_public_id,
            VenueLedgerWindowObservation.exchange == "kraken",
            VenueLedgerWindowObservation.mode == "live",
            VenueLedgerWindowObservation.evidence_status.is_(None),
            VenueLedgerWindowObservation.completed_at <= now,
            VenueLedgerWindowObservation.completed_at >= now - timedelta(minutes=15),
        )
        .order_by(VenueLedgerWindowObservation.completed_at.desc())
        .limit(1)
    )
    if receipt is None:
        raise RuntimeError("No recent complete native Kraken ledger receipt for this wallet")
    account, credential, clock = _read_terminal_scope(receipt, require_pages=True)
    scope = MarginCashLoanBaselineScope(
        wallet_public_id, kraken_spot_loan_account_hash(account), credential, clock
    )
    return scope, receipt.completed_at


@dataclass(frozen=True, slots=True)
class MarginCashVerdictVerification:
    """Evidence reconstructed under the current wallet and native cursor fences."""

    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence
    native_manifest_ref: str


type MarginCashVerdictVerifier = Callable[
    [AsyncSession, MarginCashPendingCapture, datetime], Awaitable[MarginCashVerdictVerification]
]


@dataclass(frozen=True, slots=True)
class MarginCashVerdictWrite:
    """Prepared full comparison and its exact, later native receipt proof."""

    closing: MarginCashCutRow
    certificate: MarginCashCertificateRow
    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence
    reverify: MarginCashVerdictVerifier


@dataclass(frozen=True, slots=True)
class MarginCashOpeningWrite:
    """A first or replacement opening cut and its verified local cash basis."""

    opening: MarginCashCutRow
    settled: SettledMarginCashCapture
    loan_evidence: MarginCashCutLoanEvidence
    expected_previous_opening_cut_public_id: str | None
    reverify: MarginCashVerdictVerifier


@dataclass(frozen=True, slots=True)
class MarginCashBoundAccountSnapshot:
    """The authentic time and balances of the ordinary account reading before the raw capture."""

    observed_at: datetime
    balances_json: str


def _account_positions_flat(payload: str | None) -> bool:
    """Require a retained empty positions response."""
    try:
        positions: object = json.loads(payload or "null")
    except ValueError:
        return False
    return positions == []


def _account_balances_agree(earlier: str | None, later: str | None) -> bool:
    """Compare ordinary balance rows without relying on their serialization order."""
    try:
        original_balances = json.loads(earlier or "null")
        latest_balances = json.loads(later or "null")
    except ValueError:
        return False
    if not isinstance(original_balances, list) or not isinstance(latest_balances, list):
        return isinstance(original_balances, dict) and original_balances == latest_balances
    return sorted(json.dumps(row, sort_keys=True) for row in original_balances) == sorted(
        json.dumps(row, sort_keys=True) for row in latest_balances
    )


def _account_payloads_agree(earlier: VenueAccountState, latest: VenueAccountState) -> bool:
    """Check stable balances and a flat current observation across successive account rows."""
    if (
        latest.sync_status != "observed"
        or latest.balance_status != "observed"
        or latest.position_status != "observed"
        or latest.balance_payload_source_observation_id != latest.current_attempt_observation_id
        or latest.position_payload_source_observation_id != latest.current_attempt_observation_id
    ):
        return False
    return (
        _account_positions_flat(earlier.open_positions_json)
        and _account_positions_flat(latest.open_positions_json)
        and _account_balances_agree(earlier.balances_json, latest.balances_json)
    )


async def _observed_contradiction_after(session: AsyncSession, state: VenueAccountState) -> bool:
    """Keep a contradicted cut invalid even when the ordinary balance later returns."""
    if state.authoritative_until is None:
        return True
    observation = VenueAccountObservation
    statement = select(observation).where(
        observation.wallet_public_id == state.wallet_public_id,
        observation.exchange == state.exchange,
        observation.mode == state.mode,
        observation.id > state.current_attempt_observation_id,
        observation.timestamp >= state.timestamp,
        observation.timestamp <= state.authoritative_until,
        or_(observation.balance_status == "observed", observation.position_status == "observed"),
    )
    later_reads = await session.stream_scalars(statement)
    try:
        async for later in later_reads:
            if later.balance_status == "observed" and not _account_balances_agree(
                state.balances_json, later.balances_json
            ):
                return True
            if later.position_status == "observed" and not _account_positions_flat(
                later.open_positions_json
            ):
                return True
    finally:
        await later_reads.close()
    return False


async def _current_account_agrees(
    session: AsyncSession, state: VenueAccountState, *, lock: bool = False
) -> bool:
    """Require a current usable account snapshot that agrees with the certified attempt."""
    statement = select(VenueAccountState).where(
        VenueAccountState.wallet_public_id == state.wallet_public_id,
        VenueAccountState.exchange == state.exchange,
        VenueAccountState.mode == state.mode,
        where_current_revision(VenueAccountState.known_to),
    )
    if lock:
        statement = statement.with_for_update()
    latest = (await session.scalars(statement)).one_or_none()
    if latest is None or not _account_payloads_agree(state, latest):
        return False
    return not await _observed_contradiction_after(session, state)


def _pending_scope_matches_cut(pending: MarginCashPendingCapture, cut: MarginCashCutRow) -> bool:
    """Require the closing cut to restate the exact retained observation and scope."""
    scope = pending.scope
    return (
        cut["public_id"] == pending.public_id
        and cut["wallet_public_id"] == scope.wallet_public_id
        and cut["exchange"] == scope.exchange
        and cut["mode"] == scope.mode
        and cut["method_config_public_id"] == scope.method_config_public_id
        and cut["method_config_revision_id"] == scope.method_config_revision_id
        and cut["account_scope"] == scope.account_scope
        and cut["credential_public_id"] == scope.credential_public_id
        and cut["credential_timestamp"] == scope.credential_timestamp
        and cut["venue_account_state_public_id"] == pending.venue_account_state_public_id
        and cut["venue_account_observation_id"] == pending.venue_account_observation_id
        and cut["balances_json"] == pending.raw_evidence.get("balances_json")
    )


async def require_margin_cash_bound_account_clock(
    session: AsyncSession, pending: MarginCashPendingCapture
) -> datetime:
    """Load the original account attempt without moving its clocks to the later capture.

    Args:
        session: Current transaction that loads the physical observation history.
        pending: Retained raw capture bound to the exact earlier account attempt.

    Returns:
        The earlier of the original balance and positions observation timestamps.

    Raises:
        RuntimeError: When the account attempt's identity, authority, or timestamps differ.
    """
    return (await require_margin_cash_bound_account_snapshot(session, pending)).observed_at


async def require_margin_cash_bound_account_snapshot(
    session: AsyncSession, pending: MarginCashPendingCapture, *, pin_current: bool = False
) -> MarginCashBoundAccountSnapshot:
    """Resolve the ordinary reading and make sure no current observation contradicts it.

    Args:
        session: Current transaction that loads the physical observation history.
        pending: Retained raw capture bound to the exact earlier account attempt.
        pin_current: Lock the current account row through a proposed publication.

    Returns:
        The earlier balance or position timestamp and its captured balance payload.

    Raises:
        RuntimeError: When any of the account identity, authority or current evidence has changed.
    """
    state = await session.get(VenueAccountState, pending.venue_account_state_id)
    if state is None or (
        state.wallet_public_id,
        state.exchange,
        state.mode,
        state.public_id,
        state.current_attempt_observation_id,
        state.authoritative_until,
    ) != (
        pending.scope.wallet_public_id,
        pending.scope.exchange,
        pending.scope.mode,
        pending.venue_account_state_public_id,
        pending.venue_account_observation_id,
        pending.authoritative_until,
    ):
        raise RuntimeError("Stored margin cash capture points to a different account observation")
    if (
        state.sync_status != "observed"
        or state.balance_payload_source_observation_id != pending.venue_account_observation_id
        or state.position_payload_source_observation_id != pending.venue_account_observation_id
        or state.balance_observed_at is None
        or state.position_observed_at is None
        or state.balances_json is None
    ):
        raise RuntimeError("Stored margin cash capture does not cover its account attempt")
    first = min(state.balance_observed_at, state.position_observed_at)
    last = max(state.balance_observed_at, state.position_observed_at)
    if not pending.started_at - timedelta(seconds=60) <= first <= last <= pending.started_at:
        raise RuntimeError("Stored margin cash capture did not follow its account attempt")
    if pending.authoritative_until > first + timedelta(seconds=ACCOUNT_FRESHNESS_CEILING_S):
        raise RuntimeError("Margin cash capture extends its ordinary account authority")
    observation = await session.get(VenueAccountObservation, pending.venue_account_observation_id)
    if observation is None or (
        observation.wallet_public_id,
        observation.exchange,
        observation.mode,
        observation.attempt_status,
        observation.balance_status,
        observation.position_status,
        observation.balance_observed_at,
        observation.position_observed_at,
        observation.balances_json,
        observation.open_positions_json,
    ) != (
        pending.scope.wallet_public_id,
        pending.scope.exchange,
        pending.scope.mode,
        "observed",
        "observed",
        "observed",
        state.balance_observed_at,
        state.position_observed_at,
        state.balances_json,
        state.open_positions_json,
    ):
        raise RuntimeError("Margin cash state has no matching immutable account observation")
    if not await _current_account_agrees(session, state, lock=pin_current):
        raise RuntimeError("cash_account_balance_superseded")
    return MarginCashBoundAccountSnapshot(first, state.balances_json)


async def append_margin_cash_verdict_evidence(
    session: AsyncSession, write: MarginCashVerdictWrite, *, now: datetime
) -> None:
    """Persist closing cut evidence and dispose its candidate under the writer fence.

    The caller must validate the current opening, method, credential and source
    and append the linked verdict before committing the same transaction.

    Args:
        session: Write transaction holding both reconciliation and execution wallet fences.
        write: Prepared full cash comparison and native window.
        now: Actual processing clock.

    Raises:
        RuntimeError: When the candidate or proposed cut cannot support the verdict.
    """
    cut, certificate = write.closing, write.certificate
    pending = await load_margin_cash_pending(session, cut["public_id"])
    if cut["is_opening"] or pending is None or not _pending_scope_matches_cut(pending, cut):
        raise RuntimeError("Margin cash verdict does not match its stored pending capture")
    settled = write.settled
    if (
        cut["cutoff_text"] != settled.cutoff_text
        or cut["source_watermark"] != settled.source_watermark
        or settled.source_watermark != pending.watermark_before
        or settled.source_watermark != pending.watermark_after
        or settled.authoritative_until != pending.authoritative_until
        or cut["terminal_receipt_id"] != settled.terminal_receipt_id
        or certificate["closing_cut_public_id"] != cut["public_id"]
        or not now <= certificate["authoritative_until"] <= settled.authoritative_until
    ):
        raise RuntimeError("Margin cash evidence does not match its settled cut boundary")
    verified = await write.reverify(session, pending, now)
    if (
        verified.settled != settled
        or verified.loan_evidence != write.loan_evidence
        or verified.loan_evidence.cut_public_id != cut["public_id"]
        or verified.native_manifest_ref != certificate["native_manifest_ref"]
    ):
        raise RuntimeError("Stored margin cash evidence changed before publication")
    session.add(PortfolioMarginCashCut(**cut))
    await session.flush()
    await append_margin_cash_cut_loan_evidence(session, verified.loan_evidence)
    session.add(PortfolioMarginCashCertificate(**certificate))
    await session.flush()
    await record_margin_cash_pending_disposition(
        session,
        cut["wallet_public_id"],
        MarginCashPendingDisposition(
            pending_capture_public_id=cut["public_id"],
            status="settled",
            reason="margin_cash_certificate_written",
            processed_at=now,
        ),
    )


async def append_margin_cash_opening_evidence(
    session: AsyncSession, write: MarginCashOpeningWrite, *, now: datetime
) -> str:
    """Write and activate a revalidated opening under the existing wallet fences.

    Args:
        session: Write transaction holding both wallet fences and the exact opening scope.
        write: Immutable opening candidate and expected causal predecessor.
        now: Clock of the proposed publication.

    Returns:
        The stored opening cut ID, including an exact replay.

    Raises:
        RuntimeError: When the opening source changed or the pending capture is unproven.
    """
    cut = write.opening
    public_id = cut["public_id"]
    prior = await session.get(PortfolioMarginCashCut, public_id)
    if prior is not None:
        loan = await get_margin_cash_cut_loan_evidence(session, public_id)
        active = await get_margin_cash_opening_head(session, cut["wallet_public_id"])
        if (
            _cut_row(prior) != cut
            or loan != write.loan_evidence
            or active is None
            or active.opening_cut_public_id != public_id
            or active.previous_opening_cut_public_id
            != write.expected_previous_opening_cut_public_id
        ):
            raise RuntimeError("Conflicting margin cash opening replay")
        return public_id
    pending = await load_margin_cash_pending(session, public_id)
    if (
        not cut["is_opening"]
        or cut["opening_generation_public_id"] != public_id
        or pending is None
        or not _pending_scope_matches_cut(pending, cut)
    ):
        raise RuntimeError("Margin cash opening does not match its stored pending capture")
    verified = await write.reverify(session, pending, now)
    if (
        verified.settled != write.settled
        or verified.loan_evidence != write.loan_evidence
        or verified.loan_evidence.cut_public_id != public_id
        or cut["terminal_receipt_id"] != verified.settled.terminal_receipt_id
        or cut["cutoff_text"] != verified.settled.cutoff_text
        or cut["source_watermark"] != verified.settled.source_watermark
        or verified.settled.authoritative_until != pending.authoritative_until
        or now > verified.settled.authoritative_until
    ):
        raise RuntimeError("Stored margin cash opening changed before publication")
    session.add(PortfolioMarginCashCut(**cut))
    await session.flush()
    await append_margin_cash_cut_loan_evidence(session, verified.loan_evidence)
    await advance_margin_cash_opening(
        session,
        MarginCashOpeningScope(
            cut["wallet_public_id"],
            cut["method_config_public_id"],
            cut["method_config_revision_id"],
        ),
        opening_cut_public_id=public_id,
        expected_previous_opening_cut_public_id=write.expected_previous_opening_cut_public_id,
    )
    await record_margin_cash_pending_disposition(
        session,
        cut["wallet_public_id"],
        MarginCashPendingDisposition(public_id, "settled", "margin_cash_opening_written", now),
    )
    return public_id


def _cut_row(cut: PortfolioMarginCashCut) -> MarginCashCutRow:
    """Project the immutable cut without consulting any current account data."""
    return {
        "public_id": cut.public_id,
        "wallet_public_id": cut.wallet_public_id,
        "exchange": cut.exchange,
        "mode": cut.mode,
        "method_config_public_id": cut.method_config_public_id,
        "method_config_revision_id": cut.method_config_revision_id,
        "opening_generation_public_id": cut.opening_generation_public_id,
        "account_scope": cut.account_scope,
        "credential_public_id": cut.credential_public_id,
        "credential_timestamp": cut.credential_timestamp,
        "venue_account_state_public_id": cut.venue_account_state_public_id,
        "venue_account_observation_id": cut.venue_account_observation_id,
        "terminal_receipt_id": cut.terminal_receipt_id,
        "cutoff_text": cut.cutoff_text,
        "source_watermark": cut.source_watermark,
        "source_chain_tip": cut.source_chain_tip,
        "balances_json": cut.balances_json,
        "is_opening": cut.is_opening,
    }


def _certificate_row(certificate: PortfolioMarginCashCertificate) -> MarginCashCertificateRow:
    """Decode a stored certificate without widening its permissible outcomes."""
    outcome = certificate.evaluation_status
    if outcome not in ("matched", "mismatched"):
        raise RuntimeError("Stored margin cash certificate has an invalid outcome")
    return {
        "public_id": certificate.public_id,
        "opening_cut_public_id": certificate.opening_cut_public_id,
        "closing_cut_public_id": certificate.closing_cut_public_id,
        "method_config_public_id": certificate.method_config_public_id,
        "native_manifest_ref": certificate.native_manifest_ref,
        "evaluation_status": cast(Literal["matched", "mismatched"], outcome),
        "authoritative_until": certificate.authoritative_until,
    }


async def require_exact_margin_cash_verdict_replay(
    session: AsyncSession, write: MarginCashVerdictWrite
) -> None:
    """Reject changed cut or certificate evidence behind an existing verdict identity.

    Args:
        session: Caller-owned transaction holding the exact committed evidence.
        write: Proposed replay of the immutable closing cut and certificate.

    Raises:
        RuntimeError: When the replay differs from the stored evidence.
    """
    stored_cut = await session.get(PortfolioMarginCashCut, write.closing["public_id"])
    stored_certificate = await session.get(
        PortfolioMarginCashCertificate, write.certificate["public_id"]
    )
    pending = await load_margin_cash_pending(session, write.closing["public_id"])
    loan = await get_margin_cash_cut_loan_evidence(session, write.closing["public_id"])
    settled = write.settled
    if (
        stored_cut is None
        or stored_certificate is None
        or pending is None
        or loan != write.loan_evidence
        or _cut_row(stored_cut) != write.closing
        or _certificate_row(stored_certificate) != write.certificate
        or settled.cutoff_text != stored_cut.cutoff_text
        or settled.source_watermark != stored_cut.source_watermark
        or settled.terminal_receipt_id != stored_cut.terminal_receipt_id
        or settled.authoritative_until != pending.authoritative_until
    ):
        raise RuntimeError("Conflicting margin cash verdict replay")


def _native_receipt_scope_matches(
    receipt: VenueLedgerWindowObservation, cut: PortfolioMarginCashCut
) -> bool:
    """Check that the receipt names the cut's exact Kraken account and credential revision."""
    try:
        return _read_terminal_scope(receipt) == (
            cut.account_scope,
            str(UUID(cut.credential_public_id)),
            cut.credential_timestamp,
        )
    except ValueError:
        return False


async def _load_terminal_receipt(
    session: AsyncSession, cut: PortfolioMarginCashCut
) -> MarginCashTerminalReceipt:
    """Resolve the terminal native receipt without accepting results from another credential."""
    receipt = await session.get(VenueLedgerWindowObservation, cut.terminal_receipt_id)
    if receipt is None or not _native_receipt_scope_matches(receipt, cut):
        raise RuntimeError("Margin cash cut lacks a terminal receipt for its native scope")
    return MarginCashTerminalReceipt(
        observation_id=receipt.observation_id,
        wallet_public_id=receipt.wallet_public_id,
        exchange=receipt.exchange,
        mode=receipt.mode,
        window_start=receipt.window_start,
        window_end=receipt.window_end,
        evidence_status=receipt.evidence_status,
    )


async def _load_opening_promotion(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> MarginCashOpeningPromotion | None:
    """Treat contradictory durable promotion evidence as invalid certificate lineage."""
    try:
        return await load_margin_cash_opening_promotion(session, opening)
    except ValueError as exc:
        raise RuntimeError("Stored margin cash checkpoint provenance is inconsistent") from exc


async def load_margin_cash_certificate_lineage(
    session: AsyncSession, certificate_public_id: str
) -> MarginCashCertificateLineage | None:
    """Recover a certificate and both of its exact native/account cut references.

    This loads immutable evidence. The caller must still check the active
    opening, live credential, authority deadline and execution prefix.

    Args:
        session: Caller-owned database snapshot or write transaction.
        certificate_public_id: Stable UUID of the named full-margin certificate.

    Returns:
        Exact lineage when a certificate exists, otherwise None.

    Raises:
        RuntimeError: When stored evidence is inconsistent.
    """
    sources = await _load_certificate_sources(session, certificate_public_id)
    return sources[0] if sources is not None else None


async def _load_certificate_sources(
    session: AsyncSession, certificate_public_id: str
) -> tuple[MarginCashCertificateLineage, PortfolioMarginCashCut] | None:
    """Return validated lineage together with the opening row for source revalidation."""
    try:
        public_id = str(UUID(certificate_public_id))
    except ValueError as exc:
        raise RuntimeError("Invalid margin cash certificate identity") from exc
    certificate = await session.get(PortfolioMarginCashCertificate, public_id)
    if certificate is None:
        return None
    opening = await session.get(PortfolioMarginCashCut, certificate.opening_cut_public_id)
    closing = await session.get(PortfolioMarginCashCut, certificate.closing_cut_public_id)
    if opening is None or closing is None:
        raise RuntimeError("Stored margin cash certificate lacks its exact cuts")
    lineage = margin_cash_certificate_lineage(
        _certificate_row(certificate),
        _cut_row(opening),
        _cut_row(closing),
        opening_receipt=await _load_terminal_receipt(session, opening),
        closing_receipt=await _load_terminal_receipt(session, closing),
        opening_promotion=await _load_opening_promotion(session, opening),
    )
    return lineage, opening


async def _credential_is_current(
    session: AsyncSession, lineage: MarginCashCertificateLineage, *, lock: bool
) -> bool:
    """Revalidate only the public identity of the credential that produced the cuts."""
    credential = lineage.closing.credential
    statement = select(WalletCredential.id).where(
        WalletCredential.public_id == credential.public_id,
        WalletCredential.wallet_public_id == credential.wallet_public_id,
        WalletCredential.exchange == credential.exchange,
        WalletCredential.credential_type == credential.credential_type,
        WalletCredential.timestamp == credential.timestamp,
        where_current_revision(WalletCredential.known_to),
    )
    if lock:
        statement = statement.with_for_update()
    return await session.scalar(statement.limit(1)) is not None


async def _execution_source_is_current(
    session: AsyncSession, lineage: MarginCashCertificateLineage
) -> bool:
    """Require the exact committed watermark and no correction within the interval."""
    opening, closing = lineage.opening, lineage.closing
    watermark = select(func.max(Execution.scope_sequence)).where(
        Execution.wallet_public_id == closing.wallet_public_id,
        Execution.exchange == "kraken",
        Execution.mode == "live",
    )
    annulment = select(ExecutionAnnulment.id).where(
        ExecutionAnnulment.wallet_public_id == closing.wallet_public_id,
        ExecutionAnnulment.exchange == "kraken",
        ExecutionAnnulment.mode == "live",
        ExecutionAnnulment.scope_sequence > opening.source_watermark,
        ExecutionAnnulment.scope_sequence <= closing.source_watermark,
    )
    return (
        await session.scalar(watermark) or 0
    ) == closing.source_watermark and await session.scalar(annulment.limit(1)) is None


async def _native_source_is_current(
    session: AsyncSession, lineage: MarginCashCertificateLineage
) -> bool:
    """Withhold authority when a later ledger pass reports an overlapping gap."""
    opening, closing = lineage.opening, lineage.closing
    terminal = await session.get(VenueLedgerWindowObservation, closing.terminal_receipt_id)
    if terminal is None or any(
        not 0 <= cut.cutoff <= cut.terminal_receipt.window_end for cut in (opening, closing)
    ):
        return False
    gap_start = min(ceil(opening.cutoff), opening.terminal_receipt.window_start + 1)
    gap = select(VenueLedgerWindowObservation.observation_id).where(
        VenueLedgerWindowObservation.wallet_public_id == closing.wallet_public_id,
        VenueLedgerWindowObservation.exchange == "kraken",
        VenueLedgerWindowObservation.mode == "live",
        VenueLedgerWindowObservation.started_at > terminal.started_at,
        VenueLedgerWindowObservation.window_start < ceil(closing.cutoff),
        VenueLedgerWindowObservation.window_end >= gap_start,
        VenueLedgerWindowObservation.evidence_status.is_not(None),
    )
    return await session.scalar(gap.limit(1)) is None and not await margin_cash_has_late_postings(
        session, opening, closing, terminal
    )


async def _published_account_is_current(
    session: AsyncSession, lineage: MarginCashCertificateLineage
) -> bool:
    """Keep a published comparison current only while normal account observations agree."""
    closing = lineage.closing
    original = (
        await session.scalars(
            select(VenueAccountState).where(
                VenueAccountState.wallet_public_id == closing.wallet_public_id,
                VenueAccountState.exchange == "kraken",
                VenueAccountState.mode == "live",
                VenueAccountState.public_id == closing.venue_account_state_public_id,
                VenueAccountState.current_attempt_observation_id
                == closing.venue_account_observation_id,
            )
        )
    ).one_or_none()
    return original is not None and await _current_account_agrees(session, original)


async def _opening_is_current(
    session: AsyncSession,
    head: MarginCashOpeningTransition | None,
    lineage: MarginCashCertificateLineage,
    config: PortfolioReconciliationMethodConfig,
) -> bool:
    """Allow the certificate's own immediate promotion under its original method scope."""
    if head is None or (
        head.scope.wallet_public_id,
        head.scope.method_config_public_id,
        head.scope.method_config_revision_id,
    ) != (config.wallet_public_id, config.public_id, config.id):
        return False
    if head.opening_cut_public_id == lineage.opening.public_id:
        return True
    if head.opening_cut_public_id != lineage.closing.public_id:
        return False
    promoted = await session.get(PortfolioMarginCashCut, head.opening_cut_public_id)
    return promoted is not None and margin_cash_read_retains_opening(
        head, lineage, await _load_opening_promotion(session, promoted)
    )


async def _inherited_sources_are_current(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> bool:
    """Check the certificate's inherited prefix separately from its live execution watermark."""
    try:
        return await margin_cash_checkpoint_sources_are_current(session, opening)
    except ValueError as exc:
        raise RuntimeError("Stored margin cash checkpoint source lineage is inconsistent") from exc


async def load_margin_cash_read_authority(
    session: AsyncSession,
    certificate_public_id: str | None,
    config: PortfolioReconciliationMethodConfig | None,
    *,
    lock_credential: bool = False,
) -> MarginCashReadAuthority:
    """Bind immutable certificate evidence to the current account and its sources.

    The writer calls this under the portfolio wallet fence. Read callers use
    it to demote a formerly full result when a current or inherited source
    changes. A certificate's own promotion preserves its original deadline.

    Args:
        session: Caller-owned snapshot or fenced write transaction.
        certificate_public_id: Certificate named by the current observation.
        config: Exact active method row for the reconciliation scope.
        lock_credential: Preserve the exact credential revision until commit.

    Returns:
        Certificate lineage and authority flags for fail-closed validation.
    """
    sources = (
        await _load_certificate_sources(session, certificate_public_id)
        if certificate_public_id is not None
        else None
    )
    if sources is None or config is None:
        return MarginCashReadAuthority(
            sources[0] if sources is not None else None, None, None, False, False, False
        )
    lineage, source_opening = sources
    opening = await get_margin_cash_opening_head(session, config.wallet_public_id)
    return MarginCashReadAuthority(
        lineage=lineage,
        active_config_public_id=config.public_id,
        active_config_revision_id=int(config.id),
        opening_is_current=await _opening_is_current(session, opening, lineage, config),
        credential_is_current=await _credential_is_current(session, lineage, lock=lock_credential),
        source_is_current=(
            await get_margin_cash_cut_loan_evidence(session, lineage.opening.public_id) is not None
            and await get_margin_cash_cut_loan_evidence(session, lineage.closing.public_id)
            is not None
            and await _published_account_is_current(session, lineage)
            and await _execution_source_is_current(session, lineage)
            and await _native_source_is_current(session, lineage)
            and await _inherited_sources_are_current(session, source_opening)
        ),
    )
