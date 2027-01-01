"""Pair one persisted Kraken account reading with the ordinary settled ledger pass.

The executor owns the client, the lifetime of the cycle and the order generation.
A pending reading confers no authority. The writer must still prove the window,
the opening liability basis and the execution prefix before publishing a verdict.
"""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

from loguru import logger
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import LedgerBoundaryMark
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerContinuation
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerObservationRequest
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.kraken_margin_ledger import (
    continue_kraken_margin_ledger_observation,
)
from snapper.application.portfolio.kraken_margin_ledger import earliest_margin_ledger_pass
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.margin_cash_writer import settle_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_cut_capture import MarginCutRequest
from snapper.application.portfolio.margin_cut_capture import capture_margin_cut
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.config.settings import get_bootstrap_settings
from snapper.data.margin_capture_binding import MarginCaptureBinding
from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.margin_capture_binding import load_margin_capture_binding
from snapper.data.margin_capture_binding import margin_execution_tip
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_snapshot
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerCursorWrite
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import write_ledger_pass
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import background_ledger_reads
from snapper.infrastructure.exchanges.implementations.kraken import ledger_retry_dispatch

_PENDING_WRITE_TIMEOUT_S = 1
_SETTLE_SLEEP_MARGIN_S = 0.05
_LEDGER_PASS_TIMEOUT_S = 30
_LEDGER_RETRY_RESERVE_S = 3
_LEDGER_RETRY_VALIDATION_TIMEOUT_S = 1
_SETTLE_MARGIN = Decimal(60)


def _now() -> datetime:
    """Read the actual UTC clock at each boundary."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class PendingMarginRead:
    """Original, bound evidence for the append operation and subsequent proof."""

    public_id: str
    binding: MarginCaptureBinding
    capture: MarginCutCapture


@dataclass(frozen=True, slots=True)
class MarginCashObservation:
    """One cycle using the executor's own key, order guard and database.

    The capture guard stays true after any order starts, even after it finishes.
    A fresh ledger guard allows ingestion after a finished order while still
    vetoing an active order, a credential change or executor shutdown.
    The append operation must use only the supplied session and leave commit
    to this observer. It returns false for duplicate or superseded evidence.
    """

    repository: SQLAlchemyRepository
    client: KrakenExchangeClient
    identity: MarginCaptureIdentity
    boundary: LedgerBoundaryMark | None
    order_changed: Callable[[], bool]
    append: Callable[[AsyncSession, PendingMarginRead], Awaitable[bool]]
    new_ledger_guard: Callable[[], Callable[[], bool]]
    clock: Callable[[], datetime] = _now
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    prepare_ledger: Callable[[], Awaitable[bool]] | None = None
    on_reservation_blocked: Callable[[frozenset[str]], None] | None = None


@dataclass(frozen=True, slots=True)
class MarginCashObservationResult:
    """Keep the original pending ID even when the pass cannot support a proof."""

    pending: PendingMarginRead | None
    receipt: MarginLedgerPass | None
    reason: str | None


class _RefusedError(Exception):
    """Stop only the optional cash capture."""


def _busy(request: MarginCashObservation) -> bool:
    """Yield to private calls but abandon a reading interrupted by an order."""
    if request.order_changed():
        raise _RefusedError("order_interrupted_capture")
    return request.client.private_rest_busy()


async def _binding(
    request: MarginCashObservation,
    *,
    on_reservation_blocked: Callable[[frozenset[str]], None] | None = None,
) -> MarginCaptureBinding | None:
    """Release the session before any network call or settlement wait."""
    async with request.repository.session() as session:
        return await load_margin_capture_binding(
            session,
            request.identity,
            request.clock(),
            on_reservation_blocked=on_reservation_blocked,
        )


def _check_capture(
    request: MarginCashObservation, pending: PendingMarginRead, mark: LedgerBoundaryMark
) -> str | None:
    """Check capture authority before retaining usable or refused evidence."""
    capture = pending.capture
    if not capture.watermark_before == capture.watermark_after == mark.source_watermark:
        raise _RefusedError("cut_local_prefix_moved")
    refusal = capture.quiet_refusal()
    if (
        not mark.as_of <= capture.started_at <= capture.completed_at <= request.clock()
        or earliest_margin_ledger_pass(capture.completed_at) >= pending.binding.authoritative_until
    ):
        raise _RefusedError(refusal or "invalid_cut_clock")
    return refusal


async def _retain(request: MarginCashObservation, pending: PendingMarginRead) -> None:
    """Pin current authority for a short database-only write."""
    async with asyncio.timeout(_PENDING_WRITE_TIMEOUT_S):
        async with request.repository.live_wallet_writer(
            request.identity.wallet_public_id
        ) as session:
            current = await load_margin_capture_binding(
                session, request.identity, request.clock(), pin=True
            )
            if current != pending.binding or request.order_changed():
                raise _RefusedError("capture_superseded")
            tip = await margin_execution_tip(session, request.identity.wallet_public_id)
            if tip != pending.capture.watermark_after:
                raise _RefusedError("cut_local_prefix_moved")
            if not await request.append(session, pending):
                raise _RefusedError("capture_not_inserted")
            if request.order_changed() or request.clock() >= pending.binding.authoritative_until:
                raise _RefusedError("capture_superseded")
            await session.commit()


async def _capture(request: MarginCashObservation) -> PendingMarginRead:
    """Make at most one attempt against the original snapshot."""
    if request.boundary is None:
        raise _RefusedError("capture_unavailable")
    identity = request.identity
    binding = await _binding(request, on_reservation_blocked=request.on_reservation_blocked)
    if binding is None:
        raise _RefusedError("capture_unavailable")
    cut = MarginCutRequest(
        request.client,
        request.repository,
        identity.credential,
        busy=lambda: _busy(request),
        clock=request.clock,
    )
    with background_ledger_reads(request.order_changed):
        outcome = await capture_margin_cut(cut)
    if outcome.capture is None:
        raise _RefusedError(outcome.reason)
    pending = PendingMarginRead(str(uuid7()), binding, outcome.capture)
    refusal = _check_capture(request, pending, request.boundary)
    if refusal is None:
        await _retain(request, pending)
        return pending
    capture = pending.capture
    if (
        capture.open_inventory_json is not None
        and (capture.position_ids or capture.order_ids)
        and capture.credit_absent
    ):
        try:
            await _retain(request, pending)
        except _RefusedError:
            logger.debug("Kraken open account evidence was not inserted")
        except Exception as exc:
            logger.warning("Kraken open account evidence was not retained ({})", type(exc).__name__)
    raise _RefusedError(refusal)


async def _wait(request: MarginCashObservation, pending: PendingMarginRead) -> None:
    """Wait outside all fences and recheck actual time and authority on wake."""
    due = earliest_margin_ledger_pass(pending.capture.completed_at)
    delay = (due - request.clock()).total_seconds()
    if delay > 0:
        await request.sleep(delay + _SETTLE_SLEEP_MARGIN_S)
    if request.order_changed() or not due <= request.clock() < pending.binding.authoritative_until:
        raise _RefusedError("settlement_interrupted")
    if await _binding(request) != pending.binding:
        raise _RefusedError("capture_superseded")


async def _capture_still_current(
    session: AsyncSession, request: MarginCashObservation, pending: PendingMarginRead
) -> bool:
    """Revalidate the exact bound account revision and execution prefix."""
    binding = await load_margin_capture_binding(session, request.identity, request.clock())
    if binding != pending.binding:
        return False
    tip = await margin_execution_tip(session, request.identity.wallet_public_id)
    return tip == pending.capture.watermark_after


async def _ledger(
    request: MarginCashObservation, pending: PendingMarginRead | None
) -> MarginLedgerPass | None:
    """Start a separate order watch for the one ordinary ingestion attempt."""
    if request.prepare_ledger is not None and not await request.prepare_ledger():
        return None
    interrupted = request.new_ledger_guard()
    if interrupted():
        return None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _LEDGER_PASS_TIMEOUT_S
    continuation = (
        pending if get_bootstrap_settings().kraken_spot_ledger_continuation_enabled else None
    )
    latest_start = (
        None
        if pending is None
        else pending.binding.authoritative_until - timedelta(seconds=_LEDGER_RETRY_RESERVE_S)
    )

    def retry_fits() -> bool:
        """Keep enough time for a complete read and leave order priority intact."""
        return (
            latest_start is not None
            and loop.time() < deadline - _LEDGER_RETRY_RESERVE_S
            and request.clock() < latest_start
            and not request.order_changed()
            and not interrupted()
        )

    async def retry_timeout() -> bool:
        """Revalidate the original captured balance before another page read."""
        if pending is None or not retry_fits():
            return False
        try:
            async with asyncio.timeout(_LEDGER_RETRY_VALIDATION_TIMEOUT_S):
                async with request.repository.session() as session:
                    return await _capture_still_current(session, request, pending) and retry_fits()
        except (SQLAlchemyError, TimeoutError, ValueError) as exc:
            logger.warning("Kraken ledger retry authorization unavailable ({})", type(exc).__name__)
            return False

    ledger = MarginLedgerObservationRequest(
        repository=request.repository,
        client=request.client,
        wallet_public_id=request.identity.wallet_public_id,
        exchange="kraken",
        mode="live",
        boundary=request.boundary,
        pass_started_at=request.clock(),
        paused=False,
        pause_check=interrupted,
        credential_revision=request.identity.credential,
        retry_timeout=retry_timeout,
        retry_scope=lambda: ledger_retry_dispatch(retry_fits),
        clock=request.clock if continuation is not None else None,
    )
    with background_ledger_reads(interrupted):
        async with asyncio.timeout_at(deadline):
            receipt = await run_kraken_margin_ledger_observation(ledger)
        if interrupted() or receipt is None:
            return None
        if continuation is not None:
            return await _bounded_advance(
                _advance(request, ledger, continuation, receipt, retry_fits), receipt, deadline
            )
    return receipt


async def _bounded_advance(
    advance: Awaitable[MarginLedgerPass], first: MarginLedgerPass, deadline: float
) -> MarginLedgerPass:
    """Keep the original receipt when optional work fails within the original deadline."""
    try:
        async with asyncio.timeout_at(deadline):
            return await advance
    except (SQLAlchemyError, TimeoutError, ValueError, RuntimeError) as exc:
        logger.warning("Kraken ledger continuation refused ({})", type(exc).__name__)
        return first


async def _advance(
    request: MarginCashObservation,
    ledger: MarginLedgerObservationRequest,
    pending: PendingMarginRead,
    first: MarginLedgerPass,
    dispatch_fits: Callable[[], bool],
) -> MarginLedgerPass:
    """Offer one further window only for an otherwise stale terminal receipt."""
    completed = pending.capture.completed_at
    key = request.identity.credential
    scope = VenueLedgerNativeScope(pending.capture.scope.account_id, key.public_id, key.timestamp)
    if (
        first.evidence_status is not None
        or first.scope != scope
        or datetime.fromtimestamp(first.window_end_second, UTC) >= completed
    ):
        return first

    def can_start() -> bool:
        """Stop when an order or another private caller needs the client's turn."""
        return dispatch_fits() and not request.client.private_rest_busy()

    revalidate = ledger.retry_timeout
    assert revalidate is not None
    if not can_start() or not await revalidate():
        return first
    async with request.repository.session() as session, session.begin():
        stored = await load_margin_cash_pending(session, pending.public_id)
        if stored is None:
            return first
        account = await require_margin_cash_bound_account_snapshot(session, stored)

    async def commit(
        entries: Sequence[VenueLedgerInsertRow],
        write: VenueLedgerCursorWrite,
        last: MarginLedgerPass,
    ) -> bool:
        """Prove the provisional receipt before publishing it with the cursor."""
        async with request.repository.session() as session:
            await write_ledger_pass(session, request.repository.dialect_name, entries, write)
            proof = await load_margin_receipt_proof(
                session, write.wallet_public_id, last, settle_margin_seconds=_SETTLE_MARGIN
            )
            settled = settle_pending_margin_cash_capture(
                stored,
                proof,
                now=request.clock(),
                settle_margin_seconds=_SETTLE_MARGIN,
                account_quiet_since=account.observed_at,
            )
            if settled.settled is None:
                return False
            history = await load_margin_receipt_proof(
                session,
                write.wallet_public_id,
                last,
                settle_margin_seconds=_SETTLE_MARGIN,
                cash_since=datetime.fromtimestamp(first.window_end_second, UTC),
            )
            if not history.certified or not can_start():
                return False
            if not await _capture_still_current(session, request, pending):
                return False
            if not can_start():
                return False
            await session.commit()
            return True

    next_window = MarginLedgerContinuation(completed, account.observed_at, can_start, commit)
    return await continue_kraken_margin_ledger_observation(ledger, first, next_window) or first


def _refusal(
    request: MarginCashObservation, pending: PendingMarginRead, receipt: MarginLedgerPass | None
) -> str | None:
    """Reject stale, foreign and incomplete receipts before rebuilding their pages."""
    if receipt is None:
        return "missing_ledger_receipt"
    if receipt.evidence_status is not None:
        return receipt.evidence_status
    key = request.identity.credential
    capture = pending.capture
    if receipt.scope != VenueLedgerNativeScope(
        capture.scope.account_id, key.public_id, key.timestamp
    ):
        return "credential_scope_mismatch"
    if request.order_changed() or not (
        earliest_margin_ledger_pass(capture.completed_at)
        <= receipt.pass_started_at
        <= receipt.observed_at
        <= request.clock()
        < pending.binding.authoritative_until
    ):
        return "settlement_interrupted"
    if datetime.fromtimestamp(receipt.window_end_second, UTC) < capture.completed_at:
        return "cut_window_before_balance"
    return None


async def run_margin_cash_observation(
    request: MarginCashObservation,
) -> MarginCashObservationResult:
    """Retain one optional capture and reuse this cycle's one ledger pass.

    Args:
        request: Original account attempt, execution boundary and shared client.

    Returns:
        Evidence for the writer to verify, or the reason this attempt cannot
        support a verdict. Cancellation propagates and never causes a retry.
    """
    pending = None
    identity, mark = request.identity, request.boundary
    if mark is not None and (identity.session_id, identity.sequence_id) != (
        mark.session_id,
        mark.sequence_id,
    ):
        return MarginCashObservationResult(None, None, "boundary_mismatch")
    reason = None
    try:
        pending = await _capture(request)
        await _wait(request, pending)
    except _RefusedError as exc:
        reason = str(exc)
    except Exception as exc:
        logger.warning("Kraken cash capture failed ({})", type(exc).__name__)
        reason = "observation_failed"
    try:
        receipt = await _ledger(request, pending if reason is None else None)
        if pending is not None and reason is None:
            reason = _refusal(request, pending, receipt)
        return MarginCashObservationResult(pending, receipt, reason)
    except Exception as exc:
        logger.warning("Kraken ledger observation failed ({})", type(exc).__name__)
        return MarginCashObservationResult(pending, None, reason or "observation_failed")
