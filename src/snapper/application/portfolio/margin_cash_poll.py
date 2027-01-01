"""Run one Kraken Spot cash evaluation in the executor that observed the account.

No other reconciliation task owns this poll. The account snapshot is already
committed when this starts. All waits and public metadata reads happen outside
wallet transactions. A skipped cycle never promotes an abandoned candidate.
"""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from functools import partial

from loguru import logger
from sqlalchemy import select

from snapper.application.portfolio.kraken_margin_ledger import LedgerBoundaryMark
from snapper.application.portfolio.kraken_margin_ledger import earliest_margin_ledger_pass
from snapper.application.portfolio.margin_cash_cycle import MarginCashCycle
from snapper.application.portfolio.margin_cash_cycle import MarginCashMethod
from snapper.application.portfolio.margin_cash_cycle import MarginCashWatch
from snapper.application.portfolio.margin_cash_cycle import current_margin_cash_method
from snapper.application.portfolio.margin_cash_cycle import margin_cash_key_current
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import PreservedMarginCashVerdict
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.application.portfolio.margin_cash_market import margin_cash_asset_catalog
from snapper.application.portfolio.margin_cash_observation import MarginCashObservation
from snapper.application.portfolio.margin_cash_observation import MarginCashObservationResult
from snapper.application.portfolio.margin_cash_observation import run_margin_cash_observation
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_refusal_reasons import PUBLIC_MARGIN_CASH_REASONS
from snapper.application.portfolio.margin_cash_trade_group_capture import (
    capture_spot_trade_group_evidence,
)
from snapper.application.portfolio.reconciliation_dispatch import SpotReplayBoundaryCapture
from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.models import VenueAccountState
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.repository_types import VenueAccountAttemptRow

_SETTLE_SLEEP_MARGIN_S = 0.05
_SETTLE_TIMEOUT_S = 20
_TRANSIENT_REASONS = frozenset(
    {
        "account_identity_unavailable",
        "balances_unavailable",
        "cash_write_timed_out",
        "cut_window_before_balance",
        "ledger_backlog",
        "missing_ledger_receipt",
        "observation_failed",
        "open_orders_unavailable",
        "positions_unavailable",
        "settlement_interrupted",
        "time_limit_reached",
        "trade_balance_unavailable",
        "watermark_unavailable",
    }
)
_DIAGNOSTIC_REASONS = PUBLIC_MARGIN_CASH_REASONS.union(
    _TRANSIENT_REASONS, {"account_reads_paused", "credential_scope_mismatch"}
)


def _now() -> datetime:
    """Sample the clock at each operation, including after the settlement wait."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class MarginCashRefresh:
    """Revalidate the original executor scope before starting a new observation."""

    repository: SQLAlchemyRepository
    watch: MarginCashWatch
    method: MarginCashMethod
    state_id: int

    async def _state_current(self, wallet: str) -> bool:
        """Require the originating poll to remain the sole active Kraken Spot state."""
        query = (
            select(VenueAccountState.id)
            .where(
                VenueAccountState.wallet_public_id == wallet,
                VenueAccountState.exchange == "kraken",
                VenueAccountState.mode == "live",
                where_current_revision(VenueAccountState.known_to),
            )
            .limit(2)
        )
        async with self.repository.session() as session:
            return tuple(await session.scalars(query)) == (self.state_id,)

    async def allowed(self) -> bool:
        """Check the method, active key, ledger permission and poll after the pause.

        Returns:
            Whether the original scope is still quiet and eligible.
        """
        key = self.watch.credential
        if key is None or self.watch.order_changed():
            return False
        wallet = key.wallet_public_id
        async with asyncio.timeout(2):
            cursor = await self.repository.get_venue_ledger_cursor(wallet, "kraken", "live")
            return (
                (cursor is None or cursor.evidence_status != "ledger_permission_missing")
                and await current_margin_cash_method(self.repository, wallet) == self.method
                and await margin_cash_key_current(self.repository, key)
                and await self._state_current(wallet)
                and not self.watch.order_changed()
            )


@dataclass(frozen=True, slots=True)
class MarginCashPublication:
    """Tell the executor which post-commit events are due for this margin poll."""

    changed: bool
    evaluation: PortfolioReconciliationEvaluationRow | None = None
    refresh: MarginCashRefresh | None = None


@dataclass(slots=True)
class _ReservationBlockCapture:
    """Hold the reservation refusal until the fallback accepts the poll."""

    blockers: frozenset[str] = frozenset()

    def remember(self, blockers: frozenset[str]) -> None:
        """Record the blockers without notifying the executor yet."""
        self.blockers = blockers


def _boundary(
    identity: MarginCaptureIdentity, boundary: SpotReplayBoundaryCapture | None
) -> LedgerBoundaryMark | None:
    """Only a quiescent boundary from the exact same poll may start a proof."""
    if boundary is None or not boundary.watermark_unchanged:
        return None
    if (
        boundary.wallet_public_id,
        boundary.exchange,
        boundary.mode,
        boundary.session_id,
        boundary.sequence_id,
    ) != (identity.wallet_public_id, "kraken", "live", identity.session_id, identity.sequence_id):
        return None
    return LedgerBoundaryMark(
        as_of=boundary.as_of,
        source_watermark=boundary.source_watermark,
        session_id=boundary.session_id,
        sequence_id=boundary.sequence_id,
    )


async def _prepare_ledger(cycle: MarginCashCycle, mark: LedgerBoundaryMark | None) -> bool:
    """Allow a cold cursor to start even if the cash capture failed immediately."""
    identity = cycle.identity
    if mark is not None:
        delay = (earliest_margin_ledger_pass(mark.as_of) - cycle.clock()).total_seconds()
        if delay > 0:
            cursor = await cycle.repository.get_venue_ledger_cursor(
                identity.wallet_public_id, "kraken", "live"
            )
            if cursor is None:
                await asyncio.sleep(min(delay, 61.0) + _SETTLE_SLEEP_MARGIN_S)
    return await margin_cash_key_current(cycle.repository, identity.credential)


async def _observe(
    cycle: MarginCashCycle, watch: MarginCashWatch, boundary: SpotReplayBoundaryCapture | None
) -> MarginCashObservationResult:
    """Pair the optional capture with one independently guarded ingestion pass."""
    mark = _boundary(cycle.identity, boundary)
    request = MarginCashObservation(
        repository=cycle.repository,
        client=watch.client,
        identity=cycle.identity,
        boundary=mark,
        order_changed=watch.order_changed,
        new_ledger_guard=watch.new_ledger_guard,
        append=cycle.append,
        clock=cycle.clock,
        sleep=asyncio.sleep,
        prepare_ledger=lambda: _prepare_ledger(cycle, mark),
        on_reservation_blocked=watch.on_reservation_blocked,
    )
    return await run_margin_cash_observation(request)


async def _settle(
    cycle: MarginCashCycle, watch: MarginCashWatch, result: MarginCashObservationResult
) -> MarginCashProcessingResult:
    """Submit only the current uninterrupted capture and its exact settled receipt."""
    if result.reason is not None:
        return MarginCashProcessingResult("incomplete", result.reason)
    if watch.order_changed():
        return MarginCashProcessingResult("incomplete", "order_interrupted_capture")
    pending = result.pending
    if pending is None or result.receipt is None or not cycle.owns(pending):
        return MarginCashProcessingResult("incomplete", "capture_superseded")
    async with asyncio.timeout(_SETTLE_TIMEOUT_S):
        catalog = await asyncio.to_thread(margin_cash_asset_catalog, watch.client)
        if watch.order_changed():
            return MarginCashProcessingResult("incomplete", "order_interrupted_capture")
        session, sequence = watch.next_evaluation()
        process = partial(
            process_margin_cash_receipt,
            cycle.repository,
            cycle.identity.wallet_public_id,
            result.receipt,
            pending_capture_public_id=pending.public_id,
            evaluation_session_id=session,
            evaluation_sequence_id=sequence,
            asset_catalog=catalog,
            order_interrupted=watch.order_changed,
        )
        outcome = await process(evaluated_at=cycle.clock())
    gap = outcome.trade_group_gap
    if gap is None:
        return outcome

    def can_continue() -> bool:
        """Stop the private proof if the exact account cut loses authority."""
        return (
            not watch.order_changed()
            and cycle.owns(pending)
            and cycle.clock() < pending.binding.authoritative_until
        )

    captured = await capture_spot_trade_group_evidence(
        cycle.repository, watch.client, gap, can_continue
    )
    if not captured or not can_continue():
        return outcome
    async with asyncio.timeout(_SETTLE_TIMEOUT_S):
        return await process(evaluated_at=cycle.clock())


async def _run_cycle(
    cycle: MarginCashCycle, watch: MarginCashWatch, boundary: SpotReplayBoundaryCapture | None
) -> MarginCashProcessingResult:
    """Disarm the original candidate on all exits, including observer cancellation."""
    reason = "capture_superseded"
    try:
        observation = await _observe(cycle, watch, boundary)
        outcome = await _settle(cycle, watch, observation)
        reason = outcome.reason or reason
        return outcome
    finally:
        await cycle.finish(reason)


async def _fallback(
    repository: SQLAlchemyRepository,
    request: MarginCashFallback,
    *,
    on_accepted: Callable[[], None] | None = None,
    refresh: MarginCashRefresh | None = None,
) -> MarginCashPublication:
    """Keep the original poll identity for an evidence-free incomplete result."""
    safe = request.reason if request.reason in _DIAGNOSTIC_REASONS else "unknown"
    try:
        result = await record_margin_cash_fallback(repository, request, _now())
    except TimeoutError:
        if refresh is None:
            raise
        logger.warning("Kraken cash fallback timed out ({})", safe)
        return MarginCashPublication(False, refresh=refresh)
    if result is None:
        return MarginCashPublication(False)
    if on_accepted is not None:
        on_accepted()
    if isinstance(result, PreservedMarginCashVerdict):
        logger.info("Kraken cash fallback not published ({})", safe)
        return MarginCashPublication(False, refresh=refresh)
    return MarginCashPublication(True, result, refresh)


def _transient_miss(reason: str, attempt: VenueAccountAttemptRow) -> bool:
    """Distinguish a failed component read from a busy or unverified account."""
    return reason in _TRANSIENT_REASONS or (
        reason == "capture_unavailable"
        and "error" in (attempt["balance_status"], attempt["position_status"])
    )


async def run_margin_cash_poll(
    repository: SQLAlchemyRepository,
    watch: MarginCashWatch,
    attempt: VenueAccountAttemptRow,
    state_id: int,
    boundary: SpotReplayBoundaryCapture | None,
) -> MarginCashPublication | None:
    """Own the reconciliation slot only for a configured live Kraken cash observation.

    Args:
        repository: The same repository that just recorded the snapshot.
        watch: Original executor, credential and pre-balance order guard.
        attempt: The actual ordinary account poll, including failed components.
        state_id: Physical ID of its committed state.
        boundary: Local execution boundary around that exact poll.

    Returns:
        None for another method, otherwise the publication events to schedule.
    """
    if (attempt["exchange"], attempt["mode"]) != ("kraken", "live"):
        return None
    wallet = attempt["wallet_public_id"]
    method = await current_margin_cash_method(repository, wallet)
    if method is None:
        return None
    fallback = MarginCashFallback(
        wallet_public_id=wallet,
        state_id=state_id,
        session_id=attempt["session_id"],
        sequence_id=attempt["sequence_id"],
        method_config_public_id=method.public_id,
        method_config_revision_id=method.revision_id,
        reason="capture_unavailable",
    )
    if watch.credential is None or watch.credential.wallet_public_id != wallet:
        return await _fallback(repository, fallback)
    identity = MarginCaptureIdentity(
        wallet, state_id, attempt["session_id"], attempt["sequence_id"], watch.credential
    )
    cycle = MarginCashCycle(repository, identity, method, attempt["bus_time"], _now)
    reservation_block = _ReservationBlockCapture()
    observed_watch = replace(watch, on_reservation_blocked=reservation_block.remember)
    outcome = await _run_cycle(cycle, observed_watch, boundary)
    if outcome.replayed:
        return MarginCashPublication(False)
    if outcome.reconciliation_state_id is not None:
        return MarginCashPublication(True, outcome.evaluation)
    reason = outcome.reason or "awaiting_closing_capture"
    blockers = reservation_block.blockers
    notify_accepted = (
        None
        if not blockers or watch.on_reservation_blocked is None
        else partial(watch.on_reservation_blocked, blockers)
    )
    refresh = None
    if not blockers and _transient_miss(reason, attempt):
        refresh = MarginCashRefresh(repository, watch, method, state_id)
    return await _fallback(
        repository,
        replace(fallback, reason=reason),
        on_accepted=notify_accepted,
        refresh=refresh,
    )
