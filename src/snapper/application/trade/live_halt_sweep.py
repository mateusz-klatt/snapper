"""Resumable cancel sweep of the live halt latch, and the stop that runs it.

The latch commits first and alone. The sweep then runs in its own
transaction, finds every working live order from before the stop, and inserts
one idempotent cancel command per order. A sweep that fails leaves the latch
set, and the next one continues from the durable rows.

:class:`LiveHaltSweeper` repeats the sweep in the trader for as long as the
latch is set. That covers an order that was still in flight, a command the
reconciler revived, a cancel the venue refused, and a stop written by a
process that never swept. It never flattens a position.
"""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from typing import Final
from typing import Literal
from uuid import uuid7

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.trade.cancel_target import CancelHydrationStamp
from snapper.application.trade.cancel_target import resolve_and_hydrate_awaiting_target_cancel
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_halt_keep import HaltOrderDecision
from snapper.application.trade.live_halt_keep import KeepEpisodeContext
from snapper.application.trade.live_halt_keep import decide_working_orders
from snapper.application.trade.live_halt_keep import record_order_decisions
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.application.trade.live_loss_watch import watch_live_loss
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import live_halt_cancel_attempt
from snapper.core.live_halt_risk import live_halt_cancel_key
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.futures_keeper_halt_store import UnsettledKeeperOpening
from snapper.data.futures_keeper_halt_store import has_live_pre_send_manual_opens
from snapper.data.futures_keeper_halt_store import refuse_live_pre_send_manual_opens
from snapper.data.futures_keeper_halt_store import unsettled_live_keeper_openings
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import StoredOrderDecision
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.live_halt_store import working_live_orders
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker

SWEEP_INTERVAL_SECONDS: Final[float] = 5.0
"""Seconds between background sweeps while the trader runs."""

BACKGROUND_RETRY_DELAY: Final[timedelta] = timedelta(seconds=30)
"""Pause before the background sweep retries a refused cancel.

An explicit stop retries at once.
"""

_STOP_DETAILS_TIMEOUT_SECONDS: Final[float] = 5.0
"""Time budget of each detail read after an explicit stop.

The stop is committed by then and nothing waits for these reads but its answer.
"""

_KEEPER_HALT_TIMEOUT_SECONDS: Final[float] = 2.0
"""Time budget of optional phase-two keeper halt reads and refusals."""

_STOP_PROTECTION_HOOK: ContextVar[Callable[[LiveHaltState], Awaitable[HaltProtection]] | None] = (
    ContextVar("_STOP_PROTECTION_HOOK", default=None)
)

_SWEEPER: Final[LiveHaltActor] = LiveHaltActor("system", "live halt sweeper", "system")

CancelOutcome = Literal["requested", "pending", "failed", "unrequested"]
"""Per-order sweep state.

``requested``: this sweep inserted a cancel command. ``pending``: a cancel for
this episode is in flight or its outcome is not known yet. ``failed``: the last
cancel ended while the order still works, so a retry is due. ``unrequested``:
no cancel exists yet, because no sweep has reached the order.
"""


@dataclass(frozen=True, slots=True)
class LiveHaltCancelResult:
    """Sweep state of one working live order.

    Attributes:
        target_command_public_id: Order command being cancelled.
        client_order_id: Venue client id of that order.
        exchange: Venue of that order.
        instrument: Native venue symbol of that order.
        target_status: Durable status of that order.
        cancel_command_public_id: Latest cancel command for it in this episode.
        cancel_status: Durable status of that cancel command.
        cancel_error: Last error recorded for that cancel.
        attempt: Attempt number of that cancel command, or zero.
        outcome: Sweep state of the order.
    """

    target_command_public_id: str
    client_order_id: str
    exchange: str
    instrument: str
    target_status: str
    cancel_command_public_id: str | None
    cancel_status: str | None
    cancel_error: str | None
    attempt: int
    outcome: CancelOutcome


@dataclass(frozen=True, slots=True)
class LiveHaltSweepReport:
    """Result of a stop, sweep or status read.

    Attributes:
        state: Latch state after the operation.
        already_latched: Whether the latch was already set before this call.
        results: One entry per working live order the sweep must cancel.
        sweep_error: Failure class of a sweep that did not finish, if any.
            The latch is committed regardless, and the sweep repeats.
        protection: Confirmed protective cancels and projected open positions.
    """

    state: LiveHaltState
    already_latched: bool
    results: tuple[LiveHaltCancelResult, ...]
    sweep_error: str | None = None
    protection: HaltProtection = HaltProtection()

    @property
    def failed(self) -> tuple[LiveHaltCancelResult, ...]:
        """Return the orders whose cancel was refused or never written.

        A cancel that is still in flight is not a failure.

        Returns:
            Results that need another sweep.
        """
        return tuple(r for r in self.results if r.outcome in ("failed", "unrequested"))


async def stop_live_trading(
    repository: Repository, reason: str, actor: LiveHaltActor
) -> LiveHaltSweepReport:
    """Commit the latch and its audit, then sweep working live orders.

    Owns every session it uses. The latch is committed before the sweep
    starts, so a sweep failure is reported and never undoes the stop. The
    details are read last, when the sweep has released the writer lock. If
    that fails, the result of the sweep stays.

    Args:
        repository: Repository for the configured database.
        reason: Why live trading stops, at most 256 characters.
        actor: Who stops it.

    Returns:
        The committed latch state and the sweep result of every working order.
    """
    latch = await commit_live_halt_write(
        repository, partial(latch_live_halt, reason=reason, actor=actor)
    )
    hook_ran = False

    async def capture_protection(state: LiveHaltState) -> HaltProtection:
        """Read stop protection details once ordinary cancels commit and before keeper scans."""
        nonlocal hook_ran
        hook_ran = True
        return await _protection_after_sweep(repository, state)

    token = _STOP_PROTECTION_HOOK.set(capture_protection)
    try:
        report = await sweep_live_halt(repository, actor)
    except Exception as exc:
        logger.critical("Live halt sweep failed; the latch stays set: {}", type(exc).__name__)
        return LiveHaltSweepReport(
            state=latch.state,
            already_latched=latch.already_latched,
            results=(),
            sweep_error=type(exc).__name__,
        )
    finally:
        _STOP_PROTECTION_HOOK.reset(token)
    protection = report.protection
    if not hook_ran:
        protection = await _protection_after_sweep(repository, report.state)
    return replace(
        report,
        already_latched=latch.already_latched,
        protection=protection,
    )


async def _protection_after_sweep(repository: Repository, state: LiveHaltState) -> HaltProtection:
    """Look up the details for the answer to an explicit stop, whatever goes wrong."""
    if not state.latched:
        return HaltProtection()
    try:
        async with repository.session() as session:
            return await read_halt_protection(
                session, *_episode(state), detail_timeout_seconds=_STOP_DETAILS_TIMEOUT_SECONDS
            )
    except Exception as exc:
        logger.warning("Live halt details unavailable after the stop: {}", type(exc).__name__)
        return IncompleteHaltProtection()


async def sweep_live_halt(
    repository: Repository, actor: LiveHaltActor, *, retry_after: timedelta = timedelta(0)
) -> LiveHaltSweepReport:
    """Decide keep/wait/cancel before locking, then insert missing cancels and commit.

    Safe to repeat and to run from several processes: keep/wait/cancel reads
    run in an isolated bounded session before the writer lock is taken,
    changed decisions and cancels commit under the writer lock, and an order
    with a cancel in flight is never kept again.

    Args:
        repository: Repository for the configured database.
        actor: Who runs the sweep.
        retry_after: Minimum age of a refused cancel before it is retried.

    Returns:
        The latch state and one result per working order slated for cancel,
        without the protection details. Results are empty when the latch is not set.
    """
    ordinary = await _sweep_ordinary_live_halt(repository, actor, retry_after=retry_after)
    if not ordinary.state.latched:
        return ordinary
    hook = _STOP_PROTECTION_HOOK.get()
    protection = await hook(ordinary.state) if hook is not None else ordinary.protection
    keeper_results, keeper_error = await _safe_sweep_live_keeper(repository, actor)
    return replace(
        ordinary,
        results=(*ordinary.results, *keeper_results),
        protection=protection,
        sweep_error=keeper_error,
    )


async def _sweep_ordinary_live_halt(
    repository: Repository, actor: LiveHaltActor, *, retry_after: timedelta = timedelta(0)
) -> LiveHaltSweepReport:
    """Commit ordinary working-order keep/wait/cancel decisions and cancels first."""
    pre_state, decisions = await _decide_before_lock(repository)
    if not pre_state.latched:
        return LiveHaltSweepReport(state=pre_state, already_latched=False, results=())
    pre_episode_id, _ = _episode(pre_state)
    async with repository.session() as session:
        await reserve_live_halt_write(session)
        state = await read_live_halt(session)
        if not state.latched:
            return LiveHaltSweepReport(state=state, already_latched=False, results=())
        write = HaltWrite(actor, datetime.now(UTC), SequenceTracker())
        episode_id, _ = _episode(state)
        orders = await _episode_orders(session, state)
        locked_previous = await latest_order_decisions(session, episode_id)
        if episode_id != pre_episode_id:
            decisions = {}
        effective = _reconcile_decisions_under_lock(orders, decisions, locked_previous, write.now)
        changed = record_order_decisions(session, episode_id, effective, locked_previous, write)
        sweep = _Sweep(session, episode_id, write, retry_after)
        results = [
            await sweep.cancel(order)
            for order in orders
            if effective[order.target.public_id].decision == "cancel"
        ]
        acted = any(r.outcome in ("requested", "unrequested") for r in results)
        if acted:
            audit_live_halt(
                session,
                "live-halt-sweep",
                _sweep_document(state, results),
                write,
            )
        if changed or acted:
            await session.commit()
    return LiveHaltSweepReport(
        state=state,
        already_latched=True,
        results=tuple(results),
    )


async def _safe_sweep_live_keeper(
    repository: Repository,
    actor: LiveHaltActor,
) -> tuple[tuple[LiveHaltCancelResult, ...], str | None]:
    """Run bounded phase-two keeper halt work without discarding committed ordinary cancels."""
    try:
        async with asyncio.timeout(_KEEPER_HALT_TIMEOUT_SECONDS):
            return await _sweep_live_keeper(repository, actor), None
    except Exception as exc:
        logger.critical(
            "Live halt keeper sweep failed; ordinary cancels remain committed: {}",
            type(exc).__name__,
        )
        return (), type(exc).__name__


async def _sweep_live_keeper(
    repository: Repository,
    actor: LiveHaltActor,
) -> tuple[LiveHaltCancelResult, ...]:
    """Refuse pre-send manual opens and collect unsettled keeper openings in a separate tx.

    Runs after ordinary stop cancels have already committed so a keeper lookup timeout
    or database error can never roll back ordinary order cancels.
    """
    async with repository.session() as session:
        await reserve_live_halt_write(session)
        state = await read_live_halt(session)
        if not state.latched:
            return ()
        write = HaltWrite(actor, datetime.now(UTC), SequenceTracker())
        refused_manual = await refuse_live_pre_send_manual_opens(session, now=write.now)
        keeper_results = tuple(
            _keeper_opening_result(opening)
            for opening in await unsettled_live_keeper_openings(session)
        )
        refused_ids = [row.public_id for row in refused_manual]
        if refused_ids:
            audit_live_halt(
                session,
                "live-halt-sweep",
                _sweep_document(state, (), refused_manual_ids=refused_ids),
                write,
            )
            await session.commit()
        return keeper_results


async def _decide_before_lock(
    repository: Repository,
) -> tuple[LiveHaltState, dict[str, HaltOrderDecision]]:
    """Read the latch and evaluate working orders before acquiring the writer lock."""
    async with repository.session() as session:
        state = await read_live_halt(session)
        if not state.latched:
            return state, {}
        episode_id, _ = _episode(state)
        targets = tuple(await working_live_orders(session, episode_id))
        cancelled_ids = frozenset(
            cancel.supersedes_command_id
            for cancel in await latch_cancel_commands(session, episode_id)
            if cancel.supersedes_command_id
        )
        previous = await latest_order_decisions(session, episode_id)
    decisions = await decide_working_orders(
        repository,
        targets,
        KeepEpisodeContext(
            episode_id=episode_id,
            cancelled_target_ids=cancelled_ids,
            previous_decisions=previous,
            now=datetime.now(UTC),
        ),
    )
    return state, decisions


def _freed_cash_budget_groups(
    orders: Sequence[_EpisodeOrder],
    pre_decisions: Mapping[str, HaltOrderDecision],
    locked_previous: Mapping[str, StoredOrderDecision],
) -> set[tuple[str, str]]:
    """Identify cash-sell budget groups whose pre-lock consumers ended or cancelled."""
    orders_by_id = {order.target.public_id: order for order in orders}
    freed: set[tuple[str, str]] = set()
    for target_id, pre in pre_decisions.items():
        if pre.wallet_public_id is None or (
            pre.decision != "wait" and pre.reason != "cash_sell_covered"
        ):
            continue
        locked = orders_by_id.get(target_id)
        prior = locked_previous.get(target_id)
        if (
            locked is None
            or locked.cancel is not None
            or (prior is not None and prior.decision == "cancel")
        ):
            freed.add((pre.wallet_public_id, native_base_asset(pre.instrument)))
    return freed


def _stale_exceeds_position(chosen: HaltOrderDecision, freed_groups: set[tuple[str, str]]) -> bool:
    """Return whether an ``exceeds_position`` cancel lost a sibling budget consumer."""
    return (
        chosen.decision == "cancel"
        and chosen.reason == "exceeds_position"
        and chosen.wallet_public_id is not None
        and (chosen.wallet_public_id, native_base_asset(chosen.instrument)) in freed_groups
    )


def _reconcile_decisions_under_lock(
    orders: Sequence[_EpisodeOrder],
    pre_decisions: dict[str, HaltOrderDecision],
    locked_previous: dict[str, StoredOrderDecision],
    now: datetime,
) -> dict[str, HaltOrderDecision]:
    """Bind pre-lock decisions to locked orders without cancelling on stale cash budgets."""
    freed_groups = _freed_cash_budget_groups(orders, pre_decisions, locked_previous)
    effective: dict[str, HaltOrderDecision] = {}
    for order in orders:
        target = order.target
        prior = locked_previous.get(target.public_id)
        if order.cancel is not None:
            effective[target.public_id] = HaltOrderDecision(
                target_command_public_id=target.public_id,
                client_order_id=target.client_order_id,
                exchange=target.exchange,
                instrument=target.instrument,
                wallet_public_id=target.wallet_public_id,
                decision="cancel",
                reason="already_cancelled",
            )
            continue
        if prior is not None and prior.decision == "cancel":
            effective[target.public_id] = HaltOrderDecision(
                target_command_public_id=target.public_id,
                client_order_id=target.client_order_id,
                exchange=target.exchange,
                instrument=target.instrument,
                wallet_public_id=target.wallet_public_id,
                decision="cancel",
                reason=prior.reason,
            )
            continue
        chosen = pre_decisions.get(target.public_id)
        if chosen is not None and not _stale_exceeds_position(chosen, freed_groups):
            effective[target.public_id] = chosen
        else:
            wait_since = (
                prior.wait_since
                if prior is not None and prior.decision == "wait" and prior.wait_since is not None
                else now
            )
            effective[target.public_id] = HaltOrderDecision(
                target_command_public_id=target.public_id,
                client_order_id=target.client_order_id,
                exchange=target.exchange,
                instrument=target.instrument,
                wallet_public_id=target.wallet_public_id,
                decision="wait",
                reason="pending_evaluation",
                wait_since=wait_since,
            )
    return effective


async def live_halt_status(session: AsyncSession) -> LiveHaltSweepReport:
    """Read the latch and the sweep state of every order the stop must cancel.

    Orders with a persisted ``keep`` or ``wait`` decision and no requested
    cancel are excluded from cancel results. Ordinary cancel and protection
    reads always finish before bounded keeper opening lookups run.

    Args:
        session: Caller-owned session.

    Returns:
        The current state. Results are empty when the latch is not set.
    """
    report = await _ordinary_cancel_status(session)
    if not report.state.latched:
        return report
    protection = await read_halt_protection(session, *_episode(report.state))
    keeper = await _safe_unsettled_keeper_results(session)
    return replace(report, results=(*report.results, *keeper), protection=protection)


async def _safe_unsettled_keeper_results(
    session: AsyncSession,
) -> tuple[LiveHaltCancelResult, ...]:
    """Read unsettled live keeper openings inside a bounded savepoint so failures stay isolated."""
    try:
        async with asyncio.timeout(_KEEPER_HALT_TIMEOUT_SECONDS), session.begin_nested():
            openings = await unsettled_live_keeper_openings(session)
    except Exception as exc:
        logger.warning(
            "Live halt keeper opening status read failed; continuing ordinary halt flow: {}",
            type(exc).__name__,
        )
        return ()
    return tuple(_keeper_opening_result(opening) for opening in openings)


async def _ordinary_cancel_status(session: AsyncSession) -> LiveHaltSweepReport:
    """Read the latch and ordinary cancels only, never blocking on keeper tables."""
    state = await read_live_halt(session)
    if not state.latched:
        return LiveHaltSweepReport(state=state, already_latched=False, results=())
    episode_id, _ = _episode(state)
    decisions = await latest_order_decisions(session, episode_id)
    ordinary = tuple(
        order.result()
        for order in await _episode_orders(session, state)
        if order.cancel is not None
        or decisions.get(order.target.public_id) is None
        or decisions[order.target.public_id].decision == "cancel"
    )
    return LiveHaltSweepReport(state=state, already_latched=True, results=ordinary)


def _keeper_opening_result(opening: UnsettledKeeperOpening) -> LiveHaltCancelResult:
    """Project an unsettled live futures keeper opening as a pending halt target."""
    return LiveHaltCancelResult(
        target_command_public_id=opening.request_public_id or opening.client_order_id,
        client_order_id=opening.client_order_id,
        exchange=ExchangeEnum.KRAKEN_FUTURES.value,
        instrument=opening.instrument,
        target_status=opening.request_status or "sent",
        cancel_command_public_id=None,
        cancel_status=None,
        cancel_error=None,
        attempt=0,
        outcome="pending",
    )


def _episode(state: LiveHaltState) -> tuple[str, datetime]:
    """Return the identity and start of the latched episode."""
    if state.episode_id is None or state.latched_at is None:
        raise LiveHaltStateError("Latched version lacks its episode identity")
    return state.episode_id, state.latched_at


@dataclass(frozen=True, slots=True)
class _EpisodeOrder:
    """One working pre-stop order and its latest cancel in this episode."""

    target: TradeCommand
    cancel: TradeCommand | None

    @property
    def attempt(self) -> int:
        """Return the attempt number of the latest cancel, or zero."""
        key = None if self.cancel is None else self.cancel.idempotency_key
        return live_halt_cancel_attempt(key) or 0

    def result(
        self, outcome: CancelOutcome | None = None, error: str | None = None
    ) -> LiveHaltCancelResult:
        """Project the order and its latest cancel.

        Args:
            outcome: Outcome of this operation, or None to classify the cancel.
            error: Failure of this operation, or None to use the cancel's own.
        """
        cancel = self.cancel
        if outcome is None:
            if cancel is None:
                outcome = "unrequested"
            else:
                outcome = "failed" if cancel.status in TERMINAL_COMMAND_STATUSES else "pending"
        return LiveHaltCancelResult(
            target_command_public_id=self.target.public_id,
            client_order_id=self.target.client_order_id,
            exchange=self.target.exchange,
            instrument=self.target.instrument,
            target_status=self.target.status,
            cancel_command_public_id=None if cancel is None else cancel.public_id,
            cancel_status=None if cancel is None else cancel.status,
            cancel_error=error or (None if cancel is None else cancel.last_error),
            attempt=self.attempt,
            outcome=outcome,
        )


async def _episode_orders(session: AsyncSession, state: LiveHaltState) -> list[_EpisodeOrder]:
    """Pair every working pre-stop order with its latest cancel in this episode."""
    episode_id, _ = _episode(state)
    targets = await working_live_orders(session, episode_id)
    latest: dict[str | None, _EpisodeOrder] = {}
    by_target = {target.public_id: target for target in targets}
    for cancel in await latch_cancel_commands(session, episode_id):
        target = by_target.get(cancel.supersedes_command_id or "")
        if target is None:
            continue
        candidate = _EpisodeOrder(target, cancel)
        known = latest.get(target.public_id)
        if known is None or candidate.attempt > known.attempt:
            latest[target.public_id] = candidate
    return [latest.get(t.public_id) or _EpisodeOrder(t, None) for t in targets]


@dataclass(frozen=True, slots=True)
class _Sweep:
    """One sweep transaction over the orders of a latched episode."""

    session: AsyncSession
    episode_id: str
    write: HaltWrite
    retry_after: timedelta

    async def cancel(self, order: _EpisodeOrder) -> LiveHaltCancelResult:
        """Insert the next cancel attempt for one order unless one is in flight.

        Each insert has its own savepoint, so one refused row never discards
        the cancels of the other orders.

        Args:
            order: Working order and its latest cancel.

        Returns:
            The order's state after this sweep.
        """
        previous = order.cancel
        if previous is not None and (
            previous.status not in TERMINAL_COMMAND_STATUSES
            or self.write.now - previous.timestamp < self.retry_after
        ):
            return order.result()
        command = self._command(order.target, order.attempt + 1)
        try:
            async with self.session.begin_nested():
                self.session.add(command)
        except Exception as exc:
            logger.critical(
                "Live halt could not request a cancel for {}: {}",
                order.target.client_order_id,
                type(exc).__name__,
            )
            return order.result("unrequested", type(exc).__name__)
        return _EpisodeOrder(order.target, command).result("requested")

    def _command(self, target: TradeCommand, attempt: int) -> TradeCommand:
        """Build the venue cancel for one working order.

        The cancel targets the original client id and carries the venue id
        when it is known. Otherwise it waits in ``awaiting_target`` until the
        venue id is. It is a system action, so it carries no user and no caps.
        """
        tracker = self.write.tracker
        return TradeCommand(
            public_id=str(uuid7()),
            command_type="cancel",
            shard_key=target.shard_key,
            exchange=target.exchange,
            instrument=target.instrument,
            mode=target.mode,
            strategy_id=target.strategy_id,
            client_order_id=target.client_order_id,
            venue_client_id=target.venue_client_id,
            side=target.side,
            order_type=target.order_type,
            quantity=target.quantity,
            price=None,
            reduce_only=False,
            status=(
                TradeCommandStatusEnum.CREATED.value
                if target.exchange_order_id
                else TradeCommandStatusEnum.AWAITING_TARGET.value
            ),
            created_at=self.write.now,
            correlation_id=self.episode_id,
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence("live_halt.cancel"),
            timestamp=self.write.now,
            idempotency_key=live_halt_cancel_key(self.episode_id, target.public_id, attempt),
            supersedes_command_id=target.public_id,
            exchange_order_id=target.exchange_order_id,
            wallet_public_id=target.wallet_public_id,
            operator_public_id=target.operator_public_id,
            user_public_id=None,
            source_surface="system",
        )


def _sweep_document(
    state: LiveHaltState,
    results: Sequence[LiveHaltCancelResult],
    *,
    refused_manual_ids: Sequence[str] = (),
) -> JsonObject:
    """Encode the orders this sweep acted on for the audit row."""
    acted = [r for r in results if r.outcome in ("requested", "unrequested")]
    cancels: list[JsonValue] = [
        {
            "target_command_public_id": r.target_command_public_id,
            "client_order_id": r.client_order_id,
            "exchange": r.exchange,
            "cancel_command_public_id": r.cancel_command_public_id,
            "cancel_error": r.cancel_error,
            "attempt": r.attempt,
            "outcome": r.outcome,
        }
        for r in acted
    ]
    failures = sum(r.outcome == "unrequested" for r in acted)
    document: JsonObject = {
        "episode_id": state.episode_id,
        "error": f"{failures} cancels could not be written" if failures else None,
        "cancels": cancels,
    }
    if refused_manual_ids:
        document["refused_manual_keeper_requests"] = list(refused_manual_ids)
    return document


class LiveHaltSweeper:
    """Background sweep that runs in the trader for as long as the latch is set."""

    def __init__(
        self, repository: SQLAlchemyRepository, interval_seconds: float = SWEEP_INTERVAL_SECONDS
    ) -> None:
        """Bind the sweeper to its repository.

        Args:
            repository: Repository for the configured database.
            interval_seconds: Seconds between cycles.
        """
        self._repository = repository
        self._interval = interval_seconds
        self._tracker = SequenceTracker()

    async def run(self) -> None:
        """Sweep every interval until cancelled. A failed cycle is retried."""
        while True:
            try:
                await self.run_once()
            except Exception as exc:
                logger.error("Live halt sweep cycle failed, will retry: {}", type(exc).__name__)
            await watch_live_loss(self._repository)
            await asyncio.sleep(self._interval)

    async def run_once(self) -> None:
        """Recheck kept/waiting orders and request missing cancels, then advance held ones.

        Ordinary stop recovery and held-cancel hydration always run ahead of bounded
        keeper halt work so a stalled keeper lookup never delays ordinary stop cancels.
        """
        async with self._repository.session() as session:
            report = await _ordinary_cancel_status(session)
            has_working = (
                bool(await working_live_orders(session, report.state.episode_id))
                if report.state.latched and report.state.episode_id is not None
                else False
            )
        if report.failed or has_working:
            await _sweep_ordinary_live_halt(
                self._repository, _SWEEPER, retry_after=BACKGROUND_RETRY_DELAY
            )
        if report.state.episode_id is not None:
            await self._advance_held_cancels(report.state.episode_id)
        if report.state.latched:
            await self._sweep_keeper_phase()

    async def _sweep_keeper_phase(self) -> None:
        """Run bounded pre-send manual-open refusal after ordinary stop recovery finishes."""
        has_pre_send_keeper = False
        try:
            async with (
                asyncio.timeout(_KEEPER_HALT_TIMEOUT_SECONDS),
                self._repository.session() as keeper_session,
            ):
                has_pre_send_keeper = await has_live_pre_send_manual_opens(keeper_session)
        except Exception as exc:
            logger.warning(
                "Live halt keeper pre-send check failed; continuing ordinary sweep: {}",
                type(exc).__name__,
            )
        if has_pre_send_keeper:
            await _safe_sweep_live_keeper(self._repository, _SWEEPER)

    async def _advance_held_cancels(self, episode_id: str) -> None:
        """Dispatch held cancels whose venue id is known and end the moot ones."""
        async with self._repository.session() as session:
            held = [
                SQLAlchemyRepository._trade_command_to_row(cancel)
                for cancel in await latch_cancel_commands(session, episode_id)
                if cancel.status == TradeCommandStatusEnum.AWAITING_TARGET
            ]
        for cancel in held:
            stamp = CancelHydrationStamp(
                bus_time=datetime.now(UTC),
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence("live_halt.hydrate"),
            )
            outcome = await resolve_and_hydrate_awaiting_target_cancel(
                self._repository, cancel, stamp
            )
            target_id = cancel["supersedes_command_id"]
            if outcome != "unresolved" or target_id is None:
                continue
            target_status = await self._repository.get_current_trade_command_status(target_id)
            if target_status not in TERMINAL_COMMAND_STATUSES:
                continue
            await self._repository.advance_trade_command_lifecycle(
                cancel["public_id"],
                TradeCommandStatusEnum.AWAITING_TARGET,
                TradeCommandStatusEnum.CANCELLED,
                stamp.bus_time,
                stamp.session_id,
                stamp.sequence_id,
                terminal_at=stamp.bus_time,
                last_error="target order ended without a venue order id",
            )
