"""Reconcile durable live manual requests with keeper rounds and strategy priority.

Live manual open and close requests live in ``futures_keeper_requests``. This
module owns the consuming keeper's per-contract reconciliation, strict strategy
priority checks, crash/restart recovery without duplicate opening sends, and
post-send settlement transitions.

Two facts about a request stay apart: what became of its opening order, and that nothing
is left of its round. Both are read from the stored records of exactly this order. So no
request ends because something wasn't found, and a restart repeats every last step.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Final

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.core.futures_keeper_requests import KEY_CHANGED_REASON
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionKind
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.data.futures_keeper_halt_store import LIVE_HALT_KEEPER_REFUSAL_CODE

_HARD_OPEN_REFUSALS: Final[tuple[tuple[str, str], ...]] = (
    ("there is a position already", "existing_position"),
    ("there is an open order", "open_orders_present"),
    ("the account holds too little", "equity_below_floor"),
    ("there is no usable price or size", "size_zero"),
)


@dataclass(frozen=True, slots=True)
class ActiveManualPlan:
    """Reconciled live manual request context for one contract pass.

    Attributes:
        open_request: Active manual open row for this contract, if any.
        close_request: Active child close row for this contract, if any.
        wish: Manual open or scoped close wish overriding the strategy when set.
        override_strategy: Whether ``wish`` replaces the strategy wish (True even
            when ``wish`` is None while a manual open/unknown round owns the slot).
        expires_at: Hard request expiry for a pending manual open, else None.
        is_lost: Whether a request names a round that the records don't have.
    """

    open_request: LiveManualRequest | None = None
    close_request: LiveManualRequest | None = None
    wish: KeeperWish | None = None
    override_strategy: bool = False
    expires_at: datetime | None = None
    is_lost: bool = False

    @property
    def pending_open(self) -> LiveManualRequest | None:
        """Return the unbound claimed manual open awaiting its first ``SENT`` claim.

        Returns:
            Unbound claimed open request, or None when absent or already bound.
        """
        req = self.open_request
        if req is not None and req.status == "claimed" and req.first_sent_client_order_id is None:
            return req
        return None

    def open_of(self, order: KeeperOrder) -> LiveManualRequest | None:
        """Return the open request if it is about the round of an order.

        Args:
            order: Any order of a round.

        Returns:
            The request that is bound to exactly this round, or None.
        """
        return _about(self.open_request, order)

    def close_of(self, order: KeeperOrder) -> LiveManualRequest | None:
        """Return the close request if it is about the round of an order.

        Args:
            order: Any order of a round.

        Returns:
            The request that is bound to exactly this round, or None.
        """
        return _about(self.close_request, order)


@dataclass(frozen=True, slots=True)
class ManualSyncContext:
    """Immutable per-pass inputs needed to reconcile live manual requests.

    Attributes:
        scope: Wallet, mode and contract.
        target: Validated target of the contract, or None.
        is_wrong: Whether a setting of the contract isn't valid.
        rounds: Everything that the keeper has done with the contract.
        signal: What the strategy wants.
        instructions: What the settings and the stop say.
        result_usd: Result of all rounds that are over.
        now: Time of this pass.
        key: Proven account of the loaded key, or None while nobody knows it.
        ended: First orders of all rounds whose end the database has.
        flat_cutoff: Newest verified operator ``flat`` timestamp for this account and contract.
    """

    scope: KeeperScope
    target: KeeperTarget | None
    is_wrong: bool
    rounds: tuple[KeeperRound, ...]
    signal: KeeperWish | None
    instructions: KeeperInstructions
    result_usd: Decimal
    now: datetime
    key: KeeperAccountBinding | None
    ended: frozenset[str]
    flat_cutoff: datetime | None = None


def _about(req: LiveManualRequest | None, order: KeeperOrder) -> LiveManualRequest | None:
    """Return a request only if it is bound to the round of an order."""
    if req is None or req.trading_day != order.trading_day:
        return None
    return req if req.round_number == order.round_number else None


def manual_round_number(created_at: datetime, day: date, rounds: Sequence[KeeperRound]) -> int:
    """Choose a deterministic unused positive round number for a manual open request.

    Args:
        created_at: Aware creation timestamp of the manual open request.
        day: Trading day in the plan's timezone.
        rounds: Existing keeper rounds for the contract.

    Returns:
        Positive integer round number not yet used on ``day``.
    """
    utc_created = created_at.astimezone(UTC)
    used = {item.first.round_number for item in rounds if item.first.trading_day == day}
    candidate = 1 + utc_created.hour * 3600 + utc_created.minute * 60 + utc_created.second
    while candidate in used:
        candidate += 1
    return candidate


def strategy_conflict_reason(
    target: KeeperTarget | None,
    rounds: Sequence[KeeperRound],
    now: datetime,
) -> str | None:
    """Return ``strategy_conflict`` whenever a strategy round or window takes priority.

    Args:
        target: Validated contract target, if configured.
        rounds: Existing rounds for the contract.
        now: Current aware timestamp.

    Returns:
        ``strategy_conflict`` when the strategy takes precedence, else None.
    """
    if any(not item.is_over for item in rounds):
        return STRATEGY_CONFLICT_REASON
    if target is None:
        return None
    if is_strategy_window_active(target, now):
        return STRATEGY_CONFLICT_REASON
    return None


def _find_bound_round(rounds: Sequence[KeeperRound], req: LiveManualRequest) -> KeeperRound | None:
    """Locate the keeper round bound to ``req`` by exact day, round, and opening CID."""
    assert (
        req.trading_day is not None
        and req.round_number is not None
        and req.first_sent_client_order_id is not None
    )
    for item in rounds:
        first = item.openings[0].order
        if (
            first.trading_day == req.trading_day
            and first.round_number == req.round_number
            and first.client_order_id == req.first_sent_client_order_id
        ):
            return item
    return None


def _pre_send_refusal(ctx: ManualSyncContext) -> str | None:
    """Return the stable refusal code if a pre-send manual open cannot proceed."""
    if ctx.instructions.obstacle == "the stop is set":
        return LIVE_HALT_KEEPER_REFUSAL_CODE
    if not ctx.instructions.allows("live"):
        return "switch_off"
    if ctx.instructions.obstacle is not None:
        return "live_trading_disabled"
    if ctx.is_wrong or ctx.target is None:
        return "bad_settings"
    conflict = strategy_conflict_reason(ctx.target, ctx.rounds, ctx.now)
    if conflict is not None:
        return conflict
    if ctx.result_usd <= -ctx.target.plan.loss_limit_usd:
        return "loss_limit_reached"
    return None


def hard_wait_refusal_code(wait_reason: str) -> str | None:
    """Map a non-transient account precondition failure to a terminal refusal code.

    Args:
        wait_reason: ``KeeperWait.reason`` returned by ``decide``.

    Returns:
        Stable refusal code for immediate refusal, or None for transient waits.
    """
    for expected, code in _HARD_OPEN_REFUSALS:
        if wait_reason == expected:
            return code
    return None


async def _claim_if_queued(
    tables: KeeperTables, req: LiveManualRequest, ctx: ManualSyncContext
) -> LiveManualRequest | None:
    """Claim a queued request, or end an opening that is too late or needs another key.

    An opening that hasn't left yet waits as long as nobody knows the account of the key.
    """
    is_unsent = req.action == "open" and req.first_sent_client_order_id is None
    if is_unsent and req.expires_at is not None and ctx.now.astimezone(UTC) >= req.expires_at:
        await tables.mark_live_expired(req.public_id, now=ctx.now)
        return None
    if is_unsent and not req.is_made_with(ctx.key):
        if ctx.key is not None:
            await tables.mark_live_refused(req.public_id, KEY_CHANGED_REASON, now=ctx.now)
        return None
    if is_unsent and ctx.flat_cutoff is not None and req.created_at <= ctx.flat_cutoff:
        await tables.mark_live_refused(req.public_id, OPERATOR_FLAT_REASON, now=ctx.now)
        return None
    if req.status != "queued":
        return req
    claimed = await tables.claim_live_request(req.slot, ctx.scope.wallet_public_id, now=ctx.now)
    if claimed is None or claimed.public_id != req.public_id:
        return await tables.get_live_request(req.public_id)
    return claimed


async def _reconcile_unopened(
    tables: KeeperTables,
    req: LiveManualRequest,
    bound: KeeperRound | None,
    ctx: ManualSyncContext,
) -> LiveManualRequest | None:
    """Learn from the records what became of an opening order that has left.

    Only the records of this order can say that it was refused. If they never do, a request
    whose round has ended is over as well, but its end says that nobody knows the outcome.
    """
    opening = None if bound is None else bound.openings[0]
    if opening is not None and opening.fate == "executed":
        return await tables.mark_live_open(req.public_id, now=ctx.now)
    if opening is not None and opening.fate == "not_executed":
        assert opening.outcome is not None
        await tables.settle_live_open_no_execution(
            req.public_id,
            ConclusiveNoExecutionEvidence(
                kind="venue_expired" if opening.outcome == EXPIRED else "venue_refused",
                client_order_id=opening.order.client_order_id,
                reason=opening.outcome,
                observed_at=ctx.now,
            ),
            now=ctx.now,
        )
        return None
    if req.first_sent_client_order_id in ctx.ended:
        await tables.settle_live_unknown_opening(req.public_id, now=ctx.now)
        return None
    if req.status == "claimed":
        return await tables.mark_live_venue_unknown(req.public_id)
    return req


async def _reconcile_bound_open(
    tables: KeeperTables,
    req: LiveManualRequest,
    ctx: ManualSyncContext,
) -> LiveManualRequest | None:
    """Reconcile a post-``SENT`` manual open against its opening order, then its round.

    Once a request was open, a lost answer can only be about a closing order. So it never
    becomes an opening of unknown result again, and it ends with its round.
    """
    current: LiveManualRequest | None = req
    if req.opened_at is None:
        current = await _reconcile_unopened(tables, req, _find_bound_round(ctx.rounds, req), ctx)
    if current is None or current.opened_at is None:
        return current
    if current.first_sent_client_order_id in ctx.ended:
        await tables.mark_live_closed(current.public_id, now=ctx.now)
        return None
    if current.status == "venue_unknown":
        return await tables.mark_live_open(current.public_id, now=ctx.now)
    return current


async def _prepare_unbound_open(
    tables: KeeperTables, req: LiveManualRequest, ctx: ManualSyncContext
) -> ActiveManualPlan:
    """Validate halt and strategy priority for an unbound claimed manual open."""
    refusal = _pre_send_refusal(ctx)
    if refusal is not None:
        await tables.mark_live_refused(req.public_id, refusal, now=ctx.now)
        return ActiveManualPlan()
    assert ctx.target is not None and req.side is not None and req.size is not None
    day = req.created_at.astimezone(ctx.target.plan.zone).date()
    number = manual_round_number(req.created_at, day, ctx.rounds)
    decided_at = min(req.created_at, ctx.now.astimezone(UTC))
    wish = KeeperWish(
        side=req.side,
        decided_at=decided_at,
        reason=f"{req.requested_by_user_public_id} asked for a test",
        round_number=number,
        size=req.size,
    )
    return ActiveManualPlan(
        open_request=req,
        wish=wish,
        override_strategy=True,
        expires_at=req.expires_at,
    )


async def _reconcile_close_request(
    tables: KeeperTables,
    open_req: LiveManualRequest | None,
    close_req: LiveManualRequest | None,
    ctx: ManualSyncContext,
) -> ActiveManualPlan:
    """Claim and reconcile an active child close request against its bound round.

    Only a stored end of exactly this round ends the request. If the records don't have the
    round, the request stays, and nothing is sent.
    """
    if close_req is not None:
        close_req = await _claim_if_queued(tables, close_req, ctx)
    if close_req is not None and close_req.status in ("closed", "expired", "refused"):
        close_req = None
    if close_req is None:
        if open_req is not None:
            return ActiveManualPlan(open_request=open_req, override_strategy=True)
        return ActiveManualPlan()
    if close_req.first_sent_client_order_id in ctx.ended:
        await tables.mark_live_closed(close_req.public_id, now=ctx.now)
        return ActiveManualPlan()
    assert close_req.round_number is not None
    close_wish = KeeperWish(
        side=None,
        decided_at=close_req.created_at,
        reason=f"{close_req.requested_by_user_public_id} asked for no position",
        round_number=close_req.round_number,
    )
    return ActiveManualPlan(
        open_request=open_req,
        close_request=close_req,
        wish=close_wish,
        override_strategy=True,
    )


async def sync_live_manual_requests(
    tables: KeeperTables,
    active_requests: Sequence[LiveManualRequest],
    ctx: ManualSyncContext,
) -> ActiveManualPlan:
    """Reconcile active durable manual open and child close requests for one contract.

    Args:
        tables: Keeper database interface.
        active_requests: Active live manual requests belonging to this keeper wallet.
        ctx: Current contract look context after fill collection.

    Returns:
        :class:`ActiveManualPlan` guiding this pass's ``decide`` and ``_carry_out``.
    """
    scoped = [req for req in active_requests if req.instrument == ctx.scope.instrument]
    plan = await _sync_scoped(tables, scoped, ctx)
    bound = [req for req in scoped if req.first_sent_client_order_id is not None]
    if all(_find_bound_round(ctx.rounds, req) is not None for req in bound):
        return plan
    return replace(plan, wish=None, override_strategy=True, is_lost=True)


async def _sync_scoped(
    tables: KeeperTables, scoped: Sequence[LiveManualRequest], ctx: ManualSyncContext
) -> ActiveManualPlan:
    """Reconcile the active requests of one contract, the opening first."""
    open_req = next((req for req in scoped if req.action == "open"), None)
    close_req = next((req for req in scoped if req.action == "close"), None)

    if open_req is not None:
        open_req = await _claim_if_queued(tables, open_req, ctx)
    if open_req is not None and open_req.status in ("closed", "expired", "refused"):
        open_req = None

    if open_req is not None:
        if open_req.first_sent_client_order_id is None:
            return await _prepare_unbound_open(tables, open_req, ctx)
        open_req = await _reconcile_bound_open(tables, open_req, ctx)
        if open_req is None:
            return ActiveManualPlan()
    return await _reconcile_close_request(tables, open_req, close_req, ctx)


async def record_open_send_outcome(
    tables: KeeperTables,
    manual_open: LiveManualRequest,
    step: KeeperRecord,
    answer: KeeperAnswer,
    now: datetime,
) -> None:
    """Update a bound live manual open row after ``venue.send`` returns.

    Args:
        tables: Keeper database interface.
        manual_open: The claimed manual open bound to ``step``.
        step: The opening ``SENT`` record that was sent.
        answer: Venue answer (or synthetic ``NO_REPLY`` answer).
        now: Current aware timestamp.
    """
    if answer.record is None or answer.record.event not in (ACCEPTED, EXPIRED, REFUSED, EMPTY):
        await tables.mark_live_venue_unknown(manual_open.public_id)
        return
    if answer.record.event == ACCEPTED:
        await tables.mark_live_open(manual_open.public_id, now=now)
        return
    kind: ConclusiveNoExecutionKind = (
        "venue_expired" if answer.record.event == EXPIRED else "venue_refused"
    )
    reason = (answer.record.reason or answer.record.event).strip()[:64] or answer.record.event
    await tables.settle_live_open_no_execution(
        manual_open.public_id,
        ConclusiveNoExecutionEvidence(
            kind=kind,
            client_order_id=step.order.client_order_id,
            reason=reason,
            observed_at=now,
        ),
        now=now,
    )
