"""Decide which working pre-stop orders a live halt may keep, wait on or cancel.

Every decision runs in its own read session bounded by
:data:`KEEP_DECISION_TIMEOUT_SECONDS` so the live halt writer lock is never
held while reading positions, fills or wallet reservations.

Rules per working pre-stop order:

- An order for which this stop already requested a cancel is never kept again.
- An order that can add exposure, lacks required terms, trades a venue that
  cannot be proven, or sells the settlement currency on Kraken cash is
  cancelled at once.
- An order on a venue/product that enforces ``reduce_only`` is kept iff it
  carries ``reduce_only=True``.
- A Kraken cash sell is evaluated in deterministic order (stop types first,
  then take-profit types, then other orders; oldest first within each tier)
  using its **remaining** quantity (``quantity - executed``) after reading the
  position first and durable fills after it. It is kept while
  ``remaining + other_open_sells + kept_so_far`` fits inside the cash position.
- A transient read failure or a position still behind its durable fills waits
  for at most :data:`KEEP_WAIT_DEADLINE` (2 minutes, persisted via
  ``live-halt-order-decision`` control rows so it survives restarts), then
  cancels.
"""

import asyncio
from collections import defaultdict
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import iso_time
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_ORDER_DECISION_TYPE
from snapper.core.live_halt_risk import OrderKeepDecision
from snapper.core.live_halt_risk import ReductionEvidence
from snapper.core.live_halt_risk import reduction_verdict
from snapper.core.live_halt_risk import remaining_claim
from snapper.core.live_halt_risk import within_close_noise
from snapper.core.live_wallet_risk import is_settlement_currency_base
from snapper.core.types import ExchangeEnum
from snapper.data.live_halt_store import CashMarketEvidence
from snapper.data.live_halt_store import LiveHaltEvidenceError
from snapper.data.live_halt_store import PositionBehindFillsError
from snapper.data.live_halt_store import StoredOrderDecision
from snapper.data.live_halt_store import cash_market_evidence
from snapper.data.live_halt_store import instrument_identity
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.live_halt_store import open_cash_sells
from snapper.data.live_halt_store import working_live_orders
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository

KEEP_DECISION_TIMEOUT_SECONDS: Final[float] = 2.0
"""Upper bound on one isolated read session computing keep/wait/cancel decisions."""

KEEP_WAIT_DEADLINE: Final[timedelta] = timedelta(minutes=2)
"""Longest time a transient read failure or lagging projection may delay a cancel."""

STOP_ORDER_TYPES: Final[frozenset[str]] = frozenset(
    {
        "stop",
        "stop_limit",
        "stop-loss",
        "stop-loss-limit",
        "trailing-stop",
        "trailing-stop-limit",
    }
)
"""Stop order types prioritized ahead of take-profits and ordinary limit orders."""

TAKE_PROFIT_ORDER_TYPES: Final[frozenset[str]] = frozenset(
    {
        "take-profit",
        "take-profit-limit",
    }
)
"""Take-profit order types prioritized ahead of ordinary limit orders."""


@dataclass(frozen=True, slots=True)
class KeepEpisodeContext:
    """Episode metadata required while deciding working pre-stop orders.

    Attributes:
        episode_id: Active latch episode identity.
        cancelled_target_ids: Target command public ids already cancelled in this episode.
        previous_decisions: Newest persisted decisions for this episode, keyed by target id.
        now: Evaluation UTC timestamp; defaults to ``datetime.now(UTC)``.
    """

    episode_id: str
    cancelled_target_ids: frozenset[str] = frozenset()
    previous_decisions: Mapping[str, StoredOrderDecision] = field(default_factory=dict)
    now: datetime | None = None


@dataclass(frozen=True, slots=True)
class HaltOrderDecision:
    """Resolved keep, wait or cancel decision for one working pre-stop order.

    Attributes:
        target_command_public_id: Working order command public id.
        client_order_id: Client order id of the working order.
        exchange: Execution venue.
        instrument: Native venue symbol.
        wallet_public_id: Owning wallet public id, if present.
        decision: ``keep``, ``wait`` or ``cancel``.
        reason: Stable machine-readable explanation.
        remaining_quantity: Proven remaining quantity when kept, else None.
        wait_since: Start of the current wait window when waiting or expired.
    """

    target_command_public_id: str
    client_order_id: str
    exchange: str
    instrument: str
    wallet_public_id: str | None
    decision: OrderKeepDecision
    reason: str
    remaining_quantity: Decimal | None = None
    wait_since: datetime | None = None


@dataclass(frozen=True, slots=True)
class HaltEpisodeEvaluation:
    """Loaded working targets, prior persisted decisions and newly computed decisions."""

    targets: tuple[TradeCommand, ...]
    previous_decisions: dict[str, StoredOrderDecision]
    decisions: dict[str, HaltOrderDecision]


def order_keep_priority(order: TradeCommand) -> tuple[int, datetime, int]:
    """Return the deterministic priority key for competing Kraken cash sells.

    Stop types rank first, followed by take-profit types, then ordinary orders;
    ties break oldest-first by ``(created_at, id)``.

    Args:
        order: Working live order command.

    Returns:
        Sortable priority tuple.
    """
    if order.order_type in STOP_ORDER_TYPES:
        tier = 0
    elif order.order_type in TAKE_PROFIT_ORDER_TYPES:
        tier = 1
    else:
        tier = 2
    return tier, order.created_at, order.id or 0


async def evaluate_halt_episode_orders(
    repository: Repository,
    episode_id: str,
    *,
    now: datetime | None = None,
    timeout: float = KEEP_DECISION_TIMEOUT_SECONDS,
) -> HaltEpisodeEvaluation:
    """Load working pre-stop orders and prior decisions, then evaluate them in isolated reads.

    Args:
        repository: Repository for the trading database.
        episode_id: Active latch episode id.
        now: Evaluation UTC timestamp, or None for ``datetime.now(UTC)``.
        timeout: Maximum seconds allowed per isolated read session.

    Returns:
        Working targets, previous persisted decisions and fresh per-order decisions.
    """
    eval_now = now or datetime.now(UTC)
    async with asyncio.timeout(timeout):
        async with repository.session() as session:
            targets = tuple(await working_live_orders(session, episode_id))
            cancelled_ids = frozenset(
                cancel.supersedes_command_id
                for cancel in await latch_cancel_commands(session, episode_id)
                if cancel.supersedes_command_id
            )
            previous = await latest_order_decisions(session, episode_id)
    context = KeepEpisodeContext(
        episode_id=episode_id,
        cancelled_target_ids=cancelled_ids,
        previous_decisions=previous,
        now=eval_now,
    )
    decisions = await decide_working_orders(repository, targets, context, timeout=timeout)
    return HaltEpisodeEvaluation(targets, previous, decisions)


async def decide_working_orders(
    repository: Repository,
    targets: Sequence[TradeCommand],
    context: KeepEpisodeContext,
    *,
    timeout: float = KEEP_DECISION_TIMEOUT_SECONDS,
) -> dict[str, HaltOrderDecision]:
    """Decide ``keep``, ``wait`` or ``cancel`` for every working pre-stop order.

    Opens its own read session bounded by ``timeout`` when any Kraken cash sell
    needs durable inventory and position evidence.

    Args:
        repository: Repository for the trading database.
        targets: Working pre-stop live order commands.
        context: Episode identity, prior cancels, prior decisions and timestamp.
        timeout: Maximum seconds allowed for cash-sell evidence reads.

    Returns:
        Decisions keyed by ``target_command_public_id``.
    """
    now = context.now or datetime.now(UTC)
    decisions: dict[str, HaltOrderDecision] = {}
    cash_candidates: list[tuple[TradeCommand, Decimal]] = []
    for order in targets:
        immediate, qty = _classify_immediate(
            order, context.cancelled_target_ids, context.previous_decisions
        )
        if immediate is not None:
            decisions[order.public_id] = immediate
        else:
            assert qty is not None
            cash_candidates.append((order, qty))
    if not cash_candidates:
        return decisions
    excluded_cids = frozenset(order.client_order_id for order in targets)
    evaluator = _CashEvaluator(
        excluded_cids=excluded_cids,
        previous_decisions=context.previous_decisions,
        decisions=decisions,
        now=now,
    )
    await evaluator.evaluate(repository, cash_candidates, timeout=timeout)
    return decisions


def record_order_decisions(
    session: AsyncSession,
    episode_id: str,
    decisions: Mapping[str, HaltOrderDecision],
    previous_decisions: Mapping[str, StoredOrderDecision],
    write: HaltWrite,
) -> list[HaltOrderDecision]:
    """Persist ``live-halt-order-decision`` control rows only for changed decisions.

    Args:
        session: Caller-owned write transaction.
        episode_id: Active latch episode id.
        decisions: Newly computed decisions keyed by target command public id.
        previous_decisions: Newest previously persisted decisions for this episode.
        write: Actor, event timestamp and provenance tracker.

    Returns:
        Decisions whose state changed and were added to ``session``.
    """
    written: list[HaltOrderDecision] = []
    for target_id in sorted(decisions):
        current = decisions[target_id]
        previous = previous_decisions.get(target_id)
        if previous is not None and previous.decision == current.decision:
            continue
        document: JsonObject = {
            "episode_id": episode_id,
            "target_command_public_id": current.target_command_public_id,
            "client_order_id": current.client_order_id,
            "exchange": current.exchange,
            "instrument": current.instrument,
            "wallet_public_id": current.wallet_public_id,
            "decision": current.decision,
            "reason": current.reason,
            "remaining_quantity": (
                None if current.remaining_quantity is None else str(current.remaining_quantity)
            ),
            "wait_since": iso_time(current.wait_since),
        }
        audit_live_halt(session, LIVE_HALT_ORDER_DECISION_TYPE, document, write)
        written.append(current)
    return written


def _classify_immediate(
    order: TradeCommand,
    cancelled_target_ids: frozenset[str],
    previous_decisions: Mapping[str, StoredOrderDecision],
) -> tuple[HaltOrderDecision | None, Decimal | None]:
    """Decide orders whose terms or prior cancel state alone determine keep or cancel."""
    if order.public_id in cancelled_target_ids:
        return _decision(order, "cancel", "already_cancelled"), None
    prior = previous_decisions.get(order.public_id)
    if prior is not None and prior.decision == "cancel":
        return _decision(order, "cancel", prior.reason), None
    quantity = _positive_decimal(order.quantity)
    if quantity is None or not order.wallet_public_id or not order.side:
        return _decision(order, "cancel", "increases_exposure"), None
    if venue_supports_reduce_only(order.exchange, leverage=order.leverage):
        if order.reduce_only:
            return _decision(order, "keep", "venue_reduce_only", remaining=quantity), None
        return _decision(order, "cancel", "missing_reduce_only"), None
    if order.side != "sell" or order.leverage is not None:
        return _decision(order, "cancel", "increases_exposure"), None
    if order.exchange != ExchangeEnum.KRAKEN:
        return _decision(order, "cancel", "unsupported_venue"), None
    if is_settlement_currency_base(order.instrument):
        return _decision(order, "cancel", "settlement_currency_base"), None
    return None, quantity


@dataclass(slots=True)
class _CashEvaluator:
    """Evaluate Kraken cash sell candidates against inventory and positions."""

    excluded_cids: frozenset[str]
    previous_decisions: Mapping[str, StoredOrderDecision]
    decisions: dict[str, HaltOrderDecision]
    now: datetime

    async def evaluate(
        self,
        repository: Repository,
        candidates: Sequence[tuple[TradeCommand, Decimal]],
        *,
        timeout: float,
    ) -> None:
        """Run all cash-sell evaluations inside one timeout-bounded read session."""
        grouped: dict[tuple[str, str], list[tuple[TradeCommand, Decimal]]] = defaultdict(list)
        for order, qty in candidates:
            assert order.wallet_public_id is not None
            grouped[(order.wallet_public_id, native_base_asset(order.instrument))].append(
                (order, qty)
            )
        try:
            async with asyncio.timeout(timeout):
                async with repository.session() as session:
                    for (wallet, base), group in grouped.items():
                        await self._evaluate_group(session, wallet, base, group)
        except Exception as exc:
            logger.warning("Live halt keep decision read failed: {}", type(exc).__name__)
            for order, _ in candidates:
                if order.public_id not in self.decisions:
                    self.decisions[order.public_id] = _wait_or_expire(
                        order,
                        self.previous_decisions.get(order.public_id),
                        self.now,
                        reason="evidence_read_failed",
                    )

    async def _evaluate_group(
        self,
        session: AsyncSession,
        wallet: str,
        base: str,
        group: Sequence[tuple[TradeCommand, Decimal]],
    ) -> None:
        """Evaluate all Kraken cash sells sharing one ``(wallet, base_asset)`` inventory."""
        ordered = sorted(group, key=lambda item: order_keep_priority(item[0]))
        try:
            sells = await open_cash_sells(session, wallet, base)
        except Exception as exc:
            logger.warning(
                "Live halt open cash sells read failed for {}: {}", base, type(exc).__name__
            )
            for order, _ in ordered:
                self.decisions[order.public_id] = _wait_or_expire(
                    order,
                    self.previous_decisions.get(order.public_id),
                    self.now,
                    reason="evidence_read_failed",
                )
            return
        other_open_sells = sum(
            (sell.quantity for sell in sells if sell.client_order_id not in self.excluded_cids),
            Decimal(0),
        )
        kept_total = Decimal(0)
        market_cache: dict[str, CashMarketEvidence | str] = {}
        for order, qty in ordered:
            evidence = await _load_market_evidence(session, wallet, order, market_cache)
            result, reserved = self._decide_order(
                order, qty, evidence, other_open_sells + kept_total
            )
            self.decisions[order.public_id] = result
            kept_total += reserved

    def _decide_order(
        self,
        order: TradeCommand,
        order_qty: Decimal,
        evidence: CashMarketEvidence | str,
        committed: Decimal,
    ) -> tuple[HaltOrderDecision, Decimal]:
        """Decide one Kraken cash sell against its market evidence and committed claims."""
        if isinstance(evidence, str):
            if evidence == "unproven_evidence":
                return _decision(order, "cancel", "unproven_evidence"), Decimal(0)
            resolved = _wait_or_expire(
                order, self.previous_decisions.get(order.public_id), self.now, reason=evidence
            )
            return resolved, order_qty if resolved.decision == "wait" else Decimal(0)
        if evidence.position <= 0:
            return _decision(order, "cancel", "exceeds_position"), Decimal(0)
        if evidence.product is None:
            return _decision(order, "cancel", "unproven_evidence"), Decimal(0)
        if evidence.product != "cash":
            return _decision(order, "cancel", "increases_exposure"), Decimal(0)
        executed = evidence.executed_by_client.get(order.client_order_id, Decimal(0))
        remaining = remaining_claim(order_qty, executed)
        if remaining == 0:
            if committed <= evidence.position or within_close_noise(evidence.position, committed):
                return _decision(order, "keep", "cash_sell_covered", remaining=Decimal(0)), Decimal(
                    0
                )
            return _decision(order, "cancel", "exceeds_position"), Decimal(0)
        verdict = reduction_verdict(
            "sell",
            remaining,
            "cash",
            ReductionEvidence(evidence.position, evidence.product, committed),
        )
        if verdict == "reduces":
            return _decision(order, "keep", "cash_sell_covered", remaining=remaining), remaining
        return _decision(order, "cancel", "exceeds_position"), Decimal(0)


async def _load_market_evidence(
    session: AsyncSession,
    wallet: str,
    order: TradeCommand,
    cache: dict[str, CashMarketEvidence | str],
) -> CashMarketEvidence | str:
    """Load and cache cash position + fill evidence for ``(wallet, order.instrument)``."""
    cached = cache.get(order.instrument)
    if cached is not None:
        return cached
    try:
        async with session.begin_nested():
            instrument_id, native = await instrument_identity(
                session, order.exchange, None, order.instrument
            )
            evidence = await cash_market_evidence(
                session, wallet, instrument_id, (order.exchange, native)
            )
    except PositionBehindFillsError:
        cache[order.instrument] = "position_behind_fills"
        return "position_behind_fills"
    except LiveHaltEvidenceError:
        cache[order.instrument] = "unproven_evidence"
        return "unproven_evidence"
    except Exception as exc:
        logger.warning(
            "Live halt cash evidence read failed for {}: {}", order.instrument, type(exc).__name__
        )
        cache[order.instrument] = "evidence_read_failed"
        return "evidence_read_failed"
    cache[order.instrument] = evidence
    return evidence


def _wait_or_expire(
    order: TradeCommand,
    previous: StoredOrderDecision | None,
    now: datetime,
    *,
    reason: str,
) -> HaltOrderDecision:
    """Wait up to ``KEEP_WAIT_DEADLINE`` from the first persisted wait, then cancel."""
    if previous is not None and previous.decision == "wait" and previous.wait_since is not None:
        wait_since = previous.wait_since
        if now - wait_since >= KEEP_WAIT_DEADLINE:
            return _decision(order, "cancel", "wait_expired", wait_since=wait_since)
        return _decision(order, "wait", reason, wait_since=wait_since)
    return _decision(order, "wait", reason, wait_since=now)


def _decision(
    order: TradeCommand,
    decision: OrderKeepDecision,
    reason: str,
    *,
    remaining: Decimal | None = None,
    wait_since: datetime | None = None,
) -> HaltOrderDecision:
    """Build one :class:`HaltOrderDecision` for ``order``."""
    return HaltOrderDecision(
        target_command_public_id=order.public_id,
        client_order_id=order.client_order_id,
        exchange=order.exchange,
        instrument=order.instrument,
        wallet_public_id=order.wallet_public_id,
        decision=decision,
        reason=reason,
        remaining_quantity=remaining,
        wait_since=wait_since,
    )


def _positive_decimal(value: float | Decimal) -> Decimal | None:
    """Return a finite positive Decimal, or None."""
    parsed = Decimal(str(value))
    return parsed if parsed.is_finite() and parsed > 0 else None
