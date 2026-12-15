"""Exchange reconciliation loop for active trade-command health.

Periodically scans active DB commands for one exchange, folds the
append-only ``venue_events`` truth plane into durable ``TradeCommand``
status advances, logs genuinely stale rows, and feeds reconciliation
success/failure counters into :class:`TradeService`. Runs as an
asyncio task inside the coordinator (one loop per exchange).

Lifecycle fold policy (#145 P2-4):
- ``venue_events`` stays the truth; ``trade_commands`` becomes a fold
  of it. The fold is rank-monotonic — a command status never regresses
  — and only touches non-terminal create/submit commands past the
  outbox's territory (``dispatched``/``direct_dispatched``/
  ``accepted``/``partially_filled``); ``created`` rows belong to the
  outbox and guard scanner, keeping the CAS expected-status sets
  disjoint by construction.
- A lost CAS is skip-and-next-cycle, never retry-in-cycle.

Stale reporting policy:
- Active commands older than three intervals WARN only when they have
  ZERO venue evidence (true anomalies the executor's verification
  sweep will work); unknown-only evidence reports at INFO (the sweep
  is already on it); commands with real evidence are silent here —
  the fold advances them, and an open limit order is healthy, not
  stale.
- A successful scan clears the failure counter for every shard seen in
  the active command set.
- A scan exception records reconciliation failures only on real shard
  keys known to the coordinator or seen by a prior successful cycle;
  repeated failures halt those shards via :class:`TradeService`.
"""

import asyncio
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import Protocol
from typing import TypedDict
from typing import Unpack
from uuid import uuid7

from loguru import logger

from snapper.application.trade.cancel_target import CancelHydrationStamp
from snapper.application.trade.cancel_target import matches_lifecycle_event
from snapper.application.trade.cancel_target import resolve_and_hydrate_awaiting_target_cancel
from snapper.application.trade.cancel_target import target_end_time
from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.order_resolution import GuardHealth
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.trade_service import TradeService
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import HealthStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic

DEFAULT_AWAITING_TARGET_STALE_THRESHOLD_S: Final[float] = 900.0
DEFAULT_MAX_HYDRATE_PER_CYCLE: Final[int] = 100
RECONCILER_HEARTBEAT_COMPONENT: Final[str] = "reconciler"
_MAX_HEARTBEAT_STALE_IDS: Final[int] = 20

_FOLD_COMMAND_TYPES: tuple[str, ...] = ("create", "submit")
_FOLD_SOURCE_STATUSES: frozenset[str] = frozenset(
    {
        TradeCommandStatusEnum.DISPATCHED,
        TradeCommandStatusEnum.DIRECT_DISPATCHED,
        TradeCommandStatusEnum.ACCEPTED,
        TradeCommandStatusEnum.PARTIALLY_FILLED,
    }
)
_STATUS_RANK: dict[str, int] = {
    TradeCommandStatusEnum.AWAITING_TARGET: 0,
    TradeCommandStatusEnum.CREATED: 0,
    TradeCommandStatusEnum.DISPATCHED: 1,
    TradeCommandStatusEnum.DIRECT_DISPATCHED: 1,
    TradeCommandStatusEnum.ACCEPTED: 2,
    TradeCommandStatusEnum.PARTIALLY_FILLED: 3,
    TradeCommandStatusEnum.FILLED: 4,
    TradeCommandStatusEnum.REJECTED: 4,
    TradeCommandStatusEnum.CANCELLED: 4,
    TradeCommandStatusEnum.EXPIRED: 4,
    TradeCommandStatusEnum.FAILED: 4,
}
_TERMINAL_EVENT_STATUS_MAP: dict[str, TradeCommandStatusEnum] = {
    "filled": TradeCommandStatusEnum.FILLED,
    "closed": TradeCommandStatusEnum.FILLED,
    "canceled": TradeCommandStatusEnum.CANCELLED,
    "cancelled": TradeCommandStatusEnum.CANCELLED,
    "expired": TradeCommandStatusEnum.EXPIRED,
}
_FILL_COMPLETE_REL_TOL = 1e-9
_CANCEL_COMMAND_TYPE = "cancel"
_CANCEL_RETIREMENT_SOURCE_STATUSES: frozenset[str] = frozenset(
    {
        TradeCommandStatusEnum.DISPATCHED,
        TradeCommandStatusEnum.DIRECT_DISPATCHED,
        TradeCommandStatusEnum.ACCEPTED,
    }
)
"""Cancel statuses the retirement pass may advance; pre-dispatch ``created``/``awaiting_target`` are untouched."""


@dataclass(frozen=True)
class LifecycleAdvance:
    """Computed fold target for one command's durable status advance."""

    status: TradeCommandStatusEnum
    acked_at: datetime | None
    exchange_order_id: str | None
    terminal_at: datetime | None
    last_error: str | None


@dataclass(frozen=True, slots=True)
class _TargetEvents:
    """Bind cancel retirement evidence to the selected create command."""

    repository: SQLAlchemyRepository
    target: TradeCommandRow

    async def get_latest_venue_event_received_at(
        self,
        client_order_id: str,
        event_types: Sequence[str],
        statuses: Sequence[str] | None = None,
    ) -> datetime | None:
        """Find the newest qualifying observation within the target's scope."""
        return await self.repository.get_latest_venue_event_received_at(
            client_order_id, event_types, statuses, scope=self.target
        )


class _HeartbeatSequenceTracker(Protocol):
    """Subset of transport tracker needed for reconciler heartbeats."""

    @property
    def session_id(self) -> str:
        """Return the publisher session identifier."""

    def next_sequence(self, stream: str) -> int:
        """Return the next monotonic transport sequence for a topic."""


class _HeartbeatPublisher(Protocol):
    """Subset of message publisher needed for reconciler heartbeats."""

    @property
    def tracker(self) -> _HeartbeatSequenceTracker:
        """Return the publisher's shared sequence tracker."""

    async def send(self, stream_key: str, data: HeartbeatData) -> None:
        """Publish one complete heartbeat frame."""


@dataclass
class _LifecycleFoldState:
    """Mutable accumulator for one command's venue lifecycle fold."""

    acked_at: datetime | None = None
    exchange_order_id: str | None = None
    max_cum: float | None = None
    fill_complete: bool = False
    terminal_status: TradeCommandStatusEnum | None = None
    terminal_at: datetime | None = None
    last_error: str | None = None

    def ingest(self, event: VenueEventRow) -> None:
        """Apply one venue event to the current fold state."""
        event_type = event["event_type"]
        if event_type == "order_accepted":
            self._ingest_accept(event)
        elif event_type == "fill_observed":
            self._ingest_fill(event)
        elif event_type == "order_rejected":
            self._ingest_rejection(event)
        elif event_type == "order_breaker_open":
            self._ingest_breaker_open(event)
        elif event_type == "order_interlock_blocked":
            self._ingest_interlock_blocked(event)
        elif event_type == "order_terminal":
            self._ingest_terminal(event)

    def to_advance(self, cmd: TradeCommandRow) -> LifecycleAdvance | None:
        """Return the durable status advance represented by this fold."""
        target = self._target_status(cmd["quantity"])
        if target is None:
            return None
        if _STATUS_RANK[target] <= _STATUS_RANK.get(cmd["status"], 0):
            return None
        terminal_at, last_error = self._terminal_fields()
        return LifecycleAdvance(
            status=target,
            acked_at=self.acked_at,
            exchange_order_id=self.exchange_order_id,
            terminal_at=terminal_at,
            last_error=last_error,
        )

    def _ingest_accept(self, event: VenueEventRow) -> None:
        """Fold an order acceptance observation."""
        self._clear_rejection()
        if self.acked_at is None:
            self.acked_at = event["received_at"]
        self._replace_exchange_order_id(event["exchange_order_id"])

    def _ingest_fill(self, event: VenueEventRow) -> None:
        """Fold a fill observation."""
        self._clear_rejection()
        self.max_cum = _max_cumulative_fill(self.max_cum, event["cum_fill_size"])
        self.fill_complete = self.fill_complete or event["status"] == "filled"
        if self.exchange_order_id is None:
            self._replace_exchange_order_id(event["exchange_order_id"])

    def _ingest_rejection(self, event: VenueEventRow) -> None:
        """Fold a venue rejection observation."""
        self.terminal_status = TradeCommandStatusEnum.REJECTED
        self.terminal_at = event["received_at"]
        self.last_error = event["error"] or "rejected by venue"

    def _ingest_breaker_open(self, event: VenueEventRow) -> None:
        """Fold a local circuit-breaker rejection observation."""
        self.terminal_status = TradeCommandStatusEnum.FAILED
        self.terminal_at = event["received_at"]
        self.last_error = "circuit_breaker_open"

    def _ingest_interlock_blocked(self, event: VenueEventRow) -> None:
        """Fold a live-trading-interlock rejection observation.

        Mirrors :meth:`_ingest_breaker_open`: the interlock rejects a
        submit before the venue, so the command is terminally FAILED and
        (unlike a plain REJECTED) is never cleared by later live
        evidence — ``_clear_rejection`` only reopens a REJECTED target,
        never a FAILED one, so a stray late accept/fill cannot resurrect
        a command the interlock already killed.
        """
        self.terminal_status = TradeCommandStatusEnum.FAILED
        self.terminal_at = event["received_at"]
        self.last_error = event["error"] or "order_interlock_blocked"

    def _ingest_terminal(self, event: VenueEventRow) -> None:
        """Fold a terminal venue lifecycle observation."""
        raw_status = (event["status"] or "").lower()
        mapped = _TERMINAL_EVENT_STATUS_MAP.get(raw_status)
        self.terminal_status = mapped or TradeCommandStatusEnum.CANCELLED
        self.terminal_at = event["received_at"]
        self.last_error = None if mapped else f"unmapped terminal status {raw_status!r}"

    def _clear_rejection(self) -> None:
        """Clear an earlier REJECTED target once later live evidence lands."""
        if self.terminal_status is TradeCommandStatusEnum.REJECTED:
            self.terminal_status = None
            self.terminal_at = None
            self.last_error = None

    def _replace_exchange_order_id(self, exchange_order_id: str | None) -> None:
        """Store a non-empty exchange order id."""
        if exchange_order_id:
            self.exchange_order_id = exchange_order_id

    def _target_status(self, quantity: float) -> TradeCommandStatusEnum | None:
        """Resolve the best durable command status from accumulated evidence."""
        if self.terminal_status is not None:
            return self.terminal_status
        if self.max_cum is not None and self.max_cum > 0:
            return self._fill_target(quantity)
        if self.acked_at is not None:
            return TradeCommandStatusEnum.ACCEPTED
        return None

    def _fill_target(self, quantity: float) -> TradeCommandStatusEnum:
        """Resolve partial-vs-full fill state."""
        filled_completely = self.fill_complete or (
            bool(quantity)
            and self.max_cum is not None
            and self.max_cum >= quantity * (1 - _FILL_COMPLETE_REL_TOL)
        )
        if filled_completely:
            return TradeCommandStatusEnum.FILLED
        return TradeCommandStatusEnum.PARTIALLY_FILLED

    def _terminal_fields(self) -> tuple[datetime | None, str | None]:
        """Return terminal payload only when the target is terminal."""
        if self.terminal_status is not None:
            return self.terminal_at, self.last_error
        return None, None


def _max_cumulative_fill(current: float | None, candidate: float | None) -> float | None:
    """Return the greater known cumulative fill value."""
    if candidate is None:
        return current
    if current is None:
        return candidate
    return max(current, candidate)


def fold_lifecycle_advance(
    cmd: TradeCommandRow, events: list[VenueEventRow]
) -> LifecycleAdvance | None:
    """Fold a command's venue events into its target durable status.

    Client order IDs can repeat across wallets and venues. Check each
    observation against the original command before it affects the fold.
    Walks the events in observation order (``id`` ascending). The FIRST
    ``order_accepted`` supplies ``acked_at``; the LAST terminal-class
    event wins (most recent venue truth); the MAX cumulative fill
    decides partial-vs-full, with the executor-written fill status
    ``filled`` taken as authoritative completeness (the executor's
    fill-complete tolerance is looser than any cum-vs-quantity check
    here could safely be). ``order_submit_unknown`` rows deliberately
    advance nothing — the executor's verification sweep owns those.
    A rejection is NOT forever: ``order_rejected`` is excluded from
    duplicate-submit evidence precisely so the outbox may retry the
    command, so LATER accepted/fill evidence supersedes an earlier
    rejection (the retry reached the venue); other terminal classes
    have no legal retry path and are never superseded. Returns
    ``None`` when there is no advance (no evidence, or the target does
    not outrank the current status) so duplicate and out-of-order rows
    collapse idempotently.

    Args:
        cmd: Active command row being folded.
        events: The command's lifecycle venue events, ordered by id.

    Returns:
        The advance to apply, or ``None`` for no-op.
    """
    state = _LifecycleFoldState()
    for event in events:
        if matches_lifecycle_event(cmd, event):
            state.ingest(event)
    return state.to_advance(cmd)


def cancel_retirement(
    target_status: str, ended_at: datetime, cancel_created_at: datetime
) -> tuple[TradeCommandStatusEnum, str]:
    """Return a retired cancel's new status and ``last_error`` (item G2 table).

    A cancelled target counts as cancelled by this cancel only when its
    end was observed after the cancel was created; observation times are
    compared, so a target that ended earlier but was observed late counts
    as ended after the cancel. A filled or expired target rejects the
    cancel whatever the timing.

    Args:
        target_status: Terminal status of the target's create or submit command.
        ended_at: Venue observation time of the target's end.
        cancel_created_at: Creation time of the cancel command.

    Returns:
        The cancel's new status and its ``last_error`` text.
    """
    if target_status == TradeCommandStatusEnum.CANCELLED:
        if ended_at > cancel_created_at:
            return TradeCommandStatusEnum.CANCELLED, "target order ended canceled"
        return TradeCommandStatusEnum.REJECTED, "target order was already canceled"
    if target_status == TradeCommandStatusEnum.FILLED:
        return TradeCommandStatusEnum.REJECTED, "target order ended filled"
    return TradeCommandStatusEnum.REJECTED, "target order expired"


class _ReconciliationOptions(TypedDict, total=False):
    """Optional shard ownership and held-cancel monitoring configuration."""

    ownership: ShardOwnership | None
    stale_threshold_s: float
    msg_publisher: _HeartbeatPublisher | None
    max_hydrate_per_cycle: int
    order_resolution: OrderResolutionGuard | None


class ReconciliationLoop:
    """Periodic exchange reconciliation for a single executor.

    Runs as an asyncio task, polling the exchange at a configurable
    interval and comparing state with the local database.
     Under multi-instance partitioning, every
    coordinator runs a reconciliation loop per exchange but filters
    the retrieved command set by ``ownership`` so each loop only
    observes its own shards. Without the filter, two instances would
    both record success/failure on the same stale command
    double-counting the circuit breaker and duplicating logs.

    Args:
        exchange_name: Name of the exchange to reconcile.
        repository: Database repository for reading/writing state.
        trade_service: Trade service for circuit breaker feedback.
        interval_seconds: Seconds between reconciliation cycles.
        options: Optional shard ownership and held-cancel monitoring configuration.
    """

    def __init__(
        self,
        exchange_name: str,
        repository: SQLAlchemyRepository,
        trade_service: TradeService,
        interval_seconds: float = 60.0,
        **options: Unpack[_ReconciliationOptions],
    ) -> None:
        """Initialize reconciliation loop.

        Args:
            exchange_name: Exchange identifier for this reconciler.
            repository: DB repository for state queries.
            trade_service: Trade service for circuit breaker feedback.
            interval_seconds: Polling interval in seconds.
            options: Optional shard ownership, finite positive stale threshold,
                heartbeat publisher, and hydration cap of at least one.

        Raises:
            ValueError: If ``stale_threshold_s`` is not finite and positive or
                ``max_hydrate_per_cycle`` is below ``1``.
        """
        stale_threshold_s = options.get(
            "stale_threshold_s", DEFAULT_AWAITING_TARGET_STALE_THRESHOLD_S
        )
        max_hydrate_per_cycle = options.get("max_hydrate_per_cycle", DEFAULT_MAX_HYDRATE_PER_CYCLE)
        if not math.isfinite(stale_threshold_s) or stale_threshold_s <= 0.0:
            raise ValueError(
                f"stale_threshold_s must be finite and positive, got {stale_threshold_s}"
            )
        if max_hydrate_per_cycle < 1:
            raise ValueError(f"max_hydrate_per_cycle must be >= 1, got {max_hydrate_per_cycle}")
        self._exchange = exchange_name
        self._repo = repository
        self._trade_service = trade_service
        self._interval = interval_seconds
        self._ownership = options.get("ownership")
        self._running = False
        self._last_seen_shards: set[str] = set()
        self._awaiting_target_stale_threshold_s = float(stale_threshold_s)
        self._msg_publisher = options.get("msg_publisher")
        self._order_resolution = options.get("order_resolution")
        self._max_hydrate_per_cycle = max_hydrate_per_cycle
        self._stale_held_alerted: set[str] = set()
        self._hydration_error_logged: set[str] = set()
        self._hydrate_cursor: int = 0
        self._stale_awaiting_target_count: int = 0
        self._heartbeat_sequence: int = 0

    @property
    def stale_awaiting_target_count(self) -> int:
        """Return latest count of stale awaiting_target cancels on this exchange.

        Returns:
            Number of held cancels older than the stale threshold at the last pass.
        """
        return self._stale_awaiting_target_count

    async def run(self) -> None:
        """Run the reconciliation loop until cancelled.

        Executes one reconciliation cycle per interval. Errors in a
        cycle are logged and recorded as reconciliation failures.
        """
        self._running = True
        logger.info(f"ReconciliationLoop[{self._exchange}] started (interval={self._interval}s)")
        try:
            while True:
                await asyncio.sleep(self._interval)
                if not self._running:
                    break
                await self._reconcile_cycle()
        except asyncio.CancelledError:
            logger.info(f"ReconciliationLoop[{self._exchange}] cancelled")
            raise
        finally:
            self._running = False

    async def _advance_command(
        self, cmd: TradeCommandRow, advance: LifecycleAdvance, now: datetime
    ) -> bool:
        """Apply one fold advance through the lifecycle CAS.

        Carries the command's own session/sequence forward (the outbox
        TTL expiry convention) with the cycle's bus time. A lost CAS
        means another writer moved the row concurrently — the next
        cycle re-reads and re-folds, so losing is a debug-level no-op.

        Args:
            cmd: Active command row being advanced.
            advance: Fold target computed by ``fold_lifecycle_advance``.
            now: Cycle bus time.

        Returns:
            True when the CAS applied.
        """
        applied = await self._repo.advance_trade_command_lifecycle(
            public_id=cmd["public_id"],
            expected_status=cmd["status"],
            new_status=advance.status,
            bus_time=now,
            session_id=cmd["session_id"],
            sequence_id=cmd["sequence_id"],
            acked_at=advance.acked_at,
            exchange_order_id=advance.exchange_order_id,
            terminal_at=advance.terminal_at,
            last_error=advance.last_error,
        )
        if applied:
            logger.info(
                f"ReconciliationLoop[{self._exchange}] advanced command "
                f"{cmd['public_id']} {cmd['status']} -> {advance.status} "
                f"(cid={cmd['client_order_id']})"
            )
        else:
            logger.debug(
                f"ReconciliationLoop[{self._exchange}] lost lifecycle CAS for "
                f"{cmd['public_id']} (status moved concurrently); refolding next cycle"
            )
        return applied

    def _filter_owned_commands(self, commands: list[TradeCommandRow]) -> list[TradeCommandRow]:
        """Filter command rows to shards owned by this loop instance."""
        if self._ownership is None:
            return commands
        return [cmd for cmd in commands if self._ownership.owns(cmd["shard_key"])]

    def _owns_shard(self, shard_key: str) -> bool:
        """Return whether this loop instance owns a shard key."""
        return self._ownership is None or self._ownership.owns(shard_key)

    def _is_exchange_shard(self, shard_key: str) -> bool:
        """Return whether a shard key belongs to this loop's exchange."""
        parsed = parse_shard_key(shard_key)
        return parsed is not None and parsed[0] == self._exchange

    async def _load_active_commands(self, now: datetime) -> list[TradeCommandRow]:
        """Load active exchange commands visible to this loop instance."""
        commands = await self._repo.get_active_commands_for_exchange(
            exchange=self._exchange, as_of=now
        )
        return self._filter_owned_commands(commands)

    @staticmethod
    def _foldable_commands(commands: list[TradeCommandRow]) -> list[TradeCommandRow]:
        """Return active commands whose lifecycle is folded from venue events."""
        return [cmd for cmd in commands if cmd["command_type"] in _FOLD_COMMAND_TYPES]

    @staticmethod
    def _group_events_by_cid(events: list[VenueEventRow]) -> dict[str, list[VenueEventRow]]:
        """Index candidates by client ID for a subsequent command scope check."""
        events_by_cid: dict[str, list[VenueEventRow]] = {}
        for event in events:
            cid = event["client_order_id"]
            if cid:
                events_by_cid.setdefault(cid, []).append(event)
        return events_by_cid

    async def _load_events_by_cid(
        self, fold_commands: list[TradeCommandRow]
    ) -> dict[str, list[VenueEventRow]]:
        """Load and group lifecycle events for foldable commands."""
        if not fold_commands:
            return {}
        ids = list(dict.fromkeys(cmd["client_order_id"] for cmd in fold_commands))
        events = await self._repo.get_order_lifecycle_events(ids)
        return self._group_events_by_cid(events)

    @staticmethod
    def _command_events(
        cmd: TradeCommandRow, events_by_cid: dict[str, list[VenueEventRow]]
    ) -> list[VenueEventRow]:
        """Return fold-visible events for a command."""
        if cmd["command_type"] not in _FOLD_COMMAND_TYPES:
            return []
        return [
            event
            for event in events_by_cid.get(cmd["client_order_id"], [])
            if matches_lifecycle_event(cmd, event)
        ]

    @staticmethod
    def _command_advance(
        cmd: TradeCommandRow, events_by_cid: dict[str, list[VenueEventRow]]
    ) -> LifecycleAdvance | None:
        """Return a lifecycle advance for a foldable command."""
        if cmd["status"] not in _FOLD_SOURCE_STATUSES:
            return None
        return fold_lifecycle_advance(cmd, events_by_cid.get(cmd["client_order_id"], []))

    async def _advance_foldable_commands(
        self,
        fold_commands: list[TradeCommandRow],
        events_by_cid: dict[str, list[VenueEventRow]],
        now: datetime,
    ) -> int:
        """Apply lifecycle advances for foldable commands."""
        advanced = 0
        for cmd in fold_commands:
            advance = self._command_advance(cmd, events_by_cid)
            if advance is not None and await self._advance_command(cmd, advance, now):
                advanced += 1
        return advanced

    async def _resurrect_falsely_rejected(self, now: datetime) -> int:
        """Restore REJECTED commands with later live evidence in their own scope.

        Restart-proof backstop for the false-absence-rejection heal: the
        executor's in-memory restore queue dies with its process, but a
        durably REJECTED row with an ``order_accepted``/``fill_observed``
        event LATER than its rejection is proof the rejection was wrong
        (or legally retried) — terminal rows are invisible to the normal
        fold (the active-command read excludes them), so without this
        pass they would stay wrong forever and the paired-leg backstop
        would keep projecting a false terminal. Resurrection CAS-es the
        row to ACCEPTED with the stale terminal stamp cleared; the NEXT
        cycle's fold re-derives the true state from the full event
        history. The repository scopes both rejection and live evidence
        before limiting candidates so a foreign match cannot starve this pass.

        Args:
            now: Cycle bus time.

        Returns:
            Number of rows resurrected.
        """
        rows = await self._repo.get_rejected_commands_with_later_live_evidence(self._exchange)
        if self._ownership is not None:
            rows = [cmd for cmd in rows if self._ownership.owns(cmd["shard_key"])]
        resurrected = 0
        for cmd in rows:
            applied = await self._repo.advance_trade_command_lifecycle(
                public_id=cmd["public_id"],
                expected_status=TradeCommandStatusEnum.REJECTED,
                new_status=TradeCommandStatusEnum.ACCEPTED,
                bus_time=now,
                session_id=cmd["session_id"],
                sequence_id=cmd["sequence_id"],
                acked_at=now,
                last_error="resurrected: live venue evidence postdates the rejection",
                clear_terminal_at=True,
            )
            if applied:
                resurrected += 1
                logger.warning(
                    f"ReconciliationLoop[{self._exchange}] RESURRECTED command "
                    f"{cmd['public_id']} (cid={cmd['client_order_id']}) — rejected "
                    f"durably but live venue evidence postdates the rejection"
                )
        return resurrected

    async def _retire_ended_cancels(
        self, commands: list[TradeCommandRow], now: datetime
    ) -> set[str]:
        """Retire active cancel commands whose target order has ended.

        Item G2: a cancel in ``dispatched``, ``direct_dispatched`` or
        ``accepted`` whose create or submit command is terminal with
        venue evidence leaves its stale state. Pre-dispatch ``created``
        and ``awaiting_target`` cancels are never touched.

        Args:
            commands: Active commands of this cycle.
            now: Cycle bus time.

        Returns:
            Public ids of the cancels retired in this cycle, which the
            stale report skips.
        """
        retired: set[str] = set()
        for cmd in commands:
            if cmd["command_type"] != _CANCEL_COMMAND_TYPE:
                continue
            if cmd["status"] not in _CANCEL_RETIREMENT_SOURCE_STATUSES:
                continue
            if await self._retire_cancel(cmd, now):
                retired.add(cmd["public_id"])
        return retired

    async def _retire_cancel(self, cmd: TradeCommandRow, now: datetime) -> bool:
        """Retire one cancel from its target's venue-evidenced outcome.

        The cancel stays unchanged, so that its stale warning continues,
        when the target command is missing, not terminal, ``rejected`` or
        ``failed``, or terminal without venue evidence (a local cancel or
        expiry). A raising lookup skips the row for this cycle; a lost CAS
        skips it as in the fold.

        Args:
            cmd: Active cancel command.
            now: Cycle bus time.

        Returns:
            True when the lifecycle CAS applied.
        """
        client_order_id = cmd["client_order_id"]
        try:
            target = await self._repo.get_active_create_command_by_client_order_id(
                client_order_id, self._exchange, scope=cmd
            )
            ended_at = (
                None
                if target is None
                else await target_end_time(
                    _TargetEvents(self._repo, target), target["status"], client_order_id
                )
            )
        except Exception:
            logger.exception(
                f"ReconciliationLoop[{self._exchange}] cancel retirement lookup failed for "
                f"{cmd['public_id']} (cid={client_order_id}); skipped this cycle"
            )
            return False
        if target is None or ended_at is None:
            return False
        new_status, last_error = cancel_retirement(target["status"], ended_at, cmd["created_at"])
        applied = await self._repo.advance_trade_command_lifecycle(
            public_id=cmd["public_id"],
            expected_status=cmd["status"],
            new_status=new_status,
            bus_time=now,
            session_id=cmd["session_id"],
            sequence_id=cmd["sequence_id"],
            terminal_at=ended_at,
            last_error=last_error,
        )
        if applied:
            logger.info(
                f"ReconciliationLoop[{self._exchange}] retired cancel {cmd['public_id']} "
                f"{cmd['status']} -> {new_status} (cid={client_order_id}): {last_error}"
            )
        else:
            logger.debug(
                f"ReconciliationLoop[{self._exchange}] lost lifecycle CAS for cancel "
                f"{cmd['public_id']} (status moved concurrently); retrying next cycle"
            )
        return applied

    def _is_stale(self, cmd: TradeCommandRow, now: datetime) -> bool:
        """Return whether a command is old enough for stale reporting."""
        age = (now - cmd["created_at"]).total_seconds()
        return age > self._interval * 3

    def _report_stale(self, cmd: TradeCommandRow, age: float, events: list[VenueEventRow]) -> bool:
        """Report one over-age command according to its evidence class.

        Zero evidence WARNs (true anomaly: dispatched but the venue
        plane never heard of it — the executor verification sweep's
        work queue). Unknown-only evidence is INFO (the sweep is
        already verifying it). Real evidence is silent: the fold owns
        those rows and an old open order is healthy. The caller passes
        an EMPTY event list for non-fold command types (a cancel shares
        the original order's cid, and the create's evidence must not
        silence a stuck cancel), so those keep the legacy WARN.

        Args:
            cmd: The over-age command row.
            age: Command age in seconds.
            events: The command's lifecycle events (possibly empty).

        Returns:
            True when the command was reported as stale.
        """
        if not events:
            logger.warning(
                f"ReconciliationLoop[{self._exchange}] stale command "
                f"{cmd['public_id']} status={cmd['status']} age={age:.0f}s "
                f"shard={cmd['shard_key']} — no venue evidence"
            )
            return True
        if all(event["event_type"] == "order_submit_unknown" for event in events):
            logger.info(
                f"ReconciliationLoop[{self._exchange}] command {cmd['public_id']} "
                f"age={age:.0f}s remains UNKNOWN (executor verification pending)"
            )
            return True
        return False

    async def _hydrate_awaiting_target_cancels(
        self, commands: list[TradeCommandRow], now: datetime
    ) -> set[str]:
        """Resolve and CAS-hydrate held awaiting_target cancels in this cycle.

        ``commands`` is already scoped to ``self._exchange`` and filtered by
        ``self._ownership``. Processing is capped by ``_max_hydrate_per_cycle``
        per pass, and repeated lookup/CAS errors for the same row log once per
        failing episode while leaving the row held. The capped window starts at
        a rotating cursor over the held rows ordered by creation time and
        public id, so rows that stay unresolved at the head of the list cannot
        starve the rows behind them when more than the cap are held.

        Args:
            commands: Owned active commands for this exchange.
            now: Cycle bus timestamp.

        Returns:
            Public ids of cancels hydrated to ``created`` in this pass.
        """
        awaiting = [
            cmd
            for cmd in commands
            if cmd["command_type"] == _CANCEL_COMMAND_TYPE
            and cmd["status"] == TradeCommandStatusEnum.AWAITING_TARGET
        ]
        if not awaiting:
            self._hydration_error_logged.clear()
            return set()
        self._hydration_error_logged.intersection_update({cmd["public_id"] for cmd in awaiting})
        awaiting.sort(key=lambda cmd: (cmd["created_at"], cmd["public_id"]))
        start = self._hydrate_cursor % len(awaiting)
        window = (awaiting[start:] + awaiting[:start])[: self._max_hydrate_per_cycle]
        self._hydrate_cursor = start + len(window)
        hydrated: set[str] = set()
        for cmd in window:
            public_id = cmd["public_id"]
            stamp = CancelHydrationStamp(
                bus_time=now,
                session_id=cmd["session_id"],
                sequence_id=cmd["sequence_id"],
            )
            outcome = await resolve_and_hydrate_awaiting_target_cancel(
                self._repo,
                cmd,
                stamp,
                log_error=public_id not in self._hydration_error_logged,
            )
            if outcome == "error":
                self._hydration_error_logged.add(public_id)
                continue
            self._hydration_error_logged.discard(public_id)
            if outcome == "hydrated":
                hydrated.add(public_id)
        return hydrated

    def _collect_stale_report(
        self,
        commands: list[TradeCommandRow],
        events_by_cid: dict[str, list[VenueEventRow]],
        now: datetime,
    ) -> tuple[int, set[str]]:
        """Report stale commands and return count plus observed shards."""
        stale_count = 0
        seen_shards: set[str] = set()
        for cmd in commands:
            seen_shards.add(cmd["shard_key"])
            if cmd["status"] == TradeCommandStatusEnum.AWAITING_TARGET:
                continue
            if not self._is_stale(cmd, now):
                continue
            age = (now - cmd["created_at"]).total_seconds()
            if self._report_stale(cmd, age, self._command_events(cmd, events_by_cid)):
                stale_count += 1
        return stale_count, seen_shards

    def _check_stale_awaiting_target_cancels(
        self, commands: list[TradeCommandRow], now: datetime
    ) -> list[TradeCommandRow]:
        """Detect stale awaiting_target cancels and log once per row per episode."""
        threshold = self._awaiting_target_stale_threshold_s
        stale = [
            cmd
            for cmd in commands
            if cmd["command_type"] == _CANCEL_COMMAND_TYPE
            and cmd["status"] == TradeCommandStatusEnum.AWAITING_TARGET
            and (now - cmd["created_at"]).total_seconds() >= threshold
        ]
        self._stale_awaiting_target_count = len(stale)
        self._trade_service.record_stale_awaiting_target_count(self._exchange, len(stale))
        stale_ids = {cmd["public_id"] for cmd in stale}
        self._stale_held_alerted.intersection_update(stale_ids)
        for cmd in stale:
            public_id = cmd["public_id"]
            if public_id in self._stale_held_alerted:
                continue
            age = (now - cmd["created_at"]).total_seconds()
            logger.warning(
                f"ReconciliationLoop[{self._exchange}] stale awaiting_target cancel "
                f"{public_id} cid={cmd['client_order_id']} plan={cmd.get('plan_public_id')} "
                f"shard={cmd['shard_key']} age={age:.0f}s threshold={threshold:.0f}s — "
                "target venue order id unresolved"
            )
            self._stale_held_alerted.add(public_id)
        return stale

    async def _publish_held_cancel_heartbeat(
        self, stale_held: list[TradeCommandRow], now: datetime
    ) -> None:
        """Publish HEALTHY or WARNING component heartbeat for held cancels."""
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = heartbeat_topic(RECONCILER_HEARTBEAT_COMPONENT, self._exchange)
        self._heartbeat_sequence += 1
        status = HealthStatusEnum.WARNING if stale_held else HealthStatusEnum.HEALTHY
        lag_ms = (
            int(max((now - cmd["created_at"]).total_seconds() for cmd in stale_held) * 1000)
            if stale_held
            else 0
        )
        guards = self._order_resolution_health(now)
        stale_ids: list[JsonValue] = [
            cmd["public_id"] for cmd in stale_held[:_MAX_HEARTBEAT_STALE_IDS]
        ]
        meta: JsonObject = {
            "origin": "reconciler",
            "exchange": self._exchange,
            "stale_awaiting_target_count": len(stale_held),
            "threshold_seconds": self._awaiting_target_stale_threshold_s,
            "stale_command_ids": stale_ids,
        }
        if guards.status != HealthStatusEnum.HEALTHY:
            status = guards.status
            lag_ms = max(lag_ms, int(guards.oldest_seconds * 1000))
        meta.update(guards.meta)
        try:
            tracker = publisher.tracker
            frame = HeartbeatData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence(topic),
                component=f"{RECONCILER_HEARTBEAT_COMPONENT}.{self._exchange}",
                sequence=self._heartbeat_sequence,
                status=status,
                lag_ms=lag_ms,
                meta=meta,
            )
            await publisher.send(topic, frame)
        except Exception:
            logger.exception(
                f"ReconciliationLoop[{self._exchange}] held-cancel heartbeat publish failed"
            )

    def _order_resolution_health(self, now: datetime) -> GuardHealth:
        """Report unresolved order guards: WARNING after two minutes, ERROR after fifteen."""
        guard = self._order_resolution
        if guard is None:
            return GuardHealth(HealthStatusEnum.HEALTHY, 0.0)
        return guard.health(self._exchange, now)

    def _log_cycle_result(self, advanced: int, stale_count: int) -> None:
        """Emit reconciliation cycle summary logs."""
        if advanced > 0:
            logger.info(
                f"ReconciliationLoop[{self._exchange}] folded {advanced} command "
                f"lifecycle advances from venue evidence"
            )
        if stale_count > 0:
            logger.info(f"ReconciliationLoop[{self._exchange}] found {stale_count} stale commands")

    def _record_cycle_successes(self, seen_shards: set[str]) -> None:
        """Record reconciliation success for every shard seen this cycle."""
        self._last_seen_shards.update(seen_shards)
        for shard_key in seen_shards:
            self._trade_service.record_recon_success(shard_key)

    def _failure_shards(self) -> set[str]:
        """Return real shard keys that should receive a cycle failure."""
        candidates = self._last_seen_shards | self._trade_service.known_shard_keys()
        return {
            shard_key
            for shard_key in candidates
            if self._is_exchange_shard(shard_key) and self._owns_shard(shard_key)
        }

    def _record_cycle_failure(self) -> None:
        """Record a reconciliation failure and log shard halt transitions."""
        logger.exception(f"ReconciliationLoop[{self._exchange}] cycle failed")
        failure_shards = self._failure_shards()
        if not failure_shards:
            logger.error(
                f"ReconciliationLoop[{self._exchange}] cycle failed with no known real shard "
                f"to mark"
            )
            return
        for shard_key in sorted(failure_shards):
            halted = self._trade_service.record_recon_failure(shard_key)
            if halted:
                logger.error(
                    f"ReconciliationLoop[{self._exchange}] shard {shard_key} HALTED "
                    f"due to consecutive reconciliation failures"
                )

    async def _reconcile_cycle(self) -> None:
        """Execute one reconciliation cycle.

        Queries active commands, folds venue evidence into durable
        status advances, reports genuinely stale rows, and records
        success/failure for the circuit breaker.
        """
        now = datetime.now(UTC)
        try:
            active_cmds = await self._load_active_commands(now)
            fold_cmds = self._foldable_commands(active_cmds)
            events_by_cid = await self._load_events_by_cid(fold_cmds)
            advanced = await self._advance_foldable_commands(fold_cmds, events_by_cid, now)
            retired = await self._retire_ended_cancels(active_cmds, now)
            advanced += await self._resurrect_falsely_rejected(now)
            hydrated = await self._hydrate_awaiting_target_cancels(active_cmds, now)
            advanced += len(hydrated)
            excluded = retired | hydrated
            reportable = [cmd for cmd in active_cmds if cmd["public_id"] not in excluded]
            stale_count, seen_shards = self._collect_stale_report(reportable, events_by_cid, now)
            stale_held = self._check_stale_awaiting_target_cancels(reportable, now)
            await self._publish_held_cancel_heartbeat(stale_held, now)
            seen_shards.update(
                cmd["shard_key"] for cmd in active_cmds if cmd["public_id"] in excluded
            )
            self._log_cycle_result(advanced, stale_count)
            self._record_cycle_successes(seen_shards)
            logger.debug(f"ReconciliationLoop[{self._exchange}] cycle completed OK")
        except Exception:
            self._record_cycle_failure()

    def stop(self) -> None:
        """Signal the reconciliation loop to stop."""
        self._running = False
