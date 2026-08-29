"""Trade domain service for in-memory trade runtime projections.

TradeService consumes VenueEvent-shaped rows and updates per-shard
command state, position state, cash and turnover state, execution
deduplication, and reconciliation circuit-breaker counters. It exposes
the live read model used inside the trade runtime and produces snapshots
that TraderCoordinator persists as TradeProjectionCheckpoint rows.
Canonical Order and Execution rows are persisted on the
executor / exchange-client path.
"""

import json
import math
from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import TypedDict

from loguru import logger

from snapper.application.portfolio.average_cost import CycleTransition
from snapper.application.portfolio.average_cost import apply_fill
from snapper.application.portfolio.average_cost import classify_transition
from snapper.application.portfolio.fill_booking import FillApplicationResult
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import FillEconomicFingerprintInput
from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import cash_fee
from snapper.application.portfolio.fill_booking import fill_booking_amounts_are_valid
from snapper.application.portfolio.fill_booking import fill_economic_fingerprint
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository_types import AccrualLedgerRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import execution_amounts_are_valid

TERMINAL_STATUSES: Final[frozenset[str]] = frozenset(
    {
        TradeCommandStatusEnum.FILLED,
        TradeCommandStatusEnum.CANCELLED,
        TradeCommandStatusEnum.EXPIRED,
        TradeCommandStatusEnum.REJECTED,
        TradeCommandStatusEnum.FAILED,
    }
)

FILL_EVENT_TYPES: Final[frozenset[str]] = frozenset({"fill_observed"})


@dataclass
class PositionProjection:
    """In-memory projection of position state for a single shard.

    Updated on every confirmed fill. Read by TradingEngineService for
    sizing, risk, and stop-loss decisions.

    ``position_opened_at`` records the venue timestamp at which the
    current open cycle was opened (zero-crossing on the long or short
    side). It is reset to ``None`` whenever the position returns to
    flat. The funding accrual subsystem (the funding fee model)
    uses it to clamp catch-up boundaries to the current open cycle so
    accruals from a previous cycle do not retro-charge a freshly
    reopened position.
    """

    position_qty: float = 0.0
    entry_price: float | None = None
    realized_pnl: float = 0.0
    position_opened_at: datetime | None = None


@dataclass
class CommandState:
    """In-memory state of the active (non-terminal) trade command for a shard.

    Read by TradingEngineService to determine if an order is in-flight.
    """

    command_public_id: str | None = None
    status: str | None = None
    client_order_id: str | None = None
    exchange_order_id: str | None = None
    in_flight: bool = False


@dataclass
class ShardState:
    """Aggregate in-memory state for a single shard_key.

    ``active_cycle_public_id`` and ``active_cycle_max_qty`` cache the
    public_id and peak absolute quantity of the current open
    ``position_cycles`` row for this shard. The trader (not TradeService)
    hydrates these fields at fill-sync time and at startup reconciliation
    so the hot path can issue close/flip/update_max_qty calls without
    an extra DB lookup. The cache is authoritative while live; on
    process restart the trader re-reads DB to rebuild it, because
    checkpoint persistence does not cover these two fields.
    """

    position: PositionProjection = field(default_factory=PositionProjection)
    command: CommandState = field(default_factory=CommandState)
    cash: float = 10_000.0
    peak_equity: float = 10_000.0
    turnover: float = 0.0
    last_venue_event_id: int = 0
    seen_exec_ids: OrderedDict[str, None] = field(default_factory=OrderedDict)
    seen_exec_fingerprints: dict[str, tuple[object, ...]] = field(default_factory=dict)
    halted: bool = False
    halt_reasons: set[str] = field(default_factory=set)
    recon_failure_count: int = 0
    active_cycle_public_id: str | None = None
    active_cycle_max_qty: float = 0.0


@dataclass(frozen=True)
class _FillEconomics:
    """Precomputed economic transition shared by preflight and mutation."""

    side: str
    fill_size: float
    fill_price: float
    signed_qty: float
    cash_fee_amount: float
    event_time: datetime


class FillProjection(TypedDict):
    """Fill-derived shard state produced by a chronological venue-event replay.

    Carries exactly the fields a dropped fill corrupts and a from-scratch
    venue-event replay reconstructs. R9 gap recovery overlays these onto a
    live shard without disturbing command identity or ``peak_equity`` (which
    venue events cannot carry and the checkpoint restore owns).
    """

    position_qty: float
    entry_price: float | None
    position_opened_at: datetime | None
    realized_pnl: float
    cash: float
    turnover: float
    seen_exec_ids: OrderedDict[str, None]
    seen_exec_fingerprints: dict[str, tuple[object, ...]]
    last_venue_event_id: int


class TradeService:
    """In-memory trade runtime projection service.

    Maintains per-shard order lifecycle state, position state, recovery
    watermarks, and circuit-breaker counters. Exposes read-model accessors
    for the runtime and produces checkpoint snapshots consumed by
    TraderCoordinator.
    """

    def __init__(self, initial_cash: float = 10_000.0) -> None:
        """Initialize trade service.

        Args:
            initial_cash: Default cash for new shards.
        """
        self._shards: dict[str, ShardState] = {}
        self._initial_cash = initial_cash

    def _get_or_create_shard(self, shard_key: str) -> ShardState:
        """Get existing shard state or create a new one."""
        if shard_key not in self._shards:
            self._shards[shard_key] = ShardState(
                cash=self._initial_cash,
                peak_equity=self._initial_cash,
            )
        return self._shards[shard_key]

    def known_shard_keys(self) -> set[str]:
        """Return shard keys that already have in-memory state.

        Returns:
            Snapshot of materialized trading shard keys.
        """
        return set(self._shards)

    def get_position(self, shard_key: str) -> PositionProjection:
        """Read model: current position for engine sizing/risk decisions.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            PositionProjection with current quantity, entry price, and
            realized PnL.
        """
        return self._get_or_create_shard(shard_key).position

    def add_funding_accrual(self, shard_key: str, amount: float) -> None:
        """Apply a funding/rollover charge to shard state.

        Deducts ``amount`` from cash and realized PnL. Positive values
        represent charges (reduce cash), negative values represent
        credits (increase cash). The caller is responsible for
        persisting the ``AccrualLedger`` row before calling this method
        so that crash recovery can replay from the ledger.

        Args:
            shard_key: Unique identifier for the trading shard.
            amount: Signed charge in the notional asset. Positive
                means the position holder pays, negative means the
                holder receives.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.cash -= amount
        shard.position.realized_pnl -= amount

    def replay_funding_accruals(self, shard_key: str, accruals: list[AccrualLedgerRow]) -> None:
        """Replay persisted accrual rows into shard state for crash recovery.

        Called during ``_recover_from_checkpoints`` to re-apply accrual
        charges that were committed to the ledger but not yet captured
        in the most recent checkpoint snapshot.

        Args:
            shard_key: Unique identifier for the trading shard.
            accruals: Ordered list of accrual rows from the recovery
                window (checkpoint_at, now].
        """
        for row in accruals:
            self.add_funding_accrual(shard_key, row["amount"])

    def get_command_state(self, shard_key: str) -> CommandState:
        """Read model: current command state for engine in-flight guard.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            CommandState with current order status and in-flight flag.
        """
        return self._get_or_create_shard(shard_key).command

    def get_equity(self, shard_key: str) -> float:
        """Read model: current cash (equity without mark-to-market).

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            Current cash balance for the shard.
        """
        return self._get_or_create_shard(shard_key).cash

    def get_peak_equity(self, shard_key: str) -> float:
        """Read model: peak equity for drawdown calculation.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            Historical peak equity watermark for the shard.
        """
        return self._get_or_create_shard(shard_key).peak_equity

    def is_halted(self, shard_key: str) -> bool:
        """Read model: whether the shard is halted by circuit breaker.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            True if the shard is currently halted.
        """
        return self._get_or_create_shard(shard_key).halted

    def register_command(self, shard_key: str, cmd: TradeCommandRow) -> None:
        """Register a newly created trade command in the in-memory state.

        Use when a caller has already inserted a ``TradeCommand`` row
        and needs the runtime projection to reflect the command as
        in-flight.

        Args:
            shard_key: Unique identifier for the trading shard.
            cmd: Trade command row containing public_id, status, and
                client_order_id fields.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.command = CommandState(
            command_public_id=cmd["public_id"],
            status=cmd["status"],
            client_order_id=cmd["client_order_id"],
            in_flight=True,
        )

    def apply_venue_event(self, event: VenueEventRow) -> FillApplicationResult | None:
        """Apply a venue event to the in-memory projection.

        Handles all event types: order_accepted, order_rejected,
        fill_observed, order_terminal, order_submit_unknown and
        order_breaker_open (a rejection-equivalent terminal — the live
        REJECTED publish released engine intent, so replay and
        checkpoint recovery must converge to the same terminal state).
        Updates position, command state, cash, and watermark.

        Args:
            event: Venue event row to apply. Must contain shard_key,
                event_type, and id fields at minimum.

        Returns:
            Fill outcome for a fill event, otherwise None for lifecycle events.
        """
        shard = self._get_or_create_shard(event["shard_key"])
        return self._apply_event_to_shard(shard, event)

    def _apply_event_to_shard(
        self, shard: ShardState, event: VenueEventRow
    ) -> FillApplicationResult | None:
        """Dispatch one venue event onto a specific shard, enforcing id ordering.

        Shared by :meth:`apply_venue_event` (live/delta replay onto the stored
        shard) and :meth:`project_fill_state_from_events` (replay onto a
        throwaway shard), so both honour the monotonic-id guard and identical
        per-type handling.
        """
        event_type = event["event_type"]
        event_id = event["id"]

        if event_id <= shard.last_venue_event_id:
            if event_type == "fill_observed":
                return FillApplicationResult.DUPLICATE
            return None

        result: FillApplicationResult | None = None
        if event_type == "order_accepted":
            self._apply_order_accepted(shard, event)
        elif event_type in ("order_rejected", "order_breaker_open", "order_interlock_blocked"):
            self._apply_order_terminal(shard, event)
        elif event_type == "fill_observed":
            result = self._apply_fill(shard, event)
        elif event_type == "order_terminal":
            self._apply_order_terminal(shard, event)
        elif event_type == "order_submit_unknown":
            self._apply_order_submit_unknown(event)
        else:
            logger.warning(f"TradeService: unknown venue event type: {event_type}")

        if result != FillApplicationResult.UNSAFE:
            shard.last_venue_event_id = event_id
        return result

    def reset_shard(self, shard_key: str) -> None:
        """Replace a shard's in-memory state with a fresh projection.

        Used by R9 venue-plane gap recovery before a from-scratch chronological
        replay, so the rebuild starts from the canonical ``self._initial_cash``
        with no carried-over position, cash, dedup, or watermark state.

        Args:
            shard_key: Shard to reset.
        """
        self._shards[shard_key] = ShardState(
            cash=self._initial_cash,
            peak_equity=self._initial_cash,
        )

    @staticmethod
    def _fill_event_fingerprint(event: VenueEventRow) -> tuple[object, ...]:
        """Return every state-affecting field under a venue fill identity."""
        return fill_economic_fingerprint(
            FillEconomicFingerprintInput(
                client_order_id=event.get("client_order_id"),
                exchange_order_id=event.get("exchange_order_id"),
                side=event.get("side"),
                fill_size=event.get("fill_size"),
                fill_price=event.get("fill_price"),
                fee=event.get("fee"),
                fee_asset=event.get("fee_asset"),
            )
        )

    @classmethod
    def fill_event_batch_is_consistent(cls, events: list[VenueEventRow]) -> bool:
        """Reject two payloads that claim the same exec/trade identity.

        Args:
            events: Venue events whose fill identities and payloads are compared.

        Returns:
            True when every reused fill identity has one economic fingerprint.
        """
        fingerprints: dict[str, tuple[object, ...]] = {}
        for event in events:
            if event.get("event_type") != "fill_observed":
                continue
            fingerprint = cls._fill_event_fingerprint(event)
            keys = cls._fill_identity_keys(event)
            incumbents = [fingerprints[key] for key in keys if key in fingerprints]
            if any(incumbent != fingerprint for incumbent in incumbents):
                return False
            for key in keys:
                fingerprints[key] = fingerprint
        return True

    @staticmethod
    def dedup_fill_events(events: list[VenueEventRow]) -> list[VenueEventRow]:
        """Drop redelivered duplicate fill_observed rows by identity, order-preserving.

        A from-scratch venue replay can span a shard's whole history. The live
        ``_dedup_fill`` set is bounded (10k, FIFO-evicted), so two duplicate
        fill rows (the same fill redelivered after a publish retry) separated by
        more than that window would each apply and double-book. This collapses
        later duplicates UP FRONT with an unbounded set — mirroring
        ``_dedup_fill``'s either-key identity (exec_id OR trade_id, else the
        client_order_id+size+price fallback) — so a single-pass replay is exact
        regardless of history length. Non-fill lifecycle events pass through.

        Args:
            events: Id-ordered venue events to replay.

        Returns:
            The events with duplicate fill identities removed (first kept).
        """
        if not TradeService.fill_event_batch_is_consistent(events):
            raise ValueError("conflicting duplicate fill payloads")
        seen: set[str] = set()
        result: list[VenueEventRow] = []
        for event in events:
            if event["event_type"] != "fill_observed":
                result.append(event)
                continue
            keys = TradeService._fill_identity_keys(event)
            if any(key in seen for key in keys):
                seen.update(keys)
                continue
            seen.update(keys)
            result.append(event)
        return result

    def project_fill_state_from_events(self, events: list[VenueEventRow]) -> FillProjection:
        """Replay events into a THROWAWAY shard and return fill-derived state.

        Applies the full id-ordered venue-event history to a fresh
        ``ShardState`` that is NOT stored in ``self._shards`` (no global
        mutation), so checkpoint-path gap recovery can overlay only the
        fill-derived fields onto the live shard without disturbing the command
        identity and ``peak_equity`` the checkpoint restore established. Cash
        reconstructs exactly as the live path builds it
        (``self._initial_cash`` + fill flows).

        Args:
            events: Full id-ordered ``fill_observed``/lifecycle venue events.

        Returns:
            The fill-derived projection for overlay.
        """
        temp = ShardState(cash=self._initial_cash, peak_equity=self._initial_cash)
        for event in self.dedup_fill_events(events):
            if self._apply_event_to_shard(temp, event) == FillApplicationResult.UNSAFE:
                raise ValueError("unsafe fill transition in durable replay")
        return {
            "position_qty": temp.position.position_qty,
            "entry_price": temp.position.entry_price,
            "position_opened_at": temp.position.position_opened_at,
            "realized_pnl": temp.position.realized_pnl,
            "cash": temp.cash,
            "turnover": temp.turnover,
            "seen_exec_ids": temp.seen_exec_ids,
            "seen_exec_fingerprints": temp.seen_exec_fingerprints,
            "last_venue_event_id": temp.last_venue_event_id,
        }

    def fill_transitions_are_safe(
        self,
        events: list[VenueEventRow],
        *,
        shard_key: str | None = None,
    ) -> bool:
        """Preflight an event sequence on isolated state without consuming it.

        Args:
            events: Venue events to replay against an isolated candidate shard.
            shard_key: Existing shard whose state seeds the candidate, if any.

        Returns:
            True when every replayed fill transition leaves finite safe state.
        """
        current = self._shards.get(shard_key) if shard_key is not None else None
        candidate = (
            deepcopy(current)
            if current is not None
            else ShardState(
                cash=self._initial_cash,
                peak_equity=self._initial_cash,
            )
        )
        for event in self.dedup_fill_events(events):
            if self._apply_event_to_shard(candidate, event) == FillApplicationResult.UNSAFE:
                return False
        return True

    def overlay_fill_state(self, shard_key: str, projection: FillProjection) -> None:
        """Overlay gap-corrected fill-derived fields onto a live shard.

        Copies ONLY the fill-derived projection (position, entry, opened-at,
        realized PnL, cash, turnover, dedup set, watermark) produced by a
        chronological venue-event replay, leaving command identity and
        ``peak_equity`` exactly as the checkpoint restore left them. Used by
        checkpoint-path R9 recovery to correct a fill dropped under the scalar
        watermark without changing non-fill recovery semantics.

        Args:
            shard_key: Shard to correct.
            projection: Fill-derived state from
                :meth:`project_fill_state_from_events`.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.position.position_qty = projection["position_qty"]
        shard.position.entry_price = projection["entry_price"]
        shard.position.position_opened_at = projection["position_opened_at"]
        shard.position.realized_pnl = projection["realized_pnl"]
        shard.cash = projection["cash"]
        shard.turnover = projection["turnover"]
        shard.seen_exec_ids = projection["seen_exec_ids"]
        shard.seen_exec_fingerprints = projection["seen_exec_fingerprints"]
        shard.last_venue_event_id = projection["last_venue_event_id"]

    def _apply_order_accepted(self, shard: ShardState, event: VenueEventRow) -> None:
        """Update command state on venue acceptance."""
        shard.command.status = TradeCommandStatusEnum.ACCEPTED
        shard.command.exchange_order_id = event.get("exchange_order_id")

    def _apply_order_submit_unknown(self, event: VenueEventRow) -> None:
        """Hold command state on an ambiguous submit outcome.

        The submit failed in a way where the order MAY exist on the
        venue. Deliberately changes nothing: the command
        stays non-terminal (in_flight remains True), no rejection is
        recorded, and only the watermark advances — so a checkpoint
        replay reproduces the held state instead of warning about an
        unrecognized event type. Resolution arrives later as a regular
        order_accepted or order_rejected event from the executor's
        venue verification.
        """
        logger.warning(
            f"TradeService: order submit UNKNOWN for "
            f"{event.get('client_order_id')} on {event['shard_key']} — "
            f"holding command state until venue verification resolves"
        )

    def _apply_fill(self, shard: ShardState, event: VenueEventRow) -> FillApplicationResult:
        """Apply one safe, novel positive fill without partial state mutation."""
        fill_size = event.get("fill_size")
        fill_price = event.get("fill_price")
        raw_fee = event.get("fee")
        fee = 0.0 if raw_fee is None else raw_fee
        cumulative = event.get("cum_fill_size")
        total_size = fill_size if cumulative is None else cumulative
        side = str(event.get("side") or "").lower()
        event_time = event.get("venue_timestamp") or event.get("received_at")
        if (
            isinstance(fill_size, bool)
            or not isinstance(fill_size, int | float)
            or isinstance(fill_price, bool)
            or not isinstance(fill_price, int | float)
            or isinstance(fee, bool)
            or not isinstance(fee, int | float)
            or isinstance(total_size, bool)
            or not isinstance(total_size, int | float)
            or not isinstance(event_time, datetime)
            or not execution_amounts_are_valid(
                size=float(total_size),
                price=float(fill_price),
                last_size=float(fill_size),
                last_price=float(fill_price),
                fee=float(fee),
            )
            or fill_size <= 0.0
        ):
            return FillApplicationResult.UNSAFE
        fee_asset = event.get("fee_asset")
        base_asset = native_base_asset(event["instrument"])
        quantity_unit = resolve_position_quantity_unit(event["exchange"])
        if not fill_booking_amounts_are_valid(
            FillBookingInput(
                side=side,
                fill_size=float(fill_size),
                fill_price=float(fill_price),
                fee=float(fee),
                fee_asset=fee_asset,
                base_asset=base_asset,
                quantity_unit=quantity_unit,
            )
        ):
            return FillApplicationResult.UNSAFE
        duplicate_result = self._fill_duplicate_result(shard, event)
        if duplicate_result is not None:
            return duplicate_result
        signed_qty = booked_signed_quantity(
            side,
            float(fill_size),
            float(fee),
            fee_asset,
            base_asset,
            quantity_unit,
        )
        resolved_cash_fee = cash_fee(
            float(fill_size),
            float(fee),
            fee_asset,
            base_asset,
            quantity_unit,
        )
        economics = _FillEconomics(
            side=side,
            fill_size=float(fill_size),
            fill_price=float(fill_price),
            signed_qty=signed_qty,
            cash_fee_amount=resolved_cash_fee,
            event_time=event_time,
        )
        if not self._fill_transition_is_finite(shard, event, economics):
            return FillApplicationResult.UNSAFE
        self._record_fill_identity(shard, event)
        self._apply_fill_economics(shard, event, economics)
        return FillApplicationResult.APPLIED

    @staticmethod
    def _fill_identity_keys(event: VenueEventRow) -> tuple[str, ...]:
        """Return every dedup identity carried by one fill event."""
        keys = tuple(str(key) for key in (event.get("exec_id"), event.get("trade_id")) if key)
        if keys:
            return keys
        fallback = (
            f"fallback-{event.get('client_order_id')}"
            f"-{event.get('cum_fill_size')}"
            f"-{event.get('fill_size')}-{event.get('fill_price')}"
        )
        return (fallback,)

    @classmethod
    def _fill_duplicate_result(
        cls,
        shard: ShardState,
        event: VenueEventRow,
    ) -> FillApplicationResult | None:
        """Distinguish an identical replay from a conflicting identity reuse."""
        fingerprint = cls._fill_event_fingerprint(event)
        duplicate = False
        keys = cls._fill_identity_keys(event)
        for key in keys:
            if key not in shard.seen_exec_ids:
                continue
            duplicate = True
            incumbent = shard.seen_exec_fingerprints.get(key)
            if incumbent is not None and incumbent != fingerprint:
                return FillApplicationResult.UNSAFE
        if duplicate:
            for key in keys:
                shard.seen_exec_ids[key] = None
                shard.seen_exec_fingerprints[key] = fingerprint
        return FillApplicationResult.DUPLICATE if duplicate else None

    @classmethod
    def _record_fill_identity(cls, shard: ShardState, event: VenueEventRow) -> None:
        """Record a proven-safe fill's identities in the bounded FIFO set."""
        for key in cls._fill_identity_keys(event):
            shard.seen_exec_ids[key] = None
            shard.seen_exec_fingerprints[key] = cls._fill_event_fingerprint(event)
        while len(shard.seen_exec_ids) > 10_000:
            evicted_key, _ = shard.seen_exec_ids.popitem(last=False)
            shard.seen_exec_fingerprints.pop(evicted_key, None)

    def _fill_transition_is_finite(
        self,
        shard: ShardState,
        event: VenueEventRow,
        economics: _FillEconomics,
    ) -> bool:
        """Run the exact economic transition against an isolated shard copy."""
        candidate = deepcopy(shard)
        self._apply_fill_economics(candidate, event, economics)
        values: tuple[float, ...] = (
            candidate.position.position_qty,
            candidate.position.realized_pnl,
            candidate.cash,
            candidate.turnover,
        )
        if candidate.position.entry_price is not None:
            values += (candidate.position.entry_price,)
        return all(math.isfinite(value) for value in values)

    def _apply_fill_economics(
        self,
        shard: ShardState,
        event: VenueEventRow,
        economics: _FillEconomics,
    ) -> None:
        """Mutate a shard after validation and transition preflight succeed."""
        notional = economics.fill_size * economics.fill_price
        self._update_position(
            shard.position,
            economics.signed_qty,
            abs(economics.signed_qty),
            economics.fill_price,
            economics.event_time,
        )
        self._update_cash(shard, economics.side, notional, economics.cash_fee_amount)
        shard.turnover += notional
        self._update_command_fill_status(shard, event)

    @staticmethod
    def _detect_cycle_transition(old_qty: float, new_qty: float) -> CycleTransition | None:
        """Classify a shard position change into a cycle lifecycle transition.

        Thin delegator to :func:`snapper.application.portfolio.average_cost.
        classify_transition` — the trader uses the result to decide which
        ``position_cycles`` repository call to issue on a given fill, keeping
        TradeService free of any DB awareness.

        ``open``: a flat position became non-flat. ``close``: a non-flat
        position returned to zero. ``flip``: direction reversed in a single
        fill. ``scale_up``: same direction with strictly larger absolute
        quantity. ``None``: flat-to-flat, scale-down / hold, or any shape that
        needs no DB write. The epsilon matches the zero-snap used by
        :meth:`_update_position`.

        Args:
            old_qty: Signed position quantity before the fill.
            new_qty: Signed position quantity after the fill.

        Returns:
            One of ``"open"``, ``"close"``, ``"flip"``, ``"scale_up"``,
            or ``None``.
        """
        return classify_transition(old_qty, new_qty)

    def _update_position(
        self,
        pos: PositionProjection,
        signed_qty: float,
        fill_size: float,
        fill_price: float,
        event_time: datetime,
    ) -> None:
        """Update position quantity, entry price and realized PnL for a fill.

        Delegates the volume-weighted average-cost math to the shared
        :func:`snapper.application.portfolio.average_cost.apply_fill` kernel and
        applies the TradeService-specific side effects: accumulating realized
        PnL and stamping ``position_opened_at`` at every zero-crossing so the
        funding accrual loop can clamp catch-up boundaries to the current open
        cycle.

        Args:
            pos: Position projection to mutate in place.
            signed_qty: Fill quantity with sign (positive for BUY,
                negative for SELL).
            fill_size: Unsigned fill quantity.
            fill_price: Fill execution price.
            event_time: Venue (or fallback bus) timestamp at which the
                fill occurred, stamped onto ``position_opened_at`` when the
                fill opens a fresh side.
        """
        outcome = apply_fill(pos.position_qty, pos.entry_price, signed_qty, fill_size, fill_price)
        pos.position_qty = outcome.position_qty
        pos.entry_price = outcome.entry_price
        pos.realized_pnl += outcome.realized_delta
        if outcome.opened_new_side:
            pos.position_opened_at = event_time
        if math.isclose(outcome.position_qty, 0.0, rel_tol=0.0, abs_tol=0.0):
            pos.position_opened_at = None

    @staticmethod
    def _update_cash(shard: ShardState, side: str, notional: float, fee: float) -> None:
        """Adjust cash balance for a buy or sell fill."""
        if side == TradeSideEnum.BUY:
            shard.cash -= notional + fee
        else:
            shard.cash += notional - fee

    def _update_command_fill_status(self, shard: ShardState, event: VenueEventRow) -> None:
        """Update command FSM based on fill status field."""
        status = event.get("status")
        if status == FillStatusEnum.FILLED:
            shard.command.status = TradeCommandStatusEnum.FILLED
            shard.command.in_flight = False
        elif status == FillStatusEnum.PARTIAL:
            shard.command.status = TradeCommandStatusEnum.PARTIALLY_FILLED

    def _apply_order_terminal(self, shard: ShardState, event: VenueEventRow) -> None:
        """Clear command in-flight on terminal venue event (reject, cancel, expire).

        The venue may emit free-form ``status`` strings outside the
        ``TradeCommandStatusEnum`` value set (exchange-specific
        spellings like ``"canceled"``). The field stays typed as
        ``str | None`` so such values assign cleanly; callers that
        compare should use ``TradeCommandStatusEnum`` members which
        equal their underlying string value thanks to ``StrEnum``.
        """
        event_type = event["event_type"]
        if event_type == "order_rejected":
            shard.command.status = TradeCommandStatusEnum.REJECTED
        else:
            shard.command.status = event.get("status") or TradeCommandStatusEnum.CANCELLED
        shard.command.in_flight = False

    def restore_from_checkpoint(
        self,
        shard_key: str,
        position_qty: float,
        entry_price: float | None,
        cash: float,
        peak_equity: float,
        realized_pnl: float,
        turnover: float,
        last_venue_event_id: int,
        open_command_ids: list[str],
        seen_exec_ids: OrderedDict[str, None],
        position_opened_at: datetime | None = None,
    ) -> None:
        """Restore shard state from a checkpoint during recovery.

        Called at startup to fast-forward state from the last checkpoint
        before replaying delta VenueEvents.

        Args:
            shard_key: Unique identifier for the trading shard.
            position_qty: Net position quantity at checkpoint time.
            entry_price: Weighted average entry price, or None if flat.
            cash: Cash balance at checkpoint time.
            peak_equity: Historical peak equity watermark.
            realized_pnl: Cumulative realized profit and loss.
            turnover: Cumulative notional turnover.
            last_venue_event_id: Highest venue event ID already applied.
            open_command_ids: Public IDs of commands still in-flight.
            seen_exec_ids: Execution IDs already processed for dedup.
            position_opened_at: Venue timestamp at which the current
                open cycle was opened. Defaults to ``None`` so
                checkpoints written before the funding fee model shipped
                replay safely (NULL means: skip rate-locked accrual
                until the next zero-crossing stamps a fresh value).
        """
        shard = self._get_or_create_shard(shard_key)
        shard.position.position_qty = position_qty
        shard.position.entry_price = entry_price
        shard.position.realized_pnl = realized_pnl
        shard.position.position_opened_at = position_opened_at
        shard.cash = cash
        shard.peak_equity = peak_equity
        shard.turnover = turnover
        shard.last_venue_event_id = last_venue_event_id
        shard.seen_exec_ids = seen_exec_ids
        if open_command_ids:
            shard.command.in_flight = True
            shard.command.command_public_id = open_command_ids[-1]

    def mark_to_market(self, shard_key: str, price: float) -> float:
        """Update peak equity with current mark-to-market price.

        Args:
            shard_key: Unique identifier for the trading shard.
            price: Current mark-to-market price for the instrument.

        Returns:
            Current equity after mark-to-market adjustment.
        """
        shard = self._get_or_create_shard(shard_key)
        pos = shard.position
        unrealized = (
            pos.position_qty * price
            if not math.isclose(pos.position_qty, 0.0, abs_tol=1e-12)
            else 0.0
        )
        equity = shard.cash + unrealized
        if equity > shard.peak_equity:
            shard.peak_equity = equity
        return equity

    def halt_shard(self, shard_key: str, reason: str) -> None:
        """Halt a shard due to circuit breaker activation.

        The ``reason`` is recorded in the shard's ``halt_reasons`` set so a
        reason-scoped :meth:`unhalt_shard` can later release exactly this halt
        source without disturbing the others (e.g. the paired-execution guard
        releasing its halt while a reconciliation halt stays in force).

        Args:
            shard_key: Unique identifier for the trading shard.
            reason: Human-readable description of why the shard was halted;
                doubles as the selective un-halt key.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.halted = True
        shard.halt_reasons.add(reason)
        logger.warning(f"TradeService: shard {shard_key} HALTED: {reason}")

    def unhalt_shard(self, shard_key: str, reason: str | None = None) -> None:
        """Un-halt a shard, either bluntly (operator) or for one reason only.

        Without a ``reason`` this is the operator-initiated full recovery:
        every halt reason is cleared, the shard un-halts, and the
        reconciliation failure counter resets — the operator has resolved the
        shard wholesale. With a ``reason`` (the paired-execution
        completion path) the release is FAIL-SAFE and scoped: only a reason
        that was actually registered is discarded, the shard un-halts only
        when NO reasons remain, and ``recon_failure_count`` is untouched — so
        an automated paired un-halt can never clear a reconciliation halt, an
        operator halt, or any halt set without a matching registered reason.

        Args:
            shard_key: Unique identifier for the trading shard.
            reason: The exact halt reason to release, or None for the blunt
                operator full clear.
        """
        shard = self._get_or_create_shard(shard_key)
        if reason is None:
            shard.halt_reasons.clear()
            shard.halted = False
            shard.recon_failure_count = 0
            logger.info(f"TradeService: shard {shard_key} un-halted")
            return
        if reason not in shard.halt_reasons:
            return
        shard.halt_reasons.discard(reason)
        if not shard.halt_reasons:
            shard.halted = False
            logger.info(f"TradeService: shard {shard_key} un-halted ({reason})")

    def shard_halt_reasons_with_prefix(self, prefix: str) -> list[tuple[str, str]]:
        """Return every (shard_key, halt_reason) pair whose reason has the prefix.

        Read model for the paired-execution quiet-halt sweep: it enumerates
        this coordinator's in-memory PAIRED halt reasons (by the canonical
        prefix) and releases exactly those whose scope no longer has an active
        durable halt — including halts cleared by ANOTHER coordinator or an
        operator, which this coordinator would otherwise never observe (the
        cleared row stops being listed). Reasons are sorted per shard for a
        deterministic result.

        Args:
            prefix: The reason-key prefix to match (e.g. the canonical
                paired-execution prefix).

        Returns:
            All matching (shard_key, reason) pairs across known shards.
        """
        return [
            (shard_key, reason)
            for shard_key, shard in self._shards.items()
            for reason in sorted(shard.halt_reasons)
            if reason.startswith(prefix)
        ]

    def record_recon_success(self, shard_key: str) -> None:
        """Record successful reconciliation, clearing failure counter.

        Args:
            shard_key: Unique identifier for the trading shard.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.recon_failure_count = 0

    def record_recon_failure(self, shard_key: str, max_failures: int = 3) -> bool:
        """Record reconciliation failure. Returns True if shard should halt.

        Args:
            shard_key: Shard to record failure for.
            max_failures: Consecutive failures before halting.

        Returns:
            True if the failure count has reached the threshold.
        """
        shard = self._get_or_create_shard(shard_key)
        shard.recon_failure_count += 1
        if shard.recon_failure_count >= max_failures:
            self.halt_shard(
                shard_key, f"{shard.recon_failure_count} consecutive reconciliation failures"
            )
            return True
        return False

    def snapshot_for_checkpoint(
        self, shard_key: str
    ) -> dict[str, float | str | int | datetime | None]:
        """Return current shard state as a dict suitable for checkpoint persistence.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            Dictionary containing position, cash, realized PnL,
            peak-equity, turnover, venue-event watermark,
            open-command metadata, and checkpoint timestamp fields ready
            for DB persistence.
        """
        shard = self._get_or_create_shard(shard_key)
        active_cmd_ids: list[str] = []
        if shard.command.in_flight and shard.command.command_public_id:
            active_cmd_ids.append(shard.command.command_public_id)
        return {
            "position_qty": shard.position.position_qty,
            "entry_price": shard.position.entry_price,
            "position_opened_at": shard.position.position_opened_at,
            "cash": shard.cash,
            "peak_equity": shard.peak_equity,
            "realized_pnl": shard.position.realized_pnl,
            "turnover": shard.turnover,
            "last_venue_event_id": shard.last_venue_event_id,
            "last_venue_event_at": datetime.now(UTC),
            "open_command_ids": json.dumps(active_cmd_ids) if active_cmd_ids else None,
            "seen_exec_ids": json.dumps(sorted(shard.seen_exec_ids)),
            "checkpoint_at": datetime.now(UTC),
        }
