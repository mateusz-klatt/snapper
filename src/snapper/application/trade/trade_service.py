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
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import NamedTuple
from typing import NotRequired
from typing import TypedDict

from loguru import logger

from snapper.application.portfolio.average_cost import CycleTransition
from snapper.application.portfolio.average_cost import PoolFillOutcome
from snapper.application.portfolio.average_cost import apply_fill
from snapper.application.portfolio.average_cost import classify_transition
from snapper.application.portfolio.average_cost import fill_notional
from snapper.application.portfolio.average_cost import scaled_realized_close_pnl
from snapper.application.portfolio.cash_fill_log import UNKNOWN_CASH_FILL_LOG
from snapper.application.portfolio.cash_fill_log import CashFillLog
from snapper.application.portfolio.cash_fill_log import CashFillTerms
from snapper.application.portfolio.cash_fill_log import outcome_of_recomputed_position
from snapper.application.portfolio.cash_fill_log import place_cash_fill
from snapper.application.portfolio.fill_booking import ConflictingFillError
from snapper.application.portfolio.fill_booking import FillBooking
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import FillEconomicFingerprint
from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import fill_scalars_are_usable
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.portfolio.fill_booking import next_spot_pool_financing
from snapper.application.portfolio.fill_booking import normalize_fill_economic_fingerprint
from snapper.application.portfolio.fill_booking import record_unpriced_fee
from snapper.application.portfolio.fill_booking import resolve_effective_signed_quantity
from snapper.application.portfolio.fill_booking import resolve_fill_booking
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.fill_booking import validate_spot_pool_financing
from snapper.application.trade.fill_aliases import fill_aliases
from snapper.application.trade.fill_aliases import require_agreeing_cash_fill_times
from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository_types import ORDER_FILL_REPORTED
from snapper.data.repository_types import AccrualLedgerRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventRow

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
    fee_accounting_incomplete: bool = False
    unpriced_fees: dict[str, float] = field(default_factory=dict)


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
    seen_exec_fingerprints: dict[str, FillEconomicFingerprint] = field(default_factory=dict)
    halted: bool = False
    halt_reasons: set[str] = field(default_factory=set)
    recon_failure_count: int = 0
    active_cycle_public_id: str | None = None
    active_cycle_max_qty: float = 0.0
    pool_spot_financing: SpotPoolFinancing | None = None
    cash_fill_log: CashFillLog = field(default_factory=CashFillLog)


class _StagedFill(NamedTuple):
    """Validated state after one sided fill, computed before anything is changed."""

    booking: FillBooking
    outcome: PoolFillOutcome
    realized_pnl: float
    cash: float
    reset_dust: bool
    cash_fill_log: CashFillLog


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
    seen_exec_fingerprints: NotRequired[dict[str, FillEconomicFingerprint]]
    last_venue_event_id: int
    fee_accounting_incomplete: NotRequired[bool]
    unpriced_fees: NotRequired[dict[str, float]]
    pool_spot_financing: NotRequired[SpotPoolFinancing | None]
    cash_fill_log: NotRequired[CashFillLog]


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
        self._stale_awaiting_target_counts: dict[str, int] = {}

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

    def apply_venue_event(self, event: VenueEventRow) -> None:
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
        """
        shard = self._get_or_create_shard(event["shard_key"])
        self._apply_event_to_shard(shard, event)

    def next_synthetic_event_id(self, shard_key: str) -> int:
        """Return a private shadow event id strictly above the shard's watermark.

        Args:
            shard_key: Shard whose synthetic shadow sequence must advance.

        Returns:
            A positive synthetic event id guaranteed to exceed ``last_venue_event_id``.
        """
        shard = self._shards.get(shard_key)
        return shard.last_venue_event_id + 1 if shard is not None else 1

    def last_venue_event_id(self, shard_key: str) -> int:
        """Return the last event id folded into a shard, or zero if unseen.

        Args:
            shard_key: Shard whose shadow watermark is requested.

        Returns:
            The shard's ``last_venue_event_id``, or 0 when the shard has no state.
        """
        shard = self._shards.get(shard_key)
        return shard.last_venue_event_id if shard is not None else 0

    def has_seen_fill_alias(self, event: VenueEventRow) -> bool:
        """Check the shard's fill aliases without creating or changing its state.

        Args:
            event: Fill observation whose aliases the projection would check.

        Returns:
            Whether the shard's dedupe history contains any alias of the fill.
        """
        shard = self._shards.get(event["shard_key"])
        return shard is not None and not shard.seen_exec_ids.keys().isdisjoint(fill_aliases(event))

    def _apply_event_to_shard(self, shard: ShardState, event: VenueEventRow) -> None:
        """Dispatch one venue event onto a specific shard, enforcing id ordering.

        Shared by :meth:`apply_venue_event` (live/delta replay onto the stored
        shard) and :meth:`project_fill_state_from_events` (replay onto a
        throwaway shard), so both honour the monotonic-id guard and identical
        per-type handling. Terminal quantities and reported fills only advance the
        watermark. They are evidence for recovery and carry no new execution.
        """
        event_type = event["event_type"]
        event_id = event["id"]

        if event_id <= shard.last_venue_event_id:
            self._reconcile_stale_event(shard, event)
            return

        if event_type == "order_accepted":
            self._apply_order_accepted(shard, event)
        elif event_type in ("order_rejected", "order_breaker_open", "order_interlock_blocked"):
            self._apply_order_terminal(shard, event)
        elif event_type == "fill_observed":
            self._apply_fill(shard, event)
        elif event_type == "order_terminal":
            self._apply_order_terminal(shard, event)
        elif event_type == "order_submit_unknown":
            self._apply_order_submit_unknown(event)
        elif event_type not in ("order_terminal_quantity", ORDER_FILL_REPORTED):
            logger.warning(f"TradeService: unknown venue event type: {event_type}")

        shard.last_venue_event_id = event_id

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
    def dedup_fill_events(events: list[VenueEventRow]) -> list[VenueEventRow]:
        """Drop redelivered duplicate fill_observed rows by identity, order-preserving.

        A from-scratch venue replay can span a shard's whole history. The live
        ``seen_exec_ids`` set is bounded (10k, FIFO-evicted), so two duplicate
        fill rows (the same fill redelivered after a publish retry) separated by
        more than that window would each apply and double-book. This collapses
        later duplicates UP FRONT with an unbounded set — mirroring
        ``_is_duplicate_fill``'s either-key identity (exec_id OR trade_id, else the
        client_order_id+size+price fallback) — so a single-pass replay is exact
        regardless of history length. Non-fill lifecycle events pass through.

        Args:
            events: Id-ordered venue events to replay.

        Returns:
            The events with duplicate fill identities removed (first kept).
        """
        seen: set[str] = set()
        result: list[VenueEventRow] = []
        for event in events:
            if event["event_type"] != "fill_observed":
                result.append(event)
                continue
            exec_id = event.get("exec_id")
            trade_id = event.get("trade_id")
            keys = [key for key in (exec_id, trade_id) if key]
            if not keys:
                keys = [
                    (
                        f"fallback-{event.get('client_order_id')}"
                        f"-{event.get('fill_size')}-{event.get('fill_price')}"
                    )
                ]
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

        Raises:
            AmbiguousSpotFinancingError: Cash observations disagree on execution time.
        """
        require_agreeing_cash_fill_times(events)
        self._require_consistent_fill_fingerprints(events)
        temp = ShardState(cash=self._initial_cash, peak_equity=self._initial_cash)
        kept_ids = {id(event) for event in self.dedup_fill_events(events)}
        for event in events:
            if id(event) in kept_ids:
                self._apply_event_to_shard(temp, event)
            else:
                self._record_seen_fill(temp, event)
                temp.last_venue_event_id = max(temp.last_venue_event_id, event["id"])
        return {
            "position_qty": temp.position.position_qty,
            "entry_price": temp.position.entry_price,
            "position_opened_at": temp.position.position_opened_at,
            "realized_pnl": temp.position.realized_pnl,
            "cash": temp.cash,
            "turnover": temp.turnover,
            "seen_exec_ids": temp.seen_exec_ids,
            "seen_exec_fingerprints": dict(temp.seen_exec_fingerprints),
            "last_venue_event_id": temp.last_venue_event_id,
            "fee_accounting_incomplete": temp.position.fee_accounting_incomplete,
            "unpriced_fees": dict(temp.position.unpriced_fees),
            "pool_spot_financing": temp.pool_spot_financing,
            "cash_fill_log": temp.cash_fill_log,
        }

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
        shard.seen_exec_fingerprints = dict(projection.get("seen_exec_fingerprints", {}))
        shard.last_venue_event_id = projection["last_venue_event_id"]
        self.restore_fee_accounting(
            shard_key,
            fee_accounting_incomplete=projection.get("fee_accounting_incomplete", False),
            unpriced_fees=projection.get("unpriced_fees", {}),
        )
        shard.pool_spot_financing = projection.get("pool_spot_financing")
        shard.cash_fill_log = projection.get("cash_fill_log", UNKNOWN_CASH_FILL_LOG)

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

    def close_superseded_spot_dust(self, event: VenueEventRow) -> bool:
        """End a dust cycle before a live fill with the other financing is applied.

        Lets the trader close the old position cycle first. Applying the fill
        afterwards performs the same step, so replays need no extra call. An
        event that :meth:`apply_venue_event` would skip changes nothing here.
        If that call later refuses the fill for another reason, the shard fails
        and recovery rebuilds it from the durable events.

        Args:
            event: Fill about to be applied, with its financing resolved.

        Returns:
            True when the shard held a superseded remainder that is now flat.
        """
        shard = self._get_or_create_shard(event["shard_key"])
        if self._is_duplicate_fill(shard, event) or event["id"] <= shard.last_venue_event_id:
            return False
        return self._close_superseded_spot_dust(shard, event)

    @staticmethod
    def _close_superseded_spot_dust(shard: ShardState, event: VenueEventRow) -> bool:
        """Flatten a one-step remainder held under the other Kraken Spot financing."""
        position = shard.position
        quantity, _ = spot_pool_before_fill(
            event["exchange"],
            position.position_qty,
            shard.pool_spot_financing,
            event.get("spot_financing"),
        )
        if quantity == position.position_qty:
            return False
        position.position_qty = 0.0
        position.entry_price = None
        position.position_opened_at = None
        shard.pool_spot_financing = None
        return True

    @staticmethod
    def _stage_sided_fill(
        shard: ShardState,
        event: VenueEventRow,
        multiplier: Decimal | None,
        notional: float,
    ) -> _StagedFill:
        """Validate and compute post-fill state for a BUY/SELL event without mutation."""
        fill_size = float(event["fill_size"] or 0.0)
        fill_price = float(event["fill_price"] or 0.0)
        raw_fee = event.get("fee")
        fee = float(raw_fee) if isinstance(raw_fee, int | float) else 0.0
        side_lower = (event.get("side") or "").lower()
        booking = resolve_fill_booking(
            FillBookingInput(
                instrument=event["instrument"],
                exchange=event["exchange"],
                side=side_lower,
                fill_size=fill_size,
                fill_price=fill_price,
                fee=fee,
                fee_asset=event.get("fee_asset"),
            )
        )
        start_qty, start_financing = spot_pool_before_fill(
            event["exchange"],
            shard.position.position_qty,
            shard.pool_spot_financing,
            event.get("spot_financing"),
        )
        reset_dust = not math.isclose(
            start_qty, shard.position.position_qty, rel_tol=0.0, abs_tol=0.0
        )
        base_qty = 0.0 if reset_dust else shard.position.position_qty
        base_entry = None if reset_dust else shard.position.entry_price
        validate_spot_pool_financing(
            event["exchange"],
            base_qty,
            None if reset_dust else start_financing,
            event.get("spot_financing"),
        )
        placed = place_cash_fill(
            shard.cash_fill_log,
            base_qty,
            base_entry,
            CashFillTerms(
                event["exchange"],
                event.get("spot_financing"),
                booking.signed_quantity,
                fill_price,
                fill_window(
                    event.get("client_order_id"),
                    (event.get("exec_id"), event.get("trade_id")),
                    event.get("payload_json"),
                    event.get("venue_timestamp"),
                ),
                event.get("client_order_id"),
            ),
        )
        effective_qty = resolve_effective_signed_quantity(
            event["exchange"],
            base_qty,
            booking.signed_quantity,
            spot_financing=event.get("spot_financing"),
        )
        outcome = apply_fill(base_qty, base_entry, effective_qty, abs(effective_qty), fill_price)
        realized_delta = scaled_realized_close_pnl(
            base_qty, base_entry, outcome.closed_qty, fill_price, multiplier
        )
        if placed.position is not None:
            outcome = outcome_of_recomputed_position(base_qty, placed.position)
            realized_delta = placed.realized_pnl
        new_realized = shard.position.realized_pnl + realized_delta - booking.realized_fee
        new_cash = (
            shard.cash - (notional + booking.cash_fee)
            if side_lower == TradeSideEnum.BUY
            else shard.cash + (notional - booking.cash_fee)
        )
        unpriced_ok = True
        if booking.fee_unpriced:
            asset_key = booking.unpriced_fee_asset or "UNKNOWN"
            unpriced_ok = math.isfinite(
                shard.position.unpriced_fees.get(asset_key, 0.0) + booking.unpriced_fee_amount
            )
        if not (
            unpriced_ok
            and math.isfinite(effective_qty)
            and math.isfinite(outcome.position_qty)
            and (outcome.entry_price is None or math.isfinite(outcome.entry_price))
            and math.isfinite(realized_delta)
            and math.isfinite(new_realized)
            and math.isfinite(new_cash)
        ):
            raise UnusableFillAmountError(
                f"unusable post-fill state for {event.get('client_order_id') or event['shard_key']}"
            )
        return _StagedFill(
            booking,
            outcome,
            new_realized,
            new_cash,
            reset_dust,
            placed.log,
        )

    def can_apply_venue_event(self, event: VenueEventRow) -> bool:
        """Return True when applying a venue event keeps shard state finite.

        Runs the exact fill validation, spot-financing, turnover, and staging
        checks of :meth:`apply_venue_event` without mutating shard state.

        Args:
            event: Venue event about to be applied to the live engine and shadow.

        Returns:
            True when the event is non-fill, already seen, or stages cleanly;
            False when it would raise :class:`UnusableFillAmountError`.

        Raises:
            AmbiguousSpotFinancingError: If the event mixes Kraken Spot cash and
                margin regimes on one active pool.
            ValueError: If a Kraken Futures fill lacks linear contract terms.
        """
        if event["event_type"] != "fill_observed":
            return True
        shard = self._shards.get(event["shard_key"])
        if shard is None:
            shard = ShardState(cash=self._initial_cash, peak_equity=self._initial_cash)
        try:
            if event["id"] <= shard.last_venue_event_id:
                return self._is_duplicate_fill(shard, event)
            self._prepare_fill(shard, event)
        except UnusableFillAmountError:
            return False
        return True

    def _prepare_fill(
        self, shard: ShardState, event: VenueEventRow
    ) -> tuple[float, _StagedFill | None] | None:
        """Validate and stage a fill against shard state without mutating it."""
        multiplier = self._fill_multiplier(event)
        if self._is_duplicate_fill(shard, event):
            return None
        raw_size = event.get("fill_size")
        raw_price = event.get("fill_price")
        raw_fee = event.get("fee")
        if not fill_amounts_are_usable(
            raw_size,
            raw_price,
            raw_fee,
            context=FillUsabilityContext(
                instrument=event.get("instrument"),
                exchange=event.get("exchange"),
                side=event.get("side"),
                fee_asset=event.get("fee_asset"),
                multiplier=multiplier,
            ),
        ):
            raise UnusableFillAmountError(
                f"unusable fill amounts for {event.get('client_order_id') or event['shard_key']}"
            )
        assert isinstance(raw_size, int | float) and isinstance(raw_price, int | float)
        notional = fill_notional(float(raw_size), float(raw_price), multiplier)
        new_turnover = shard.turnover + notional
        if not math.isfinite(new_turnover):
            raise UnusableFillAmountError(
                f"unusable post-fill turnover for {event.get('client_order_id') or event['shard_key']}"
            )
        side_lower = (event.get("side") or "").lower()
        staged: _StagedFill | None = None
        if side_lower in (TradeSideEnum.BUY, TradeSideEnum.SELL):
            staged = self._stage_sided_fill(shard, event, multiplier, notional)
        return new_turnover, staged

    def _reconcile_stale_event(self, shard: ShardState, event: VenueEventRow) -> None:
        """Validate duplicate economics and preserve new aliases on below-watermark fills."""
        if event["event_type"] == "fill_observed" and self._is_duplicate_fill(shard, event):
            self._record_seen_fill(shard, event)

    def _apply_fill(self, shard: ShardState, event: VenueEventRow) -> None:
        """Apply a fill to position and cash projection."""
        prepared = self._prepare_fill(shard, event)
        if prepared is None:
            self._record_seen_fill(shard, event)
            return
        new_turnover, staged = prepared
        event_time = event.get("venue_timestamp") or event["received_at"]
        self._record_seen_fill(shard, event)
        if staged is not None:
            booking, outcome, new_realized, new_cash, reset_dust, cash_fill_log = staged
            shard.cash_fill_log = cash_fill_log
            if reset_dust:
                self._close_superseded_spot_dust(shard, event)
            shard.position.position_qty = outcome.position_qty
            shard.position.entry_price = outcome.entry_price
            shard.position.realized_pnl = new_realized
            if outcome.opened_new_side:
                shard.position.position_opened_at = event_time
            if math.isclose(outcome.position_qty, 0.0, rel_tol=0.0, abs_tol=0.0):
                shard.position.position_opened_at = None
            if record_unpriced_fee(event["instrument"], booking, shard.position.unpriced_fees):
                shard.position.fee_accounting_incomplete = True
            shard.pool_spot_financing = next_spot_pool_financing(
                event["exchange"],
                shard.position.position_qty,
                shard.pool_spot_financing,
                event.get("spot_financing"),
            )
            shard.cash = new_cash

        shard.turnover = new_turnover
        self._update_command_fill_status(shard, event)

    @staticmethod
    def _fill_multiplier(event: VenueEventRow) -> Decimal | None:
        """Require verified linear terms before folding a futures fill."""
        if event["exchange"] != ExchangeEnum.KRAKEN_FUTURES:
            return None
        multiplier = event.get("linear_contract_size")
        if multiplier is None:
            raise ValueError(f"Missing linear contract terms for {event['instrument']}")
        return multiplier

    @staticmethod
    def _event_fill_fingerprint(event: VenueEventRow) -> FillEconomicFingerprint:
        """Build the canonical economic fingerprint for a fill_observed venue event."""
        raw_size = event.get("fill_size")
        raw_price = event.get("fill_price")
        raw_fee = event.get("fee")
        if not fill_scalars_are_usable(raw_size, raw_price, raw_fee):
            raise UnusableFillAmountError(
                f"unusable fill amounts for {event.get('client_order_id') or event['shard_key']}"
            )
        assert isinstance(raw_size, int | float) and isinstance(raw_price, int | float)
        fee_val = 0.0 if raw_fee is None else float(raw_fee)
        return normalize_fill_economic_fingerprint(
            FillEconomicFingerprint(
                client_order_id=event.get("client_order_id"),
                exchange_order_id=event.get("exchange_order_id"),
                side=event.get("side") or "",
                fill_size=float(raw_size),
                fill_price=float(raw_price),
                fee=fee_val,
                fee_asset=event.get("fee_asset") or "",
            )
        )

    @classmethod
    def _require_consistent_fill_fingerprints(cls, events: list[VenueEventRow]) -> None:
        """Reject conflicting duplicate fill identities across an unbounded replay batch."""
        seen: dict[str, FillEconomicFingerprint] = {}
        for event in events:
            if event["event_type"] != "fill_observed":
                continue
            fingerprint = cls._event_fill_fingerprint(event)
            for alias in fill_aliases(event):
                existing = seen.setdefault(alias, fingerprint)
                if existing != fingerprint:
                    raise ConflictingFillError(
                        f"conflicting duplicate fill alias {alias} on {event['shard_key']}"
                    )

    @classmethod
    def _is_duplicate_fill(cls, shard: ShardState, event: VenueEventRow) -> bool:
        """Return True for an identical duplicate fill or raise on economic conflict."""
        seen_aliases = [alias for alias in fill_aliases(event) if alias in shard.seen_exec_ids]
        if not seen_aliases:
            return False
        candidate = cls._event_fill_fingerprint(event)
        for alias in seen_aliases:
            recorded = shard.seen_exec_fingerprints.get(alias)
            if recorded is not None and recorded != candidate:
                raise ConflictingFillError(
                    f"conflicting duplicate fill alias {alias} on {event['shard_key']}"
                )
        return True

    @classmethod
    def _record_seen_fill(cls, shard: ShardState, event: VenueEventRow) -> None:
        """Record every alias and economic fingerprint of a validated fill."""
        fingerprint = cls._event_fill_fingerprint(event)
        for alias in fill_aliases(event):
            shard.seen_exec_ids[alias] = None
            shard.seen_exec_fingerprints[alias] = fingerprint
        while len(shard.seen_exec_ids) > 10_000:
            evicted, _ = shard.seen_exec_ids.popitem(last=False)
            shard.seen_exec_fingerprints.pop(evicted, None)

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
        :meth:`_apply_fill`.

        Args:
            old_qty: Signed position quantity before the fill.
            new_qty: Signed position quantity after the fill.

        Returns:
            One of ``"open"``, ``"close"``, ``"flip"``, ``"scale_up"``,
            or ``None``.
        """
        return classify_transition(old_qty, new_qty)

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
        before replaying delta VenueEvents. Resets in-memory unpriced-fee
        tracking to clean defaults so authoritative fill replay or
        :meth:`restore_fee_accounting` can populate verified fee-accounting
        evidence without leaking prior shard state.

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
        shard.position.fee_accounting_incomplete = False
        shard.position.unpriced_fees = {}
        shard.cash = cash
        shard.peak_equity = peak_equity
        shard.turnover = turnover
        shard.last_venue_event_id = last_venue_event_id
        shard.seen_exec_ids = seen_exec_ids
        shard.seen_exec_fingerprints = {}
        shard.pool_spot_financing = None
        shard.cash_fill_log = UNKNOWN_CASH_FILL_LOG
        if open_command_ids:
            shard.command.in_flight = True
            shard.command.command_public_id = open_command_ids[-1]

    def restore_fee_accounting(
        self,
        shard_key: str,
        *,
        fee_accounting_incomplete: bool,
        unpriced_fees: Mapping[str, float],
    ) -> None:
        """Restore unpriced-fee accounting evidence onto a recovered shard.

        Preserves both the incompleteness flag and per-asset unpriced fee
        totals reconstructed from a checkpoint snapshot or an authoritative
        full venue-event replay.

        Args:
            shard_key: Unique identifier for the trading shard.
            fee_accounting_incomplete: Whether any booked fill carried an
                unpriced fee excluded from realized P&L.
            unpriced_fees: Mapping of fee asset symbol to accumulated finite
                unpriced fee amount.
        """
        shard = self._get_or_create_shard(shard_key)
        copied = {asset: float(amount) for asset, amount in unpriced_fees.items()}
        shard.position.unpriced_fees = copied
        shard.position.fee_accounting_incomplete = bool(fee_accounting_incomplete or copied)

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

    def record_stale_awaiting_target_count(self, exchange: str, count: int) -> None:
        """Record latest stale awaiting_target cancel count for an exchange.

        Args:
            exchange: Exchange whose reconciler reported the count.
            count: Number of stale held cancels; negative values clamp to zero.
        """
        self._stale_awaiting_target_counts[exchange] = max(0, count)

    @property
    def stale_awaiting_target_counts(self) -> dict[str, int]:
        """Return latest stale awaiting_target cancel count keyed by exchange.

        Returns:
            Copy of the per-exchange stale held-cancel counts.
        """
        return dict(self._stale_awaiting_target_counts)

    @property
    def stale_awaiting_target_count(self) -> int:
        """Return total stale awaiting_target cancels across all exchanges.

        Returns:
            Sum of the per-exchange stale held-cancel counts.
        """
        return sum(self._stale_awaiting_target_counts.values())

    def snapshot_for_checkpoint(
        self, shard_key: str
    ) -> dict[str, float | str | int | datetime | None]:
        """Return current shard state as a dict suitable for checkpoint persistence.

        Args:
            shard_key: Unique identifier for the trading shard.

        Returns:
            Dictionary containing position, cash, realized PnL,
            peak-equity, turnover, venue-event watermark,
            open-command metadata, unpriced-fee accounting metadata,
            and checkpoint timestamp fields ready for persistence.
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
            "fee_accounting_incomplete": shard.position.fee_accounting_incomplete,
            "unpriced_fees": json.dumps(dict(sorted(shard.position.unpriced_fees.items()))),
            "checkpoint_at": datetime.now(UTC),
        }
