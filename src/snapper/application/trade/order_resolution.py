"""Coordinator-side durable order-resolution guard.

The coordinator mirrors open guards to track recovery and health. Only the
command transaction admits a live order against unresolved guards, using
the fenced wallet inventory after outstanding claims.

Release: only :meth:`OrderResolutionGuard.resolve` (proof) or an owner reset
through the CLI. The in-memory engine guard (the 60 s working-order timer,
``cancelled`` and rejection handling) no longer decides exposure: those
paths release only the one-order-at-a-time gate.

Late fills: a fill booked for an order whose guard was already released
reopens the guard as a new generation with a warning, so new exposure is
refused again until proof.

Alerting: an open guard logs a warning after two minutes and an error after
fifteen, once per order and level, and :meth:`health` feeds the same levels
into the reconciler heartbeat.
"""

import math
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

from loguru import logger
from sqlalchemy import ColumnElement
from sqlalchemy import String
from sqlalchemy import and_
from sqlalchemy import or_
from sqlalchemy import select

from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import optional_cumulative_fill_size_is_usable
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import FILL_WITHOUT_EXEC_ID
from snapper.data.order_resolution_store import UNBOOKABLE_FILL_HOLD_KINDS
from snapper.data.order_resolution_store import UNUSABLE_FILL_AMOUNTS
from snapper.data.order_resolution_store import FuturesMultiplierWindow
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import GuardRepository
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import RefusedFillEvidence
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.order_resolution_store import ReviewedFillWitness
from snapper.data.order_resolution_store import ReviewEvidence
from snapper.data.order_resolution_store import load_futures_fill_multipliers
from snapper.data.order_resolution_store import resolve_cached_futures_multiplier
from snapper.data.order_resolution_store import reviewed_fill_witnesses
from snapper.data.order_resolution_store import reviewed_unidentified_fills
from snapper.data.order_resolution_store import unbookable_live_fill_hold_kind
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import VenueEventRow

WARNING_AFTER: Final = timedelta(minutes=2)
ERROR_AFTER: Final = timedelta(minutes=15)
SWEEP_SECONDS: Final = 15.0
_MAX_HEALTH_IDS: Final = 10
_RECOVERY_SCAN_BATCH_SIZE: Final = 500
_SPOT_SAFE_AMOUNT_BOUND: Final = 1e150
_CUMULATIVE_SIZE_SCAN_BOUND: Final = 1e308
_MAX_SCALED_MULTIPLIER_BOUND: Final = 1e290
_SCALED_PRODUCT_CAP: Final = 1e300

GuardScope = tuple[str, str, str]
"""Wallet public id, exchange and instrument of a guard."""


@dataclass(slots=True)
class _Tracked:
    """One unresolved order as the coordinator sees it."""

    key: GuardKey
    instrument: str
    side: str
    quantity: float
    opened_at: datetime
    booked: float = 0.0
    alerted: HealthStatusEnum | None = None
    unbookable: bool = False

    @property
    def identity(self) -> tuple[str, str, str]:
        """Return the order identity shared by all generations of this guard."""
        return (self.key.wallet_public_id, self.key.exchange, self.key.client_order_id)

    @property
    def scope(self) -> GuardScope:
        """Return the wallet, exchange and instrument this order guards."""
        return (self.key.wallet_public_id, self.key.exchange, self.instrument)


@dataclass(frozen=True, slots=True)
class GuardHealth:
    """Alert level of the open guards on one exchange."""

    status: HealthStatusEnum
    oldest_seconds: float
    meta: JsonObject = field(default_factory=dict)


def _tracked(row: OrderResolutionGuardInsertRow) -> _Tracked:
    """Build the mirror entry for a guard row."""
    key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
    return _Tracked(key, row["instrument"], row["side"], row["quantity"], row["opened_at"])


def _from_open(guard: OpenGuard) -> _Tracked:
    """Build the mirror entry for a guard read back from the database."""
    return _Tracked(
        guard.key,
        guard.instrument,
        guard.side,
        guard.quantity,
        guard.opened_at,
        guard.booked,
        unbookable=guard.hold_kind in UNBOOKABLE_FILL_HOLD_KINDS,
    )


def _sanitized_recovery_quantity(event: VenueEvent) -> float:
    """Return a finite non-negative guard quantity for a recovered unbookable fill."""
    if cumulative_fill_size_is_usable(event.cum_fill_size):
        return float(event.cum_fill_size)
    if cumulative_fill_size_is_usable(event.fill_size):
        return float(event.fill_size)
    return 0.0


@dataclass(slots=True)
class _RecoveredUnbookableScope:
    """Aggregated startup recovery parking payload for one unbookable order scope."""

    row: OrderResolutionGuardInsertRow
    hold_kind: str
    observation_ids: set[str]
    shard_anchors: dict[str, datetime]


def _merge_unbookable_hold_kind(existing: str | None, incoming: str) -> str:
    """Prefer ``FILL_WITHOUT_EXEC_ID`` when an order has both unbookable fill kinds."""
    if existing == FILL_WITHOUT_EXEC_ID or incoming == FILL_WITHOUT_EXEC_ID:
        return FILL_WITHOUT_EXEC_ID
    return incoming


def _futures_scan_bounds(
    multipliers: dict[str, list[FuturesMultiplierWindow]],
) -> tuple[float, bool]:
    """Derive a safe SQL magnitude bound from cached Kraken Futures contract multipliers."""
    max_multiplier: Decimal | None = None
    for windows in multipliers.values():
        for window in windows:
            if window.multiplier is not None and (
                max_multiplier is None or window.multiplier > max_multiplier
            ):
                max_multiplier = window.multiplier
    if max_multiplier is None or max_multiplier <= 1:
        return _SPOT_SAFE_AMOUNT_BOUND, False
    max_float = float(max_multiplier)
    if not math.isfinite(max_float) or max_float > _MAX_SCALED_MULTIPLIER_BOUND:
        return _SPOT_SAFE_AMOUNT_BOUND, True
    safe_bound = min(
        _SPOT_SAFE_AMOUNT_BOUND,
        math.sqrt(_SCALED_PRODUCT_CAP / max_float),
        _SCALED_PRODUCT_CAP / max_float,
    )
    return safe_bound, False


def _unbookable_fill_candidate_filter(
    safe_bound: float, *, include_all_futures: bool
) -> ColumnElement[bool]:
    """Build a SQL pre-filter matching every potentially unbookable live fill."""
    unidentified = and_(
        or_(VenueEvent.exec_id.is_(None), VenueEvent.exec_id == ""),
        or_(VenueEvent.trade_id.is_(None), VenueEvent.trade_id == ""),
    )
    predicates: list[ColumnElement[bool]] = [
        unidentified,
        VenueEvent.fill_size.is_(None),
        VenueEvent.fill_size <= 0.0,
        VenueEvent.fill_size >= safe_bound,
        VenueEvent.fill_price.is_(None),
        VenueEvent.fill_price <= 0.0,
        VenueEvent.fill_price >= safe_bound,
        VenueEvent.fee <= -safe_bound,
        VenueEvent.fee >= safe_bound,
        VenueEvent.cum_fill_size < 0.0,
        VenueEvent.cum_fill_size >= _CUMULATIVE_SIZE_SCAN_BOUND,
    ]
    if include_all_futures:
        predicates.append(VenueEvent.exchange == ExchangeEnum.KRAKEN_FUTURES)
    return or_(*predicates)


class OrderResolutionGuard:
    """Mirror of the durable guards, with the only proof-based release path."""

    def __init__(
        self,
        store: OrderResolutionStore,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """Start with no tracked orders; :meth:`rebuild` loads the durable ones.

        Args:
            store: Durable guard store.
            clock: Wall clock, replaceable in tests.
        """
        self._store = store
        self._clock = clock
        self._orders: dict[GuardKey, _Tracked] = {}
        self._unbookable_scopes: set[GuardScope] = set()
        self._conflict_unbookable_scopes: set[GuardScope] = set()
        self._reviewed_unbookable_fills: dict[tuple[GuardKey, str], set[str]] = {}
        self._reviewed_unbookable_witnesses: dict[
            tuple[GuardKey, str], tuple[ReviewedFillWitness, ...]
        ] = {}
        self._refresh_started = 0
        self._refresh_applied = 0

    def reset(self) -> None:
        """Forget the mirror, for a discarded recovery pass. Durable rows stay."""
        self._orders.clear()
        self._unbookable_scopes.clear()
        self._conflict_unbookable_scopes.clear()
        self._reviewed_unbookable_fills.clear()
        self._reviewed_unbookable_witnesses.clear()
        self._refresh_applied = self._refresh_started

    def _lookup(self, client_order_id: str | GuardKey) -> _Tracked | None:
        """A bare client order id can select a guard only when it has one owner."""
        if isinstance(client_order_id, GuardKey):
            return self._orders.get(client_order_id)
        matches = [
            order for key, order in self._orders.items() if key.client_order_id == client_order_id
        ]
        return matches[0] if len(matches) == 1 else None

    def is_unresolved(self, client_order_id: str) -> bool:
        """Return whether an order still holds its guard.

        Args:
            client_order_id: Order to check.

        Returns:
            True while the order's guard is open.
        """
        return any(key.client_order_id == client_order_id for key in self._orders)

    def unresolved(self, scope: GuardScope) -> list[str]:
        """List the unresolved orders of one wallet and instrument.

        Args:
            scope: Wallet public id, exchange and instrument.

        Returns:
            Their client order ids.
        """
        return [key.client_order_id for key, order in self._orders.items() if order.scope == scope]

    def unresolved_orders(self) -> list[str]:
        """List every unresolved order.

        Returns:
            Client order ids, in tracking order.
        """
        return [key.client_order_id for key in self._orders]

    def unresolved_keys(self) -> list[GuardKey]:
        """Snapshot all owners and generations for recovery and proof.

        Returns:
            One key for each tracked order, including its wallet and generation.
        """
        return list(self._orders)

    def key_of(self, client_order_id: str | GuardKey) -> GuardKey | None:
        """Return the durable identity of an unresolved order.

        Args:
            client_order_id: Order to look up.

        Returns:
            Its key, or None when absent or ambiguous.
        """
        order = self._lookup(client_order_id)
        return order.key if order is not None else None

    def scope_of(self, client_order_id: str | GuardKey) -> GuardScope | None:
        """Return the wallet, exchange and instrument an unresolved order guards.

        Args:
            client_order_id: Order to look up.

        Returns:
            Its scope, or None when absent or ambiguous.
        """
        order = self._lookup(client_order_id)
        return order.scope if order is not None else None

    async def booked_exec_keys(self, key: GuardKey) -> set[str]:
        """Return the execution keys durably booked for one order.

        Args:
            key: Order identity, guarded or not.

        Returns:
            Booked execution keys.
        """
        return await self._store.booked_exec_keys(key)

    def track(self, row: OrderResolutionGuardInsertRow) -> None:
        """Mirror a guard whose row committed with the order's command.

        Args:
            row: Guard row.
        """
        order = _tracked(row)
        if not any(previous.identity == order.identity for previous in self._orders.values()):
            self._orders[order.key] = order

    def note_booked(self, client_order_id: str | GuardKey, quantity: float) -> None:
        """Add a durably booked fill to an order's booked quantity.

        Args:
            client_order_id: Order of the fill.
            quantity: Fill size.
        """
        order = self._lookup(client_order_id)
        if order is not None:
            order.booked += quantity

    async def resolve(self, client_order_id: str | GuardKey) -> ResolutionProof | None:
        """Try to release one order's guard on proof.

        Args:
            client_order_id: Order to resolve.

        Returns:
            The proof outcome, or None when absent or ambiguous.
        """
        order = self._lookup(client_order_id)
        if order is None:
            return None
        proof = await self._store.prove_and_release(order.key, self._clock())
        if proof.released:
            self._orders.pop(order.key, None)
            logger.info(
                "Order resolution guard released for {} on {} (booked {}, venue {})",
                order.key.client_order_id,
                order.instrument,
                proof.booked,
                proof.venue_cum,
            )
        elif proof.outcome != "unknown_guard":
            order.booked = proof.booked
        return proof

    async def reopen_after_late_fill(self, key: GuardKey) -> bool:
        """Mirror the open generation before applying a fill booked after release.

        Args:
            key: Wallet, exchange and order of the fill.

        Returns:
            True when this call reopened the guard.
        """
        current, reopened = await self._store.open_guard_after_late_fill(key, self._clock())
        if (current is not None and current != key) or key not in self._orders:
            await self.refresh()
        return reopened

    async def contradict_if_rejected(self, key: GuardKey) -> bool:
        """Keep or reopen an order's guard when an acceptance follows its rejection.

        Runs before the coordinator re-arms the engine, so a re-armed order is
        never outside an unresolved guard.

        Args:
            key: Wallet, exchange and order of the acceptance.

        Returns:
            True when the order is held as contradicted.
        """
        held = await self._store.contradict_if_rejected(key, self._clock())
        if held is None:
            return False
        await self.refresh()
        logger.error(
            "Order {} was accepted after its rejection; its guard holds until "
            "snapper order-resolution-reset",
            key.client_order_id,
        )
        return True

    async def park_unbookable_fill(
        self,
        row: OrderResolutionGuardInsertRow,
        *,
        refused_fill: RefusedFillEvidence | None = None,
    ) -> None:
        """Atomically guard and hold a live order that lacks a stable execution id.

        Args:
            row: Observed order scope and cumulative size if its guard is missing.
            refused_fill: Exact live fill refused before booking, if available.
        """
        await self._store.park_for_review(
            row,
            "live fill without an id",
            self._clock(),
            (FILL_WITHOUT_EXEC_ID, "engine"),
            evidence=ReviewEvidence(refused_fill=refused_fill),
        )
        await self.refresh()

    async def park_unusable_fill(
        self,
        row: OrderResolutionGuardInsertRow,
        *,
        refused_fill: RefusedFillEvidence | None = None,
    ) -> None:
        """Atomically guard and hold a live order whose fill carried unusable amounts.

        Args:
            row: Observed order scope and sanitized cumulative size if its guard is missing.
            refused_fill: Exact live fill refused before booking, if available.
        """
        await self._store.park_for_review(
            row,
            "live fill with unusable amounts",
            self._clock(),
            (UNUSABLE_FILL_AMOUNTS, "engine"),
            evidence=ReviewEvidence(refused_fill=refused_fill),
        )
        await self.refresh()

    def _collect_unbookable_batch(
        self,
        batch: Sequence[VenueEvent],
        owns: Callable[[str], bool],
        multipliers: dict[str, list[FuturesMultiplierWindow]],
        recovered: dict[tuple[GuardKey, str], _RecoveredUnbookableScope],
    ) -> None:
        """Classify one bounded startup scan batch into pending review scopes."""
        for event in batch:
            if not owns(event.shard_key):
                continue
            multiplier = resolve_cached_futures_multiplier(multipliers, event)
            hold_kind = unbookable_live_fill_hold_kind(event, multiplier=multiplier)
            if hold_kind is None:
                continue
            key = GuardKey(event.wallet_public_id, event.exchange, event.client_order_id or "")
            scope = (key, event.instrument)
            if event.public_id in self._reviewed_unbookable_fills.get(scope, set()):
                continue
            row: OrderResolutionGuardInsertRow = {
                "wallet_public_id": key.wallet_public_id,
                "exchange": key.exchange,
                "client_order_id": key.client_order_id,
                "instrument": event.instrument,
                "side": event.side or "",
                "quantity": _sanitized_recovery_quantity(event),
                "opened_at": event.received_at,
            }
            existing = recovered.get(scope)
            anchor = event.venue_timestamp or event.received_at
            if existing is None:
                recovered[scope] = _RecoveredUnbookableScope(
                    row=row,
                    hold_kind=hold_kind,
                    observation_ids={event.public_id},
                    shard_anchors={event.shard_key: anchor},
                )
            else:
                existing.row = row
                existing.hold_kind = _merge_unbookable_hold_kind(existing.hold_kind, hold_kind)
                existing.observation_ids.add(event.public_id)
                existing.shard_anchors.setdefault(event.shard_key, anchor)

    async def _scan_unbookable_fills(
        self,
        repository: GuardRepository,
        owns: Callable[[str], bool],
    ) -> dict[tuple[GuardKey, str], _RecoveredUnbookableScope]:
        """Page candidate unbookable live fills with batched futures multiplier lookup."""
        recovered: dict[tuple[GuardKey, str], _RecoveredUnbookableScope] = {}
        async with repository.session() as session:
            multipliers = await load_futures_fill_multipliers(session)
            self._reviewed_unbookable_fills = await reviewed_unidentified_fills(session)
            self._reviewed_unbookable_witnesses = await reviewed_fill_witnesses(
                session, self._reviewed_unbookable_fills, multipliers
            )
            safe_bound, include_all_futures = _futures_scan_bounds(multipliers)
            base_query = (
                select(VenueEvent)
                .where(
                    VenueEvent.mode == "live",
                    VenueEvent.event_type == "fill_observed",
                    VenueEvent.wallet_public_id.cast(String) != "",
                    VenueEvent.client_order_id != "",
                    VenueEvent.side.in_(("buy", "sell")),
                    _unbookable_fill_candidate_filter(
                        safe_bound, include_all_futures=include_all_futures
                    ),
                )
                .order_by(VenueEvent.id)
                .limit(_RECOVERY_SCAN_BATCH_SIZE)
            )
            last_id = 0
            while True:
                batch = (await session.scalars(base_query.where(VenueEvent.id > last_id))).all()
                if not batch:
                    break
                last_id = batch[-1].id
                self._collect_unbookable_batch(batch, owns, multipliers, recovered)
                if len(batch) < _RECOVERY_SCAN_BATCH_SIZE:
                    break
        return recovered

    async def restore_unbookable_fills(
        self, repository: GuardRepository, owns: Callable[[str], bool]
    ) -> list[tuple[str, str, datetime]]:
        """Park live fills persisted before a crash or a lost publication.

        Covers both unidentified fills (missing ``exec_id`` and ``trade_id``)
        and identified fills carrying unusable amounts or invalid cumulative
        quantities. A terminal order may be absent from active orders or
        already released by proof. Only an audited reset covering the
        observation ends review. Cross-instrument or cross-side guard scope
        conflicts are contained to their affected shards rather than aborting
        unrelated recovery.

        Args:
            repository: Source of execution observations and owner resets.
            owns: Whether this coordinator recovers the observation's shard.

        Returns:
            ``(shard_key, wallet_public_id, anchor)`` tuples whose review scope
            conflicted with an existing order-resolution guard, anchored to the
            observation time so retired or renamed symbols still resolve cleanly.
        """
        recovered = await self._scan_unbookable_fills(repository, owns)
        conflicts: list[tuple[str, str, datetime]] = []
        conflict_scopes: set[GuardScope] = set()
        for (key, instrument), entry in recovered.items():
            reason = (
                "unidentified fill during recovery"
                if entry.hold_kind == FILL_WITHOUT_EXEC_ID
                else "unusable fill amounts during recovery"
            )
            try:
                await self._store.park_for_review(
                    entry.row,
                    reason,
                    self._clock(),
                    (entry.hold_kind, "engine"),
                    evidence=ReviewEvidence(observation_ids=entry.observation_ids),
                )
            except ValueError as exc:
                conflict_scopes.add((key.wallet_public_id, key.exchange, instrument))
                for shard_key, anchor in sorted(entry.shard_anchors.items()):
                    conflicts.append((shard_key, key.wallet_public_id, anchor))
                logger.error(
                    "Order resolution guard scope conflict for {} on {} ({}): {}",
                    key.client_order_id,
                    instrument,
                    key.exchange,
                    exc,
                )
        self._conflict_unbookable_scopes = conflict_scopes
        await self.refresh()
        return conflicts

    def reviewed_fill_ids_for(
        self,
        wallet_public_id: str,
        exchange: str,
        client_order_id: str,
        instrument: str,
    ) -> frozenset[str]:
        """Return exact audited observation IDs covered by owner resets for one order.

        Args:
            wallet_public_id: Owning wallet public id.
            exchange: Order venue.
            client_order_id: Client order id.
            instrument: Native instrument symbol.

        Returns:
            Exact ``VenueEvent.public_id`` values snapshotted by owner resets.
        """
        if not (wallet_public_id and exchange and client_order_id and instrument):
            return frozenset()
        scope = (GuardKey(wallet_public_id, exchange, client_order_id), instrument)
        return frozenset(self._reviewed_unbookable_fills.get(scope, ()))

    def is_owner_reviewed(self, event: VenueEventRow) -> bool:
        """Return whether an audited owner reset explicitly covered this fill observation.

        Durable venue events (with a non-empty ``public_id``) match strictly by
        their exact snapshotted ``public_id`` so a later observation reusing an
        alias is never masked. Synthetic execution-replay rows (whose
        ``public_id`` is empty) require a durable payload-equivalence proof
        against a snapshotted witness whose alias is neither durably booked nor
        backed by an unreviewed sound observation.

        Args:
            event: Durable venue observation or execution replay row.

        Returns:
            True when ``event`` is a live ``fill_observed`` row covered by an
            audited ``OWNER_RESET`` release for its wallet, exchange, client
            order id and instrument.
        """
        if event.get("event_type") != "fill_observed" or event.get("mode") != "live":
            return False
        wallet_public_id = event.get("wallet_public_id")
        exchange = event.get("exchange")
        client_order_id = event.get("client_order_id")
        instrument = event.get("instrument")
        if not (wallet_public_id and exchange and client_order_id and instrument):
            return False
        scope = (GuardKey(wallet_public_id, exchange, client_order_id), instrument)
        public_id = event.get("public_id")
        if public_id:
            return public_id in self._reviewed_unbookable_fills.get(scope, set())
        witnesses = self._reviewed_unbookable_witnesses.get(scope)
        if not witnesses:
            return False
        return any(witness.matches_synthetic_execution(event) for witness in witnesses)

    @staticmethod
    def blocks_replay(event: VenueEventRow) -> bool:
        """Exclude unbookable live fills independently of the order's review state.

        An owner reset permits new entries after reconciliation. It supplies
        no execution identity for an earlier observation and does not repair
        unusable amounts or cumulative sizes. Replaying such a row could
        double-count or corrupt position state.

        Args:
            event: Durable venue observation or execution replay row.

        Returns:
            True for a live fill lacking both native identifiers or carrying
            unusable fill amounts or an invalid cumulative quantity.
        """
        if event["event_type"] != "fill_observed" or event["mode"] != "live":
            return False
        if not (event.get("exec_id") or event.get("trade_id")):
            return True
        if not optional_cumulative_fill_size_is_usable(event.get("cum_fill_size")):
            return True
        return not fill_amounts_are_usable(
            event.get("fill_size"),
            event.get("fill_price"),
            event.get("fee"),
            context=FillUsabilityContext(
                instrument=event["instrument"],
                exchange=event["exchange"],
                side=event.get("side"),
                fee_asset=event.get("fee_asset"),
                multiplier=parse_positive_decimal(event.get("linear_contract_size")),
            ),
        )

    def has_unbookable_fill(self, scope: GuardScope) -> bool:
        """Check whether an unidentified or unusable live fill prevents position publication.

        Args:
            scope: Wallet, exchange and instrument of the projection.

        Returns:
            True while an unreleased guard or conflicted recovery observation
            holds an unbookable live fill.
        """
        return scope in self._unbookable_scopes or scope in self._conflict_unbookable_scopes

    async def hold(self, client_order_id: str | GuardKey, kind: str, reason: str) -> bool:
        """Keep an order's guard until an owner reset, whatever the venue reports.

        The hook for fill recovery that cannot prove its watermarks, and for a
        rejection that only a terminal report or an accepted fact contradicts.

        Args:
            client_order_id: Guarded order.
            kind: Hold kind, for example ``fill_recovery_blocked``.
            reason: Why the guard must hold.

        Returns:
            True when the hold was recorded.
        """
        order = self._lookup(client_order_id)
        if order is None:
            return False
        held = await self._store.hold(order.key, (kind, "engine", reason), self._clock())
        if held:
            logger.error(
                "Order resolution guard for {} on {} is held ({}): {}",
                order.key.client_order_id,
                order.instrument,
                kind,
                reason,
            )
        return held

    async def rebuild(self, live_orders: Iterable[OrderResolutionGuardInsertRow]) -> None:
        """Rebuild the mirror on start-up from durable state, never clearing a guard.

        Each live order recovered from the order table gets a guard unless it
        has one, then every open guard is loaded and offered to proof once.

        Args:
            live_orders: Guard rows for the open live orders found on recovery.
        """
        for row in live_orders:
            await self._store.open_guard(row)
        await self.refresh()
        for key in self.unresolved_keys():
            await self.resolve(key)

    async def refresh(self) -> None:
        """Replace the mirror with the durable open guards, keeping alert levels.

        An order tracked while the read was in flight committed after the read
        may have started, so it is kept rather than dropped. An older sweep
        must never overwrite a newer hold read by the fill handler.
        """
        self._refresh_started += 1
        sequence = self._refresh_started
        before = set(self._orders)
        durable = await self._store.list_open()
        if sequence <= self._refresh_applied:
            return
        self._refresh_applied = sequence
        released = before - self._orders.keys()
        observed = (_from_open(guard) for guard in durable if guard.key not in released)
        fresh = {order.identity: order for order in observed}
        for key, order in self._orders.items():
            incoming = fresh.get(order.identity)
            if incoming is not None and incoming.key == key:
                incoming.alerted = order.alerted
            elif (incoming is None and key not in before) or (
                incoming is not None and incoming.key.generation < key.generation
            ):
                fresh[order.identity] = order
        updated = {order.key: order for order in fresh.values()}
        self._warn_reopened_guards(durable, updated.keys() - self._orders.keys())
        self._orders = updated
        self._unbookable_scopes = {order.scope for order in fresh.values() if order.unbookable}

    @staticmethod
    def _warn_reopened_guards(durable: Iterable[OpenGuard], added: set[GuardKey]) -> None:
        """Warn when the mirror first adopts a released guard that later evidence reopened."""
        for guard in durable:
            key = guard.key
            if key in added and key.generation > 0 and guard.hold_kind is None:
                logger.warning(
                    "New evidence for order {} arrived after its guard was released. The guard "
                    "reopened as generation {} and new exposure is refused until proof",
                    key.client_order_id,
                    key.generation,
                )

    async def sweep(self) -> None:
        """Re-read the durable guards, offer each to proof, then alert on age."""
        await self.refresh()
        for key in self.unresolved_keys():
            try:
                await self.resolve(key)
            except Exception:
                logger.exception("Order resolution proof failed for {}", key.client_order_id)
        self._alert(self._clock())

    def _alert(self, now: datetime) -> None:
        """Log a warning after two minutes and an error after fifteen, once per level."""
        for order in self._orders.values():
            age = now - order.opened_at
            level = _level(age)
            if level is None or order.alerted in (level, HealthStatusEnum.ERROR):
                continue
            order.alerted = level
            log = logger.error if level == HealthStatusEnum.ERROR else logger.warning
            log(
                "Order {} on {} has been unresolved for {:.0f}s (booked {} of {}); new "
                "exposure on {} stays refused until proof or snapper order-resolution-reset",
                order.key.client_order_id,
                order.instrument,
                age.total_seconds(),
                order.booked,
                order.quantity,
                order.instrument,
            )

    def health(self, exchange: str, now: datetime) -> GuardHealth:
        """Report the alert level of the open guards on one exchange.

        Args:
            exchange: Exchange of the reporting heartbeat.
            now: Report time.

        Returns:
            HEALTHY, WARNING after two minutes or ERROR after fifteen, with
            the oldest age and the affected client order ids.
        """
        orders = sorted(
            (order for order in self._orders.values() if order.key.exchange == exchange),
            key=lambda order: order.opened_at,
        )
        if not orders:
            return GuardHealth(HealthStatusEnum.HEALTHY, 0.0)
        oldest = max((now - orders[0].opened_at).total_seconds(), 0.0)
        level = _level(now - orders[0].opened_at) or HealthStatusEnum.HEALTHY
        ids: list[JsonValue] = [order.key.client_order_id for order in orders[:_MAX_HEALTH_IDS]]
        meta: JsonObject = {
            "unresolved_order_count": len(orders),
            "oldest_unresolved_order_seconds": oldest,
            "unresolved_client_order_ids": ids,
        }
        return GuardHealth(level, oldest, meta)


def _level(age: timedelta) -> HealthStatusEnum | None:
    """Map an unresolved age to its alert level."""
    if age >= ERROR_AFTER:
        return HealthStatusEnum.ERROR
    if age >= WARNING_AFTER:
        return HealthStatusEnum.WARNING
    return None
