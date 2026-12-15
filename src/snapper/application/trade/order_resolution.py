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

from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger
from sqlalchemy import String
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import select

from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import HealthStatusEnum
from snapper.data.models import OrderResolutionFact
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import FILL_WITHOUT_EXEC_ID
from snapper.data.order_resolution_store import OWNER_RESET
from snapper.data.order_resolution_store import RELEASED
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import GuardRepository
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import VenueEventRow

WARNING_AFTER: Final = timedelta(minutes=2)
ERROR_AFTER: Final = timedelta(minutes=15)
SWEEP_SECONDS: Final = 15.0
_MAX_HEALTH_IDS: Final = 10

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
    )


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
        self._orders: dict[str, _Tracked] = {}
        self._unbookable_scopes: set[GuardScope] = set()
        self._unbookable_orders: set[GuardKey] = set()
        self._refresh_started = 0
        self._refresh_applied = 0

    def reset(self) -> None:
        """Forget the mirror, for a discarded recovery pass. Durable rows stay."""
        self._orders.clear()
        self._unbookable_scopes.clear()
        self._unbookable_orders.clear()
        self._refresh_applied = self._refresh_started

    def is_unresolved(self, client_order_id: str) -> bool:
        """Return whether an order still holds its guard.

        Args:
            client_order_id: Order to check.

        Returns:
            True while the order's guard is open.
        """
        return client_order_id in self._orders

    def unresolved(self, scope: GuardScope) -> list[str]:
        """List the unresolved orders of one wallet and instrument.

        Args:
            scope: Wallet public id, exchange and instrument.

        Returns:
            Their client order ids.
        """
        return [cid for cid, order in self._orders.items() if order.scope == scope]

    def unresolved_orders(self) -> list[str]:
        """List every unresolved order.

        Returns:
            Client order ids, in tracking order.
        """
        return list(self._orders)

    def key_of(self, client_order_id: str) -> GuardKey | None:
        """Return the durable identity of an unresolved order.

        Args:
            client_order_id: Order to look up.

        Returns:
            Its key, or None when the order is not guarded.
        """
        order = self._orders.get(client_order_id)
        return order.key if order is not None else None

    def scope_of(self, client_order_id: str) -> GuardScope | None:
        """Return the wallet, exchange and instrument an unresolved order guards.

        Args:
            client_order_id: Order to look up.

        Returns:
            Its scope, or None when the order is not guarded.
        """
        order = self._orders.get(client_order_id)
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
        self._orders.setdefault(row["client_order_id"], _tracked(row))

    def note_booked(self, client_order_id: str, quantity: float) -> None:
        """Add a durably booked fill to an order's booked quantity.

        Args:
            client_order_id: Order of the fill.
            quantity: Fill size.
        """
        order = self._orders.get(client_order_id)
        if order is not None:
            order.booked += quantity

    async def resolve(self, client_order_id: str) -> ResolutionProof | None:
        """Try to release one order's guard on proof.

        Args:
            client_order_id: Order to resolve.

        Returns:
            The proof outcome, or None when the order is not guarded.
        """
        order = self._orders.get(client_order_id)
        if order is None:
            return None
        proof = await self._store.prove_and_release(order.key, self._clock())
        if proof.released and self.key_of(client_order_id) == order.key:
            self._orders.pop(client_order_id, None)
            logger.info(
                "Order resolution guard released for {} on {} (booked {}, venue {})",
                client_order_id,
                order.instrument,
                proof.booked,
                proof.venue_cum,
            )
        elif proof.outcome != "unknown_guard":
            order.booked = proof.booked
        return proof

    async def reopen_after_late_fill(self, key: GuardKey) -> bool:
        """Reopen a released guard before a fill booked after its release is applied.

        Args:
            key: Wallet, exchange and order of the fill.

        Returns:
            True when the guard was reopened.
        """
        reopened = await self._store.reopen_after_late_fill(key, self._clock())
        if reopened is None:
            return False
        await self.refresh()
        logger.warning(
            "Fill for {} arrived after its guard was released; the guard reopened as "
            "generation {} and new exposure is refused until proof",
            key.client_order_id,
            reopened.generation,
        )
        return True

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

    async def park_unbookable_fill(self, row: OrderResolutionGuardInsertRow) -> None:
        """Atomically guard and hold a live order that lacks a stable execution id.

        Args:
            row: Observed order scope and cumulative size if its guard is missing.
        """
        await self._store.park_for_review(
            row, "live fill without an id", self._clock(), (FILL_WITHOUT_EXEC_ID, "engine")
        )
        await self.refresh()

    async def restore_unbookable_fills(
        self, repository: GuardRepository, owns: Callable[[str], bool]
    ) -> None:
        """Park live fills persisted before a crash or a lost publication.

        A terminal order may be absent from active orders or already released
        by proof. Only an audited reset covering the observation ends review.

        Args:
            repository: Source of execution observations and owner resets.
            owns: Whether this coordinator recovers the observation's shard.
        """
        reviewed = exists().where(
            OrderResolutionFact.wallet_public_id == VenueEvent.wallet_public_id.cast(String),
            OrderResolutionFact.exchange == VenueEvent.exchange,
            OrderResolutionFact.client_order_id == VenueEvent.client_order_id,
            OrderResolutionFact.fact == RELEASED,
            OrderResolutionFact.kind == OWNER_RESET,
            OrderResolutionFact.recorded_at >= VenueEvent.received_at,
        )
        query = (
            select(VenueEvent)
            .where(
                VenueEvent.mode == "live",
                VenueEvent.event_type == "fill_observed",
                func.coalesce(VenueEvent.exec_id, "") == "",
                func.coalesce(VenueEvent.trade_id, "") == "",
                VenueEvent.wallet_public_id.cast(String) != "",
                VenueEvent.client_order_id != "",
                VenueEvent.side.in_(("buy", "sell")),
                VenueEvent.fill_size > 0,
                ~reviewed,
            )
            .order_by(VenueEvent.id)
        )
        async with repository.session() as session:
            events = (await session.scalars(query)).all()
        rows: dict[GuardKey, OrderResolutionGuardInsertRow] = {}
        for event in events:
            if not owns(event.shard_key):
                continue
            key = GuardKey(event.wallet_public_id, event.exchange, event.client_order_id or "")
            rows[key] = {
                "wallet_public_id": key.wallet_public_id,
                "exchange": key.exchange,
                "client_order_id": key.client_order_id,
                "instrument": event.instrument,
                "side": event.side or "",
                "quantity": event.cum_fill_size or event.fill_size or 0.0,
                "opened_at": event.received_at,
            }
        for row in rows.values():
            await self._store.park_for_review(
                row,
                "unidentified fill during recovery",
                self._clock(),
                (FILL_WITHOUT_EXEC_ID, "engine"),
            )
        await self.refresh()

    def blocks_replay(self, event: VenueEventRow) -> bool:
        """Keep a held fill out of replay even when legacy dedupe offers a fallback.

        Args:
            event: Durable venue observation or execution replay row.

        Returns:
            True for an unidentified live fill of a held order.
        """
        return (
            event["event_type"] == "fill_observed"
            and event["mode"] == "live"
            and not (event.get("exec_id") or event.get("trade_id"))
            and GuardKey(
                event.get("wallet_public_id") or "",
                event["exchange"],
                event["client_order_id"] or "",
            )
            in self._unbookable_orders
        )

    def has_unbookable_fill(self, scope: GuardScope) -> bool:
        """Check whether an unidentified live fill prevents position publication.

        Args:
            scope: Wallet, exchange and instrument of the projection.

        Returns:
            True while an unreleased guard holds a fill without an execution id.
        """
        return scope in self._unbookable_scopes

    async def hold(self, client_order_id: str, kind: str, reason: str) -> bool:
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
        order = self._orders.get(client_order_id)
        if order is None:
            return False
        held = await self._store.hold(order.key, (kind, "engine", reason), self._clock())
        if held:
            logger.error(
                "Order resolution guard for {} on {} is held ({}): {}",
                client_order_id,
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
        for client_order_id in list(self._orders):
            await self.resolve(client_order_id)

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
        self._unbookable_orders = {
            GuardKey(guard.key.wallet_public_id, guard.key.exchange, guard.key.client_order_id)
            for guard in durable
            if guard.hold_kind == FILL_WITHOUT_EXEC_ID
        }
        self._unbookable_scopes = {
            (guard.key.wallet_public_id, guard.key.exchange, guard.instrument)
            for guard in durable
            if guard.hold_kind == FILL_WITHOUT_EXEC_ID
        }
        tracked_meanwhile = {cid: order for cid, order in self._orders.items() if cid not in before}
        alerted = {cid: order.alerted for cid, order in self._orders.items()}
        self._orders = {guard.key.client_order_id: _from_open(guard) for guard in durable}
        for cid, order in self._orders.items():
            order.alerted = alerted.get(cid)
        for cid, order in tracked_meanwhile.items():
            self._orders.setdefault(cid, order)

    async def sweep(self) -> None:
        """Re-read the durable guards, offer each to proof, then alert on age."""
        await self.refresh()
        for client_order_id in list(self._orders):
            try:
                await self.resolve(client_order_id)
            except Exception:
                logger.exception("Order resolution proof failed for {}", client_order_id)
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
