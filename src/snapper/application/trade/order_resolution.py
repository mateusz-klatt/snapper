"""Coordinator-side durable order-resolution guard.

The coordinator owns one :class:`OrderResolutionGuard`. It mirrors the open
guard rows of :mod:`snapper.data.order_resolution_store` so that engines can
check admission synchronously, and it is the only path that releases a guard.

Admission: while a wallet and instrument have an open guard, an engine may
send only an order that is proven to reduce the booked position. That is a
venue-enforced reduce-only order, or an order against the booked position
whose size plus the unbooked remainder of every guarded order on the same
side fits inside the position. Everything else is refused.

Release: only :meth:`OrderResolutionGuard.resolve` (proof) or an owner reset
through the CLI. The in-memory engine guard (the 60 s working-order timer,
``cancelled`` and rejection handling) no longer decides exposure: those
paths release only the one-order-at-a-time gate.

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

from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import HealthStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.repository_types import OrderResolutionGuardInsertRow

WARNING_AFTER: Final = timedelta(minutes=2)
ERROR_AFTER: Final = timedelta(minutes=15)
SWEEP_SECONDS: Final = 15.0
REFUSAL_CODE: Final = "order-resolution-pending"
_REDUCTION_TOLERANCE: Final = 1e-9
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
    durable: bool = True
    alerted: HealthStatusEnum | None = None

    @property
    def scope(self) -> GuardScope:
        """Return the wallet, exchange and instrument this order guards."""
        return (self.key.wallet_public_id, self.key.exchange, self.instrument)

    @property
    def unbooked(self) -> float:
        """Return how much more of this order may still fill."""
        return max(self.quantity - self.booked, 0.0)


@dataclass(frozen=True, slots=True)
class GuardHealth:
    """Alert level of the open guards on one exchange."""

    status: HealthStatusEnum
    oldest_seconds: float
    meta: JsonObject = field(default_factory=dict)


def _tracked(row: OrderResolutionGuardInsertRow, *, durable: bool) -> _Tracked:
    """Build the mirror entry for a guard row."""
    key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
    return _Tracked(
        key, row["instrument"], row["side"], row["quantity"], row["opened_at"], durable=durable
    )


def _from_open(guard: OpenGuard) -> _Tracked:
    """Build the mirror entry for a guard read back from the database."""
    return _Tracked(
        guard.key, guard.instrument, guard.side, guard.quantity, guard.opened_at, guard.booked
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

    def reset(self) -> None:
        """Forget the mirror, for a discarded recovery pass. Durable rows stay."""
        self._orders.clear()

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

    def exposure_refusal(
        self,
        scope: GuardScope,
        side: str,
        quantity: float,
        position_qty: float,
        *,
        reduce_only: bool,
    ) -> str | None:
        """Refuse an order unless it is proven to only reduce the booked position.

        Args:
            scope: Wallet public id, exchange and instrument of the engine.
            side: Order side.
            quantity: Order size in the position's units.
            position_qty: Booked signed position.
            reduce_only: Whether the venue enforces reduce-only for this order.

        Returns:
            None when the order is admitted, otherwise a refusal detail.
        """
        guarded = [order for order in self._orders.values() if order.scope == scope]
        if not guarded or reduce_only:
            return None
        direction = 1.0 if side == TradeSideEnum.BUY else -1.0
        if position_qty * direction >= 0.0:
            return f"{len(guarded)} unresolved order(s); the order would add exposure"
        pending = sum(order.unbooked for order in guarded if order.side == side)
        if quantity + pending <= abs(position_qty) * (1.0 + _REDUCTION_TOLERANCE):
            return None
        return (
            f"{len(guarded)} unresolved order(s); size {quantity} plus unbooked {pending} "
            f"exceeds the booked position {abs(position_qty)}"
        )

    def track(self, row: OrderResolutionGuardInsertRow, *, durable: bool = True) -> None:
        """Mirror a guard the engine just opened.

        Args:
            row: Guard row.
            durable: False when the guard row could not be written, so only
                this process knows the order; the guard then stays until an
                owner reset or a restart rebuilds it from the live order.
        """
        self._orders.setdefault(row["client_order_id"], _tracked(row, durable=durable))

    def note_booked(self, client_order_id: str, quantity: float) -> None:
        """Add a durably booked fill to an order's booked quantity.

        Args:
            client_order_id: Order of the fill.
            quantity: Fill size.
        """
        order = self._orders.get(client_order_id)
        if order is not None:
            order.booked += quantity

    async def open_durable(self, row: OrderResolutionGuardInsertRow) -> None:
        """Open a guard outside the command transaction, failing closed.

        The order is mirrored before the write, and a failed write keeps it in
        memory so this process still refuses new exposure.

        Args:
            row: Guard row.
        """
        self.track(row, durable=False)
        try:
            await self._store.open_guard(row)
        except Exception:
            logger.exception(
                "Order resolution guard for {} could not be written; it is held in memory only",
                row["client_order_id"],
            )
            return
        self._orders[row["client_order_id"]].durable = True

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
        if not order.durable:
            return ResolutionProof("held")
        proof = await self._store.prove_and_release(order.key, self._clock())
        if proof.released:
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
        """Replace the mirror with the durable open guards, keeping memory-only ones."""
        durable = await self._store.list_open()
        memory_only = {cid: order for cid, order in self._orders.items() if not order.durable}
        alerted = {cid: order.alerted for cid, order in self._orders.items()}
        self._orders = {guard.key.client_order_id: _from_open(guard) for guard in durable}
        for cid, order in self._orders.items():
            order.alerted = alerted.get(cid)
        for cid, order in memory_only.items():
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


def fill_exec_key(client_order_id: str, exec_id: str | None, size: float, price: float) -> str:
    """Key one execution exactly as the engine's in-memory dedupe keys it.

    Args:
        client_order_id: Order of the execution.
        exec_id: Venue execution identifier, when known.
        size: Execution size.
        price: Execution price.

    Returns:
        The venue identifier, or a fallback built from order, size and price.
    """
    return exec_id or f"fallback-{client_order_id}-{size}-{price}"
