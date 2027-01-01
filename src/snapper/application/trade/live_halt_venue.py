"""Venue-side enforcement of the live halt latch, run by each live executor.

The cancel sweep works from durable order commands. This guard works from the
venue's own list of open orders, so it also reaches an order that no working
command describes: a direct operator probe, an order whose command already
ended, or an order placed outside Snapper. It only ever cancels.

It also settles cancels with an unknown outcome. A sweep cancel that was sent
long ago while the venue still lists its order as open did not work, so the
guard records the failure and the sweep retries it.
"""

import asyncio
from collections.abc import AsyncGenerator
from collections.abc import Sequence
from contextlib import aclosing
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from math import isfinite
from typing import Final
from typing import Literal

import ccxt
import httpx
import requests
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.cancel_target import CancelHydrationStamp
from snapper.application.trade.cancel_target import hydrate_awaiting_target_cancel
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_halt_keep import HaltOrderDecision
from snapper.application.trade.live_halt_keep import record_order_decisions
from snapper.application.trade.live_halt_protection import TERMINAL_VENUE_STATUSES
from snapper.application.trade.live_halt_protection import UnresolvedVenueCancel
from snapper.application.trade.live_halt_protection import unresolved_venue_cancels
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import within_close_noise
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_halt_inventory import LIVE_HALT_INVENTORY_SCOPE
from snapper.data.live_halt_inventory import decode_halt_inventory_receipt
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import inventory_command
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.models import Control
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.infrastructure.symbols.functions import ccxt_to_native
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native
from snapper.messaging.infrastructure.publisher import SequenceTracker

UNKNOWN_CANCEL_AGE: Final[timedelta] = timedelta(seconds=90)
"""Age after which a sent cancel is judged against the venue's open orders."""

_GUARD: Final[LiveHaltActor] = LiveHaltActor("system", "live halt venue guard", "system")
_SENT_CANCEL_STATUSES: Final[frozenset[str]] = frozenset(
    {
        TradeCommandStatusEnum.DISPATCHED.value,
        TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
        TradeCommandStatusEnum.ACCEPTED.value,
    }
)
_MAX_ERROR_LENGTH: Final[int] = 512
RECONCILE_LOOKUPS_PER_CYCLE: Final[int] = 3
"""Maximum missing unresolved venue orders checked per guard cycle."""

RECONCILE_LOOKUP_TIMEOUT_SECONDS: Final[float] = 10.0
"""Per-order bound on venue status lookup so slow targets cannot starve recovery."""

_TERMINAL_EVENT_TYPES: Final[tuple[str, str]] = ("order_terminal", "order_terminal_quantity")
_TERMINAL_EVENT_TO_VENUE_STATUS: Final[dict[str, str]] = {
    "canceled": ExchangeOrderStatusEnum.CANCELED.value,
    "cancelled": ExchangeOrderStatusEnum.CANCELED.value,
    "filled": ExchangeOrderStatusEnum.FILLED.value,
    "closed": ExchangeOrderStatusEnum.CLOSED.value,
    "expired": ExchangeOrderStatusEnum.EXPIRED.value,
}
_RECONCILE_CURSORS: dict[tuple[str, str], str] = {}
_TRANSPORT_CAUSE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    httpx.TimeoutException,
    httpx.NetworkError,
)
_UNAVAILABLE_LOOKUP_ERRORS: Final[tuple[type[BaseException], ...]] = (
    *_TRANSPORT_CAUSE_ERRORS,
    OrderNotFoundError,
    CircuitBreakerOpenError,
    ccxt.RequestTimeout,
)
"""Lookup errors proving the venue was unreachable or authoritatively did not list the order.

Broad or ambiguous CCXT classes such as ``ccxt.NetworkError`` (without a
concrete transport cause), ``ccxt.ExchangeNotAvailable``, ``ccxt.DDoSProtection``,
``ccxt.RateLimitExceeded``, ``ccxt.OrderNotFound``, and ``requests.RequestException``
are intentionally excluded because CCXT can raise them from malformed or
contradictory HTTP 200 envelopes.
"""


def _is_unavailable_lookup_error(exc: BaseException) -> bool:
    """Return whether ``exc`` proves transport unavailability or validated absence."""
    if isinstance(exc, _UNAVAILABLE_LOOKUP_ERRORS):
        return True
    return type(exc) is ccxt.NetworkError and isinstance(exc.__cause__, _TRANSPORT_CAUSE_ERRORS)


@dataclass(frozen=True, slots=True)
class _VenueLookupOutcome:
    """Outcome of one direct venue order lookup during halt cancel reconciliation."""

    kind: Literal["terminal", "active", "unavailable", "contradiction"]
    status: str | None = None


def _normalize_instrument(exchange: str, symbol: str) -> str:
    """Normalize an order symbol with the venue mapper when loaded, else uppercase."""
    cleaned = symbol.strip().upper()
    try:
        if exchange == ExchangeEnum.KRAKEN_FUTURES.value:
            return kraken_futures_ws_to_native(cleaned)
        if exchange == ExchangeEnum.KRAKEN.value and "/" in cleaned:
            return ccxt_to_native(cleaned)
    except Exception:
        return cleaned
    return cleaned


def _snapshot_contradicts_target(
    exchange: str, item: UnresolvedVenueCancel, snapshot: ExchangeOrderSnapshot
) -> bool:
    """Return whether a venue lookup reply explicitly contradicts the unresolved target."""
    if snapshot.id != item.exchange_order_id or not isinstance(snapshot.status, str):
        return True
    if not isinstance(snapshot.symbol, str) or _normalize_instrument(
        exchange, snapshot.symbol
    ) != _normalize_instrument(exchange, item.instrument):
        return True
    return bool(
        item.client_order_id
        and snapshot.client_order_id
        and snapshot.client_order_id != item.client_order_id
    )


def _event_terminal_status(event: VenueEvent) -> str | None:
    """Map one proven post-observation terminal event to its conservative venue status."""
    if event.cum_fill_size is None or not isfinite(event.cum_fill_size) or event.cum_fill_size < 0:
        return None
    mapped = _TERMINAL_EVENT_TO_VENUE_STATUS.get((event.status or "").strip().lower())
    if mapped is None:
        return None
    if event.event_type == "order_terminal_quantity":
        return ExchangeOrderStatusEnum.CLOSED.value
    return mapped


def _resolve_terminal_events(
    item: UnresolvedVenueCancel, events: Sequence[VenueEvent]
) -> str | None:
    """Resolve consistent proven terminal events, returning None on any conflict."""
    resolved: list[tuple[str, str]] = []
    for event in events:
        if (
            item.client_order_id
            and event.client_order_id
            and event.client_order_id != item.client_order_id
        ):
            return None
        status = _event_terminal_status(event)
        if status is not None:
            resolved.append((event.event_type, status))
    if not resolved:
        return None
    direct_statuses = {status for kind, status in resolved if kind == "order_terminal"}
    if len(direct_statuses) > 1:
        return None
    return resolved[0][1]


def _select_reconcile_batch(
    key: tuple[str, str], missing: list[UnresolvedVenueCancel], limit: int
) -> list[UnresolvedVenueCancel]:
    """Rotate across missing unresolved targets so a slow prefix cannot starve later ones."""
    if not missing:
        _RECONCILE_CURSORS.pop(key, None)
        return []
    ordered = sorted(missing, key=lambda row: row.exchange_order_id)
    last_id = _RECONCILE_CURSORS.get(key)
    after = [row for row in ordered if last_id is None or row.exchange_order_id > last_id]
    before = [row for row in ordered if last_id is not None and row.exchange_order_id <= last_id]
    batch = [*after, *before][: max(limit, 1)]
    _RECONCILE_CURSORS[key] = batch[-1].exchange_order_id
    return batch


async def fail_cancel_command(
    repository: SQLAlchemyRepository,
    command_public_id: str,
    error: str,
    tracker: SequenceTracker,
) -> bool:
    """Record that one cancel attempt ended while its order still works.

    Args:
        repository: Repository that owns the command.
        command_public_id: Cancel command of the attempt.
        error: Venue reason or evidence for the failure.
        tracker: Provenance of the writer.

    Returns:
        True when the command moved to ``failed``. A command that already
        ended, or is not stored, is left alone.
    """
    status = await repository.get_current_trade_command_status(command_public_id)
    if status is None or status in TERMINAL_COMMAND_STATUSES:
        return False
    now = datetime.now(UTC)
    return await repository.advance_trade_command_lifecycle(
        command_public_id,
        status,
        TradeCommandStatusEnum.FAILED,
        now,
        tracker.session_id,
        tracker.next_sequence("live_halt.cancel_outcome"),
        terminal_at=now,
        last_error=error[:_MAX_ERROR_LENGTH],
    )


@dataclass(frozen=True, slots=True)
class LiveHaltVenueGuard:
    """Cancels venue orders the latch does not admit, for one executor."""

    repository: SQLAlchemyRepository
    client: ExchangeClientBase
    exchange: OrderExchange
    wallet_public_id: str
    tracker: SequenceTracker
    max_reconcile_lookups: int = RECONCILE_LOOKUPS_PER_CYCLE
    reconcile_lookup_timeout_seconds: float = RECONCILE_LOOKUP_TIMEOUT_SECONDS

    async def enforce(self) -> None:
        """Compare the venue's open orders with the latch, if it is set."""
        async with self.repository.session() as session:
            state = await read_live_halt(session)
        if state.latched and state.latched_at is not None and state.episode_id is not None:
            open_order_ids: set[str] = set()
            async with aclosing(self._open_orders()) as orders:
                async for order in orders:
                    await self._enforce_order(order, state, state.episode_id)
                    open_order_ids.add(order.id)
            await self._reconcile_unresolved_cancels(state.episode_id, open_order_ids)
            await self._record_inventory(state.episode_id)

    async def _open_orders(self) -> AsyncGenerator[ExchangeOrderSnapshot]:
        """Yield orders from the venue, with a paginated scan for Walutomat."""
        if isinstance(self.client, WalutomatExchangeClient):
            async with aclosing(self.client.iter_open_orders()) as orders:
                async for order in orders:
                    yield order
        else:
            for order in await self.client.get_orders(status=ExchangeOrderStatusEnum.OPEN):
                yield order

    async def _reconcile_unresolved_cancels(
        self, episode_id: str, open_order_ids: set[str]
    ) -> None:
        """Settle prior failed venue cancels that are no longer open on the venue."""
        async with self.repository.session() as session:
            current = await read_live_halt(session)
            if not current.latched or current.episode_id != episode_id:
                return
            unresolved = await unresolved_venue_cancels(
                session,
                episode_id,
                wallet_public_id=self.wallet_public_id,
                exchange=self.exchange,
            )
        missing = [item for item in unresolved if item.exchange_order_id not in open_order_ids]
        batch = _select_reconcile_batch(
            (self.wallet_public_id, str(self.exchange)), missing, self.max_reconcile_lookups
        )
        for item in batch:
            await self._reconcile_missing_cancel(episode_id, item)

    async def _reconcile_missing_cancel(self, episode_id: str, item: UnresolvedVenueCancel) -> None:
        """Verify terminal outcome for one missing venue target and audit it when proven."""
        outcome = await self._lookup_terminal_venue_status(item)
        if outcome.kind in ("active", "contradiction"):
            return
        resolved_status = outcome.status
        if resolved_status is None:
            async with self.repository.session() as session:
                resolved_status = await self._confirmed_terminal_event_status(session, item)
        if resolved_status is None:
            return
        await self._record_reconciled_cancel(episode_id, item, resolved_status)

    async def _fetch_venue_order(self, item: UnresolvedVenueCancel) -> ExchangeOrderSnapshot:
        """Query the venue for one missing target with adapter-specific strictness."""
        if isinstance(self.client, KrakenExchangeClient):
            return await self.client.get_order(
                item.exchange_order_id,
                item.instrument,
                retry_rate_limit_errors=False,
            )
        if isinstance(self.client, KrakenFuturesExchangeClient):
            return await self.client.get_order(
                item.exchange_order_id,
                item.instrument,
                expected_client_order_id=item.client_order_id,
            )
        return await self.client.get_order(item.exchange_order_id, item.instrument)

    async def _lookup_terminal_venue_status(
        self, item: UnresolvedVenueCancel
    ) -> _VenueLookupOutcome:
        """Ask the venue for one missing target's status without trusting contradictions."""
        try:
            async with asyncio.timeout(self.reconcile_lookup_timeout_seconds):
                snapshot = await self._fetch_venue_order(item)
        except Exception as exc:
            if _is_unavailable_lookup_error(exc):
                logger.warning(
                    "[{}] Live halt could not confirm ended venue order {}: {}",
                    self.exchange,
                    item.exchange_order_id,
                    type(exc).__name__,
                )
                return _VenueLookupOutcome("unavailable")
            logger.warning(
                "[{}] Live halt ignored unexpected venue lookup error for order {}: {}",
                self.exchange,
                item.exchange_order_id,
                type(exc).__name__,
            )
            return _VenueLookupOutcome("contradiction")
        if _snapshot_contradicts_target(self.exchange, item, snapshot):
            logger.warning(
                "[{}] Live halt ignored contradictory venue lookup for order {}",
                self.exchange,
                item.exchange_order_id,
            )
            return _VenueLookupOutcome("contradiction")
        status = str(snapshot.status)
        if status in TERMINAL_VENUE_STATUSES:
            return _VenueLookupOutcome("terminal", status)
        return _VenueLookupOutcome("active")

    async def _confirmed_terminal_event_status(
        self, session: AsyncSession, item: UnresolvedVenueCancel
    ) -> str | None:
        """Confirm an ended order only from consistent post-observation terminal events.

        Reads both ``order_terminal`` and ``order_terminal_quantity`` appended by
        ``insert_order_terminal_once`` when confirmed cumulative quantity arrives
        after a quantity-less terminal. Rejects the fallback whenever any
        matching event carries a conflicting client order ID or conflicting
        proven terminal statuses. Because ``order_terminal_quantity`` inherits
        the first row's status instead of proving cancellation itself, it
        settles the audit as ``closed`` rather than ``canceled``.
        """
        events = (
            await session.scalars(
                select(VenueEvent)
                .where(
                    VenueEvent.event_type.in_(_TERMINAL_EVENT_TYPES),
                    VenueEvent.mode == "live",
                    VenueEvent.wallet_public_id == self.wallet_public_id,
                    VenueEvent.exchange == self.exchange,
                    VenueEvent.instrument == item.instrument,
                    VenueEvent.exchange_order_id == item.exchange_order_id,
                    VenueEvent.received_at > item.observed_open_at,
                    where_current_revision(VenueEvent.known_to),
                )
                .order_by(VenueEvent.id.desc())
            )
        ).all()
        return _resolve_terminal_events(item, events)

    async def _record_reconciled_cancel(
        self, episode_id: str, item: UnresolvedVenueCancel, venue_status: str
    ) -> None:
        """Persist a confirmed terminal status for a previously unresolved venue cancel."""
        document: JsonObject = {
            "episode_id": episode_id,
            "exchange": self.exchange,
            "instrument": item.instrument,
            "exchange_order_id": item.exchange_order_id,
            "client_order_id": item.client_order_id,
            "wallet_public_id": self.wallet_public_id,
            "order_type": item.order_type,
            "reduce_only": item.reduce_only,
            "venue_status": venue_status,
            "error": None,
        }
        async with self.repository.session() as session:
            await reserve_live_halt_write(session)
            current = await read_live_halt(session)
            if not current.latched or current.episode_id != episode_id:
                return
            still_unresolved = await unresolved_venue_cancels(
                session,
                episode_id,
                wallet_public_id=self.wallet_public_id,
                exchange=self.exchange,
            )
            matching = next(
                (
                    row
                    for row in still_unresolved
                    if row.exchange_order_id == item.exchange_order_id
                ),
                None,
            )
            if matching != item:
                return
            await self._record_target(session, "live-halt-venue-cancel", document)
        logger.info(
            "[{}] Live halt confirmed ended venue order {}: {}",
            self.exchange,
            item.exchange_order_id,
            venue_status,
        )

    async def _record_inventory(self, episode_id: str) -> None:
        """Mark the first completed inventory for this episode, wallet and venue."""
        async with self.repository.session() as session:
            await reserve_live_halt_write(session)
            current = await read_live_halt(session)
            if not current.latched or current.episode_id != episode_id:
                return
            payloads = await session.scalars(
                select(Control.payload).where(
                    Control.client_public_id == episode_id,
                    Control.message_type == "live-halt-inventory",
                    Control.detail == self.wallet_public_id,
                    Control.outcome == "ok",
                )
            )
            scope = (self.wallet_public_id, self.exchange)
            for payload in payloads:
                receipt = decode_halt_inventory_receipt(
                    self.wallet_public_id, payload, episode_id=episode_id
                )
                if receipt is not None and (receipt.wallet_public_id, receipt.exchange) == scope:
                    return
            audit_live_halt(
                session,
                "live-halt-inventory",
                {
                    "episode_id": episode_id,
                    "wallet_public_id": self.wallet_public_id,
                    "exchange": self.exchange,
                    "inventory_scope": LIVE_HALT_INVENTORY_SCOPE,
                },
                HaltWrite(_GUARD, datetime.now(UTC), self.tracker),
            )
            await session.commit()

    async def _enforce_order(
        self, order: ExchangeOrderSnapshot, state: LiveHaltState, episode_id: str
    ) -> None:
        """Leave admitted orders, judge swept ones, and cancel the rest."""
        async with self.repository.session() as session:
            command = await inventory_command(
                session,
                self.wallet_public_id,
                (self.exchange, order.symbol),
                order.id,
                order.client_order_id,
            )
        if command is not None and command.wallet_public_id != self.wallet_public_id:
            return
        if command is None or command.status in TERMINAL_COMMAND_STATUSES:
            await self._cancel_unclaimed(order, state, command)
            return
        async with self.repository.session() as session:
            cancels = await latch_cancel_commands(session, episode_id)
            decisions = await latest_order_decisions(session, episode_id)
        has_cancel = False
        for cancel in cancels:
            if cancel.supersedes_command_id == command.public_id:
                has_cancel = True
                await self._reconcile_cancel(cancel, order.id)
        if has_cancel:
            return
        decision = decisions.get(command.public_id)
        if decision is not None and decision.decision == "keep":
            if not _venue_order_matches_kept(order, command, self.exchange):
                await self._cancel_modified_kept(order, state, command)

    async def _cancel_modified_kept(
        self, order: ExchangeOrderSnapshot, state: LiveHaltState, command: TradeCommand
    ) -> None:
        """Record a permanent cancel decision and cancel a kept order that changed on the venue."""
        assert state.episode_id is not None
        cancel_decision = HaltOrderDecision(
            target_command_public_id=command.public_id,
            client_order_id=command.client_order_id,
            exchange=command.exchange,
            instrument=command.instrument,
            wallet_public_id=command.wallet_public_id,
            decision="cancel",
            reason="venue_attribute_mismatch",
        )
        async with self.repository.session() as session:
            await reserve_live_halt_write(session)
            current = await read_live_halt(session)
            if not current.latched or current.episode_id != state.episode_id:
                return
            previous = await latest_order_decisions(session, state.episode_id)
            record_order_decisions(
                session,
                state.episode_id,
                {command.public_id: cancel_decision},
                previous,
                HaltWrite(_GUARD, datetime.now(UTC), self.tracker),
            )
            await session.commit()
        await self._cancel_unclaimed(order, state, command)

    async def _reconcile_cancel(self, cancel: TradeCommand, venue_id: str) -> None:
        """Recover missing acknowledgements and retry stale sends for a still-open order."""
        now = datetime.now(UTC)
        if cancel.status == TradeCommandStatusEnum.AWAITING_TARGET:
            await hydrate_awaiting_target_cancel(
                self.repository,
                SQLAlchemyRepository._trade_command_to_row(cancel),
                venue_id,
                CancelHydrationStamp(
                    now, self.tracker.session_id, self.tracker.next_sequence("live_halt.hydrate")
                ),
            )
        elif cancel.status in _SENT_CANCEL_STATUSES and now - cancel.timestamp > UNKNOWN_CANCEL_AGE:
            await fail_cancel_command(
                self.repository,
                cancel.public_id,
                "venue still lists the order as open after the cancel",
                self.tracker,
            )

    async def _cancel_unclaimed(
        self, order: ExchangeOrderSnapshot, state: LiveHaltState, command: TradeCommand | None
    ) -> None:
        """Cancel an open order without a working command and audit the answer."""
        document: JsonObject = {
            "episode_id": state.episode_id,
            "exchange": self.exchange,
            "instrument": order.symbol,
            "exchange_order_id": order.id,
            "client_order_id": order.client_order_id,
            "wallet_public_id": self.wallet_public_id,
            "order_type": str(order.type),
            "reduce_only": order.reduce_only or bool(command and command.reduce_only),
            "venue_status": None,
        }
        async with self.repository.session() as session:
            await reserve_live_halt_write(session)
            current = await read_live_halt(session)
            if not current.latched or current.episode_id != state.episode_id:
                return
            try:
                await self._record_target(session, "live-halt-venue-target", document)
            except Exception as exc:
                logger.error("Live halt could not record pending cancel: {}", type(exc).__name__)
        error: str | None = None
        answer: str | None = None
        try:
            result = await self.client.cancel_order(order.id, order.symbol)
            answer = str(result.status)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"[:_MAX_ERROR_LENGTH]
        logger.critical(
            "[{}] Live halt cancelled open venue order {} without a working command: {}",
            self.exchange,
            order.id,
            error or answer,
        )
        async with self.repository.session() as session:
            await self._record_target(
                session,
                "live-halt-venue-cancel",
                {**document, "venue_status": answer, "error": error},
            )

    async def _record_target(
        self, session: AsyncSession, message_type: str, document: JsonObject
    ) -> None:
        """Make venue-only targets visible to reset even while the cancel is on the wire."""
        write = HaltWrite(_GUARD, datetime.now(UTC), self.tracker)
        audit_live_halt(session, message_type, document, write)
        await session.commit()


def _venue_order_matches_kept(
    order: ExchangeOrderSnapshot, command: TradeCommand, exchange: OrderExchange
) -> bool:
    """Verify a kept order's venue attributes match the local command safely.

    The side must match, the venue order size must be positive, finite and no
    larger than the local command's quantity, and any margin or futures order
    must still carry the venue's ``reduce_only`` flag.

    Args:
        order: Open order snapshot reported by the venue.
        command: Local working order command marked ``keep``.
        exchange: Execution venue of the guard.

    Returns:
        True when the venue order matches every safety attribute.
    """
    if order.side.value != command.side:
        return False
    if not isfinite(order.amount) or order.amount <= 0:
        return False
    command_qty = Decimal(str(command.quantity))
    venue_qty = Decimal(str(order.amount))
    if venue_qty > command_qty and not within_close_noise(command_qty, venue_qty):
        return False
    return not (
        venue_supports_reduce_only(exchange, leverage=command.leverage) and not order.reduce_only
    )
