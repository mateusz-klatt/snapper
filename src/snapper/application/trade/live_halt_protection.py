"""Best-effort exposure details for a committed live halt episode."""

import asyncio
import json
import time
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from math import isfinite
from typing import Final
from typing import Literal
from uuid import UUID

from loguru import logger
from pydantic import TypeAdapter
from pydantic import ValidationError
from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import LIVE_HALT_STATE_LATCHED
from snapper.data.live_halt_inventory import LIVE_HALT_INVENTORY_SCOPE
from snapper.data.live_halt_inventory import LIVE_HALT_INVENTORY_VENUES
from snapper.data.live_halt_inventory import decode_halt_inventory_receipt
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import StoredOrderDecision
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.live_halt_store import revoked_kept_order_decisions
from snapper.data.live_halt_store import working_live_orders
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision

_DETAILS_TIMEOUT_SECONDS: Final = 1.0
"""Time budget of each detail read when somebody looks at the status of a stop."""

TERMINAL_VENUE_STATUSES: Final[frozenset[str]] = frozenset(
    {"canceled", "filled", "closed", "expired"}
)
_PROTECTIVE_TYPES: Final = frozenset(
    {
        "stop",
        "stop_limit",
        "stop-loss",
        "stop-loss-limit",
        "take-profit",
        "take-profit-limit",
        "trailing-stop",
        "trailing-stop-limit",
    }
)


@dataclass(frozen=True, slots=True)
class HaltOpenPosition:
    """One open position in the durable live position projection."""

    wallet_public_id: str
    instrument: str
    side: Literal["long", "short"]
    quantity: float


@dataclass(frozen=True, slots=True)
class HaltProtectiveCancel:
    """A protective order with a confirmed cancel in this episode."""

    wallet_public_id: str | None
    exchange: str
    instrument: str
    client_order_id: str | None
    exchange_order_id: str | None
    order_type: str
    reduce_only: bool


@dataclass(frozen=True, slots=True)
class HaltKeptOrder:
    """A working live order intentionally kept as a proven reduction during a halt."""

    wallet_public_id: str | None
    exchange: str
    instrument: str
    client_order_id: str | None
    exchange_order_id: str | None
    order_type: str
    side: str
    quantity: float
    reduce_only: bool
    reason: str


@dataclass(frozen=True, slots=True)
class HaltRevokedKeptOrder:
    """A previously kept order that later transitioned to cancel in the same episode."""

    command_public_id: str
    wallet_public_id: str
    exchange: str
    instrument: str
    client_order_id: str | None
    exchange_order_id: str | None
    order_type: str
    reduce_only: bool
    reason: str


@dataclass(frozen=True, slots=True)
class HaltProtection:
    """Known exposure and the completeness of protective cancel outcomes."""

    protective_cancels_state: Literal["pending", "known", "unknown"] = "unknown"
    cancelled_protective_orders: tuple[HaltProtectiveCancel, ...] | None = None
    open_positions: tuple[HaltOpenPosition, ...] | None = None


@dataclass(frozen=True, slots=True)
class IncompleteHaltProtection(HaltProtection):
    """Details of a stop when at least one of their reads failed.

    Here ``unknown`` says only that Snapper couldn't look. The next read may tell more, so
    nobody should be alarmed by a single one of these.

    Attributes:
        unresolved_cancels: Whether a read that did work shows a cancel without a final
            outcome.
    """

    unresolved_cancels: bool = False


@dataclass(frozen=True, slots=True)
class UnresolvedVenueCancel:
    """One unresolved venue cancel audit row and when the order was last seen open."""

    wallet_public_id: str
    exchange: str
    instrument: str
    client_order_id: str | None
    exchange_order_id: str
    order_type: str
    reduce_only: bool
    venue_status: str | None
    observed_open_at: datetime


@dataclass(frozen=True, slots=True)
class _VenueCancelAudit:
    """Fields retained by the venue guard for an order without a working command."""

    wallet_public_id: str
    exchange: str
    instrument: str
    client_order_id: str | None
    exchange_order_id: str
    order_type: str
    reduce_only: bool
    venue_status: str | None

    @property
    def protective(self) -> bool:
        """Return whether the order is a protective type or marked reduce-only."""
        return self.reduce_only or self.order_type in _PROTECTIVE_TYPES

    def order(self) -> HaltProtectiveCancel:
        """Project the identifiers and protection attributes from the venue audit."""
        return HaltProtectiveCancel(
            self.wallet_public_id,
            self.exchange,
            self.instrument,
            self.client_order_id,
            self.exchange_order_id,
            self.order_type,
            self.reduce_only,
        )


_AUDIT_ADAPTER: Final = TypeAdapter(_VenueCancelAudit)


async def read_halt_protection(
    session: AsyncSession,
    episode_id: str,
    latched_at: datetime,
    *,
    active: bool = True,
    detail_timeout_seconds: float = _DETAILS_TIMEOUT_SECONDS,
) -> HaltProtection:
    """Read optional details with independent time budgets and unknown fallbacks.

    Args:
        session: Caller-owned session for durable order and position evidence.
        episode_id: Halt episode that owns the cancel attempts.
        latched_at: Time the episode started.
        active: Whether current positions belong with this still-active halt.
        detail_timeout_seconds: Per-query timeout in seconds. Defaults to the
            short interactive budget; background paging passes a wider budget.

    Returns:
        Confirmed protective cancels and available live position projections, as an
        :class:`IncompleteHaltProtection` when a read failed or took too long.
    """
    venue_coro = _detail(
        session,
        "venue cancels",
        partial(_venue_cancels, episode_id=episode_id, latched_at=latched_at, active=active),
        timeout_seconds=detail_timeout_seconds,
    )
    commands_reader = _command_cancels if active else _released_command_cancels
    commands_coro = _detail(
        session,
        "cancel commands",
        partial(commands_reader, episode_id=episode_id, latched_at=latched_at),
        timeout_seconds=detail_timeout_seconds,
    )
    if active:
        venue, commands, positions = await asyncio.gather(
            venue_coro,
            commands_coro,
            _detail(
                session, "open positions", _open_positions, timeout_seconds=detail_timeout_seconds
            ),
        )
    else:
        venue, commands = await asyncio.gather(venue_coro, commands_coro)
        positions = None
    confirmed = {}
    if venue is not None:
        confirmed.update(venue.confirmed)
    if commands is not None:
        confirmed.update(commands.confirmed)
    inventory_pending = _inventory_pending(venue, commands)
    state: Literal["pending", "known", "unknown"] = "unknown"
    if venue is not None and commands is not None and not (venue.unknown or commands.unknown):
        if venue.pending or commands.pending or inventory_pending:
            state = "pending"
        elif not active or positions is not None:
            state = "known"
    orders = tuple(confirmed.values())
    shown = orders if orders or state == "known" else None
    if venue is None or commands is None or (active and positions is None):
        unresolved = inventory_pending or _show_open_cancel(venue, commands)
        return IncompleteHaltProtection(state, shown, positions, unresolved)
    return HaltProtection(state, shown, positions)


async def _detail[T](
    session: AsyncSession,
    name: str,
    read: Callable[[AsyncSession], Awaitable[T]],
    *,
    timeout_seconds: float,
) -> T | None:
    """Give each optional read its own transaction so cancellation cannot poison another.

    The log of a failed read says whether it was still waiting for a database connection.
    That tells a busy connection pool from a slow query.
    """
    started = time.monotonic()
    step = "waiting for a connection"
    try:
        async with AsyncSession(bind=session.bind) as isolated:
            async with asyncio.timeout(timeout_seconds):
                await isolated.connection()
                step = "reading"
                return await read(isolated)
    except Exception as exc:
        logger.warning(
            "Live halt detail unavailable: {} failed with {} while {}, {:.0f} ms of {:.0f} ms",
            name,
            type(exc).__name__,
            step,
            (time.monotonic() - started) * 1000,
            timeout_seconds * 1000,
        )
        return None


async def _open_positions(session: AsyncSession) -> tuple[HaltOpenPosition, ...]:
    """Return the current non-flat live projection."""
    rows = await session.execute(
        select(Position, Symbol.native_symbol)
        .outerjoin(
            Instrument,
            and_(
                Instrument.public_id == Position.instrument_public_id,
                where_current_revision(Instrument.known_to),
            ),
        )
        .outerjoin(
            Symbol,
            and_(
                Symbol.public_id == Instrument.symbol_public_id,
                where_current_revision(Symbol.known_to),
            ),
        )
        .where(
            Position.mode == "live",
            Position.quantity != 0,
            where_current_revision(Position.known_to),
        )
        .order_by(Position.wallet_public_id, Position.instrument_public_id)
    )
    positions = []
    for row, symbol in rows:
        if not isfinite(row.quantity):
            raise ValueError("Nonfinite quantity in live position projection")
        positions.append(
            HaltOpenPosition(
                row.wallet_public_id,
                symbol or row.instrument_public_id,
                "long" if row.quantity > 0 else "short",
                abs(row.quantity),
            )
        )
    return tuple(positions)


def _protective(order: TradeCommand) -> bool:
    """Recognize contingent protection and explicit reduce-only orders."""
    return order.reduce_only or order.order_type in _PROTECTIVE_TYPES


type _OrderKey = tuple[str | None, str, str | None]
type _InventoryScope = tuple[str, str]


@dataclass(frozen=True, slots=True)
class _InventoryEvidence:
    """The configured, discovered, and completed scopes of the venue scans."""

    configured: set[_InventoryScope]
    discovered: set[_InventoryScope]
    completed: set[_InventoryScope]


@dataclass(frozen=True, slots=True)
class _CancelEvidence:
    """Independent confirmations, missing outcomes and wallet inventory requirements."""

    confirmed: dict[_OrderKey, HaltProtectiveCancel]
    wallets: set[str]
    pending: bool
    unknown: bool
    inventory: _InventoryEvidence | None = None


def _inventory_pending(venue: _CancelEvidence | None, commands: _CancelEvidence | None) -> bool:
    """Require inventory for exposed wallets and the venues that belong to their scope."""
    if venue is None:
        return False
    exposed = commands.wallets if commands is not None else set()
    if exposed - venue.wallets:
        return True
    inventory = venue.inventory
    if inventory is None:
        return False
    if inventory.configured and not inventory.completed:
        return True
    wallets = exposed | venue.wallets | {wallet for wallet, _ in inventory.discovered}
    required = {pair for pair in inventory.configured if pair[0] in wallets} | inventory.discovered
    return bool(required - inventory.completed)


def _show_open_cancel(*reads: _CancelEvidence | None) -> bool:
    """Return whether any read that worked shows a cancel without a final outcome."""
    return any(read is not None and (read.pending or read.unknown) for read in reads)


def _is_kept(order: TradeCommand, decisions: dict[str, StoredOrderDecision]) -> bool:
    """Return whether ``order`` holds an active ``keep`` decision in this episode."""
    decision = decisions.get(order.public_id)
    return decision is not None and decision.decision == "keep"


async def _kept_orders(session: AsyncSession, episode_id: str) -> tuple[HaltKeptOrder, ...]:
    """Return working live orders currently marked ``keep`` in ``episode_id``."""
    working = await working_live_orders(session, episode_id)
    if not working:
        return ()
    decisions = await latest_order_decisions(session, episode_id)
    kept: list[HaltKeptOrder] = []
    for order in working:
        decision = decisions.get(order.public_id)
        if decision is None or decision.decision != "keep":
            continue
        kept.append(
            HaltKeptOrder(
                order.wallet_public_id,
                order.exchange,
                order.instrument,
                order.client_order_id,
                order.exchange_order_id,
                order.order_type,
                order.side,
                order.quantity,
                order.reduce_only,
                decision.reason,
            )
        )
    return tuple(kept)


async def read_kept_halt_orders(
    session: AsyncSession,
    episode_id: str,
    *,
    detail_timeout_seconds: float = _DETAILS_TIMEOUT_SECONDS,
) -> tuple[HaltKeptOrder, ...] | None:
    """Read working orders intentionally kept during ``episode_id`` with a bounded timeout.

    Args:
        session: Caller-owned session whose engine hosts the isolated read.
        episode_id: Active or historical stop episode id.
        detail_timeout_seconds: Per-query timeout in seconds.

    Returns:
        Tuple of kept orders, or None when the optional read fails or times out.
    """
    return await _detail(
        session,
        "kept orders",
        partial(_kept_orders, episode_id=episode_id),
        timeout_seconds=detail_timeout_seconds,
    )


async def read_revoked_kept_halt_orders(
    session: AsyncSession, episode_id: str
) -> tuple[HaltRevokedKeptOrder, ...]:
    """Read orders that were kept in ``episode_id`` and later transitioned to ``cancel``.

    Args:
        session: Caller-owned session.
        episode_id: Active or historical stop episode id.

    Returns:
        Revoked kept orders with durable wallet attribution, ordered by command id.
    """
    revoked = await revoked_kept_order_decisions(session, episode_id)
    if not revoked:
        return ()
    commands = await session.scalars(
        select(TradeCommand).where(
            TradeCommand.public_id.in_(tuple(revoked)),
            where_current_revision(TradeCommand.known_to),
        )
    )
    by_id = {cmd.public_id: cmd for cmd in commands}
    rows: list[HaltRevokedKeptOrder] = []
    for command_id in sorted(revoked):
        cmd = by_id.get(command_id)
        if cmd is None or not cmd.wallet_public_id:
            continue
        rows.append(
            HaltRevokedKeptOrder(
                command_public_id=cmd.public_id,
                wallet_public_id=cmd.wallet_public_id,
                exchange=cmd.exchange,
                instrument=cmd.instrument,
                client_order_id=cmd.client_order_id,
                exchange_order_id=cmd.exchange_order_id,
                order_type=cmd.order_type,
                reduce_only=cmd.reduce_only,
                reason=revoked[command_id].reason,
            )
        )
    return tuple(rows)


@dataclass(frozen=True, slots=True)
class _ResetEvidence:
    """Causal order and wallet snapshot recorded atomically by ``reset_live_halt``."""

    unresolved_command_ids: frozenset[str]
    exposed_position_wallets: frozenset[str] | None
    max_trade_command_id: int | None


def _parse_uuid(raw: str) -> str | None:
    """Return ``raw`` when it parses as a UUID, else None."""
    try:
        UUID(raw)
    except ValueError:
        return None
    return raw


def _parse_optional_wallets(data: dict[str, object]) -> tuple[bool, frozenset[str] | None]:
    """Parse optional ``exposed_position_wallets``, rejecting malformed present values."""
    if "exposed_position_wallets" not in data:
        return True, None
    raw_wallets = data["exposed_position_wallets"]
    if isinstance(raw_wallets, list) and all(isinstance(item, str) for item in raw_wallets):
        return True, frozenset(raw_wallets)
    return False, None


def _parse_optional_max_id(data: dict[str, object]) -> tuple[bool, int | None]:
    """Parse optional ``max_trade_command_id``, rejecting booleans, negatives and bad types."""
    if "max_trade_command_id" not in data:
        return True, None
    raw_max = data["max_trade_command_id"]
    if isinstance(raw_max, int) and not isinstance(raw_max, bool) and raw_max >= 0:
        return True, raw_max
    return False, None


async def _read_reset_evidence(session: AsyncSession, episode_id: str) -> _ResetEvidence | None:
    """Load causal reset evidence, returning None when missing or malformed."""
    payload = await session.scalar(
        select(Control.payload)
        .where(
            Control.client_public_id == episode_id,
            Control.message_type == "live-halt-reset",
        )
        .order_by(Control.id.desc())
        .limit(1)
    )
    if payload is None:
        return None
    try:
        data = json.loads(payload)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    raw_unresolved = data.get("unresolved_orders")
    if not isinstance(raw_unresolved, list) or not all(
        isinstance(item, str) for item in raw_unresolved
    ):
        return None
    wallets_ok, exposed_wallets = _parse_optional_wallets(data)
    max_id_ok, max_command_id = _parse_optional_max_id(data)
    if not wallets_ok or not max_id_ok:
        return None
    unresolved_ids = frozenset(
        uid for item in raw_unresolved if (uid := _parse_uuid(item)) is not None
    )
    return _ResetEvidence(unresolved_ids, exposed_wallets, max_command_id)


async def _episode_released_at(session: AsyncSession, episode_id: str) -> datetime | None:
    """Return the close time of a released latch episode, or None if unavailable."""
    return await session.scalar(
        select(LiveHaltLatch.known_to)
        .where(
            LiveHaltLatch.scope == LIVE_HALT_SCOPE,
            LiveHaltLatch.state == LIVE_HALT_STATE_LATCHED,
            LiveHaltLatch.episode_id == episode_id,
            ~where_current_revision(LiveHaltLatch.known_to),
        )
        .order_by(LiveHaltLatch.known_to.desc())
        .limit(1)
    )


async def _released_command_cancels(
    session: AsyncSession, episode_id: str, latched_at: datetime
) -> _CancelEvidence:
    """Bound a released episode strictly to causal records captured at reset."""
    reset_evidence = await _read_reset_evidence(session, episode_id)
    return await _command_cancels(session, episode_id, latched_at, reset_evidence=reset_evidence)


async def _tracked_command_wallets(
    session: AsyncSession, tracked_ids: frozenset[str], known_ids: set[str]
) -> set[str]:
    """Resolve wallets of episode-unresolved commands even after they become terminal."""
    missing = sorted(tracked_ids - known_ids)
    if not missing:
        return set()
    wallets = await session.scalars(
        select(TradeCommand.wallet_public_id).where(
            TradeCommand.public_id.in_(missing),
            where_current_revision(TradeCommand.known_to),
        )
    )
    return {wallet for wallet in wallets if wallet}


async def _resurrected_command_ids(
    session: AsyncSession,
    latched_at: datetime,
    reset_evidence: _ResetEvidence,
    released_at: datetime | None,
) -> frozenset[str]:
    """Identify pre-reset ``rejected`` commands later restored, even if already terminal."""
    pre = aliased(TradeCommand)
    succ = aliased(TradeCommand)
    filters = [
        pre.status == "rejected",
        pre.mode == "live",
        pre.command_type.in_(("create", "submit")),
        pre.known_to > latched_at,
        succ.public_id == pre.public_id,
        succ.id > pre.id,
        succ.status != "rejected",
    ]
    if reset_evidence.max_trade_command_id is not None:
        filters.append(pre.id <= reset_evidence.max_trade_command_id)
    elif released_at is not None:
        filters.append(pre.timestamp < released_at)
    return frozenset(await session.scalars(select(pre.public_id).where(*filters).distinct()))


async def _exposed_position_wallets(
    session: AsyncSession, latched_at: datetime, *, released_at: datetime | None = None
) -> set[str]:
    """Return wallets holding a non-flat live position overlapping the episode."""
    filters = [
        Position.mode == "live",
        Position.quantity != 0,
        Position.known_to > latched_at,
    ]
    if released_at is not None:
        filters.append(Position.timestamp < released_at)
    return set(await session.scalars(select(Position.wallet_public_id).where(*filters).distinct()))


async def _released_wallets(
    session: AsyncSession,
    episode_id: str,
    latched_at: datetime,
    reset_evidence: _ResetEvidence,
    known_ids: set[str],
) -> tuple[set[str], frozenset[str]]:
    """Resolve released-episode wallet requirements and resurrected pre-reset commands."""
    released_at = (
        None
        if (
            reset_evidence.exposed_position_wallets is not None
            and reset_evidence.max_trade_command_id is not None
        )
        else await _episode_released_at(session, episode_id)
    )
    resurrected = await _resurrected_command_ids(session, latched_at, reset_evidence, released_at)
    wallets = (
        set(reset_evidence.exposed_position_wallets)
        if reset_evidence.exposed_position_wallets is not None
        else await _exposed_position_wallets(session, latched_at, released_at=released_at)
    )
    wallets.update(
        await _tracked_command_wallets(
            session, reset_evidence.unresolved_command_ids | resurrected, known_ids
        )
    )
    return wallets, resurrected


async def _command_cancels(
    session: AsyncSession,
    episode_id: str,
    latched_at: datetime,
    *,
    reset_evidence: _ResetEvidence | None = None,
) -> _CancelEvidence:
    """Check target outcomes even when an earlier cancel attempt failed."""
    cancels = await latch_cancel_commands(session, episode_id)
    by_id = await _cancel_command_targets(session, cancels)
    working = list(await working_live_orders(session, episode_id))
    decisions = await latest_order_decisions(session, episode_id) if working else {}
    wallets: set[str]
    if reset_evidence is not None:
        wallets, resurrected = await _released_wallets(
            session, episode_id, latched_at, reset_evidence, set(by_id)
        )
        tracked = set(by_id) | set(decisions) | reset_evidence.unresolved_command_ids | resurrected
        working = [order for order in working if order.public_id in tracked]
    else:
        wallets = await _exposed_position_wallets(session, latched_at)
    wallets.update(
        order.wallet_public_id for order in (*working, *by_id.values()) if order.wallet_public_id
    )
    pending = any(_protective(order) for order in working if not _is_kept(order, decisions))
    pending |= any(
        _protective(target) and target.status not in TERMINAL_COMMAND_STATUSES
        for target in by_id.values()
    )
    unknown = any((cancel.supersedes_command_id or "") not in by_id for cancel in cancels)
    return _CancelEvidence(_confirmed_command_cancels(cancels, by_id), wallets, pending, unknown)


async def _cancel_command_targets(
    session: AsyncSession, cancels: Sequence[TradeCommand]
) -> dict[str, TradeCommand]:
    """Read current revisions of the orders targeted by a stop's sweep."""
    if not cancels:
        return {}
    targets = await session.scalars(
        select(TradeCommand).where(
            TradeCommand.public_id.in_([cancel.supersedes_command_id for cancel in cancels]),
            where_current_revision(TradeCommand.known_to),
        )
    )
    return {target.public_id: target for target in targets}


def _confirmed_command_cancels(
    cancels: Sequence[TradeCommand], targets: dict[str, TradeCommand]
) -> dict[_OrderKey, HaltProtectiveCancel]:
    """Confirm a protective cancellation only from a terminal target with a native ID."""
    confirmed: dict[_OrderKey, HaltProtectiveCancel] = {}
    for cancel in cancels:
        target = targets.get(cancel.supersedes_command_id or "")
        if target is None or target.status != "cancelled" or not _protective(target):
            continue
        venue_id = target.exchange_order_id or cancel.exchange_order_id
        if venue_id:
            row = HaltProtectiveCancel(
                target.wallet_public_id,
                target.exchange,
                target.instrument,
                target.client_order_id,
                venue_id,
                target.order_type,
                target.reduce_only,
            )
            confirmed[_cancel_identity(row)] = row
    return confirmed


def _cancel_identity(order: HaltProtectiveCancel) -> _OrderKey:
    """Deduplicate a venue cancel that was also seen by command reconciliation."""
    return order.wallet_public_id, order.exchange, order.exchange_order_id


async def _latest_venue_order_records(
    session: AsyncSession, episode_id: str
) -> tuple[dict[_OrderKey, tuple[_VenueCancelAudit, datetime]], bool]:
    """Read the latest answer and last open-observation time per venue order."""
    rows = (
        await session.execute(
            select(Control.message_type, Control.payload, Control.timestamp)
            .where(
                Control.client_public_id == episode_id,
                Control.message_type.in_(("live-halt-venue-target", "live-halt-venue-cancel")),
            )
            .order_by(Control.id)
        )
    ).all()
    latest: dict[_OrderKey, tuple[_VenueCancelAudit, datetime]] = {}
    unknown = False
    for message_type, payload, recorded_at in rows:
        try:
            facts = _AUDIT_ADAPTER.validate_json(payload or "")
        except ValidationError:
            unknown = True
            continue
        key = _cancel_identity(facts.order())
        if message_type == "live-halt-venue-target" or key not in latest:
            observed_open_at = recorded_at
        else:
            observed_open_at = latest[key][1]
        latest[key] = (facts, observed_open_at)
    return latest, unknown


async def _latest_venue_orders(
    session: AsyncSession, episode_id: str
) -> tuple[dict[_OrderKey, _VenueCancelAudit], bool]:
    """Read the latest answer per venue order using the indexed episode identity."""
    records, unknown = await _latest_venue_order_records(session, episode_id)
    return {key: facts for key, (facts, _) in records.items()}, unknown


def _confirmed_venue_cancels(
    latest: dict[_OrderKey, _VenueCancelAudit],
) -> dict[_OrderKey, HaltProtectiveCancel]:
    """Keep the latest terminal venue confirmation per protective order."""
    return {
        key: facts.order()
        for key, facts in latest.items()
        if facts.protective and facts.venue_status == "canceled"
    }


async def read_confirmed_halt_cancel_keys(session: AsyncSession, episode_id: str) -> set[_OrderKey]:
    """Read just confirmations for paging a released stop with a delivered summary.

    Args:
        session: Caller-owned session for the venue receipts and sweep commands.
        episode_id: Released halt episode that owns the cancel attempts.

    Returns:
        Wallet, exchange and native order identities of confirmed protective cancels.
    """
    latest, _ = await _latest_venue_orders(session, episode_id)
    cancels = await latch_cancel_commands(session, episode_id)
    targets = await _cancel_command_targets(session, cancels)
    return (
        _confirmed_venue_cancels(latest).keys()
        | _confirmed_command_cancels(cancels, targets).keys()
    )


def _unresolved(facts: _VenueCancelAudit) -> bool:
    """Include ambiguous and failed cancels until there is terminal evidence."""
    return facts.venue_status not in TERMINAL_VENUE_STATUSES


async def unresolved_venue_cancels(
    session: AsyncSession,
    episode_id: str,
    *,
    wallet_public_id: str,
    exchange: str,
) -> list[UnresolvedVenueCancel]:
    """Return unresolved venue cancel audits owned by one executor in an episode.

    Args:
        session: Caller-owned session.
        episode_id: Active stop episode id.
        wallet_public_id: Wallet handled by the executor.
        exchange: Exchange handled by the executor.

    Returns:
        Unresolved venue cancel audits with their last open-observation times.
    """
    records, _ = await _latest_venue_order_records(session, episode_id)
    return [
        UnresolvedVenueCancel(
            wallet_public_id=facts.wallet_public_id,
            exchange=facts.exchange,
            instrument=facts.instrument,
            client_order_id=facts.client_order_id,
            exchange_order_id=facts.exchange_order_id,
            order_type=facts.order_type,
            reduce_only=facts.reduce_only,
            venue_status=facts.venue_status,
            observed_open_at=observed_open_at,
        )
        for facts, observed_open_at in records.values()
        if facts.wallet_public_id == wallet_public_id
        and facts.exchange == exchange
        and _unresolved(facts)
    ]


async def unresolved_halt_orders(
    session: AsyncSession, episode_id: str, latched_at: datetime
) -> list[str]:
    """Collect all unresolved stop targets under the reset writer lock.

    Args:
        session: Reset transaction.
        episode_id: Reviewed stop.
        latched_at: Start of the stop.

    Returns:
        Command and venue identities, including orders without a Snapper command.
    """
    working = await working_live_orders(session, episode_id)
    decisions = await latest_order_decisions(session, episode_id) if working else {}
    targets = [row.public_id for row in working if not _is_kept(row, decisions)]
    latest, unknown = await _latest_venue_orders(session, episode_id)
    targets.extend(
        f"{row.wallet_public_id}:{row.exchange}:{row.exchange_order_id}"
        for row in latest.values()
        if _unresolved(row)
    )
    if unknown:
        targets.append("unknown-venue-order")
    return targets


async def _configured_inventory_scopes(
    session: AsyncSession, latched_at: datetime
) -> set[_InventoryScope]:
    """Read only the wallet and exchange of guarded credentials at the time of the stop."""
    rows = await session.execute(
        select(WalletCredential.wallet_public_id, WalletCredential.exchange).where(
            WalletCredential.exchange.in_(LIVE_HALT_INVENTORY_VENUES),
            WalletCredential.credential_type != "paper",
            WalletCredential.timestamp <= latched_at,
            WalletCredential.known_to > latched_at,
        )
    )
    return {(wallet, exchange) for wallet, exchange in rows}


async def _uses_venue_inventory(session: AsyncSession, episode_id: str) -> bool:
    """Check the protocol marker recorded when this stop began."""
    payload = await session.scalar(
        select(Control.payload)
        .where(
            Control.client_public_id == episode_id,
            Control.message_type == "live-halt-latch",
            Control.outcome == "ok",
        )
        .order_by(Control.id)
        .limit(1)
    )
    if payload is None:
        return False
    document: object = json.loads(payload)
    if not isinstance(document, dict) or document.get("episode_id", episode_id) != episode_id:
        raise ValueError("Invalid stop episode audit")
    return document.get("inventory_scope") == LIVE_HALT_INVENTORY_SCOPE


async def _venue_cancels(
    session: AsyncSession, episode_id: str, latched_at: datetime, *, active: bool
) -> _CancelEvidence:
    """Read venue scan receipts before their order outcomes and keep historical reports readable."""
    rows = await session.execute(
        select(Control.detail, Control.payload).where(
            Control.client_public_id == episode_id,
            Control.message_type == "live-halt-inventory",
            Control.outcome.in_(("ok", "accepted")),
        )
    )
    receipts = [
        receipt
        for detail, payload in rows
        if (receipt := decode_halt_inventory_receipt(detail, payload, episode_id=episode_id))
        is not None
    ]
    wallets = {receipt.wallet_public_id for receipt in receipts}
    latest, unknown = await _latest_venue_orders(session, episode_id)
    confirmed = _confirmed_venue_cancels(latest)
    pending = any(_unresolved(facts) and facts.protective for facts in latest.values())
    inventory = None
    if (
        active
        or any(receipt.venue_scoped for receipt in receipts)
        or await _uses_venue_inventory(session, episode_id)
    ):
        inventory = _InventoryEvidence(
            configured=await _configured_inventory_scopes(session, latched_at),
            discovered={
                (facts.wallet_public_id, facts.exchange)
                for facts in latest.values()
                if facts.exchange in LIVE_HALT_INVENTORY_VENUES
            },
            completed={
                (receipt.wallet_public_id, receipt.exchange)
                for receipt in receipts
                if receipt.exchange is not None
            },
        )
    return _CancelEvidence(confirmed, wallets, pending, unknown, inventory)
