"""Best-effort exposure details for a committed live halt episode."""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from typing import Final
from typing import Literal

from loguru import logger
from pydantic import TypeAdapter
from pydantic import ValidationError
from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import working_live_orders
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.repository import where_open_version

_DETAILS_TIMEOUT_SECONDS: Final = 0.25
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
class HaltProtection:
    """Known exposure and the completeness of protective cancel outcomes."""

    protective_cancels_state: Literal["pending", "known", "unknown"] = "unknown"
    cancelled_protective_orders: tuple[HaltProtectiveCancel, ...] | None = None
    open_positions: tuple[HaltOpenPosition, ...] | None = None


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
    session: AsyncSession, episode_id: str, latched_at: datetime, *, active: bool = True
) -> HaltProtection:
    """Read optional details with independent time budgets and unknown fallbacks.

    Args:
        session: Caller-owned session for durable order and position evidence.
        episode_id: Halt episode that owns the cancel attempts.
        latched_at: Time the episode started.
        active: Whether current positions belong with this still-active halt.

    Returns:
        Confirmed protective cancels and available live position projections.
    """
    try:
        async with asyncio.timeout(_DETAILS_TIMEOUT_SECONDS):
            state, cancelled = await _protective_cancels(session, episode_id, latched_at, active)
    except Exception as exc:
        logger.warning("Live halt cancel details unavailable: {}", type(exc).__name__)
        state, cancelled = "unknown", None
    return HaltProtection(state, cancelled, await _open_positions(session) if active else None)


async def _open_positions(session: AsyncSession) -> tuple[HaltOpenPosition, ...] | None:
    """Return the non-flat live projection, or unknown when there is no evidence."""
    try:
        async with asyncio.timeout(_DETAILS_TIMEOUT_SECONDS):
            rows = await session.execute(
                select(Position, Symbol.native_symbol)
                .outerjoin(
                    Instrument,
                    and_(
                        Instrument.public_id == Position.instrument_public_id,
                        where_open_version(Instrument),
                    ),
                )
                .outerjoin(
                    Symbol,
                    and_(
                        Symbol.public_id == Instrument.symbol_public_id, where_open_version(Symbol)
                    ),
                )
                .where(
                    Position.mode == "live", Position.quantity != 0, where_open_version(Position)
                )
                .order_by(Position.wallet_public_id, Position.instrument_public_id)
            )
            return (
                tuple(
                    HaltOpenPosition(
                        row.wallet_public_id,
                        symbol or row.instrument_public_id,
                        "long" if row.quantity > 0 else "short",
                        abs(row.quantity),
                    )
                    for row, symbol in rows
                    if isfinite(row.quantity)
                )
                or None
            )
    except Exception as exc:
        logger.warning("Live halt position details unavailable: {}", type(exc).__name__)
        return None


def _protective(order: TradeCommand) -> bool:
    """Recognize contingent protection and explicit reduce-only orders."""
    return order.reduce_only or order.order_type in _PROTECTIVE_TYPES


def _confirmed(cancel: TradeCommand, target: TradeCommand) -> bool:
    """Require both a reconciled cancel and a venue-backed cancelled target."""
    return (
        cancel.status == "cancelled"
        and cancel.exchange_order_id is not None
        and target.status == "cancelled"
    )


async def _protective_cancels(
    session: AsyncSession, episode_id: str, latched_at: datetime, active: bool
) -> tuple[Literal["pending", "known", "unknown"], tuple[HaltProtectiveCancel, ...] | None]:
    """Read episode cancels, including targets that dropped out of the working set."""
    cancels = await latch_cancel_commands(session, episode_id)
    targets = await session.scalars(
        select(TradeCommand).where(
            TradeCommand.public_id.in_([cancel.supersedes_command_id for cancel in cancels]),
            where_open_version(TradeCommand),
        )
    )
    by_id = {target.public_id: target for target in targets}
    confirmed, venue_pending, unknown = await _venue_cancels(session, episode_id)
    pending = active and (
        venue_pending
        or any(_protective(order) for order in await working_live_orders(session, latched_at))
    )
    for cancel in cancels:
        target = by_id.get(cancel.supersedes_command_id or "")
        if target is None:
            unknown = True
            continue
        if not _protective(target):
            continue
        pending |= cancel.status not in TERMINAL_COMMAND_STATUSES
        if _confirmed(cancel, target):
            row = HaltProtectiveCancel(
                target.wallet_public_id,
                target.exchange,
                target.instrument,
                target.client_order_id,
                cancel.exchange_order_id,
                target.order_type,
                target.reduce_only,
            )
            confirmed[_cancel_identity(row)] = row
    if pending:
        return "pending", tuple(confirmed.values()) or None
    if unknown:
        return "unknown", tuple(confirmed.values()) or None
    return "known", tuple(confirmed.values())


def _cancel_identity(order: HaltProtectiveCancel) -> tuple[str | None, str, str | None]:
    """Deduplicate a venue cancel that was also seen by command reconciliation."""
    return order.wallet_public_id, order.exchange, order.exchange_order_id


async def _venue_cancels(
    session: AsyncSession, episode_id: str
) -> tuple[dict[tuple[str | None, str, str | None], HaltProtectiveCancel], bool, bool]:
    """Read confirmed protective cancels that the venue guard audited directly."""
    payloads = await session.scalars(
        select(Control.payload)
        .where(
            Control.message_type == "live-halt-venue-cancel",
            Control.payload.contains(f'"episode_id":"{episode_id}"', autoescape=True),
        )
        .order_by(Control.id)
    )
    latest: dict[tuple[str | None, str, str | None], _VenueCancelAudit] = {}
    unknown = False
    for payload in payloads:
        try:
            facts = _AUDIT_ADAPTER.validate_json(payload or "")
        except ValidationError:
            unknown = True
            continue
        if facts.protective:
            latest[_cancel_identity(facts.order())] = facts
    confirmed = {
        key: facts.order() for key, facts in latest.items() if facts.venue_status == "canceled"
    }
    pending = any(
        facts.venue_status not in ("canceled", "filled", "closed", "expired")
        for facts in latest.values()
    )
    return confirmed, pending, unknown
