"""Queries for accepted or filled commands whose ``orders`` row is missing."""

from dataclasses import dataclass
from typing import Final

from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.fill_aliases import fill_aliases
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import OrderBookedFill
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.repository import _LIFECYCLE_FOLD_COMMAND_TYPES
from snapper.data.repository import _ORDER_RESOLVING_EVENT_TYPES
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _event_matches_create
from snapper.data.repository import _scope_identity
from snapper.data.repository import _scope_value
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventRow

_MISSING_ORDER_COMMAND_STATUSES: Final[tuple[str, ...]] = (
    TradeCommandStatusEnum.DISPATCHED,
    TradeCommandStatusEnum.DIRECT_DISPATCHED,
    TradeCommandStatusEnum.ACCEPTED,
    TradeCommandStatusEnum.PARTIALLY_FILLED,
    TradeCommandStatusEnum.FILLED,
)


@dataclass(frozen=True, slots=True)
class MissingOrderCommand:
    """Active command that has venue evidence but no matching active ``orders`` row."""

    command: TradeCommandRow
    exchange_order_id: str | None


@dataclass(frozen=True, slots=True)
class CheckpointFillWatermark:
    """Exact execution keys proven booked for one order by ``order_booked_fills``."""

    booked_exec_keys: frozenset[str]


def is_fill_booked_by_checkpoint(
    watermark: CheckpointFillWatermark,
    event: VenueEventRow,
) -> bool:
    """Return whether ``event`` matches an exact booked execution key for its order.

    Never compares shard-wide ``last_venue_event_id`` because another order on
    the same shard can advance that watermark past an unbooked fill on this
    order.

    Args:
        watermark: Booked execution keys recorded for the target order.
        event: Durable ``fill_observed`` venue event row.

    Returns:
        True only when at least one alias from ``fill_aliases(event)`` is
        present in ``watermark.booked_exec_keys``.
    """
    return any(alias in watermark.booked_exec_keys for alias in fill_aliases(event))


async def get_checkpoint_fill_watermark(
    repo: SQLAlchemyRepository,
    *,
    wallet_public_id: str,
    exchange: str,
    client_order_id: str,
) -> CheckpointFillWatermark:
    """Load exact booked execution keys for one order from ``order_booked_fills``.

    ``order_booked_fills`` is written atomically inside each checkpoint
    transaction, keyed by ``(wallet_public_id, exchange, client_order_id,
    exec_key)``, so another order advancing the shard watermark can never mark
    this order's unbooked fills as booked.

    Args:
        repo: SQLAlchemy repository backed by the trading database.
        wallet_public_id: Order wallet public ID.
        exchange: Order exchange name.
        client_order_id: Order client order ID.

    Returns:
        Watermark containing the order's exact booked execution keys.
    """
    if getattr(repo, "session_factory", None) is None:
        return CheckpointFillWatermark(booked_exec_keys=frozenset())
    async with repo.session() as session:
        rows = await session.scalars(
            select(OrderBookedFill.exec_key).where(
                OrderBookedFill.wallet_public_id == wallet_public_id,
                OrderBookedFill.exchange == exchange,
                OrderBookedFill.client_order_id == client_order_id,
            )
        )
        return CheckpointFillWatermark(booked_exec_keys=frozenset(rows.all()))


async def get_commands_missing_order_row(
    repo: SQLAlchemyRepository,
    exchange: str,
    wallet_public_id: str,
    *,
    limit: int = 20,
) -> list[MissingOrderCommand]:
    """Return active accepted or filled commands lacking an active ``orders`` row.

    Targets create/submit commands in ``_MISSING_ORDER_COMMAND_STATUSES`` whose
    ``exchange_order_id`` is populated or whose lifetime has resolving venue
    evidence (``order_accepted`` or ``fill_observed``), yet no matching active
    ``orders`` row exists (or a recreated ``open`` ``orders`` row still lags an
    already ``FILLED`` command) in the same wallet, exchange, mode and market.

    Args:
        repo: SQLAlchemy repository backed by the trading database.
        exchange: Executor exchange name.
        wallet_public_id: Executor wallet public ID.
        limit: Maximum rows returned per reconciliation cycle.

    Returns:
        Ordered list of missing-order commands with resolved venue order IDs.
    """
    if getattr(repo, "session_factory", None) is None:
        return []
    dialect = repo.dialect_name
    evidence_exists = (
        select(VenueEvent.id)
        .where(
            *_event_matches_create(dialect),
            VenueEvent.event_type.in_(_ORDER_RESOLVING_EVENT_TYPES),
        )
        .exists()
    )
    instrument_matches = (
        select(Instrument.id)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .where(
            Instrument.public_id == Order.instrument_public_id,
            Instrument.exchange == TradeCommand.exchange,
            Symbol.native_symbol == TradeCommand.instrument,
            where_current_revision(Instrument.known_to),
            where_current_revision(Symbol.known_to),
        )
        .exists()
    )
    order_exists = (
        select(Order.id)
        .where(
            Order.client_order_id == TradeCommand.client_order_id,
            where_current_revision(Order.known_to),
            Order.mode == TradeCommand.mode,
            _scope_identity(Order.wallet_public_id.expression, dialect)
            == _scope_identity(TradeCommand.wallet_public_id.expression, dialect),
            instrument_matches,
            or_(
                TradeCommand.status != TradeCommandStatusEnum.FILLED,
                Order.status != "open",
            ),
        )
        .exists()
    )
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand)
            .where(
                TradeCommand.exchange == exchange,
                TradeCommand.wallet_public_id == wallet_public_id,
                TradeCommand.command_type.in_(_LIFECYCLE_FOLD_COMMAND_TYPES),
                TradeCommand.status.in_(_MISSING_ORDER_COMMAND_STATUSES),
                where_current_revision(TradeCommand.known_to),
                or_(TradeCommand.exchange_order_id.is_not(None), evidence_exists),
                ~order_exists,
            )
            .order_by(TradeCommand.created_at, TradeCommand.id)
            .limit(limit)
        )
        commands = [repo._trade_command_to_row(cmd) for cmd in result.scalars().all()]
        resolved: list[MissingOrderCommand] = []
        for cmd in commands:
            venue_id = cmd.get("exchange_order_id") or await _resolve_event_order_id(
                session, cmd, dialect
            )
            resolved.append(MissingOrderCommand(command=cmd, exchange_order_id=venue_id))
        return resolved


async def _resolve_event_order_id(
    session: AsyncSession,
    cmd: TradeCommandRow,
    dialect: str,
) -> str | None:
    """Resolve the newest non-null venue order ID from resolving events."""
    result = await session.execute(
        select(VenueEvent.exchange_order_id)
        .where(
            VenueEvent.client_order_id == cmd["client_order_id"],
            VenueEvent.exchange == cmd["exchange"],
            VenueEvent.mode == cmd["mode"],
            VenueEvent.instrument == cmd["instrument"],
            _scope_identity(VenueEvent.wallet_public_id.expression, dialect)
            == _scope_value(cmd["wallet_public_id"]),
            VenueEvent.received_at >= cmd["created_at"],
            or_(
                VenueEvent.command_public_id.is_(None),
                VenueEvent.command_public_id == cmd["public_id"],
            ),
            or_(VenueEvent.side.is_(None), VenueEvent.side == cmd["side"]),
            VenueEvent.event_type.in_(_ORDER_RESOLVING_EVENT_TYPES),
            VenueEvent.exchange_order_id.is_not(None),
        )
        .order_by(VenueEvent.id.desc())
        .limit(1)
    )
    return result.scalar_one_or_none()
