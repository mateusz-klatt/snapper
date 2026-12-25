"""Queries for accepted or filled commands whose ``orders`` row is missing."""

import json
from dataclasses import dataclass
from typing import Final

from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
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
    """Engine checkpoint watermark identifying fills already booked on a shard."""

    last_venue_event_id: int | None
    seen_exec_ids: frozenset[str]


def is_fill_booked_by_checkpoint(
    watermark: CheckpointFillWatermark,
    event: VenueEventRow,
) -> bool:
    """Return whether a ``fill_observed`` row was already booked by the engine.

    Args:
        watermark: Active shard checkpoint watermark.
        event: Durable ``fill_observed`` venue event row.

    Returns:
        True when the event id is at or below ``last_venue_event_id`` or its
        ``exec_id`` appears in ``seen_exec_ids``.
    """
    event_id = event.get("id")
    if (
        watermark.last_venue_event_id is not None
        and event_id is not None
        and event_id <= watermark.last_venue_event_id
    ):
        return True
    exec_id = event.get("exec_id")
    return bool(exec_id and exec_id in watermark.seen_exec_ids)


async def get_checkpoint_fill_watermark(
    repo: SQLAlchemyRepository,
    shard_key: str,
) -> CheckpointFillWatermark | None:
    """Load the active engine checkpoint watermark for ``shard_key``.

    Fails closed (returns ``None``) when no active checkpoint exists or when
    ``seen_exec_ids`` is malformed JSON.

    Args:
        repo: SQLAlchemy repository backed by the trading database.
        shard_key: Engine shard key owning the order's fills.

    Returns:
        Parsed watermark, or ``None`` when unavailable or malformed.
    """
    async with repo.session() as session:
        result = await session.execute(
            select(
                TradeProjectionCheckpoint.last_venue_event_id,
                TradeProjectionCheckpoint.seen_exec_ids,
            )
            .where(
                TradeProjectionCheckpoint.shard_key == shard_key,
                TradeProjectionCheckpoint.known_to == KNOWN_TO_MAX,
            )
            .order_by(
                TradeProjectionCheckpoint.checkpoint_at.desc(),
                TradeProjectionCheckpoint.id.desc(),
            )
            .limit(1)
        )
        row = result.first()
    if row is None:
        return None
    last_event_id, raw_seen = row
    try:
        parsed = json.loads(raw_seen or "[]")
    except TypeError, ValueError:
        return None
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        return None
    return CheckpointFillWatermark(
        last_venue_event_id=last_event_id,
        seen_exec_ids=frozenset(parsed),
    )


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
    ``orders`` row exists in the same wallet, exchange, mode and market.

    Args:
        repo: SQLAlchemy repository backed by the trading database.
        exchange: Executor exchange name.
        wallet_public_id: Executor wallet public ID.
        limit: Maximum rows returned per reconciliation cycle.

    Returns:
        Ordered list of missing-order commands with resolved venue order IDs.
    """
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
            Order.known_to == KNOWN_TO_MAX,
            Order.mode == TradeCommand.mode,
            _scope_identity(Order.wallet_public_id.expression, dialect)
            == _scope_identity(TradeCommand.wallet_public_id.expression, dialect),
            instrument_matches,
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
                TradeCommand.known_to == KNOWN_TO_MAX,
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
