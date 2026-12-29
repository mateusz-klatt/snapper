"""Resolve absent ``orders.plan_public_id`` links from durable CREATE trade commands.

Shared executor order inserts and historical order rows can leave
``orders.plan_public_id`` null even though the originating ``create``
``TradeCommand`` carries ``plan_public_id``. This module resolves that link
strictly from durable command and execution-plan evidence without touching the
mutable plan JSON child pointer:

- Matches active ``TradeCommand`` rows with ``command_type == 'create'`` on
  ``(client_order_id, wallet_public_id, exchange, mode)``.
- Counts every matching ``create`` command toward ambiguity, including rows
  whose ``plan_public_id`` is null; zero or multiple matches return ``None``.
- Verifies that the referenced active ``ExecutionPlan`` agrees on wallet,
  exchange, mode, and stable instrument identity (exact ``instrument_public_id``
  for live venues; stable ``symbol_public_id`` when routed to ``paper``).
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from itertools import batched

from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from snapper.core.types import ExchangeEnum
from snapper.data.models import ExecutionPlan
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision

type _CommandScope = tuple[str, str, str, str]

_QUERY_BATCH_SIZE = 200


@dataclass(frozen=True, slots=True)
class OrderPlanLookupKey:
    """Scoped order identity and instrument metadata for plan resolution.

    Attributes:
        client_order_id: Client order ID echoed from the CREATE command.
        wallet_public_id: Wallet UUID owning the order.
        exchange: Execution venue of the order's persisted instrument.
        mode: Execution mode (``live`` or ``paper``).
        instrument_public_id: Stable Instrument UUID of the persisted order.
        symbol_public_id: Stable Symbol UUID of the persisted order instrument.
    """

    client_order_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    instrument_public_id: str
    symbol_public_id: str


@dataclass(frozen=True, slots=True)
class _PlanEvidence:
    """Active execution-plan scope and stable instrument identity."""

    wallet_public_id: str
    exchange: str
    mode: str
    instrument_public_id: str
    symbol_public_id: str


def _temporal_filters(
    model: type[TradeCommand] | type[ExecutionPlan] | type[Instrument],
    as_of: datetime | None,
) -> tuple[ColumnElement[bool], ...]:
    """Return active-revision SQL predicates for point-in-time or current lookup.

    Args:
        model: Temporal SQLAlchemy model class with ``timestamp`` and ``known_to``.
        as_of: Point-in-time anchor, or ``None`` for current open revisions.

    Returns:
        Tuple of SQLAlchemy boolean predicates.
    """
    if as_of is None:
        return (where_current_revision(model.known_to),)
    return (model.timestamp <= as_of, model.known_to > as_of)


def _plan_matches_order(key: OrderPlanLookupKey, plan: _PlanEvidence) -> bool:
    """Verify wallet, exchange, mode, and stable instrument identity against the plan.

    Args:
        key: Scoped order identity and persisted instrument metadata.
        plan: Active execution plan scope and instrument metadata.

    Returns:
        ``True`` only when scope and stable instrument identity match.
    """
    if (
        plan.wallet_public_id != key.wallet_public_id
        or plan.exchange != key.exchange
        or plan.mode != key.mode
    ):
        return False
    if key.exchange == ExchangeEnum.PAPER.value:
        return plan.symbol_public_id == key.symbol_public_id
    return plan.instrument_public_id == key.instrument_public_id


def order_plan_lookup_key(order: Order, instrument: Instrument) -> OrderPlanLookupKey | None:
    """Build a plan lookup key when an order row lacks ``plan_public_id``.

    Args:
        order: Persisted ``Order`` ORM row.
        instrument: Active ``Instrument`` ORM row joined to ``order``.

    Returns:
        Lookup key for absent-plan resolution, or ``None`` when already linked
        or lacking a ``client_order_id``.
    """
    if order.plan_public_id is not None or not order.client_order_id:
        return None
    return OrderPlanLookupKey(
        client_order_id=order.client_order_id,
        wallet_public_id=order.wallet_public_id,
        exchange=instrument.exchange,
        mode=order.mode,
        instrument_public_id=order.instrument_public_id,
        symbol_public_id=instrument.symbol_public_id,
    )


def resolved_order_plan_public_id(
    order: Order,
    instrument: Instrument,
    resolved_plans: Mapping[OrderPlanLookupKey, str],
) -> str | None:
    """Return an order's persisted ``plan_public_id`` or its verified fallback.

    Args:
        order: Persisted ``Order`` ORM row.
        instrument: Active ``Instrument`` ORM row joined to ``order``.
        resolved_plans: Mapping produced by :func:`resolve_plan_public_ids_for_rows`.

    Returns:
        Existing ``order.plan_public_id`` when present, otherwise the verified
        fallback plan UUID or ``None``.
    """
    if order.plan_public_id is not None:
        return order.plan_public_id
    key = order_plan_lookup_key(order, instrument)
    if key is None:
        return None
    return resolved_plans.get(key)


async def _load_matching_create_commands(
    session: AsyncSession,
    keys: Sequence[OrderPlanLookupKey],
    as_of: datetime | None,
) -> dict[_CommandScope, list[str | None]]:
    """Fetch every active matching CREATE command so null plans count toward ambiguity.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        keys: Non-empty deduplicated order lookup keys.
        as_of: Point-in-time anchor, or ``None`` for current revisions.

    Returns:
        Mapping from ``(client_order_id, wallet_public_id, exchange, mode)``
        to every active CREATE command's ``plan_public_id`` (including ``None``).
    """
    cids = sorted({key.client_order_id for key in keys})
    wallets = sorted({key.wallet_public_id for key in keys})
    exchanges = sorted({key.exchange for key in keys})
    modes = sorted({key.mode for key in keys})
    grouped: dict[_CommandScope, list[str | None]] = {}
    for cid_chunk in batched(cids, _QUERY_BATCH_SIZE, strict=False):
        result = await session.execute(
            select(
                TradeCommand.client_order_id,
                TradeCommand.wallet_public_id,
                TradeCommand.exchange,
                TradeCommand.mode,
                TradeCommand.plan_public_id,
            ).where(
                TradeCommand.command_type == "create",
                TradeCommand.client_order_id.in_(cid_chunk),
                TradeCommand.wallet_public_id.in_(wallets),
                TradeCommand.exchange.in_(exchanges),
                TradeCommand.mode.in_(modes),
                *_temporal_filters(TradeCommand, as_of),
            )
        )
        for cid, wallet_id, exchange, mode, plan_id in result.all():
            grouped.setdefault((cid, wallet_id, exchange, mode), []).append(plan_id)
    return grouped


async def _load_plan_evidence(
    session: AsyncSession,
    plan_public_ids: Sequence[str],
    as_of: datetime | None,
) -> dict[str, _PlanEvidence]:
    """Load active execution plans joined to their active instrument's stable symbol.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        plan_public_ids: Deduplicated candidate execution plan public IDs.
        as_of: Point-in-time anchor, or ``None`` for current revisions.

    Returns:
        Mapping from active ``ExecutionPlan.public_id`` to its scope and
        stable instrument metadata.
    """
    plans: dict[str, _PlanEvidence] = {}
    for plan_chunk in batched(plan_public_ids, _QUERY_BATCH_SIZE, strict=False):
        result = await session.execute(
            select(
                ExecutionPlan.public_id,
                ExecutionPlan.wallet_public_id,
                ExecutionPlan.exchange,
                ExecutionPlan.mode,
                ExecutionPlan.instrument_public_id,
                Instrument.symbol_public_id,
            )
            .join(
                Instrument,
                and_(
                    Instrument.public_id == ExecutionPlan.instrument_public_id,
                    *_temporal_filters(Instrument, as_of),
                ),
            )
            .where(
                ExecutionPlan.public_id.in_(plan_chunk),
                *_temporal_filters(ExecutionPlan, as_of),
            )
        )
        for plan_id, wallet_id, exchange, mode, inst_id, sym_id in result.all():
            plans[plan_id] = _PlanEvidence(
                wallet_public_id=wallet_id,
                exchange=exchange,
                mode=mode,
                instrument_public_id=inst_id,
                symbol_public_id=sym_id,
            )
    return plans


async def resolve_order_plan_public_ids(
    session: AsyncSession,
    keys: Sequence[OrderPlanLookupKey],
    as_of: datetime | None,
) -> dict[OrderPlanLookupKey, str]:
    """Batch-resolve unambiguous ``plan_public_id`` values for orders lacking one.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        keys: Scoped order lookup keys whose persisted ``plan_public_id`` is absent.
        as_of: Point-in-time timestamp for temporal joins, or ``None`` for current
            active revisions during live order insertion.

    Returns:
        Mapping from each unambiguously resolved :class:`OrderPlanLookupKey` to its
        verified ``ExecutionPlan.public_id``. Absent or ambiguous entries are omitted.
    """
    unique_keys = list(dict.fromkeys(key for key in keys if key.client_order_id))
    if not unique_keys:
        return {}
    grouped = await _load_matching_create_commands(session, unique_keys, as_of)
    candidates: dict[OrderPlanLookupKey, str] = {}
    for key in unique_keys:
        matches = grouped.get((key.client_order_id, key.wallet_public_id, key.exchange, key.mode))
        if matches is None or len(matches) != 1:
            continue
        plan_id = matches[0]
        if plan_id is not None:
            candidates[key] = plan_id
    if not candidates:
        return {}
    plans = await _load_plan_evidence(session, sorted(set(candidates.values())), as_of)
    resolved: dict[OrderPlanLookupKey, str] = {}
    for key, plan_id in candidates.items():
        plan = plans.get(plan_id)
        if plan is not None and _plan_matches_order(key, plan):
            resolved[key] = plan_id
    return resolved


async def resolve_plan_public_ids_for_rows(
    session: AsyncSession,
    rows: Sequence[tuple[Order, Instrument]],
    as_of: datetime | None,
) -> dict[OrderPlanLookupKey, str]:
    """Batch-resolve absent ``plan_public_id`` values for joined order rows.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        rows: Sequence of ``(Order, Instrument)`` pairs from an order query.
        as_of: Point-in-time anchor for temporal joins.

    Returns:
        Mapping of lookup keys to verified ``ExecutionPlan.public_id`` values.
    """
    keys = [key for order, inst in rows if (key := order_plan_lookup_key(order, inst)) is not None]
    if not keys:
        return {}
    return await resolve_order_plan_public_ids(session, keys, as_of)


async def resolve_plan_public_id_for_order_insert(
    session: AsyncSession,
    *,
    client_order_id: str | None,
    wallet_public_id: str,
    mode: str,
    instrument_public_id: str,
) -> str | None:
    """Resolve an absent ``plan_public_id`` inside an order insert transaction.

    Uses current active revisions so minor venue-vs-host clock skew on
    ``order.timestamp`` cannot hide the just-committed ``create`` command or plan.

    Args:
        session: Open async session inside :meth:`SQLAlchemyRepository.insert_order`.
        client_order_id: Client order ID echoed from the command, or ``None``.
        wallet_public_id: Owning wallet UUID.
        mode: Execution mode (``live`` or ``paper``).
        instrument_public_id: Stable Instrument UUID being written to ``orders``.

    Returns:
        Verified ``ExecutionPlan.public_id``, or ``None`` when absent or ambiguous.
    """
    if not client_order_id:
        return None
    inst_row = (
        await session.execute(
            select(Instrument.exchange, Instrument.symbol_public_id)
            .where(
                Instrument.public_id == instrument_public_id,
                where_current_revision(Instrument.known_to),
            )
            .limit(1)
        )
    ).first()
    if inst_row is None:
        return None
    exchange, symbol_public_id = inst_row
    key = OrderPlanLookupKey(
        client_order_id=client_order_id,
        wallet_public_id=wallet_public_id,
        exchange=exchange,
        mode=mode,
        instrument_public_id=instrument_public_id,
        symbol_public_id=symbol_public_id,
    )
    resolved = await resolve_order_plan_public_ids(session, [key], as_of=None)
    return resolved.get(key)
