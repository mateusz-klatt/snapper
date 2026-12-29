"""Resolve absent ``orders.plan_public_id`` links from durable CREATE trade commands.

Shared executor order inserts and historical order rows can leave
``orders.plan_public_id`` null even though the originating ``create``
``TradeCommand`` carries ``plan_public_id``. This module resolves that link
strictly from durable current-revision command and execution-plan evidence
without touching the mutable plan JSON child pointer:

- Matches current ``TradeCommand`` rows with ``command_type == 'create'`` on
  ``(client_order_id, wallet_public_id, exchange, mode)``.
- Counts every matching ``create`` command toward ambiguity, including rows
  whose ``plan_public_id`` is null; zero or multiple matches return ``None``.
- Refuses to link when both the order and the matching ``create`` command carry
  non-blank ``exchange_order_id`` values that disagree.
- Verifies that the referenced current ``ExecutionPlan`` agrees on wallet,
  exchange, mode, and stable instrument identity (exact ``instrument_public_id``
  for live venues; stable ``symbol_public_id`` when routed to ``paper``).
- Queries current open revisions via ``where_current_revision`` on
  ``TradeCommand``, ``ExecutionPlan``, and ``Instrument`` so every lookup uses
  ``ix_trade_commands_client_order_id``, ``ix_ep_public_id``, and
  ``ix_instruments_public_id`` and stays consistent under venue clock skew.
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from itertools import batched

from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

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
        exchange_order_id: Venue order ID on the order row, when known.
    """

    client_order_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    instrument_public_id: str
    symbol_public_id: str
    exchange_order_id: str | None = None


@dataclass(frozen=True, slots=True)
class OrderInsertPlanLookup:
    """Input fields for best-effort plan resolution prior to order insertion.

    Attributes:
        client_order_id: Client order ID echoed from the command, or ``None``.
        exchange_order_id: Venue order ID reported on the order, or ``None``.
        wallet_public_id: Owning wallet UUID.
        mode: Execution mode (``live`` or ``paper``).
        instrument_public_id: Stable Instrument UUID being written to ``orders``.
    """

    client_order_id: str | None
    exchange_order_id: str | None
    wallet_public_id: str
    mode: str
    instrument_public_id: str


@dataclass(frozen=True, slots=True)
class _CreateCommandEvidence:
    """Fields from one current CREATE command used for ambiguity and venue checks."""

    plan_public_id: str | None
    exchange_order_id: str | None


@dataclass(frozen=True, slots=True)
class _PlanEvidence:
    """Current execution-plan scope and stable instrument identity."""

    wallet_public_id: str
    exchange: str
    mode: str
    instrument_public_id: str
    symbol_public_id: str


def _normalized_exchange_order_id(value: str | None) -> str | None:
    """Trim whitespace and normalize blank exchange order IDs to ``None``.

    Args:
        value: Raw venue order ID string or ``None``.

    Returns:
        Stripped non-empty venue order ID, or ``None`` when absent or blank.
    """
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _exchange_order_ids_conflict(
    order_exchange_order_id: str | None,
    command_exchange_order_id: str | None,
) -> bool:
    """Return ``True`` when both order and command carry differing venue order IDs.

    Args:
        order_exchange_order_id: Venue order ID recorded on the order row.
        command_exchange_order_id: Venue order ID recorded on the CREATE command.

    Returns:
        ``True`` only when both IDs are non-blank and unequal.
    """
    order_id = _normalized_exchange_order_id(order_exchange_order_id)
    command_id = _normalized_exchange_order_id(command_exchange_order_id)
    return order_id is not None and command_id is not None and order_id != command_id


def _plan_matches_order(key: OrderPlanLookupKey, plan: _PlanEvidence) -> bool:
    """Verify wallet, exchange, mode, and stable instrument identity against the plan.

    Args:
        key: Scoped order identity and persisted instrument metadata.
        plan: Current execution plan scope and instrument metadata.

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
        exchange_order_id=order.exchange_order_id,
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
) -> dict[_CommandScope, list[_CreateCommandEvidence]]:
    """Fetch every current matching CREATE command so null plans count toward ambiguity.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        keys: Non-empty deduplicated order lookup keys.

    Returns:
        Mapping from ``(client_order_id, wallet_public_id, exchange, mode)``
        to every current CREATE command's plan and venue order ID evidence.
    """
    cids = sorted({key.client_order_id for key in keys})
    wallets = sorted({key.wallet_public_id for key in keys})
    exchanges = sorted({key.exchange for key in keys})
    modes = sorted({key.mode for key in keys})
    grouped: dict[_CommandScope, list[_CreateCommandEvidence]] = {}
    for cid_chunk in batched(cids, _QUERY_BATCH_SIZE, strict=False):
        result = await session.execute(
            select(
                TradeCommand.client_order_id,
                TradeCommand.wallet_public_id,
                TradeCommand.exchange,
                TradeCommand.mode,
                TradeCommand.plan_public_id,
                TradeCommand.exchange_order_id,
            ).where(
                TradeCommand.command_type == "create",
                TradeCommand.client_order_id.in_(cid_chunk),
                TradeCommand.wallet_public_id.in_(wallets),
                TradeCommand.exchange.in_(exchanges),
                TradeCommand.mode.in_(modes),
                where_current_revision(TradeCommand.known_to),
            )
        )
        for cid, wallet_id, exchange, mode, plan_id, ex_order_id in result.all():
            grouped.setdefault((cid, wallet_id, exchange, mode), []).append(
                _CreateCommandEvidence(plan_public_id=plan_id, exchange_order_id=ex_order_id)
            )
    return grouped


async def _load_plan_evidence(
    session: AsyncSession,
    plan_public_ids: Sequence[str],
) -> dict[str, _PlanEvidence]:
    """Load current execution plans joined to their current instrument's stable symbol.

    Uses ``where_current_revision`` on both tables so SQLite and PostgreSQL
    resolve candidate IDs through ``ix_ep_public_id`` and
    ``ix_instruments_public_id`` rather than scanning historical versions.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        plan_public_ids: Deduplicated candidate execution plan public IDs.

    Returns:
        Mapping from current ``ExecutionPlan.public_id`` to its scope and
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
                    where_current_revision(Instrument.known_to),
                ),
            )
            .where(
                ExecutionPlan.public_id.in_(plan_chunk),
                where_current_revision(ExecutionPlan.known_to),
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
) -> dict[OrderPlanLookupKey, str]:
    """Batch-resolve unambiguous ``plan_public_id`` values for orders lacking one.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        keys: Scoped order lookup keys whose persisted ``plan_public_id`` is absent.

    Returns:
        Mapping from each unambiguously resolved :class:`OrderPlanLookupKey` to its
        verified ``ExecutionPlan.public_id``. Absent, conflicting, or ambiguous
        entries are omitted.
    """
    unique_keys = list(dict.fromkeys(key for key in keys if key.client_order_id))
    if not unique_keys:
        return {}
    grouped = await _load_matching_create_commands(session, unique_keys)
    candidates: dict[OrderPlanLookupKey, str] = {}
    for key in unique_keys:
        matches = grouped.get((key.client_order_id, key.wallet_public_id, key.exchange, key.mode))
        if matches is None or len(matches) != 1:
            continue
        match = matches[0]
        if match.plan_public_id is not None and not _exchange_order_ids_conflict(
            key.exchange_order_id, match.exchange_order_id
        ):
            candidates[key] = match.plan_public_id
    if not candidates:
        return {}
    plans = await _load_plan_evidence(session, sorted(set(candidates.values())))
    resolved: dict[OrderPlanLookupKey, str] = {}
    for key, plan_id in candidates.items():
        plan = plans.get(plan_id)
        if plan is not None and _plan_matches_order(key, plan):
            resolved[key] = plan_id
    return resolved


async def resolve_plan_public_ids_for_rows(
    session: AsyncSession,
    rows: Sequence[tuple[Order, Instrument]],
) -> dict[OrderPlanLookupKey, str]:
    """Batch-resolve absent ``plan_public_id`` values for joined order rows.

    Args:
        session: Open caller-owned SQLAlchemy async session.
        rows: Sequence of ``(Order, Instrument)`` pairs from an order query.

    Returns:
        Mapping of lookup keys to verified ``ExecutionPlan.public_id`` values.
    """
    keys = [key for order, inst in rows if (key := order_plan_lookup_key(order, inst)) is not None]
    if not keys:
        return {}
    return await resolve_order_plan_public_ids(session, keys)


async def resolve_plan_public_id_for_order_insert(
    session: AsyncSession,
    lookup: OrderInsertPlanLookup,
) -> str | None:
    """Resolve an absent ``plan_public_id`` before an order insert transaction.

    Uses current open revisions so minor venue-vs-host clock skew on
    ``order.timestamp`` cannot hide the just-committed ``create`` command or
    plan and matches read-time fallback resolution identically.

    Args:
        session: Dedicated read session opened outside the order-insert transaction.
        lookup: Scoped order identity fields for the pending insert.

    Returns:
        Verified ``ExecutionPlan.public_id``, or ``None`` when absent, conflicting,
        or ambiguous.
    """
    if not lookup.client_order_id:
        return None
    inst_row = (
        await session.execute(
            select(Instrument.exchange, Instrument.symbol_public_id)
            .where(
                Instrument.public_id == lookup.instrument_public_id,
                where_current_revision(Instrument.known_to),
            )
            .limit(1)
        )
    ).first()
    if inst_row is None:
        return None
    exchange, symbol_public_id = inst_row
    key = OrderPlanLookupKey(
        client_order_id=lookup.client_order_id,
        wallet_public_id=lookup.wallet_public_id,
        exchange=exchange,
        mode=lookup.mode,
        instrument_public_id=lookup.instrument_public_id,
        symbol_public_id=symbol_public_id,
        exchange_order_id=lookup.exchange_order_id,
    )
    resolved = await resolve_order_plan_public_ids(session, [key])
    return resolved.get(key)
