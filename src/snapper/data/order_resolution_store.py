"""Durable order-resolution guards and the consumer's persisted fill dedupe.

A guard row exists for every live strategy order from the moment its command
commits. The wallet and instrument stay guarded while any of their guards has
no ``released`` fact. A guard is released in exactly two ways:

- ``prove_and_release``: in one transaction serialised on the order, the
  executor's durable venue evidence shows the order terminal, and the quantity
  the consumer booked (the sum of ``order_booked_fills``) equals the venue's
  cumulative fill. A ``hold`` fact, or a rejection contradicted by an accepted
  fact or a terminal report, keeps the guard.
- ``release_by_owner``: an owner reset, recorded with who, when and why.

Nothing else releases a guard: no timer, no restart, and no ``cancelled``
event on its own.

A released guard can reopen as a new generation of the same order: when a
rejection is contradicted (held until an owner reset), when a fill is booked
after the release (released again by proof), or when the executor parks the
order for recovery review (held until an owner reset).
"""

from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from math import isclose
from math import isfinite
from math import isnan
from typing import Final
from typing import Protocol
from uuid import UUID

from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import linear_contract_size
from snapper.application.portfolio.fill_booking import optional_cumulative_fill_size_is_usable
from snapper.core.json_types import JsonArray
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.order_locks import begin_order_transaction
from snapper.data.order_locks import canonical_wallet
from snapper.data.repository_types import ORDER_FILL_REPORTED
from snapper.data.repository_types import OrderResolutionGuardInsertRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import VenueEventRow

RELEASED: Final = "released"
HOLD: Final = "hold"
_UNBOOKABLE: Final = "unbookable"
"""Additional fact for an unidentified fill when another hold is already recorded."""
FILL_WITHOUT_EXEC_ID: Final = "fill_without_exec_id"
UNUSABLE_FILL_AMOUNTS: Final = "unusable_fill_amounts"
"""Hold kind for a live order whose fill carried unusable amounts."""
UNBOOKABLE_FILL_HOLD_KINDS: Final[frozenset[str]] = frozenset(
    {FILL_WITHOUT_EXEC_ID, UNUSABLE_FILL_AMOUNTS}
)
"""Hold kinds that also suppress position publication until an owner reset."""
REFUSED: Final = "refused"
"""Fact recorded by the executor when it refused the order before any send."""
REFUSED_BEFORE_SEND: Final = "refused_before_send"
RECOVERY_REVIEW: Final = "recovery_review"
"""Hold kind for an order the executor could not restore and parked for review."""
PROOF: Final = "proof"
OWNER_RESET: Final = "owner_reset"
REJECTION_CONTRADICTED: Final = "rejection_contradicted"
"""Hold kind for a rejection that an accepted fact or a terminal report contradicts."""

LOCAL_REFUSALS: Final = frozenset({"order_breaker_open", "order_interlock_blocked"})
_REJECTION_TYPES: Final = LOCAL_REFUSALS | {"order_rejected"}
_CONTRADICTING_TYPES: Final = frozenset(
    {"order_accepted", "order_terminal", "order_terminal_quantity", "fill_observed"}
)
_NEVER_DISPATCHED_STATUSES: Final = frozenset({"expired", "cancelled"})
_ABSENT_AT_VENUE: Final[tuple[JsonObject, ...]] = (
    {"basis": "rejected"},
    {"basis": "never_accepted"},
)
"""Reservation closes that prove an order claimed for sending is not at the venue."""
_CREATE_COMMAND_TYPES: Final = frozenset({"create", "submit"})
TERMINAL_WITHOUT_CUMULATIVE: Final = "terminal_without_cumulative"
"""Proof outcome for a terminal report that carries no venue cumulative fill."""
_QUANTITY_TOLERANCE: Final = 1e-9
_CONTRADICTION_TERMS: Final = (
    "engine",
    "rejected order also has an accepted fact, a terminal report or a fill",
)
_ACCEPTED_TERMS: Final = ("engine", "ACCEPTED published after the order's rejection")


class GuardRepository(Protocol):
    """The repository surface the store needs: sessions and the dialect name."""

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Open a session."""
        ...

    @property
    def dialect_name(self) -> str:
        """Return the database dialect name."""
        ...


@dataclass(frozen=True, slots=True)
class GuardKey:
    """Identity of one guarded order."""

    wallet_public_id: str
    exchange: str
    client_order_id: str
    generation: int = 0

    def __post_init__(self) -> None:
        """Use the same wallet key as the execution fence and native UUID columns."""
        object.__setattr__(self, "wallet_public_id", canonical_wallet(self.wallet_public_id))


@dataclass(frozen=True, slots=True)
class OpenGuard:
    """One unreleased guard with the quantity booked against it so far."""

    key: GuardKey
    instrument: str
    side: str
    quantity: float
    opened_at: datetime
    hold_kind: str | None
    booked: float


@dataclass(frozen=True, slots=True)
class _Execution:
    """The native identities, shard and quantitative limits of an execution."""

    aliases: frozenset[str]
    shard_key: str
    delta: float
    cumulative: float | None

    def matched_quantity(self, receipts: dict[str, OrderBookedFill]) -> float | None:
        """Return the quantity booked for exactly one alias on the expected shard."""
        keys = self.aliases.intersection(receipts)
        if len(keys) != 1:
            return None
        booking = receipts[next(iter(keys))]
        if booking.shard_key != self.shard_key:
            return None
        expected = self.delta or self.cumulative
        assert expected is not None
        return booking.quantity if quantities_match(booking.quantity, expected) else None


@dataclass(frozen=True, slots=True)
class VenueEvidence:
    """The executor's durable evidence for one order, reduced to what proof needs."""

    event_types: frozenset[str]
    venue_cum: float
    filled_terminal: bool
    never_dispatched: bool
    terminal_cums: tuple[float, ...] = ()
    conflicting: bool = False
    executions: tuple[_Execution, ...] = ()
    send_pending: bool = False

    def matches_finals(self, quantity: float) -> bool:
        """Check the quantity directly against every reported final cumulative.

        Args:
            quantity: Total booked or observed for this order.

        Returns:
            True when no authoritative final disagrees with the quantity.
        """
        return all(quantities_match(quantity, final) for final in self.terminal_cums)


@dataclass(frozen=True, slots=True)
class ResolutionProof:
    """Outcome of one proof attempt.

    ``outcome`` is ``released``, ``already_released``, ``unknown_guard``,
    ``held``, ``rejection_contradicted``, ``not_terminal``,
    ``terminal_without_cumulative``, ``ambiguous_evidence`` or ``booked_mismatch``.
    """

    outcome: str
    venue_cum: float = 0.0
    booked: float = 0.0

    @property
    def released(self) -> bool:
        """Return whether this attempt or an earlier one released the guard."""
        return self.outcome in {RELEASED, "already_released"}


def _valid_quantity(quantity: float) -> bool:
    """Only finite, nonnegative fills and cumulative quantities can support proof."""
    return isfinite(quantity) and quantity >= 0.0


def quantities_match(booked: float, venue_cum: float) -> bool:
    """Compare booked and venue quantities within float noise only.

    Args:
        booked: Sum of the consumer's booked fills.
        venue_cum: Venue cumulative fill.

    Returns:
        True when both quantities are valid and agree to nine significant
        digits. An explicit zero must match zero exactly.
    """
    return (
        _valid_quantity(booked)
        and _valid_quantity(venue_cum)
        and isclose(booked, venue_cum, rel_tol=_QUANTITY_TOLERANCE)
    )


def assess_evidence(evidence: VenueEvidence) -> str | None:
    """Classify venue evidence as terminal, or name why it is not.

    A rejection counts as terminal only while nothing contradicts it. An
    accepted fact, a terminal report or a fill after a rejection means the
    order may have existed while the engine believed it refused, so the
    order stays unresolved until an audited owner reset. While the wallet
    still waits for the outcome of a claimed send, a rejection proves nothing
    either way, so a later attempt decides.

    A terminal report or a ``filled`` fill is terminal only with the venue's
    cumulative fill on the same row: without it, a cancel that overtook a
    fill would compare zero booked with zero reported and release an order
    that filled. Each final must also agree with the highest observed
    cumulative and cover the sum of all observed fill deltas.

    Args:
        evidence: Durable venue evidence for the order.

    Returns:
        None when the order is terminal, otherwise ``rejection_contradicted``,
        ``ambiguous_evidence``, ``terminal_without_cumulative`` or ``not_terminal``.
    """
    types = evidence.event_types
    if evidence.conflicting or not evidence.matches_finals(evidence.venue_cum):
        return REJECTION_CONTRADICTED if types & _REJECTION_TYPES else "ambiguous_evidence"
    if types & _REJECTION_TYPES:
        return "not_terminal" if evidence.send_pending else None
    if evidence.never_dispatched:
        return None
    if evidence.terminal_cums:
        return None
    if evidence.filled_terminal or "order_terminal" in types or "order_terminal_quantity" in types:
        return TERMINAL_WITHOUT_CUMULATIVE
    return "not_terminal"


def _guard_filter(key: GuardKey) -> ColumnElement[bool]:
    """Match one guard row by its identity."""
    return and_(
        OrderResolutionGuard.wallet_public_id == key.wallet_public_id,
        OrderResolutionGuard.exchange == key.exchange,
        OrderResolutionGuard.client_order_id == key.client_order_id,
        OrderResolutionGuard.generation == key.generation,
    )


def _fact_exists(fact: str) -> ColumnElement[bool]:
    """Correlate a fact of one kind with the guard row of the enclosing query."""
    return exists().where(
        OrderResolutionFact.wallet_public_id == OrderResolutionGuard.wallet_public_id,
        OrderResolutionFact.exchange == OrderResolutionGuard.exchange,
        OrderResolutionFact.client_order_id == OrderResolutionGuard.client_order_id,
        OrderResolutionFact.generation == OrderResolutionGuard.generation,
        OrderResolutionFact.fact == fact,
    )


def fully_released(
    wallet_public_id: str,
    exchange: InstrumentedAttribute[str],
    client_order_id: InstrumentedAttribute[str | None],
) -> ColumnElement[bool]:
    """Match an order of the enclosing query whose guard is released in every generation.

    A late fill or a contradicted rejection opens the next generation, so the
    order stops matching until that one is released too. An order without a
    guard never matches, because nothing proved how it ended.

    Args:
        wallet_public_id: Wallet of the order.
        exchange: Exchange column of the enclosing query.
        client_order_id: Client order ID column of the enclosing query.

    Returns:
        The condition on the enclosing row.
    """
    guard = exists().where(
        OrderResolutionGuard.wallet_public_id == canonical_wallet(wallet_public_id),
        OrderResolutionGuard.exchange == exchange,
        OrderResolutionGuard.client_order_id == client_order_id,
    )
    return and_(guard, ~guard.where(~_fact_exists(RELEASED)))


async def begin_guard_transaction(
    session: AsyncSession, dialect: str, key: GuardKey, *, fence: bool = False
) -> None:
    """Open a transaction serialised on one order, as its first statements.

    Takes the documented lock order of :mod:`snapper.data.order_locks`: on
    PostgreSQL ``READ COMMITTED``, then the wallet's execution fence when
    ``fence`` is set, then the order lock keyed by wallet and client order
    id. SQLite reserves the database for writing. Any other dialect fails
    closed.

    Args:
        session: Fresh session whose transaction this opens.
        dialect: Repository dialect name.
        key: Order the transaction serialises on; the generation is ignored.
        fence: Also take the wallet's execution fence, for writers that
            reopen exposure.

    Raises:
        NotImplementedError: For a dialect other than PostgreSQL or SQLite.
    """
    await begin_order_transaction(
        session, dialect, key.wallet_public_id, [key.client_order_id], fence=fence
    )


async def booked_quantity(session: AsyncSession, key: GuardKey) -> float:
    """Sum the quantity the consumer booked for one order.

    Args:
        session: Open session.
        key: Order identity.

    Returns:
        The booked quantity, 0.0 when nothing is booked.
    """
    total, _ = await _booked_summary(session, key)
    return total


def _consistent_prefixes(
    executions: tuple[_Execution, ...], receipts: dict[str, OrderBookedFill]
) -> bool:
    """Match each delta to one receipt and check both sets against the running totals."""
    reports: list[tuple[float, float, float]] = []
    unplaced = unplaced_booked = 0.0
    for item in executions:
        quantity = item.matched_quantity(receipts) if item.delta else 0.0
        if quantity is None:
            return False
        if item.cumulative is None:
            unplaced += item.delta
            unplaced_booked += quantity
        else:
            reports.append((item.cumulative, item.delta, quantity))
    return _running_totals_match(reports, unplaced, unplaced_booked)


def _running_totals_match(
    reports: list[tuple[float, float, float]], unplaced: float, unplaced_booked: float
) -> bool:
    """Check increasing totals with each fill before any status at that total.

    Deltas without a cumulative can form one contiguous block, either in the
    first gap or at the end. Leave more ambiguous interleavings guarded.
    """
    reports.sort(key=lambda row: (row[0], -row[1]))
    prefix = 0.0
    booked = 0.0
    previous = 0.0
    for cumulative, delta, quantity in reports:
        if delta and cumulative <= previous:
            return False
        prefix += delta
        booked += quantity
        if not quantities_match(prefix, cumulative):
            prefix += unplaced
            booked += unplaced_booked
            unplaced = unplaced_booked = 0.0
        if not quantities_match(prefix, cumulative) or not quantities_match(booked, cumulative):
            return False
        previous = cumulative
    return True


async def _booked_summary(
    session: AsyncSession, key: GuardKey, executions: tuple[_Execution, ...] = ()
) -> tuple[float, bool]:
    """Match identified fills to receipts before comparing the whole order's totals."""
    rows = await session.scalars(
        select(OrderBookedFill).where(
            OrderBookedFill.wallet_public_id == key.wallet_public_id,
            OrderBookedFill.exchange == key.exchange,
            OrderBookedFill.client_order_id == key.client_order_id,
        )
    )
    receipts = {row.exec_key: row for row in rows}
    quantities = [row.quantity for row in receipts.values()]
    total = sum(quantities, 0.0)
    if not all(_valid_quantity(q) and q > 0.0 for q in quantities) or not all(
        execution.aliases for execution in executions
    ):
        return total, False
    deltas = [execution for execution in executions if execution.delta]
    if quantities_match(sum(execution.delta for execution in deltas), total):
        return total, len(deltas) == len(receipts) and _consistent_prefixes(executions, receipts)
    return total, (
        len(executions) == len(receipts) == 1
        and executions[0].matched_quantity(receipts) is not None
    )


async def current_creates(session: AsyncSession, key: GuardKey) -> list[TradeCommand]:
    """Read live CREATEs scoped by canonical wallet, including SQLite UUID aliases.

    Args:
        session: Locked session.
        key: Guard identity.

    Returns:
        Current commands which share this identity.
    """
    query = select(TradeCommand).where(
        TradeCommand.client_order_id == key.client_order_id,
        TradeCommand.exchange == key.exchange,
        TradeCommand.mode == "live",
        TradeCommand.command_type.in_(_CREATE_COMMAND_TYPES),
        where_current_revision(TradeCommand.known_to),
    )
    if session.get_bind().dialect.name == "postgresql":
        query = query.where(TradeCommand.wallet_public_id == key.wallet_public_id).limit(2)
    return [
        row
        for row in await session.scalars(query)
        if canonical_wallet(row.wallet_public_id) == key.wallet_public_id
    ]


async def scoped_events(session: AsyncSession, key: GuardKey) -> list[VenueEvent]:
    """Retain matching events and ambiguous legacy events for fail-closed checks.

    A reported fill is provisional, so it is no evidence here.

    Args:
        session: Locked session.
        key: Guard identity.

    Returns:
        Live events for the order, in durable sequence.
    """
    query = (
        select(VenueEvent)
        .where(
            VenueEvent.client_order_id == key.client_order_id,
            VenueEvent.exchange == key.exchange,
            VenueEvent.mode == "live",
            VenueEvent.event_type != ORDER_FILL_REPORTED,
        )
        .order_by(VenueEvent.id)
    )
    if session.get_bind().dialect.name == "postgresql":
        query = query.where(VenueEvent.wallet_public_id == key.wallet_public_id)
    return [
        event
        for event in await session.scalars(query)
        if not event.wallet_public_id
        or canonical_wallet(event.wallet_public_id) == key.wallet_public_id
    ]


def conflicts_with_command(event: VenueEvent, command: TradeCommand) -> bool:
    """Check that a venue event could belong to the admitted CREATE.

    Args:
        event: Event inside the wallet and client order scope.
        command: Active version of the original CREATE.

    Returns:
        True for ambiguous or conflicting evidence.
    """
    return (
        not event.wallet_public_id
        or event.received_at < command.created_at
        or event.instrument != command.instrument
        or event.side not in {None, command.side}
        or event.command_public_id not in {None, command.public_id}
    )


def conflicting_disposition(
    events: Sequence[VenueEvent], kinds: frozenset[str], *, started: bool, venue_id: str | None
) -> bool:
    """Forbid a synthetic refusal from resolving a potentially submitted order.

    Args:
        events: Scoped events ordered by insertion.
        kinds: Relevant event types.
        started: An earlier wallet send could have reached the venue.
        venue_id: Any known order id on the command.

    Returns:
        True for mutually exclusive dispositions or a later uncertain submission.
    """
    refusals = kinds & _REJECTION_TYPES
    if not refusals:
        return False
    if started or len(refusals) > 1 or kinds & _CONTRADICTING_TYPES or venue_id:
        return True
    if refusals & LOCAL_REFUSALS:
        return "order_submit_unknown" in kinds
    if "order_submit_unknown" not in kinds:
        return False
    unknown = [row for row in events if row.event_type == "order_submit_unknown"]
    rejected = [row for row in events if row.event_type == "order_rejected"]
    return (
        unknown[-1].id > rejected[-1].id
        or max(row.received_at for row in unknown) > rejected[-1].received_at
    )


def _exceeds_order_bound(bound: float, observed: float) -> bool:
    """Return whether the guard's order size is invalid or observed fills exceed it.

    Args:
        bound: Admitted order quantity on the original guard.
        observed: Highest cumulative or summed fill quantity observed.

    Returns:
        True when the bound is non-positive/non-finite or observed fills overfill it.
    """
    return (
        not isfinite(bound)
        or bound <= 0.0
        or (observed > bound and not quantities_match(observed, bound))
    )


async def _conflicting_lineage(
    session: AsyncSession,
    key: GuardKey,
    command: TradeCommand | None,
    rows: list[VenueEvent],
    observed_total: float,
) -> bool:
    """Compare every witness with the original admission, even after a reopen.

    The opening time of a later generation is the time of the reopen. Earlier
    valid fills still belong to this order. A recovered order may have no
    CREATE, in which case the original guard still fixes its scope.
    """
    original = GuardKey(key.wallet_public_id, key.exchange, key.client_order_id)
    guards = (
        await session.scalars(
            select(OrderResolutionGuard)
            .where(_guard_filter(original) | _guard_filter(key))
            .order_by(OrderResolutionGuard.generation)
        )
    ).all()
    if not guards or guards[0].generation != 0:
        return True
    admission = guards[0]
    terms = (admission.instrument, admission.side, admission.quantity)
    if (guards[-1].instrument, guards[-1].side, guards[-1].quantity) != terms:
        return True
    if _exceeds_order_bound(admission.quantity, observed_total):
        return True
    if command and (
        (command.instrument, command.side, command.quantity) != terms
        or command.created_at != admission.opened_at
    ):
        return True
    venue_ids = {row.exchange_order_id for row in rows if row.exchange_order_id}
    shards = {row.shard_key for row in rows}
    if command:
        shards.add(command.shard_key)
        if command.exchange_order_id:
            venue_ids.add(command.exchange_order_id)
    return (
        len(venue_ids) > 1
        or len(shards) > 1
        or any(
            row.instrument != admission.instrument
            or row.side not in {None, admission.side}
            or row.received_at < admission.opened_at
            or (row.command_public_id is not None and command is None)
            for row in rows
        )
    )


async def _conflicting_history(
    session: AsyncSession,
    key: GuardKey,
    rows: list[VenueEvent],
    observed_total: float,
    *,
    started: bool,
) -> bool:
    """Apply the dispatch identity and refusal rules to release as well."""
    commands = await current_creates(session, key)
    if len(commands) > 1 or any(not row.wallet_public_id for row in rows):
        return True
    command = commands[0] if commands else None
    if command and any(conflicts_with_command(row, command) for row in rows):
        return True
    if await _conflicting_lineage(session, key, command, rows, observed_total):
        return True
    return conflicting_disposition(
        rows,
        frozenset(str(row.event_type) for row in rows),
        started=started,
        venue_id=command.exchange_order_id if command else None,
    )


def _execution_evidence(rows: list[VenueEvent]) -> _Execution | None:
    """Return one execution's quantities, rejecting incompatible redeliveries.

    A cumulative-only report can corroborate an execution but contributes no
    additional delta. A fill with neither quantity cannot support release.
    """
    if any(row.fill_size is None and row.cum_fill_size is None for row in rows):
        return None
    exec_ids = {row.exec_id for row in rows if row.exec_id}
    trade_ids = {row.trade_id for row in rows if row.trade_id}
    if exec_ids & trade_ids and not any(row.exec_id and row.trade_id for row in rows):
        return None
    sizes = {row.fill_size for row in rows if row.fill_size is not None}
    totals = {row.cum_fill_size for row in rows if row.cum_fill_size is not None}
    if (
        len(sizes) > 1
        or len(totals) > 1
        or 0.0 in sizes
        or 0.0 in totals
        or len(exec_ids) > 1
        or len(trade_ids) > 1
        or len({row.exchange_order_id for row in rows if row.exchange_order_id}) > 1
        or len({row.instrument for row in rows}) > 1
        or len({row.side for row in rows if row.side}) > 1
        or len({row.fill_price for row in rows if row.fill_price is not None}) > 1
        or len({row.fee for row in rows if row.fee is not None}) > 1
        or len({row.fee_asset for row in rows if row.fee_asset}) > 1
        or len({row.venue_timestamp for row in rows if row.venue_timestamp is not None}) > 1
    ):
        return None
    delta = next(iter(sizes), 0.0)
    cumulative = next(iter(totals), None)
    if cumulative is not None and delta > cumulative and not quantities_match(delta, cumulative):
        return None
    return _Execution(frozenset(exec_ids | trade_ids), rows[0].shard_key, delta, cumulative)


def _distinct_executions(fills: list[VenueEvent]) -> tuple[_Execution, ...] | None:
    """Group each stable venue identity once, retaining every unidentified fill.

    As in TradeService replay, either exec_id or trade_id identifies a fill.
    A later alias cannot merge two already independent executions. Price and
    size alone never establish identity for a release proof.
    """
    seen: dict[str, list[VenueEvent]] = {}
    groups: list[list[VenueEvent]] = []
    for row in fills:
        keys = [key for key in (row.exec_id, row.trade_id) if key]
        if any(key.strip() != key for key in keys):
            return None
        group = next((seen[key] for key in keys if key in seen), None)
        if group is None:
            group = []
            groups.append(group)
        for key in keys:
            if seen.setdefault(key, group) is not group:
                return None
        group.append(row)

    executions: list[_Execution] = []
    for group in groups:
        execution = _execution_evidence(group)
        if execution is None:
            return None
        executions.append(execution)
    return tuple(executions)


async def read_venue_evidence(
    session: AsyncSession, key: GuardKey, *, refused_before_send: bool = False
) -> VenueEvidence:
    """Read the executor's durable venue evidence for one live order.

    The cumulative fill is the larger of the highest reported cumulative and
    the sum of distinct fill deltas. Conflicting repeats block proof. The
    final cumulatives on every ``order_terminal`` and ``filled`` fill are kept
    separately, including zero, so a higher total cannot hide a conflict. With no
    venue event at all, the order never reached the venue when its command
    ended before dispatch, or when the executor recorded a refusal before
    any send and no dispatch marker exists.

    The wallet is read only once. It writes under a lock of its own, so on
    PostgreSQL two reads in one proof could see different states, and together
    they could open the guard of an accepted order.

    Args:
        session: Open session.
        key: Order identity.
        refused_before_send: Whether the guard has the executor's refusal fact.

    Returns:
        The reduced evidence.
    """
    rows = await scoped_events(session, key)
    types = frozenset(str(row.event_type) for row in rows)
    if any(
        not isinstance(quantity, int | float) or not _valid_quantity(quantity)
        for row in rows
        for quantity in (row.fill_size, row.cum_fill_size)
        if quantity is not None
    ):
        return VenueEvidence(types, 0.0, False, False, conflicting=True)
    fills = [row for row in rows if row.event_type == "fill_observed"]
    highest = max((float(row.cum_fill_size or 0.0) for row in rows), default=0.0)
    executions = _distinct_executions(fills)
    summed = sum(execution.delta for execution in executions or ())
    filled_rows = [row for row in fills if str(row.status or "").lower() == "filled"]
    terminal_rows = [
        row for row in rows if row.event_type in ("order_terminal", "order_terminal_quantity")
    ] + filled_rows
    terminal_cums = tuple(
        float(row.cum_fill_size) for row in terminal_rows if row.cum_fill_size is not None
    )
    observed_total = max(highest, summed)
    never_dispatched = not rows and await _never_reached_venue(session, key, refused_before_send)
    facts = await _reservation_facts(session, key) if types & _REJECTION_TYPES else {}
    send_pending = facts.keys() == {"started"}
    return VenueEvidence(
        types,
        observed_total,
        bool(filled_rows),
        never_dispatched,
        terminal_cums,
        executions is None
        or (
            (bool(rows) or never_dispatched)
            and await _conflicting_history(
                session,
                key,
                rows,
                observed_total,
                started=_may_exist_at_venue(facts) and not send_pending,
            )
        ),
        executions or (),
        send_pending,
    )


async def _never_reached_venue(
    session: AsyncSession, key: GuardKey, refused_before_send: bool
) -> bool:
    """Decide, for an order without venue events, whether nothing reached the venue."""
    if await send_started(session, key):
        return False
    return refused_before_send or await _command_never_dispatched(session, key)


async def send_started(session: AsyncSession, key: GuardKey) -> bool:
    """Return whether a dispatch marker shows a venue send may have started.

    The Kraken wallet admission records ``started`` under the wallet fence
    before the venue call, so its presence means the order may exist.

    Args:
        session: Session holding the order lock.
        key: Guarded order.

    Returns:
        Whether the irreversible send marker exists.
    """
    marker = await session.scalar(
        select(LiveWalletReservationFact.fact).where(
            LiveWalletReservationFact.wallet_id == key.wallet_public_id,
            LiveWalletReservationFact.client_id == key.client_order_id,
            LiveWalletReservationFact.fact == "started",
        )
    )
    return marker is not None


async def unresolved_send(session: AsyncSession, key: GuardKey) -> bool:
    """Return whether an order that was claimed for sending may still exist at the venue.

    Two closes of its reservation prove that it doesn't. The executor writes
    ``rejected`` after a definitive refusal, or when a circuit breaker stopped
    the attempt after the claim. Wallet reconciliation writes ``never_accepted``
    when Kraken lists the order nowhere after its deadline and the settlement
    delay. The initial marker still prohibits a second send.

    Args:
        session: Locked session.
        key: Guarded order.

    Returns:
        True if a refusal cannot settle the wallet's outstanding send evidence.
    """
    return _may_exist_at_venue(await _reservation_facts(session, key))


def _may_exist_at_venue(facts: Mapping[str, LiveWalletReservationFact]) -> bool:
    """Apply the rule of :func:`unresolved_send` to what the wallet recorded."""
    if facts.keys() & {"accepted", "terminal", "settled", "unusable_report"}:
        return True
    started = facts.get("started")
    closed = facts.get("closed")
    return started is not None and not (
        closed is not None
        and closed.detail in _ABSENT_AT_VENUE
        and closed.recorded_at >= started.recorded_at
        and facts.keys() == {"started", "closed"}
    )


async def _reservation_facts(
    session: AsyncSession, key: GuardKey
) -> dict[str, LiveWalletReservationFact]:
    """Read everything the wallet recorded about the send of one order."""
    rows = await session.scalars(
        select(LiveWalletReservationFact).where(
            LiveWalletReservationFact.wallet_id == key.wallet_public_id,
            LiveWalletReservationFact.client_id == key.client_order_id,
        )
    )
    return {row.fact: row for row in rows}


async def _command_never_dispatched(session: AsyncSession, key: GuardKey) -> bool:
    """Return whether the order's CREATE ended before it was ever dispatched.

    Only the CREATE (``create`` or ``submit``) of the order counts, and only
    without a dispatch stamp and without a venue order id: a cancel command
    under the same client order id proves nothing about the order, and a
    venue id means the order may exist at the venue.
    """
    commands = await current_creates(session, key)
    if len(commands) != 1:
        return False
    return (
        str(commands[0].status) in _NEVER_DISPATCHED_STATUSES
        and commands[0].dispatched_at is None
        and not commands[0].exchange_order_id
    )


async def _guard_facts(session: AsyncSession, key: GuardKey) -> dict[str, str]:
    """Return each recorded fact of one guard with its kind."""
    rows = await session.execute(
        select(OrderResolutionFact.fact, OrderResolutionFact.kind).where(
            OrderResolutionFact.wallet_public_id == key.wallet_public_id,
            OrderResolutionFact.exchange == key.exchange,
            OrderResolutionFact.client_order_id == key.client_order_id,
            OrderResolutionFact.generation == key.generation,
        )
    )
    return {str(row.fact): str(row.kind) for row in rows}


def _fact(
    key: GuardKey,
    fact: str,
    now: datetime,
    terms: tuple[str, str, str],
    detail: JsonObject | None = None,
) -> OrderResolutionFact:
    """Build one fact row from its kind, actor and reason."""
    kind, actor, reason = terms
    return OrderResolutionFact(
        wallet_public_id=key.wallet_public_id,
        exchange=key.exchange,
        client_order_id=key.client_order_id,
        generation=key.generation,
        fact=fact,
        recorded_at=now,
        kind=kind,
        actor=actor[:128],
        reason=reason[:512],
        detail=detail,
    )


async def has_other_open_guard(session: AsyncSession, key: GuardKey, instrument: str) -> bool:
    """Look for another unresolved order while the sender holds the wallet fence.

    Only the original candidate generation is exempt. The fence serialises
    guard creation, so the sender need not lock any peer orders.

    Args:
        session: Sender's fenced session.
        key: Guard that admitted this command.
        instrument: Native instrument of the admitted command.

    Returns:
        True when another guard in the same scope has no release fact.
    """
    peer = await session.scalar(
        select(OrderResolutionGuard.client_order_id)
        .where(
            OrderResolutionGuard.wallet_public_id == key.wallet_public_id,
            OrderResolutionGuard.exchange == key.exchange,
            OrderResolutionGuard.instrument == instrument,
            ~_guard_filter(key),
            ~_fact_exists(RELEASED),
        )
        .limit(1)
    )
    return peer is not None


async def list_open_guards(
    session: AsyncSession,
    *,
    wallet_public_id: str | None = None,
    exchange: str | None = None,
    instrument: str | None = None,
) -> list[OpenGuard]:
    """List every unreleased guard, optionally narrowed to one scope.

    Args:
        session: Open session.
        wallet_public_id: Only this wallet, when given.
        exchange: Only this exchange, when given.
        instrument: Only this instrument, when given.

    Returns:
        Open guards, oldest first.
    """
    filters: list[ColumnElement[bool]] = [~_fact_exists(RELEASED)]
    if wallet_public_id is not None:
        filters.append(OrderResolutionGuard.wallet_public_id == canonical_wallet(wallet_public_id))
    if exchange is not None:
        filters.append(OrderResolutionGuard.exchange == exchange)
    if instrument is not None:
        filters.append(OrderResolutionGuard.instrument == instrument)
    guards = (
        await session.scalars(
            select(OrderResolutionGuard).where(*filters).order_by(OrderResolutionGuard.opened_at)
        )
    ).all()
    result: list[OpenGuard] = []
    for guard in guards:
        key = GuardKey(
            guard.wallet_public_id, guard.exchange, guard.client_order_id, guard.generation
        )
        facts = await _guard_facts(session, key)
        result.append(
            OpenGuard(
                key,
                guard.instrument,
                guard.side,
                guard.quantity,
                guard.opened_at,
                facts.get(_UNBOOKABLE, facts.get(HOLD)),
                await booked_quantity(session, key),
            )
        )
    return result


async def _latest_guard(
    session: AsyncSession, wallet_public_id: str, exchange: str, client_order_id: str
) -> OrderResolutionGuard | None:
    """Return the newest guard generation of one order, if it ever had a guard."""
    return await session.scalar(
        select(OrderResolutionGuard)
        .where(
            OrderResolutionGuard.wallet_public_id == wallet_public_id,
            OrderResolutionGuard.exchange == exchange,
            OrderResolutionGuard.client_order_id == client_order_id,
        )
        .order_by(OrderResolutionGuard.generation.desc())
        .limit(1)
    )


def _key(guard: OrderResolutionGuard) -> GuardKey:
    """Return the identity of a guard row."""
    return GuardKey(guard.wallet_public_id, guard.exchange, guard.client_order_id, guard.generation)


async def unresolved_reason(
    session: AsyncSession, wallet_public_id: str, exchange: str, client_order_id: str
) -> str | None:
    """Say why an order is unresolved, inside the caller's transaction.

    For callers that must not settle anything while the order is unresolved,
    such as the live wallet reservation settlement.

    Args:
        session: Caller's session.
        wallet_public_id: Wallet of the order.
        exchange: Exchange of the order.
        client_order_id: Order to check.

    Returns:
        The hold kind (for example ``rejection_contradicted``), ``open`` for
        an open guard without a hold, or None when the order has no open guard.
    """
    guard = await _latest_guard(session, wallet_public_id, exchange, client_order_id)
    if guard is None:
        return None
    facts = await _guard_facts(session, _key(guard))
    if RELEASED in facts:
        return None
    return facts.get(_UNBOOKABLE, facts.get(HOLD, "open"))


async def record_contradiction(
    session: AsyncSession, key: GuardKey, terms: tuple[str, str], now: datetime
) -> GuardKey | None:
    """Store that a rejected order was contradicted, inside the caller's transaction.

    The order's open guard gets a ``rejection_contradicted`` hold. When its
    guard was already released, a new generation opens with that hold, so
    the order counts as unresolved again until an audited owner reset.

    Args:
        session: Caller's session, serialised on the order.
        key: Wallet, exchange and order; the generation is ignored.
        terms: The component that saw the contradiction, and what it saw.
        now: Time of the contradiction.

    Returns:
        The held guard's key, or None when the order never had a guard.
    """
    guard = await _latest_guard(session, key.wallet_public_id, key.exchange, key.client_order_id)
    if guard is None:
        return None
    return await _hold_open_generation(session, guard, (REJECTION_CONTRADICTED, *terms), now)


async def _open_generation(
    session: AsyncSession, guard: OrderResolutionGuard, now: datetime
) -> tuple[GuardKey, dict[str, str]]:
    """Return the order's open generation, opening the next one after a release."""
    key = _key(guard)
    facts = await _guard_facts(session, key)
    if RELEASED not in facts:
        return key, facts
    key = GuardKey(key.wallet_public_id, key.exchange, key.client_order_id, key.generation + 1)
    session.add(
        OrderResolutionGuard(
            wallet_public_id=key.wallet_public_id,
            exchange=key.exchange,
            client_order_id=key.client_order_id,
            generation=key.generation,
            instrument=guard.instrument,
            side=guard.side,
            quantity=guard.quantity,
            opened_at=now,
        )
    )
    await session.flush()
    return key, {}


async def reopen_released_guard(
    session: AsyncSession, key: GuardKey, now: datetime, *, check_replay: bool
) -> tuple[GuardKey | None, bool]:
    """Reopen under the caller's wallet fence and order lock before either can be released.

    The writer has already flushed the source event. Replay must agree with the
    booked identities, scope, economics and totals. A later coordinator frame
    has already passed its own dedupe check and may lack durable source evidence.

    Args:
        session: Locked transaction containing the fill or its coordinator fallback.
        key: Order identity, independent of the last known generation.
        now: Time the fill was observed.
        check_replay: Verify a flushed event against existing booked executions.

    Returns:
        The open guard key, if any, and whether this call reopened it.
    """
    guard = await _latest_guard(session, key.wallet_public_id, key.exchange, key.client_order_id)
    if guard is None:
        return None, False
    current = _key(guard)
    if RELEASED not in await _guard_facts(session, current):
        return current, False
    if check_replay:
        evidence = await read_venue_evidence(session, current)
        booked, valid = await _booked_summary(session, key, evidence.executions)
        if (
            not evidence.conflicting
            and assess_evidence(evidence) is None
            and valid
            and quantities_match(booked, evidence.venue_cum)
            and evidence.matches_finals(booked)
        ):
            return None, False
    reopened, _ = await _open_generation(session, guard, now)
    if key.exchange == ExchangeEnum.KRAKEN:
        session.add(
            LiveWalletObservation(
                wallet_id=key.wallet_public_id,
                observed_at=now,
                account_id=None,
                evidence=None,
                spent=False,
            )
        )
        await session.flush()
    return reopened, True


async def _hold_open_generation(
    session: AsyncSession,
    guard: OrderResolutionGuard,
    terms: tuple[str, str, str],
    now: datetime,
    *,
    refused_fill_ids: Collection[str] = (),
) -> GuardKey:
    """Hold the current generation or open the next one after a release.

    Keep the first hold immutable while accumulating exact refused fill
    observation identities on the active unbookable hold fact. An unidentified
    or unusable fill also prevents position publication for the life of this
    generation.
    """
    held, facts = await _open_generation(session, guard, now)
    refused = _valid_uuid_set(refused_fill_ids)
    detail: JsonObject | None = {"refused_fill_ids": [*sorted(refused)]} if refused else None
    if HOLD not in facts:
        session.add(_fact(held, HOLD, now, terms, detail))
    elif terms[0] in UNBOOKABLE_FILL_HOLD_KINDS:
        if _UNBOOKABLE not in facts and facts[HOLD] not in UNBOOKABLE_FILL_HOLD_KINDS:
            session.add(_fact(held, _UNBOOKABLE, now, terms, detail))
        elif refused:
            target = _UNBOOKABLE if _UNBOOKABLE in facts else HOLD
            await _merge_refused_fill_ids(session, held, target, refused)
    await session.flush()
    return held


def _valid_uuid_set(values: Collection[str]) -> set[str]:
    """Keep only canonical UUID strings from an iterable of observation IDs."""
    valid: set[str] = set()
    for value in values:
        try:
            UUID(value)
        except ValueError:
            continue
        valid.add(value)
    return valid


async def _merge_refused_fill_ids(
    session: AsyncSession, key: GuardKey, fact_name: str, refused_fill_ids: set[str]
) -> None:
    """Merge additional refused observation IDs onto an existing open hold fact."""
    existing = await session.get(
        OrderResolutionFact,
        (key.wallet_public_id, key.exchange, key.client_order_id, key.generation, fact_name),
    )
    assert existing is not None
    merged = sorted(_fact_fill_ids(existing.detail, "refused_fill_ids") | refused_fill_ids)
    base: JsonObject = dict(existing.detail) if isinstance(existing.detail, dict) else {}
    ids: JsonArray = [*merged]
    existing.detail = {**base, "refused_fill_ids": ids}


def guard_row_for_order(order: OrderRow) -> OrderResolutionGuardInsertRow | None:
    """Build a guard row for a live order row, or None for paper and wallet-less rows.

    Args:
        order: Active order row.

    Returns:
        The guard row, or None when the order cannot be guarded.
    """
    wallet_public_id = order.get("wallet_public_id")
    if order["mode"] != ExecutionModeEnum.LIVE or not wallet_public_id:
        return None
    return {
        "wallet_public_id": wallet_public_id,
        "exchange": order["exchange"],
        "client_order_id": order["client_order_id"],
        "instrument": order["instrument"],
        "side": order["side"],
        "quantity": order["size"],
        "opened_at": order["created_at"],
    }


def _is_zero_quantity_fill_observation(event: VenueEvent) -> bool:
    """Return True for a zero-quantity, zero-fee fill_observed status row."""
    size_zero = event.fill_size is None or (
        cumulative_fill_size_is_usable(event.fill_size) and event.fill_size == 0
    )
    cum_zero = event.cum_fill_size is None or (
        cumulative_fill_size_is_usable(event.cum_fill_size) and event.cum_fill_size == 0
    )
    fee_zero = event.fee is None or (
        isinstance(event.fee, int | float) and not isinstance(event.fee, bool) and event.fee == 0
    )
    return (
        size_zero
        and cum_zero
        and fee_zero
        and (event.fill_size is not None or event.cum_fill_size is not None)
    )


@dataclass(frozen=True, slots=True)
class FuturesMultiplierWindow:
    """One bitemporal linear-contract multiplier window for a Kraken Futures symbol."""

    valid_from: datetime
    known_to: datetime
    multiplier: Decimal | None


async def load_futures_fill_multipliers(
    session: AsyncSession, instruments: Iterable[str] | None = None
) -> dict[str, list[FuturesMultiplierWindow]]:
    """Batch-load bitemporal linear contract multipliers for Kraken Futures symbols.

    Args:
        session: Open database session.
        instruments: Optional native Kraken Futures symbols to restrict the query;
            when None, loads all Kraken Futures multiplier windows once.

    Returns:
        Mapping from native symbol to overlapping bitemporal multiplier windows.
    """
    query = (
        select(
            Symbol.native_symbol,
            Symbol.timestamp,
            Symbol.known_to,
            Instrument.timestamp,
            Instrument.known_to,
            InstrumentSpec.timestamp,
            InstrumentSpec.known_to,
            InstrumentSpec.quantity_unit,
            InstrumentSpec.contract_payoff_model,
            InstrumentSpec.contract_size,
        )
        .join(Instrument, Instrument.symbol_public_id == Symbol.public_id)
        .join(InstrumentSpec, InstrumentSpec.instrument_public_id == Instrument.public_id)
        .where(
            Instrument.exchange == ExchangeEnum.KRAKEN_FUTURES,
            Symbol.timestamp < Instrument.known_to,
            Instrument.timestamp < Symbol.known_to,
            Symbol.timestamp < InstrumentSpec.known_to,
            InstrumentSpec.timestamp < Symbol.known_to,
            Instrument.timestamp < InstrumentSpec.known_to,
            InstrumentSpec.timestamp < Instrument.known_to,
        )
    )
    windows: dict[str, list[FuturesMultiplierWindow]] = {}
    if instruments is not None:
        symbols = sorted({instrument for instrument in instruments if instrument})
        if not symbols:
            return {}
        query = query.where(Symbol.native_symbol.in_(symbols))
        windows = {symbol: [] for symbol in symbols}
    for (
        native_symbol,
        symbol_from,
        symbol_to,
        instrument_from,
        instrument_to,
        spec_from,
        spec_to,
        quantity_unit,
        payoff_model,
        contract_size,
    ) in await session.execute(query):
        windows.setdefault(native_symbol, []).append(
            FuturesMultiplierWindow(
                valid_from=max(symbol_from, instrument_from, spec_from),
                known_to=min(symbol_to, instrument_to, spec_to),
                multiplier=linear_contract_size(quantity_unit, payoff_model, contract_size),
            )
        )
    return windows


def resolve_cached_futures_multiplier(
    cache: dict[str, list[FuturesMultiplierWindow]], event: VenueEvent
) -> Decimal | None:
    """Resolve the active linear contract multiplier for a fill from a batch cache.

    Args:
        cache: Multiplier windows loaded by :func:`load_futures_fill_multipliers`.
        event: Durable ``fill_observed`` row.

    Returns:
        Positive linear contract multiplier active at the fill's observation time,
        otherwise None.
    """
    if event.exchange != ExchangeEnum.KRAKEN_FUTURES:
        return None
    as_of = event.venue_timestamp or event.received_at
    for window in cache.get(event.instrument, ()):
        if window.valid_from <= as_of < window.known_to:
            return window.multiplier
    return None


def _float_matches(left: float | None, right: float | None) -> bool:
    """Compare optional fill floats with exact NaN and infinity equivalence."""
    if left is None or right is None:
        return left is None and right is None
    if isnan(left) or isnan(right):
        return isnan(left) and isnan(right)
    return isclose(left, right, rel_tol=0.0, abs_tol=0.0)


@dataclass(frozen=True, slots=True)
class RefusedFillEvidence:
    """Exact identity and payload of one live fill refused before booking."""

    public_id: str | None = None
    exec_id: str | None = None
    trade_id: str | None = None
    exchange_order_id: str | None = None
    fill_size: float | None = None
    fill_price: float | None = None
    fee: float | None = None
    fee_asset: str | None = None
    cum_fill_size: float | None = None

    def matches_event(self, event: VenueEvent) -> bool:
        """Return whether a durable fill observation matches this refused fill."""
        if self.public_id:
            return event.public_id == self.public_id
        event_aliases = {alias for alias in (event.exec_id, event.trade_id) if alias}
        self_aliases = {alias for alias in (self.exec_id, self.trade_id) if alias}
        if bool(self_aliases) != bool(event_aliases):
            return False
        if self_aliases and self_aliases.isdisjoint(event_aliases):
            return False
        if (self.exchange_order_id or None) != (event.exchange_order_id or None):
            return False
        return (
            _float_matches(self.fill_size, event.fill_size)
            and _float_matches(self.fill_price, event.fill_price)
            and _float_matches(self.fee, event.fee)
            and self.fee_asset == event.fee_asset
            and _float_matches(self.cum_fill_size, event.cum_fill_size)
        )


@dataclass(frozen=True, slots=True)
class ReviewedFillWitness:
    """Durable venue observation covered by an audited owner reset."""

    aliases: frozenset[str]
    side: str | None
    fill_size: float | None
    fill_price: float | None
    fee: float | None
    fee_asset: str | None
    exchange_order_id: str | None
    protected_aliases: frozenset[str] = frozenset()

    def matches_synthetic_execution(self, event: VenueEventRow) -> bool:
        """Require durable payload equivalence before suppressing an execution row."""
        aliases = {alias for alias in (event.get("exec_id"), event.get("trade_id")) if alias}
        if aliases.isdisjoint(self.aliases) or not aliases.isdisjoint(self.protected_aliases):
            return False
        if (self.exchange_order_id or None) != (event.get("exchange_order_id") or None):
            return False
        return (
            event.get("side") == self.side
            and _float_matches(event.get("fill_size"), self.fill_size)
            and _float_matches(event.get("fill_price"), self.fill_price)
            and _float_matches(event.get("fee"), self.fee)
            and event.get("fee_asset") == self.fee_asset
        )


def unbookable_live_fill_hold_kind(
    event: VenueEvent, *, multiplier: Decimal | None = None
) -> str | None:
    """Return the unbookable hold kind for a live fill_observed row, or None when sound.

    Args:
        event: Durable ``fill_observed`` row from ``venue_events``.
        multiplier: Linear contract multiplier for Kraken Futures fills, when known.

    Returns:
        ``FILL_WITHOUT_EXEC_ID`` for an unidentified fill, ``UNUSABLE_FILL_AMOUNTS``
        for an identified fill whose amounts or optional cumulative size are unusable,
        or None when the observation is bookable or a zero-quantity status row.
    """
    if _is_zero_quantity_fill_observation(event):
        return None
    if not (event.exec_id or event.trade_id):
        return FILL_WITHOUT_EXEC_ID
    unusable = not fill_amounts_are_usable(
        event.fill_size,
        event.fill_price,
        event.fee,
        context=FillUsabilityContext(
            instrument=event.instrument,
            exchange=event.exchange,
            side=event.side,
            fee_asset=event.fee_asset,
            multiplier=multiplier,
        ),
    ) or not optional_cumulative_fill_size_is_usable(event.cum_fill_size)
    return UNUSABLE_FILL_AMOUNTS if unusable else None


async def _explicit_refused_fill_ids(session: AsyncSession, key: GuardKey) -> set[str]:
    """Read exact refused observation IDs persisted on the open generation's holds."""
    rows = await session.scalars(
        select(OrderResolutionFact.detail).where(
            OrderResolutionFact.wallet_public_id == key.wallet_public_id,
            OrderResolutionFact.exchange == key.exchange,
            OrderResolutionFact.client_order_id == key.client_order_id,
            OrderResolutionFact.generation == key.generation,
            OrderResolutionFact.fact.in_((HOLD, _UNBOOKABLE)),
            OrderResolutionFact.detail.is_not(None),
        )
    )
    ids: set[str] = set()
    for detail in rows:
        ids.update(_fact_fill_ids(detail, "refused_fill_ids"))
    return ids


async def _resolve_refused_fill_ids(
    session: AsyncSession,
    key: GuardKey,
    scope: tuple[str, str],
    refused_fill: RefusedFillEvidence,
) -> set[str]:
    """Locate the exact durable venue observation IDs matching one refused fill."""
    instrument, side = scope
    events = await scoped_events(session, key)
    return {
        event.public_id
        for event in events
        if event.wallet_public_id
        and event.instrument == instrument
        and event.side == side
        and event.event_type == "fill_observed"
        and refused_fill.matches_event(event)
    }


async def _review_detail(session: AsyncSession, guard: OpenGuard) -> JsonObject | None:
    """Snapshot the exact unbookable observations covered by an owner review.

    An insert may commit after the reset with an older timestamp or a lower
    sequence number. Only the public IDs visible in this transaction qualify:
    raw-unbookable observations plus observations explicitly persisted as
    refused on the active hold facts. Sound unbooked siblings recorded while
    the order was held are never swept into the receipt.
    """
    if guard.hold_kind not in UNBOOKABLE_FILL_HOLD_KINDS:
        return None
    events = [
        event
        for event in await scoped_events(session, guard.key)
        if event.wallet_public_id
        and event.instrument == guard.instrument
        and event.side == guard.side
        and event.event_type == "fill_observed"
    ]
    multipliers = (
        await load_futures_fill_multipliers(session, (guard.instrument,))
        if events and guard.key.exchange == ExchangeEnum.KRAKEN_FUTURES
        else {}
    )
    explicit_refused = await _explicit_refused_fill_ids(session, guard.key)
    ids: JsonArray = [
        event.public_id
        for event in events
        if event.public_id in explicit_refused
        or unbookable_live_fill_hold_kind(
            event, multiplier=resolve_cached_futures_multiplier(multipliers, event)
        )
        is not None
    ]
    return {"reviewed_fill_ids": ids}


async def _protected_replay_aliases(
    session: AsyncSession,
    key: GuardKey,
    instrument: str,
    reviewed_ids: set[str],
    multipliers: dict[str, list[FuturesMultiplierWindow]],
) -> set[str]:
    """Collect aliases backed by booked fills or unreviewed sound observations."""
    booked = set(
        await session.scalars(
            select(OrderBookedFill.exec_key).where(
                OrderBookedFill.wallet_public_id == key.wallet_public_id,
                OrderBookedFill.exchange == key.exchange,
                OrderBookedFill.client_order_id == key.client_order_id,
            )
        )
    )
    for event in await scoped_events(session, key):
        if (
            event.event_type != "fill_observed"
            or event.instrument != instrument
            or event.public_id in reviewed_ids
            or _is_zero_quantity_fill_observation(event)
        ):
            continue
        multiplier = resolve_cached_futures_multiplier(multipliers, event)
        if unbookable_live_fill_hold_kind(event, multiplier=multiplier) is None:
            booked.update(alias for alias in (event.exec_id, event.trade_id) if alias)
    return booked


def _expand_protected_aliases(
    rows: Sequence[VenueEvent],
    seed: set[str],
) -> frozenset[str]:
    """Transitively protect every alias connected through reviewed rows to a booked/sound alias."""
    protected = set(seed)
    changed = True
    while changed:
        changed = False
        for row in rows:
            aliases = {alias for alias in (row.exec_id, row.trade_id) if alias}
            if aliases and not aliases.isdisjoint(protected) and not aliases.issubset(protected):
                protected.update(aliases)
                changed = True
    return frozenset(protected)


async def reviewed_fill_witnesses(
    session: AsyncSession,
    reviewed: dict[tuple[GuardKey, str], set[str]],
    multipliers: dict[str, list[FuturesMultiplierWindow]],
) -> dict[tuple[GuardKey, str], tuple[ReviewedFillWitness, ...]]:
    """Load audited venue witnesses for matching synthetic execution-replay rows.

    Excludes aliases already backed by an :class:`OrderBookedFill` row or an
    unreviewed sound venue observation, and propagates protection transitively
    across reviewed rows sharing any alias so a colliding redelivery can never
    suppress a booked or sound execution during no-checkpoint replay.

    Args:
        session: Open startup scan session.
        reviewed: Mapping from ``(GuardKey, instrument)`` to audited
            ``VenueEvent.public_id`` sets returned by
            :func:`reviewed_unidentified_fills`.
        multipliers: Cached bitemporal Kraken Futures multipliers.

    Returns:
        Mapping from ``(GuardKey, instrument)`` to audited fill witnesses.
    """
    scope_by_id: dict[str, list[tuple[GuardKey, str]]] = {}
    for scope, public_ids in reviewed.items():
        for public_id in public_ids:
            scope_by_id.setdefault(public_id, []).append(scope)
    all_ids = sorted(scope_by_id)
    if not all_ids:
        return {}
    protected_seeds = {
        scope: await _protected_replay_aliases(session, scope[0], scope[1], public_ids, multipliers)
        for scope, public_ids in reviewed.items()
    }
    rows_by_scope: dict[tuple[GuardKey, str], list[VenueEvent]] = {}
    batch_size = 500
    for offset in range(0, len(all_ids), batch_size):
        chunk = all_ids[offset : offset + batch_size]
        rows = await session.scalars(select(VenueEvent).where(VenueEvent.public_id.in_(chunk)))
        for row in rows:
            for scope in scope_by_id[row.public_id]:
                rows_by_scope.setdefault(scope, []).append(row)
    collected: dict[tuple[GuardKey, str], list[ReviewedFillWitness]] = {}
    for scope, scope_rows in rows_by_scope.items():
        protected_scope = _expand_protected_aliases(scope_rows, protected_seeds[scope])
        for row in scope_rows:
            raw_aliases = frozenset(alias for alias in (row.exec_id, row.trade_id) if alias)
            if not raw_aliases or not raw_aliases.isdisjoint(protected_scope):
                continue
            collected.setdefault(scope, []).append(
                ReviewedFillWitness(
                    aliases=raw_aliases,
                    side=row.side,
                    fill_size=row.fill_size,
                    fill_price=row.fill_price,
                    fee=row.fee,
                    fee_asset=row.fee_asset,
                    exchange_order_id=row.exchange_order_id,
                    protected_aliases=protected_scope,
                )
            )
    return {scope: tuple(items) for scope, items in collected.items()}


def _fact_fill_ids(detail: JsonObject | None, key: str) -> set[str]:
    """Ignore a legacy or malformed UUID list on a guard fact in its entirety."""
    values = detail.get(key) if isinstance(detail, dict) else None
    if not isinstance(values, list):
        return set()
    ids: set[str] = set()
    for value in values:
        if not isinstance(value, str):
            return set()
        try:
            UUID(value)
        except ValueError:
            return set()
        ids.add(value)
    return ids


def _reviewed_ids(detail: JsonObject | None) -> set[str]:
    """Ignore a legacy or malformed review receipt in its entirety."""
    return _fact_fill_ids(detail, "reviewed_fill_ids")


async def reviewed_unidentified_fills(
    session: AsyncSession, key: GuardKey | None = None
) -> dict[tuple[GuardKey, str], set[str]]:
    """Read exact event IDs from audited resets across all generations.

    Args:
        session: Startup scan or the transaction holding the order lock.
        key: Restrict the locked recheck to this wallet, venue and client order.

    Returns:
        Reviewed event IDs by order identity and instrument, irrespective of clock skew.
    """
    query = (
        select(OrderResolutionFact, OrderResolutionGuard.instrument)
        .join(OrderResolutionGuard)
        .where(
            OrderResolutionFact.fact == RELEASED,
            OrderResolutionFact.kind == OWNER_RESET,
            OrderResolutionFact.detail.is_not(None),
        )
    )
    if key is not None:
        query = query.where(
            OrderResolutionFact.wallet_public_id == key.wallet_public_id,
            OrderResolutionFact.exchange == key.exchange,
            OrderResolutionFact.client_order_id == key.client_order_id,
        )
    reviewed: dict[tuple[GuardKey, str], set[str]] = {}
    for fact, instrument in await session.execute(query):
        ids = _reviewed_ids(fact.detail)
        if ids:
            order = GuardKey(fact.wallet_public_id, fact.exchange, fact.client_order_id)
            reviewed.setdefault((order, instrument), set()).update(ids)
    return reviewed


async def release_by_owner(
    session: AsyncSession, guards: Iterable[OpenGuard], terms: tuple[str, str], now: datetime
) -> list[str]:
    """Record an owner reset for each guard inside the caller's transaction.

    Args:
        session: Session whose transaction also holds the caller's audit row.
        guards: Open guards to release.
        terms: The operator who answers for the reset, and why.
        now: Time of the reset.

    Returns:
        The released client order ids.
    """
    actor, reason = terms
    released: list[str] = []
    for guard in guards:
        detail = await _review_detail(session, guard)
        session.add(_fact(guard.key, RELEASED, now, (OWNER_RESET, actor, reason), detail))
        released.append(guard.key.client_order_id)
    await session.flush()
    return released


@dataclass(frozen=True, slots=True)
class ReviewEvidence:
    """Optional observation identities attached when parking an order for review."""

    observation_ids: set[str] | None = None
    refused_fill: RefusedFillEvidence | None = None


class OrderResolutionStore:
    """Session-owning access to guards and booked fills for the coordinator."""

    def __init__(self, repository: GuardRepository) -> None:
        """Bind the store to the coordinator's repository.

        Args:
            repository: Repository whose sessions the store opens.
        """
        self._repository = repository

    async def open_guard(self, row: OrderResolutionGuardInsertRow) -> bool:
        """Insert a guard unless the order already has one.

        Used where the guard cannot share the command's transaction: the
        one-shot journal and the restart rebuild of live orders.

        Args:
            row: Guard to open.

        Returns:
            True when this call inserted the guard.
        """
        key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key, fence=True)
            if await _latest_guard(
                session, key.wallet_public_id, key.exchange, key.client_order_id
            ):
                await session.commit()
                return False
            session.add(OrderResolutionGuard(**{**row, "wallet_public_id": key.wallet_public_id}))
            await session.commit()
            return True

    async def list_open(self) -> list[OpenGuard]:
        """List every unreleased guard.

        Returns:
            Open guards, oldest first.
        """
        async with self._repository.session() as session:
            return await list_open_guards(session)

    async def booked_exec_keys(self, key: GuardKey) -> set[str]:
        """Return the execution keys the consumer booked for one order.

        Args:
            key: Order identity.

        Returns:
            Booked execution keys.
        """
        async with self._repository.session() as session:
            keys = await session.scalars(
                select(OrderBookedFill.exec_key).where(
                    OrderBookedFill.wallet_public_id == key.wallet_public_id,
                    OrderBookedFill.exchange == key.exchange,
                    OrderBookedFill.client_order_id == key.client_order_id,
                )
            )
            return set(keys)

    async def hold(self, key: GuardKey, terms: tuple[str, str, str], now: datetime) -> bool:
        """Record that proof must not release this guard; only an owner reset can.

        Args:
            key: Guarded order.
            terms: Hold kind, the component that holds it, and why.
            now: Time of the hold.

        Returns:
            True when this call recorded the hold, False when the guard is
            missing, released, or already held.
        """
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key)
            if (
                await session.scalar(
                    select(OrderResolutionGuard.client_order_id).where(_guard_filter(key))
                )
                is None
            ):
                await session.commit()
                return False
            if (await _guard_facts(session, key)).keys() & {HOLD, RELEASED}:
                await session.commit()
                return False
            session.add(_fact(key, HOLD, now, terms))
            await session.commit()
            return True

    async def refuse_before_send(
        self, key: GuardKey, reason: str, now: datetime
    ) -> GuardKey | None:
        """Record that the executor refused the order before any venue send.

        The executor calls this only where its code has not reached the venue
        call. Proof still checks that no venue event and no dispatch marker
        exists before it treats the refusal as terminal.

        Args:
            key: Wallet, exchange and order; the generation is ignored.
            reason: Why the executor refused the order.
            now: Time of the refusal.

        Returns:
            The open guard's key, or None when the order has no open guard.
        """
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key)
            guard = await _latest_guard(
                session, key.wallet_public_id, key.exchange, key.client_order_id
            )
            refused = None if guard is None else _key(guard)
            facts = {} if refused is None else await _guard_facts(session, refused)
            if refused is None or RELEASED in facts:
                await session.commit()
                return None
            if REFUSED not in facts:
                session.add(_fact(refused, REFUSED, now, (REFUSED_BEFORE_SEND, "executor", reason)))
            await session.commit()
            return refused

    async def reopen_after_late_fill(self, key: GuardKey, now: datetime) -> GuardKey | None:
        """Reopen a released guard because a fill was booked after its release.

        Args:
            key: Wallet, exchange and order; the generation is ignored.
            now: Time the late fill was booked.

        Returns:
            The reopened guard's key, or None when the latest guard is open
            or the order never had one.
        """
        current, reopened = await self.open_guard_after_late_fill(key, now)
        return current if reopened else None

    async def open_guard_after_late_fill(
        self, key: GuardKey, now: datetime
    ) -> tuple[GuardKey | None, bool]:
        """Find or reopen the order's guard under the wallet fence and order lock.

        The fill writer may already have reopened a guard before publication.
        Returning its key lets the coordinator detect a stale mirror. A new
        generation can release on proof once its booking matches the venue.

        Args:
            key: Wallet, exchange and order; the generation is ignored.
            now: Time the late fill was booked.

        Returns:
            The committed open guard key, if any, and whether this call reopened it.
        """
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key, fence=True)
            outcome = await reopen_released_guard(session, key, now, check_replay=False)
            await session.commit()
            return outcome

    async def park_for_review(
        self,
        row: OrderResolutionGuardInsertRow,
        reason: str,
        now: datetime,
        terms: tuple[str, str] = (RECOVERY_REVIEW, "executor"),
        *,
        evidence: ReviewEvidence | None = None,
    ) -> GuardKey | None:
        """Guard and hold an order that must not trade until an owner reviews it.

        Opens the guard if the order has none, or the next generation after a
        release, and holds it until an owner reset. The executor parks an
        order it could not recover (``recovery_review``); the coordinator
        parks an order whose fill it could not book (``fill_without_exec_id``).

        Args:
            row: Guard row of the parked order.
            reason: Why the order needs review.
            now: Time the order was parked.
            terms: Hold kind and the component that parks the order.
            evidence: Optional recovery observation IDs and refused live fill payload.

        Returns:
            The held guard's key, or None if the owner reviewed every observation
            between the scan and acquisition of the lock.

        Raises:
            ValueError: The observation would park a different instrument or side.
        """
        key = GuardKey(row["wallet_public_id"], row["exchange"], row["client_order_id"])
        row = {**row, "wallet_public_id": key.wallet_public_id}
        observation_ids = evidence.observation_ids if evidence is not None else None
        refused_fill = evidence.refused_fill if evidence is not None else None
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key, fence=True)
            guard = await _latest_guard(
                session, row["wallet_public_id"], row["exchange"], row["client_order_id"]
            )
            if guard and (guard.instrument, guard.side) != (row["instrument"], row["side"]):
                raise ValueError("review scope conflicts with the order-resolution guard")
            if observation_ids:
                reviewed = await reviewed_unidentified_fills(session, key)
                if observation_ids <= reviewed.get((key, row["instrument"]), set()):
                    return None
            if guard is None:
                guard = OrderResolutionGuard(**row)
                session.add(guard)
                await session.flush()
            refused_ids = set(observation_ids or ())
            if refused_fill is not None:
                refused_ids.update(
                    await _resolve_refused_fill_ids(
                        session, key, (row["instrument"], row["side"]), refused_fill
                    )
                )
            held = await _hold_open_generation(
                session, guard, (*terms, reason), now, refused_fill_ids=refused_ids
            )
            await session.commit()
            return held

    async def prove_and_release(self, key: GuardKey, now: datetime) -> ResolutionProof:
        """Release the guard only on proof, read in one transaction serialised on the order.

        Args:
            key: Guarded order.
            now: Time of the attempt.

        Returns:
            The outcome, with the quantities compared.
        """
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key)
            proof = await self._prove(session, key)
            if proof.outcome == RELEASED:
                terms = (
                    PROOF,
                    "engine",
                    "terminal at the venue and booked equals venue cumulative",
                )
                detail: JsonObject = {"venue_cum": proof.venue_cum, "booked": proof.booked}
                session.add(_fact(key, RELEASED, now, terms, detail))
            elif proof.outcome == REJECTION_CONTRADICTED:
                await record_contradiction(session, key, _CONTRADICTION_TERMS, now)
            await session.commit()
            return proof

    async def contradict_if_rejected(self, key: GuardKey, now: datetime) -> GuardKey | None:
        """Hold an order again when an acceptance arrives after its rejection.

        A re-published ACCEPTED after a REJECTED means the rejection may have
        been false. The order counts as unresolved from this transaction on,
        whether or not its guard was already released.

        Args:
            key: Wallet, exchange and order; the generation is ignored.
            now: Time of the acceptance.

        Returns:
            The held guard's key, or None when the order has no recorded
            rejection or never had a guard.
        """
        async with self._repository.session() as session:
            await begin_guard_transaction(session, self._repository.dialect_name, key, fence=True)
            evidence = await read_venue_evidence(session, key)
            held = None
            if evidence.event_types & _REJECTION_TYPES:
                held = await record_contradiction(session, key, _ACCEPTED_TERMS, now)
            await session.commit()
            return held

    async def _prove(self, session: AsyncSession, key: GuardKey) -> ResolutionProof:
        """Decide the proof outcome inside the caller's serialised transaction."""
        if (
            await session.scalar(
                select(OrderResolutionGuard.client_order_id).where(_guard_filter(key))
            )
            is None
        ):
            return ResolutionProof("unknown_guard")
        facts = await _guard_facts(session, key)
        if RELEASED in facts:
            return ResolutionProof("already_released")
        evidence = await read_venue_evidence(session, key, refused_before_send=REFUSED in facts)
        booked, valid = await _booked_summary(session, key, evidence.executions)
        if HOLD in facts:
            return ResolutionProof("held", evidence.venue_cum, booked)
        refusal = assess_evidence(evidence)
        if refusal is not None:
            return ResolutionProof(refusal, evidence.venue_cum, booked)
        if (
            not valid
            or not quantities_match(booked, evidence.venue_cum)
            or not evidence.matches_finals(booked)
        ):
            return ResolutionProof("booked_mismatch", evidence.venue_cum, booked)
        return ResolutionProof(RELEASED, evidence.venue_cum, booked)
