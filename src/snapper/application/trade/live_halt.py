"""Durable live halt latch: latch, cancel sweep, owner reset and fail-closed admission.

Interface for the drawdown trigger and every other programmatic caller:

``await latch_live_halt(session, reason, actor)`` writes the latch, sweeps
every working live venue order into an idempotent cancel command, and records
a ``control`` audit row, all in the caller's transaction. The caller commits.
The session must be fresh, or already reserved with ``begin_scd2_write``.
Latching an already latched halt keeps the original episode and only sweeps
again. A sweep failure never undoes the latch: it is rolled back to its own
savepoint and reported in :attr:`LiveHaltSweepReport.sweep_error`.

While latched, :func:`require_live_halt_admission` admits only an order that
strictly reduces the existing live position (see
:func:`snapper.core.live_halt_risk.strictly_reduces`). An unreadable latch
refuses every live order. Only an owner actor can reset the latch, and a reset
never changes ``live_trading_mode``.
"""

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import Literal
from uuid import uuid7

from loguru import logger
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import LIVE_HALT_STATE_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_RELEASED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LiveHaltActorKind
from snapper.core.live_halt_risk import LiveHaltTransport
from snapper.core.live_halt_risk import live_halt_cancel_attempt
from snapper.core.live_halt_risk import live_halt_cancel_key
from snapper.core.live_halt_risk import strictly_reduces
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import instrument_identity
from snapper.data.live_halt_store import latch_cancel_commands
from snapper.data.live_halt_store import live_position_quantity
from snapper.data.live_halt_store import open_latch_versions
from snapper.data.live_halt_store import working_live_orders
from snapper.data.live_halt_store import working_same_side_quantity
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import where_open_setting
from snapper.messaging.infrastructure.publisher import SequenceTracker

_ADMISSION_TIMEOUT_SECONDS: Final[float] = 2.0
"""Bound on one admission read, matching the executor's live mode read."""

_SCD2_WRITE_RESERVED_KEY: Final[str] = "scd2_write_reserved"
"""Session flag set by ``begin_scd2_write`` once the write reservation is held."""

_MAX_REASON_LENGTH: Final[int] = 256
_MAX_ACTOR_LENGTH: Final[int] = 128

CancelOutcome = Literal["requested", "pending", "failed", "unrequested"]
"""Per-order sweep state.

``requested``: this sweep inserted a cancel command. ``pending``: a cancel for
this latch is still in flight. ``failed``: every cancel for this latch ended
while the order is still working, so a retry sweep is due. ``unrequested``: no
cancel exists yet, which a status read reports after a failed sweep.
"""


class LiveHaltStateError(RuntimeError):
    """The durable latch is ambiguous or holds an unknown state."""


class LiveHaltRequestError(ValueError):
    """A latch, sweep or reset request is malformed or refused.

    Attributes:
        code: Stable machine-readable refusal code.
    """

    def __init__(self, code: str, message: str) -> None:
        """Retain the stable code and the operator-facing message.

        Args:
            code: Stable machine-readable refusal code.
            message: Operator-facing explanation without secrets.
        """
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class LiveHaltActor:
    """Who set, swept or reset the latch.

    Attributes:
        kind: ``owner`` for a verified human with the system configuration
            permission, ``operator`` for the CLI, ``system`` for an automatic
            trigger such as the drawdown monitor.
        name: User public id, operator name or trigger name, recorded verbatim.
        transport: Audit transport of the request.
    """

    kind: LiveHaltActorKind
    name: str
    transport: LiveHaltTransport


@dataclass(frozen=True, slots=True)
class _HaltWrite:
    """Event time and provenance shared by a latch operation and its audit row."""

    now: datetime
    tracker: SequenceTracker


@dataclass(frozen=True, slots=True)
class LiveHaltState:
    """Current latch state.

    Attributes:
        latched: Whether exposure-increasing live orders are refused.
        latch_public_id: Version that holds the current state, if any row exists.
        reason: Reason recorded with that version.
        actor_kind: Kind of actor that wrote that version.
        actor: Actor that wrote that version.
        latched_at: Start of the current latch episode, when latched.
        changed_at: Time the current version was written.
    """

    latched: bool
    latch_public_id: str | None = None
    reason: str | None = None
    actor_kind: str | None = None
    actor: str | None = None
    latched_at: datetime | None = None
    changed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class LiveHaltCancelResult:
    """Sweep state of one working live order.

    Attributes:
        target_command_public_id: Order command being cancelled.
        client_order_id: Venue client id of that order.
        exchange: Venue of that order.
        instrument: Native venue symbol of that order.
        target_status: Durable status of that order.
        cancel_command_public_id: Latest cancel command for it under this latch.
        cancel_status: Durable status of that cancel command.
        attempt: Attempt number of that cancel command, or zero.
        outcome: Sweep state of the order.
    """

    target_command_public_id: str
    client_order_id: str
    exchange: str
    instrument: str
    target_status: str
    cancel_command_public_id: str | None
    cancel_status: str | None
    attempt: int
    outcome: CancelOutcome


@dataclass(frozen=True, slots=True)
class LiveHaltSweepReport:
    """Result of a latch, sweep or status read.

    Attributes:
        state: Latch state after the operation.
        already_latched: Whether the latch was already set before this call.
        results: One entry per working order that was live at latch time.
        sweep_error: Failure class of a sweep that was rolled back, if any.
    """

    state: LiveHaltState
    already_latched: bool
    results: tuple[LiveHaltCancelResult, ...]
    sweep_error: str | None = None

    @property
    def failed(self) -> tuple[LiveHaltCancelResult, ...]:
        """Return the orders whose cancel failed or was never written.

        Returns:
            Results that need a retry sweep.
        """
        return tuple(r for r in self.results if r.outcome in ("failed", "unrequested"))


@dataclass(frozen=True, slots=True)
class LiveHaltOrder:
    """Order terms the latch needs to decide whether an order only reduces.

    Attributes:
        exchange: Execution venue.
        wallet_public_id: Wallet that would place the order.
        side: ``buy`` or ``sell``.
        quantity: Executable quantity in base units.
        instrument_public_id: Instrument public id, when known.
        native_instrument: Native venue symbol, when known.
        client_order_id: The order's own client id, when already stored.
    """

    exchange: str
    wallet_public_id: str | None
    side: str | None
    quantity: float | Decimal | None
    instrument_public_id: str | None = None
    native_instrument: str | None = None
    client_order_id: str | None = None


async def read_live_halt(session: AsyncSession) -> LiveHaltState:
    """Read the open latch version.

    Args:
        session: Caller-owned session.

    Returns:
        The current state. No row means the latch was never set.

    Raises:
        LiveHaltStateError: When several open versions exist or the state is unknown.
    """
    rows = await open_latch_versions(session)
    if not rows:
        return LiveHaltState(latched=False)
    if len(rows) > 1:
        raise LiveHaltStateError("Several open live halt latch versions")
    row = rows[0]
    if row.state not in (LIVE_HALT_STATE_LATCHED, LIVE_HALT_STATE_RELEASED):
        raise LiveHaltStateError(f"Unknown live halt latch state {row.state!r}")
    return LiveHaltState(
        latched=row.state == LIVE_HALT_STATE_LATCHED,
        latch_public_id=row.public_id,
        reason=row.reason,
        actor_kind=row.actor_kind,
        actor=row.actor,
        latched_at=row.latched_at,
        changed_at=row.timestamp,
    )


async def latch_live_halt(
    session: AsyncSession, reason: str, actor: LiveHaltActor
) -> LiveHaltSweepReport:
    """Set the latch, sweep working live orders into cancels, and audit both.

    Runs in the caller's transaction and does not commit. The session must be
    fresh or already reserved with ``begin_scd2_write``.

    Args:
        session: Caller-owned session.
        reason: Why live trading stops, at most 256 characters.
        actor: Who stops it.

    Returns:
        The latched state and the sweep result for every working order.
    """
    reason = _require_text("reason", reason, _MAX_REASON_LENGTH)
    _require_actor(actor)
    await _reserve_write(session)
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    previous = await read_live_halt(session)
    state = previous
    if not previous.latched:
        state = await _write_state(
            session, LIVE_HALT_STATE_LATCHED, reason, actor, _HaltWrite(now, tracker)
        )
    report = await _guarded_sweep(session, state, previous.latched, now, tracker)
    _audit(
        session,
        actor,
        "live-halt-latch",
        _report_document(report, reason),
        _HaltWrite(now, tracker),
    )
    return report


async def sweep_live_halt_cancels(
    session: AsyncSession, actor: LiveHaltActor
) -> LiveHaltSweepReport:
    """Retry the cancel sweep of the current latch and audit it.

    Orders whose latest cancel ended while they still work get a new attempt.
    Orders with a cancel in flight are left alone. Runs in the caller's
    transaction and does not commit.

    Args:
        session: Caller-owned session.
        actor: Who requests the retry.

    Returns:
        The sweep result for every order that was working at latch time.

    Raises:
        LiveHaltRequestError: When the latch is not set.
    """
    _require_actor(actor)
    await _reserve_write(session)
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    state = await read_live_halt(session)
    if not state.latched:
        raise LiveHaltRequestError("live_halt_not_latched", "The live halt latch is not set")
    report = await _guarded_sweep(session, state, True, now, tracker)
    _audit(
        session, actor, "live-halt-sweep", _report_document(report, None), _HaltWrite(now, tracker)
    )
    return report


async def reset_live_halt(
    session: AsyncSession, reason: str, actor: LiveHaltActor
) -> LiveHaltState:
    """Release the latch for the owner and audit it, leaving the live mode unchanged.

    Runs in the caller's transaction and does not commit.

    Args:
        session: Caller-owned session.
        reason: Why the owner releases the latch.
        actor: Owner actor. Operator and system actors are refused.

    Returns:
        The released state.

    Raises:
        LiveHaltRequestError: When the actor is not the owner or the latch is not set.
    """
    _require_actor(actor)
    if actor.kind != "owner":
        raise LiveHaltRequestError(
            "live_halt_reset_owner_only", "Only the owner can reset the live halt latch"
        )
    reason = _require_text("reason", reason, _MAX_REASON_LENGTH)
    await _reserve_write(session)
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    previous = await read_live_halt(session)
    if not previous.latched:
        raise LiveHaltRequestError("live_halt_not_latched", "The live halt latch is not set")
    mode = (
        await session.execute(
            select(Setting).where(*where_open_setting("live_trading_mode")).with_for_update()
        )
    ).scalar_one_or_none()
    if mode is None or mode.value != "halted" or mode.is_encrypted:
        raise LiveHaltRequestError(
            "live_halt_reset_requires_halted_mode",
            "Set live_trading_mode to halted before resetting",
        )
    state = await _write_state(
        session, LIVE_HALT_STATE_RELEASED, reason, actor, _HaltWrite(now, tracker)
    )
    document: JsonObject = {
        "reason": reason,
        "released_latch_public_id": previous.latch_public_id,
        "latch_public_id": state.latch_public_id,
        "latched_at": _iso(previous.latched_at),
    }
    _audit(session, actor, "live-halt-reset", document, _HaltWrite(now, tracker))
    return state


async def live_halt_status(session: AsyncSession) -> LiveHaltSweepReport:
    """Read the latch and the sweep state of every order working at latch time.

    Args:
        session: Caller-owned session.

    Returns:
        The current state. Results are empty when the latch is not set.
    """
    state = await read_live_halt(session)
    if not state.latched:
        return LiveHaltSweepReport(state=state, already_latched=False, results=())
    targets, prior = await _sweep_inputs(session, state)
    results = tuple(_existing_result(target, prior.get(target.public_id, [])) for target in targets)
    return LiveHaltSweepReport(state=state, already_latched=True, results=results)


async def commit_live_halt_write[ResultT](
    repository: Repository, action: Callable[[AsyncSession], Awaitable[ResultT]]
) -> ResultT:
    """Run one latch, sweep or reset in a fresh session and commit it.

    Args:
        repository: Repository for the configured database.
        action: One of the session-level latch operations.

    Returns:
        The action's result after a successful commit.
    """
    async with repository.session() as session:
        result = await action(session)
        await session.commit()
        return result


async def require_live_halt_admission(repository: Repository, order: LiveHaltOrder) -> None:
    """Admit a live order unless the latch is set and the order does not only reduce.

    Paper orders always pass. Any failure to read the latch refuses the order.

    Args:
        repository: Repository for the configured database.
        order: Executable order terms.

    Raises:
        LiveSubmitRefusalError: ``live_halt_latched`` or ``live_halt_state_unavailable``.
    """
    if order.exchange == ExchangeEnum.PAPER:
        return
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                state = await read_live_halt(session)
                admitted = not state.latched or await _order_strictly_reduces(session, order)
    except Exception as exc:
        logger.error("Live halt latch unreadable, refusing live order: {}", type(exc).__name__)
        raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE) from exc
    if not admitted:
        logger.warning(
            "Live halt latch refused {} {} on {}", order.side, order.quantity, order.exchange
        )
        raise LiveSubmitRefusalError(LIVE_HALT_LATCHED)


async def require_live_halt_released(repository: Repository) -> None:
    """Refuse every live order while the latch is set or unreadable.

    Used by direct operator probes that cannot prove a reduction.

    Args:
        repository: Repository for the configured database.

    Raises:
        LiveSubmitRefusalError: ``live_halt_latched`` or ``live_halt_state_unavailable``.
    """
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                state = await read_live_halt(session)
    except Exception as exc:
        raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE) from exc
    if state.latched:
        raise LiveSubmitRefusalError(LIVE_HALT_LATCHED)


async def _order_strictly_reduces(session: AsyncSession, order: LiveHaltOrder) -> bool:
    """Prove from durable positions and working orders that an order only reduces.

    Any missing or ambiguous evidence answers False.
    """
    quantity = _positive_decimal(order.quantity)
    wallet = order.wallet_public_id
    side = order.side
    if quantity is None or not wallet or side not in ("buy", "sell"):
        return False
    try:
        instrument_id, native = await instrument_identity(
            session, order.exchange, order.instrument_public_id, order.native_instrument
        )
        position = await live_position_quantity(session, wallet, instrument_id)
        working = await working_same_side_quantity(
            session,
            wallet_public_id=wallet,
            market=(order.exchange, native),
            side=side,
            exclude_client_order_id=order.client_order_id,
        )
    except Exception as exc:
        logger.warning("Live halt reduction unproven: {}", type(exc).__name__)
        return False
    return strictly_reduces(position, side, quantity, working)


def _positive_decimal(value: float | Decimal | None) -> Decimal | None:
    """Return a finite positive decimal, or None."""
    if value is None:
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() and parsed > 0 else None


def _require_text(field: str, value: str, limit: int) -> str:
    """Require stripped non-empty text within the column width."""
    text = value.strip() if isinstance(value, str) else ""
    if not text or len(text) > limit:
        raise LiveHaltRequestError(
            f"live_halt_invalid_{field}", f"{field} must be 1 to {limit} characters"
        )
    return text


def _require_actor(actor: LiveHaltActor) -> None:
    """Require a known actor kind with a recordable name."""
    if actor.kind not in ("owner", "operator", "system"):
        raise LiveHaltRequestError("live_halt_invalid_actor", "Unknown live halt actor kind")
    _require_text("actor", actor.name, _MAX_ACTOR_LENGTH)


async def _reserve_write(session: AsyncSession) -> None:
    """Serialize both first-time and subsequent latch operations across writers."""
    if session.info.get(_SCD2_WRITE_RESERVED_KEY) is not True:
        await begin_scd2_write(session)
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(text("SELECT pg_advisory_xact_lock(hashtext('snapper.live_halt'))"))


async def _write_state(
    session: AsyncSession,
    state: str,
    reason: str,
    actor: LiveHaltActor,
    write: _HaltWrite,
) -> LiveHaltState:
    """Close the open latch version and insert its successor."""
    latched = state == LIVE_HALT_STATE_LATCHED
    now, tracker = write.now, write.tracker
    row: LiveHaltLatch = await close_and_insert(
        session,
        LiveHaltLatch,
        [LiveHaltLatch.scope == LIVE_HALT_SCOPE],
        {
            "scope": LIVE_HALT_SCOPE,
            "state": state,
            "reason": reason,
            "actor_kind": actor.kind,
            "actor": actor.name.strip(),
            "latched_at": now if latched else None,
            "session_id": tracker.session_id,
            "sequence_id": tracker.next_sequence("live_halt.latch"),
        },
        now,
    )
    logger.warning("Live halt latch {} by {} {}: {}", state, actor.kind, actor.name, reason)
    return LiveHaltState(
        latched=latched,
        latch_public_id=row.public_id,
        reason=reason,
        actor_kind=actor.kind,
        actor=row.actor,
        latched_at=row.latched_at,
        changed_at=row.timestamp,
    )


async def _guarded_sweep(
    session: AsyncSession,
    state: LiveHaltState,
    already_latched: bool,
    now: datetime,
    tracker: SequenceTracker,
) -> LiveHaltSweepReport:
    """Sweep inside a savepoint so a sweep failure never undoes the latch.

    A failed sweep reports no per-order results. The status read then shows
    every working order as ``unrequested`` until a retry sweep succeeds.
    """
    try:
        async with session.begin_nested():
            results = await _sweep(session, state, now, tracker)
    except Exception as exc:
        logger.critical(
            "Live halt cancel sweep failed; the latch stays set: {}", type(exc).__name__
        )
        return LiveHaltSweepReport(
            state=state, already_latched=already_latched, results=(), sweep_error=type(exc).__name__
        )
    return LiveHaltSweepReport(state=state, already_latched=already_latched, results=results)


async def _sweep_inputs(
    session: AsyncSession, state: LiveHaltState
) -> tuple[list[TradeCommand], dict[str, list[TradeCommand]]]:
    """Load orders working since the latch and this latch's cancels keyed by target."""
    latched_at = state.latched_at
    latch_id = state.latch_public_id
    if latched_at is None or latch_id is None:
        raise LiveHaltStateError("Latched version lacks its episode identity")
    targets = list(await working_live_orders(session))
    prior: dict[str, list[TradeCommand]] = {}
    for cancel in await latch_cancel_commands(session, latch_id):
        if cancel.supersedes_command_id is not None:
            prior.setdefault(cancel.supersedes_command_id, []).append(cancel)
    return targets, prior


async def _sweep(
    session: AsyncSession, state: LiveHaltState, now: datetime, tracker: SequenceTracker
) -> tuple[LiveHaltCancelResult, ...]:
    """Insert one cancel per working order with no cancel in flight."""
    targets, prior = await _sweep_inputs(session, state)
    results: list[LiveHaltCancelResult] = []
    for target in targets:
        existing = _existing_result(target, prior.get(target.public_id, []))
        if existing.outcome == "pending":
            results.append(existing)
            continue
        attempt = existing.attempt + 1
        cancel = _cancel_command(target, str(state.latch_public_id), attempt, now, tracker)
        session.add(cancel)
        results.append(_result(target, cancel, attempt, "requested"))
    return tuple(results)


def _existing_result(target: TradeCommand, cancels: Sequence[TradeCommand]) -> LiveHaltCancelResult:
    """Classify a working order from the cancels already issued for it."""
    latest: TradeCommand | None = None
    latest_attempt = 0
    for cancel in cancels:
        attempt = live_halt_cancel_attempt(cancel.idempotency_key) or 0
        if attempt >= latest_attempt:
            latest, latest_attempt = cancel, attempt
    if latest is None:
        return _result(target, None, 0, "unrequested")
    outcome: CancelOutcome = "failed" if latest.status in TERMINAL_COMMAND_STATUSES else "pending"
    return _result(target, latest, latest_attempt, outcome)


def _result(
    target: TradeCommand, cancel: TradeCommand | None, attempt: int, outcome: CancelOutcome
) -> LiveHaltCancelResult:
    """Project one order and its latest cancel."""
    return LiveHaltCancelResult(
        target_command_public_id=target.public_id,
        client_order_id=target.client_order_id,
        exchange=target.exchange,
        instrument=target.instrument,
        target_status=target.status,
        cancel_command_public_id=None if cancel is None else cancel.public_id,
        cancel_status=None if cancel is None else cancel.status,
        attempt=attempt,
        outcome=outcome,
    )


def _cancel_command(
    target: TradeCommand, latch_id: str, attempt: int, now: datetime, tracker: SequenceTracker
) -> TradeCommand:
    """Build the venue cancel for one working order.

    The cancel targets the original client id, carries the venue id when it is
    known, and otherwise waits in ``awaiting_target`` for the reconciler to
    hydrate it. It is a system action, so it carries no user and no caps.
    """
    return TradeCommand(
        public_id=str(uuid7()),
        command_type="cancel",
        shard_key=target.shard_key,
        exchange=target.exchange,
        instrument=target.instrument,
        mode=target.mode,
        strategy_id=target.strategy_id,
        client_order_id=target.client_order_id,
        venue_client_id=target.venue_client_id,
        side=target.side,
        order_type=target.order_type,
        quantity=target.quantity,
        price=None,
        reduce_only=False,
        status=(
            TradeCommandStatusEnum.CREATED.value
            if target.exchange_order_id
            else TradeCommandStatusEnum.AWAITING_TARGET.value
        ),
        created_at=now,
        correlation_id=latch_id,
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence("live_halt.cancel"),
        timestamp=now,
        idempotency_key=live_halt_cancel_key(latch_id, target.public_id, attempt),
        supersedes_command_id=target.public_id,
        exchange_order_id=target.exchange_order_id,
        wallet_public_id=target.wallet_public_id,
        operator_public_id=target.operator_public_id,
        user_public_id=None,
        source_surface="system",
    )


def _report_document(report: LiveHaltSweepReport, reason: str | None) -> JsonObject:
    """Encode a sweep for the audit row."""
    return {
        "reason": reason,
        "latch_public_id": report.state.latch_public_id,
        "latched_at": _iso(report.state.latched_at),
        "already_latched": report.already_latched,
        "sweep_error": report.sweep_error,
        "cancels": [
            {
                "target_command_public_id": r.target_command_public_id,
                "client_order_id": r.client_order_id,
                "exchange": r.exchange,
                "cancel_command_public_id": r.cancel_command_public_id,
                "attempt": r.attempt,
                "outcome": r.outcome,
            }
            for r in report.results
        ],
    }


def _audit(
    session: AsyncSession,
    actor: LiveHaltActor,
    message_type: str,
    document: JsonObject,
    write: _HaltWrite,
) -> None:
    """Add the control audit row in the caller's transaction."""
    payload: JsonObject = {"actor": actor.name.strip(), "actor_kind": actor.kind, **document}
    error = document.get("sweep_error")
    session.add(
        Control(
            transport=actor.transport,
            direction="inbound",
            message_type=message_type,
            outcome="error" if error else "ok",
            detail=error if isinstance(error, str) else None,
            payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            client_session_id=None,
            client_public_id=None,
            session_id=write.tracker.session_id,
            sequence_id=write.tracker.next_sequence("live_halt.control"),
            timestamp=write.now,
        )
    )


def _iso(value: datetime | None) -> str | None:
    """Render an optional timestamp for the audit document."""
    return None if value is None else value.isoformat()
