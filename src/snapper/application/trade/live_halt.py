"""Durable live halt latch: latch, owner reset and fail-closed state reads.

Interface for the drawdown trigger and every other programmatic caller:

``await latch_live_halt(session, reason, actor)`` writes the latch and its
``control`` audit row in the caller's transaction. It does not commit, send a
cancel or notify anybody. The caller commits, and that commit is the stop:

- live admission refuses every order that does not provably reduce a position
- the running trader finds the latch and sweeps the working live orders into
  cancels, see :mod:`snapper.application.trade.live_halt_sweep`
- the notification sidecar finds the latch and pages the owner, see
  :mod:`snapper.application.notify.live_halt_paging`

A caller that wants the stop committed and swept before it continues uses
:func:`snapper.application.trade.live_halt_sweep.stop_live_trading`, which
owns its sessions. The REST stop and the CLI use it, and it is the recommended
entry point for an automatic trigger too.

The latch never changes ``live_trading_mode``, never flattens a position, and
only an owner can reset it.
"""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final
from uuid import uuid7

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import literal
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement

from snapper.application.trade.live_halt_protection import unresolved_halt_orders
from snapper.application.trade.live_loss_reset import close_orphan_loss_budgets
from snapper.application.trade.live_loss_reset import live_loss_reset_refusal
from snapper.application.trade.live_loss_reset import reset_release_refusal
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import LIVE_HALT_STATE_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_RELEASED
from snapper.core.live_halt_risk import LiveHaltActorKind
from snapper.core.live_halt_risk import LiveHaltTransport
from snapper.data.live_halt_store import LiveHaltState
from snapper.data.live_halt_store import LiveHaltStateError
from snapper.data.live_halt_store import latch_state_from_row
from snapper.data.live_halt_store import read_fenced_live_halt
from snapper.data.live_halt_store import read_live_halt
from snapper.data.live_loss_store import LiveLossClockError
from snapper.data.live_loss_store import StoreClock
from snapper.data.live_loss_store import partition_anchors
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import upsert_scd2
from snapper.data.repository import where_open_setting
from snapper.data.repository import where_open_version
from snapper.messaging.infrastructure.publisher import SequenceTracker

__all__ = [
    "HaltWrite",
    "LiveHaltActor",
    "LiveHaltAuditedRefusalError",
    "LiveHaltLatchResult",
    "LiveHaltRequestError",
    "LiveHaltResetAcknowledgement",
    "LiveHaltState",
    "LiveHaltStateError",
    "audit_live_halt",
    "commit_live_halt_write",
    "iso_time",
    "latch_live_halt",
    "read_fenced_live_halt",
    "read_live_halt",
    "reserve_live_halt_write",
    "reset_live_halt",
]

_SCD2_WRITE_RESERVED_KEY: Final[str] = "scd2_write_reserved"
"""Session flag set by ``begin_scd2_write`` once the write reservation is held."""

_MAX_REASON_LENGTH: Final[int] = 256
_MAX_ACTOR_LENGTH: Final[int] = 128
_FLAT_POSITION_TOLERANCE: Final[float] = 1e-12

_WRITER_LOCK: Final[str] = "SELECT pg_advisory_xact_lock(hashtext('snapper.live_halt'))"


class LiveHaltRequestError(ValueError):
    """A latch or reset request is malformed or refused.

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


class LiveHaltAuditedRefusalError(LiveHaltRequestError):
    """A refusal that added its own audit row, which commits although the request fails.

    The refusing action must not have written anything else.
    """


@dataclass(frozen=True, slots=True)
class LiveHaltActor:
    """Who set, swept or reset the latch.

    Attributes:
        kind: ``owner`` for a human with the matching live halt permission,
            ``operator`` for the CLI, ``system`` for an automatic trigger such
            as the drawdown monitor.
        name: User public id, operator name or trigger name, recorded verbatim.
        transport: Audit transport of the request.
    """

    kind: LiveHaltActorKind
    name: str
    transport: LiveHaltTransport


@dataclass(frozen=True, slots=True)
class LiveHaltResetAcknowledgement:
    """What the owner explicitly accepts with a reset.

    Attributes:
        override_unresolved: Accept and audit unresolved stop targets.
        release_anchor_ids: Anchor IDs of loss budgets that a live wallet still
            holds on an account its newest sample doesn't name. The owner
            reviewed them, and the reset closes them.
    """

    override_unresolved: bool = False
    release_anchor_ids: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class HaltWrite:
    """Actor, event time and provenance shared by one operation and its audit row."""

    actor: LiveHaltActor
    now: datetime
    tracker: SequenceTracker


@dataclass(frozen=True, slots=True)
class LiveHaltLatchResult:
    """Result of a latch request.

    Attributes:
        state: Latched state, including the episode identity.
        already_latched: Whether the latch was already set before this call.
    """

    state: LiveHaltState
    already_latched: bool


async def latch_live_halt(
    session: AsyncSession, reason: str, actor: LiveHaltActor
) -> LiveHaltLatchResult:
    """Set the latch and audit it in the caller's transaction.

    The caller must commit. Nothing is stopped before that commit, so commit
    right after this call and keep other work out of the transaction. The
    session must be fresh or already reserved with ``begin_scd2_write``.

    Latching an already latched halt keeps the original episode, reason and
    actor, and records only the audit row. A missing or corrupt latch is
    repaired into a new latched episode, because a stop must never fail on the
    state it is about to replace.

    Args:
        session: Caller-owned session.
        reason: Why live trading stops, at most 256 characters.
        actor: Who stops it.

    Returns:
        The latched state, and whether it was latched before.
    """
    reason = _require_text("reason", reason, _MAX_REASON_LENGTH)
    _require_actor(actor)
    await reserve_live_halt_write(session)
    write = HaltWrite(actor, datetime.now(UTC), SequenceTracker())
    previous = await _read_or_repair(session, write)
    latched_before = previous is not None and previous.latched
    state = (
        previous
        if previous is not None and previous.latched
        else await _write_state(session, LIVE_HALT_STATE_LATCHED, reason, str(uuid7()), write)
    )
    audit_live_halt(
        session,
        "live-halt-latch",
        {
            "reason": reason,
            "episode_id": state.episode_id,
            "latched_at": iso_time(state.latched_at),
            "already_latched": latched_before,
            "repaired_state": previous is None,
        },
        write,
    )
    return LiveHaltLatchResult(state=state, already_latched=latched_before)


async def reset_live_halt(
    session: AsyncSession,
    reason: str,
    actor: LiveHaltActor,
    *,
    episode_id: str,
    acknowledged: LiveHaltResetAcknowledgement | None = None,
) -> LiveHaltState:
    """Release one latch episode for the owner while live mode stays halted.

    Close orphaned loss budgets and audit them in the caller's transaction. A
    live wallet's budget on an account that its newest sample doesn't name
    closes only when the owner names its anchor ID.

    Args:
        session: Caller-owned session.
        reason: Why the owner releases the latch.
        actor: Owner actor. Operator and system actors are refused.
        episode_id: Episode the owner reviewed, as returned by status. It is
            compared under the writer lock, so a stale reset never clears a
            newer stop.
        acknowledged: Unresolved orders and displaced budgets the owner accepts.
            None accepts neither.

    Returns:
        The released state.

    Raises:
        LiveHaltRequestError: When the actor, episode, latch or live mode does
            not permit the reset.
    """
    _require_actor(actor)
    if actor.kind != "owner":
        raise LiveHaltRequestError(
            "live_halt_reset_owner_only", "Only the owner can reset the live halt latch"
        )
    accepted = acknowledged or LiveHaltResetAcknowledgement()
    reason = _require_text("reason", reason, _MAX_REASON_LENGTH)
    await reserve_live_halt_write(session)
    write = HaltWrite(actor, datetime.now(UTC), SequenceTracker())
    previous = await read_live_halt(session)
    if not previous.latched:
        raise LiveHaltRequestError("live_halt_not_latched", "The live halt latch is not set")
    if previous.episode_id != episode_id:
        raise LiveHaltRequestError(
            "live_halt_episode_mismatch", "A different stop is active. Read its status first"
        )
    await _require_halted_mode(session)
    anchors = await partition_anchors(session, accepted.release_anchor_ids)
    refusal = reset_release_refusal(anchors, accepted.release_anchor_ids)
    if refusal or (refusal := await live_loss_reset_refusal(session, anchors.current)):
        raise LiveHaltRequestError(*refusal)
    assert previous.latched_at is not None
    try:
        unresolved = await unresolved_halt_orders(session, episode_id, previous.latched_at)
    except TimeoutError as exc:
        raise LiveHaltRequestError(
            "live_halt_keeper_check_timed_out",
            "Timed out checking unsettled futures keeper openings; retry reset.",
        ) from exc
    if unresolved and not accepted.override_unresolved:
        raise LiveHaltRequestError(
            "live_halt_unresolved_orders",
            "Stop targets remain unresolved. Review the orders before overriding.",
        )
    try:
        closed = await close_orphan_loss_budgets(
            session, anchors.orphaned, anchors.current, StoreClock(write.now, write.tracker)
        )
    except LiveLossClockError as exc:
        raise LiveHaltStateError("Orphaned loss budget is ahead of this host") from exc
    for document in closed:
        audit_live_halt(
            session,
            "live-loss-orphan-closed",
            {**document, "reason": reason, "episode_id": episode_id},
            write,
        )
    exposed_wallets = await _exposed_wallets_at_reset(session, previous.latched_at)
    max_command_id = int(
        await session.scalar(select(func.coalesce(func.max(TradeCommand.id), 0))) or 0
    )
    state = await _write_state(session, LIVE_HALT_STATE_RELEASED, reason, episode_id, write)
    audit_live_halt(
        session,
        "live-halt-reset",
        {
            "reason": reason,
            "episode_id": episode_id,
            "latched_at": iso_time(previous.latched_at),
            "override_unresolved": accepted.override_unresolved,
            "released_anchor_ids": [*sorted(accepted.release_anchor_ids)],
            "unresolved_orders": [*unresolved],
            "exposed_position_wallets": [*exposed_wallets],
            "max_trade_command_id": max_command_id,
        },
        write,
    )
    return state


def _live_checkpoint_shard_predicate(dialect_name: str) -> ColumnElement[bool]:
    """Match checkpoints whose canonical third ``shard_key`` segment equals ``live``."""
    if dialect_name == "postgresql":
        return func.split_part(TradeProjectionCheckpoint.shard_key, ".", 3) == "live"
    first_dot = func.instr(TradeProjectionCheckpoint.shard_key, ".")
    after_exchange = func.substr(TradeProjectionCheckpoint.shard_key, first_dot + 1)
    second_dot = func.instr(after_exchange, ".")
    mode_and_rest = func.substr(after_exchange, second_dot + 1)
    return and_(
        first_dot > 0,
        second_dot > 0,
        or_(mode_and_rest == "live", mode_and_rest.like("live.%")),
    )


def _checkpoint_matches_live_market(
    checkpoint: type[TradeProjectionCheckpoint],
    market_prefix: ColumnElement[str],
) -> ColumnElement[bool]:
    """Match ``checkpoint.shard_key`` to ``<exchange>.<instrument>.live`` without LIKE wildcards."""
    return or_(
        checkpoint.shard_key == market_prefix,
        func.substr(checkpoint.shard_key, 1, func.length(market_prefix) + 1) == market_prefix + ".",
    )


def _stale_position_uncovered_predicate(latched_at: datetime) -> ColumnElement[bool]:
    """Keep a non-flat ``Position`` unless it is an active row superseded before ``latched_at``.

    Closed overlapping revisions are never pruned. An open row is suppressed
    only when an active flat live checkpoint effective at or before
    ``latched_at`` covers its non-NULL ``source_venue_event_id`` with no active
    non-flat sibling shard for the same wallet and market.
    """
    flat_cp = aliased(TradeProjectionCheckpoint)
    nonflat_cp = aliased(TradeProjectionCheckpoint)
    market_prefix = Instrument.exchange + "." + Symbol.native_symbol + ".live"
    covered_by_flat_checkpoint = exists(
        select(literal(1))
        .select_from(Instrument)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .join(
            flat_cp,
            and_(
                flat_cp.wallet_public_id == Position.wallet_public_id,
                where_current_revision(flat_cp.known_to),
                flat_cp.timestamp <= latched_at,
                func.abs(flat_cp.position_qty) < _FLAT_POSITION_TOLERANCE,
                flat_cp.last_venue_event_id >= Position.source_venue_event_id,
                _checkpoint_matches_live_market(flat_cp, market_prefix),
            ),
        )
        .where(
            Instrument.public_id == Position.instrument_public_id,
            where_current_revision(Instrument.known_to),
            where_current_revision(Symbol.known_to),
            ~exists(
                select(literal(1))
                .where(
                    nonflat_cp.wallet_public_id == flat_cp.wallet_public_id,
                    where_current_revision(nonflat_cp.known_to),
                    func.abs(nonflat_cp.position_qty) >= _FLAT_POSITION_TOLERANCE,
                    _checkpoint_matches_live_market(nonflat_cp, market_prefix),
                )
                .correlate(flat_cp, Instrument, Symbol)
            ),
        )
    ).correlate(Position)
    return or_(
        ~where_current_revision(Position.known_to),
        Position.source_venue_event_id.is_(None),
        ~covered_by_flat_checkpoint,
    )


async def _exposed_wallets_at_reset(session: AsyncSession, latched_at: datetime) -> list[str]:
    """Snapshot exposed live wallets in one SQL statement under the reset writer fence.

    Combines overlapping live positions (unless superseded by a current flat
    live checkpoint with no non-flat sibling shard), non-flat live checkpoints
    (exact 3rd ``shard_key`` segment equals ``live``), unconsumed live fills
    ahead of a flat checkpoint (wallet-scoped and indexed by
    ``ix_venue_events_shard_id``), and unconsumed live fills on shards without
    an active checkpoint for that wallet into a single ``UNION`` query so
    PostgreSQL ``READ COMMITTED`` reads one MVCC snapshot.
    """
    live_shard = _live_checkpoint_shard_predicate(session.get_bind().dialect.name)
    positions_stmt = select(Position.wallet_public_id).where(
        Position.mode == "live",
        Position.quantity != 0,
        Position.known_to > latched_at,
        _stale_position_uncovered_predicate(latched_at),
    )
    checkpoints_stmt = select(TradeProjectionCheckpoint.wallet_public_id).where(
        live_shard,
        func.abs(TradeProjectionCheckpoint.position_qty) >= _FLAT_POSITION_TOLERANCE,
        TradeProjectionCheckpoint.known_to > latched_at,
    )
    unconsumed_flat_cp_stmt = select(TradeProjectionCheckpoint.wallet_public_id).where(
        live_shard,
        where_current_revision(TradeProjectionCheckpoint.known_to),
        func.abs(TradeProjectionCheckpoint.position_qty) < _FLAT_POSITION_TOLERANCE,
        exists(
            select(literal(1)).where(
                VenueEvent.shard_key == TradeProjectionCheckpoint.shard_key,
                VenueEvent.wallet_public_id == TradeProjectionCheckpoint.wallet_public_id,
                VenueEvent.mode == "live",
                VenueEvent.event_type == "fill_observed",
                where_current_revision(VenueEvent.known_to),
                VenueEvent.id > func.coalesce(TradeProjectionCheckpoint.last_venue_event_id, 0),
            )
        ),
    )
    projected_watermark = (
        select(func.max(func.coalesce(Position.source_venue_event_id, 0)))
        .join(Instrument, Instrument.public_id == Position.instrument_public_id)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .where(
            Position.wallet_public_id == VenueEvent.wallet_public_id,
            Position.mode == "live",
            Instrument.exchange == VenueEvent.exchange,
            Symbol.native_symbol == VenueEvent.instrument,
            where_current_revision(Instrument.known_to),
            where_current_revision(Symbol.known_to),
        )
        .correlate(VenueEvent)
        .scalar_subquery()
    )
    unconsumed_no_cp_stmt = select(VenueEvent.wallet_public_id).where(
        VenueEvent.mode == "live",
        VenueEvent.event_type == "fill_observed",
        VenueEvent.wallet_public_id.is_not(None),
        where_current_revision(VenueEvent.known_to),
        ~exists(
            select(literal(1)).where(
                TradeProjectionCheckpoint.shard_key == VenueEvent.shard_key,
                TradeProjectionCheckpoint.wallet_public_id == VenueEvent.wallet_public_id,
                where_current_revision(TradeProjectionCheckpoint.known_to),
            )
        ),
        VenueEvent.id > func.coalesce(projected_watermark, 0),
    )
    combined = positions_stmt.union(
        checkpoints_stmt, unconsumed_flat_cp_stmt, unconsumed_no_cp_stmt
    )
    wallets = {wallet for wallet in await session.scalars(combined) if wallet is not None}
    return sorted(wallets)


async def _require_halted_mode(session: AsyncSession) -> None:
    """Refuse a reset unless the durable live trading mode is ``halted``."""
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


async def commit_live_halt_write[ResultT](
    repository: Repository, action: Callable[[AsyncSession], Awaitable[ResultT]]
) -> ResultT:
    """Run one latch or reset in a fresh session and commit it.

    A :class:`LiveHaltAuditedRefusalError` commits only the refusal's audit row.

    Args:
        repository: Repository for the configured database.
        action: One of the session-level latch operations.

    Returns:
        The action's result after a successful commit.
    """
    async with repository.session() as session:
        try:
            result = await action(session)
        except LiveHaltAuditedRefusalError:
            await session.commit()
            raise
        await session.commit()
        return result


async def reserve_live_halt_write(session: AsyncSession) -> None:
    """Serialize latch, reset and sweep writers, and exclude fenced readers.

    Args:
        session: Caller-owned session that is fresh or already reserved.
    """
    if session.info.get(_SCD2_WRITE_RESERVED_KEY) is not True:
        await begin_scd2_write(session)
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(text(_WRITER_LOCK))


async def _read_or_repair(session: AsyncSession, write: HaltWrite) -> LiveHaltState | None:
    """Read the latch, or close every unusable open version and return None."""
    try:
        return await read_live_halt(session)
    except LiveHaltStateError as exc:
        logger.critical("Live halt latch is corrupt and will be replaced: {}", exc)
        await session.execute(
            update(LiveHaltLatch)
            .where(LiveHaltLatch.scope == LIVE_HALT_SCOPE, where_open_version(LiveHaltLatch))
            .values(known_to=write.now)
        )
        return None


def _require_text(field: str, value: str, limit: int) -> str:
    """Require stripped non-empty text within the column width."""
    stripped = value.strip()
    if not stripped or len(stripped) > limit:
        raise LiveHaltRequestError(
            f"live_halt_invalid_{field}", f"{field} must be 1 to {limit} characters"
        )
    return stripped


def _require_actor(actor: LiveHaltActor) -> None:
    """Require a known actor kind with a recordable name."""
    if actor.kind not in ("owner", "operator", "system"):
        raise LiveHaltRequestError("live_halt_invalid_actor", "Unknown live halt actor kind")
    _require_text("actor", actor.name, _MAX_ACTOR_LENGTH)


async def _write_state(
    session: AsyncSession,
    state: str,
    reason: str,
    episode_id: str,
    write: HaltWrite,
) -> LiveHaltState:
    """Close the open latch version and insert its successor."""
    result = await upsert_scd2(
        session,
        Scd2UpsertSpec(
            model=LiveHaltLatch,
            match_filters=[LiveHaltLatch.scope == LIVE_HALT_SCOPE],
            bus_time=write.now,
            decide=lambda _: {
                "scope": LIVE_HALT_SCOPE,
                "state": state,
                "reason": reason,
                "actor_kind": write.actor.kind,
                "actor": write.actor.name.strip(),
                "episode_id": episode_id,
                "latched_at": write.now if state == LIVE_HALT_STATE_LATCHED else None,
                "session_id": write.tracker.session_id,
                "sequence_id": write.tracker.next_sequence("live_halt.latch"),
            },
            allow_insert=True,
            active_only=True,
        ),
    )
    assert result.row is not None
    logger.critical(
        "Live halt latch {} by {} {}: {}", state, write.actor.kind, write.actor.name, reason
    )
    return latch_state_from_row(result.row)


def audit_live_halt(
    session: AsyncSession, message_type: str, document: JsonObject, write: HaltWrite
) -> None:
    """Add one control audit row in the caller's transaction.

    Args:
        session: Caller-owned session.
        message_type: Stable audit message type.
        document: Operation facts without secrets. An ``error`` text marks the
            row as failed.
        write: Actor, event time and provenance of the operation.
    """
    actor = write.actor
    payload: JsonObject = {"actor": actor.name.strip(), "actor_kind": actor.kind, **document}
    error = document.get("error")
    session.add(
        Control(
            transport=actor.transport,
            direction="inbound",
            message_type=message_type,
            outcome="error" if error else "ok",
            detail=(
                document.get("wallet_public_id") if message_type == "live-halt-inventory" else error
            ),
            payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            client_session_id=None,
            client_public_id=document.get("episode_id"),
            session_id=write.tracker.session_id,
            sequence_id=write.tracker.next_sequence("live_halt.control"),
            timestamp=write.now,
        )
    )


def iso_time(value: datetime | None) -> str | None:
    """Render an optional timestamp for an audit document.

    Args:
        value: Time to render.

    Returns:
        ISO 8601 text, or None.
    """
    return None if value is None else value.isoformat()
