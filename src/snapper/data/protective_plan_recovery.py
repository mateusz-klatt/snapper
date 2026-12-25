"""Activate a protective plan and link its committed close in one revision."""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import ExecutionPlan
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_admission import admit_live_create
from snapper.data.plan_settlement_reads import SessionPlanSettlementReader
from snapper.data.plan_settlement_reads import lock_active_execution_plans
from snapper.data.plan_settlement_reads import lock_child_create_commands
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert_existing
from snapper.data.repository import where_open_version
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.data.repository_types import VenueEventRow

PROTECTIVE_PLAN_TYPES = frozenset({"bracket", "trailing_stop"})
PROTECTIVE_DISPATCH_EXPIRED = "protective_dispatch_expired"
_PROTECTIVE_RETRY_CODES = LIVE_HALT_RETRYABLE_CODES | {
    PROTECTIVE_DISPATCH_EXPIRED,
    LIVE_CAPS_ROW_REQUIRED,
}
_OUTBOX_EXPIRY_PREFIX = "expired by outbox dispatch TTL"
_AWAITING_FIRST_SEND = frozenset(
    {
        TradeCommandStatusEnum.CREATED,
        TradeCommandStatusEnum.DISPATCHED,
        TradeCommandStatusEnum.DIRECT_DISPATCHED,
    }
)


def plan_command_key(plan_id: str, index: int) -> str:
    """Identify a plan child across process restarts.

    Args:
        plan_id: Durable plan identity.
        index: Zero-based command index within the dispatch.

    Returns:
        The unique idempotency key stored on the command.
    """
    return f"{plan_id}:{index}"


async def recover_protective_children(
    repository: Repository,
    plan_ids: Sequence[str],
    session_id: str,
    next_sequence: Callable[[], int],
) -> bool:
    """Complete each protective dispatch in one locked plan revision.

    A bracket or trailing stop emits exactly one close. The unique command
    key and the original plan linkage survive a crash after the command
    commit. A legacy armed row may already reference that same child.

    Args:
        repository: Plan executor database.
        plan_ids: Protective plans to reconcile at dispatch or startup.
        session_id: Recovery session for the successor rows.
        next_sequence: Allocate one sequence number per recovered plan.

    Returns:
        Whether this transaction wrote any plan revisions.
    """
    async with repository.session() as session:
        await begin_scd2_write(session)
        rows = await session.execute(
            select(ExecutionPlan, TradeCommand)
            .join(TradeCommand, TradeCommand.plan_public_id == ExecutionPlan.public_id)
            .where(
                ExecutionPlan.public_id.in_(plan_ids),
                ExecutionPlan.status.in_(("armed", "active")),
                where_open_version(ExecutionPlan),
                TradeCommand.command_type.in_(("create", "submit")),
                TradeCommand.wallet_public_id == ExecutionPlan.wallet_public_id,
                TradeCommand.exchange == ExecutionPlan.exchange,
                TradeCommand.mode == ExecutionPlan.mode,
                TradeCommand.strategy_id == ExecutionPlan.plan_type,
                TradeCommand.side != ExecutionPlan.side,
                TradeCommand.reduce_only.is_(True),
                where_open_version(TradeCommand),
            )
            .order_by(ExecutionPlan.id)
            .with_for_update(of=ExecutionPlan)
        )
        repaired = False
        for plan, command in rows:
            if (
                command.idempotency_key != plan_command_key(plan.public_id, 0)
                or command.instrument != plan.params.get("native_instrument")
                or not _can_attach_child(plan, command.client_order_id)
            ):
                continue
            now = max(datetime.now(UTC), plan.timestamp)
            values: dict[str, object] = dict(SQLAlchemyRepository._plan_row_to_dict(plan))
            values.update(
                status=ExecutionPlanStatusEnum.ACTIVE.value,
                started_at=plan.started_at or command.created_at,
                params={**plan.params, "child_client_order_ids": [command.client_order_id]},
                session_id=session_id,
                sequence_id=next_sequence(),
            )
            await close_and_insert_existing(
                session, ExecutionPlan, [ExecutionPlan.id == plan.id], values, now
            )
            repaired = True
        await session.commit()
        return repaired


def _can_attach_child(plan: ExecutionPlan, client_id: str) -> bool:
    """Only complete a missing link or activate a matching legacy armed row."""
    children = plan.params.get("child_client_order_ids")
    legacy = plan.params.get("child_client_order_id")
    if not children and not legacy:
        return True
    return (
        plan.status == ExecutionPlanStatusEnum.ARMED
        and children in (None, [], [client_id])
        and legacy in (None, client_id)
    )


async def load_protective_retry_source(
    repository: Repository, plan: ExecutionPlanRow, client_id: str
) -> TradeCommandRow | None:
    """Find the retryable terminal of the current fired child before taking locks.

    Args:
        repository: Repository for the current child command.
        plan: Parent execution plan.
        client_id: Client order ID of the possible retry source.

    Returns:
        The matching command when its durable state permits an evidence check.
    """
    if not _is_live_protective_plan(plan) or not _is_current_child(plan, client_id):
        return None
    command = await repository.get_active_create_command_by_client_order_id(
        client_id, plan["exchange"]
    )
    return command if command is not None and is_protective_retry_source(plan, command) else None


def is_protective_retry_source(plan: ExecutionPlanRow, command: TradeCommandRow) -> bool:
    """Match the current retryable child of a fired live Kraken protective plan.

    Args:
        plan: Parent execution plan.
        command: Active create or submit command for the child.

    Returns:
        Whether the plan and command qualify for a separate no-send evidence check.
    """
    return (
        _is_live_protective_plan(plan)
        and _is_current_child(plan, command["client_order_id"])
        and _matches_refused_child(plan, command)
    )


def _is_live_protective_plan(plan: ExecutionPlanRow) -> bool:
    """Restrict replacement to active Kraken plans backed by the wallet send fence."""
    return plan["status"] == ExecutionPlanStatusEnum.ACTIVE and _is_unfilled_protection(plan)


def _is_unfilled_protection(plan: ExecutionPlanRow) -> bool:
    """Match a live Kraken protective plan without fills, whatever its status is."""
    return (
        plan["plan_type"] in PROTECTIVE_PLAN_TYPES
        and plan["exchange"] == ExchangeEnum.KRAKEN
        and plan["mode"] == ExecutionModeEnum.LIVE
        and plan["filled_quantity"] == 0
    )


def _is_current_child(plan: ExecutionPlanRow, client_id: str) -> bool:
    """Accept only the single currently linked child, including legacy links."""
    children = plan["params"].get("child_client_order_ids")
    legacy = plan["params"].get("child_client_order_id")
    return (children == [client_id] and legacy in (None, client_id)) or (
        children in (None, []) and legacy == client_id
    )


def _is_unlinked_initial_child(plan: ExecutionPlanRow, command: TradeCommand) -> bool:
    """Match the initial protective child when the parent revision never recorded a link."""
    children = plan["params"].get("child_client_order_ids")
    legacy = plan["params"].get("child_client_order_id")
    return (
        not children
        and not legacy
        and command.supersedes_command_id is None
        and command.idempotency_key == plan_command_key(plan["public_id"], 0)
    )


def _matches_refused_child(plan: ExecutionPlanRow, command: TradeCommandRow) -> bool:
    """Recognize a durable terminal that can be reconsidered as a fired exit."""
    failure = (
        command["status"] == TradeCommandStatusEnum.FAILED
        and command["last_error"] in _PROTECTIVE_RETRY_CODES
    )
    return (failure or _expired_in_outbox(command)) and _matches_unacknowledged_child(plan, command)


def _expired_in_outbox(command: TradeCommandRow) -> bool:
    """Distinguish a local dispatch expiry from a terminal reported by Kraken."""
    return command["status"] == TradeCommandStatusEnum.EXPIRED and (
        command["last_error"] or ""
    ).startswith(_OUTBOX_EXPIRY_PREFIX)


def _matches_unacknowledged_child(plan: ExecutionPlanRow, command: TradeCommandRow) -> bool:
    """Match one complete, unacknowledged protective command to its parent."""
    expected_scope = (
        plan["public_id"],
        plan["wallet_public_id"],
        plan["shard_key"],
        plan["exchange"],
        plan["plan_type"],
        plan["mode"],
        plan["params"].get("native_instrument"),
    )
    actual_scope = (
        command.get("plan_public_id"),
        command["wallet_public_id"],
        command["shard_key"],
        command["exchange"],
        command["strategy_id"],
        command["mode"],
        command["instrument"],
    )
    return (
        actual_scope == expected_scope
        and command["reduce_only"]
        and command["side"] != plan["side"]
        and command["exchange_order_id"] is None
        and command["acked_at"] is None
        and command.get("origin", "live") == "live"
    )


async def retire_expired_protective_child(
    repository: SQLAlchemyRepository, previous: TradeCommandRow, event: VenueEventInsertRow
) -> bool:
    """Persist an expired close and its exact refusal while the send fence is held.

    The caller knows that the transport expired. An existing reservation proves
    that this command used the fenced submit path, so a missing send claim
    proves that the order never left, with or without an answer from Kraken.
    A permanent send claim and historical venue identities still win. Closing
    the reservation and failing the command in this transaction prevents an
    already queued frame from winning a later send.
    """
    wallet_id = previous["wallet_public_id"]
    plan_id = previous.get("plan_public_id")
    exchange, client_id = previous["exchange"], previous["client_order_id"]
    if not wallet_id or not plan_id or not _matches_expired_event(previous, event):
        return False
    async with repository.live_wallet_writer(wallet_id) as session:
        commands = await lock_child_create_commands(session, child_orders=[(exchange, client_id)])
        command = commands.get((exchange, client_id))
        if command is None or command.public_id != previous["public_id"]:
            return False
        plans = await lock_active_execution_plans(session, plan_public_ids=[plan_id])
        if not await _can_retire_expired_child(repository, session, command, plans.get(plan_id)):
            return False
        await _close_unplaced_reservation(LiveWalletStore(session, wallet_id), client_id)
        await _write_expired_protective_refusal(repository, session, command, event)
        await session.commit()
        return True


def _matches_expired_event(command: TradeCommandRow, event: VenueEventInsertRow) -> bool:
    """Keep the stored refusal bound to the exact executor wallet and command."""
    keys = ("wallet_public_id", "exchange", "instrument", "mode", "client_order_id", "side")
    command_scope = tuple(command.get(key) for key in keys)
    event_scope = tuple(event.get(key) for key in keys)
    return (
        command_scope == event_scope
        and event.get("event_type") == "order_interlock_blocked"
        and event.get("error") == PROTECTIVE_DISPATCH_EXPIRED
    )


async def _can_retire_expired_child(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    command: TradeCommand,
    parent: ExecutionPlan | None,
) -> bool:
    """Check the locked plan, command and historical account evidence before retirement.

    The plan's status doesn't matter here. A child that never left must end even
    after its plan was cancelled, or its reservation and guard would hold back
    every other exit of the position. Only an active plan replaces the child.
    """
    if parent is None or command.status not in _AWAITING_FIRST_SEND:
        return False
    plan = repository._plan_row_to_dict(parent)
    client_id = command.client_order_id
    if not (
        _is_unfilled_protection(plan)
        and (_is_current_child(plan, client_id) or _is_unlinked_initial_child(plan, command))
        and _matches_unacknowledged_child(plan, repository._trade_command_to_row(command))
    ):
        return False
    wallet_id = plan["wallet_public_id"]
    store = LiveWalletStore(session, wallet_id)
    if await session.get(LiveWalletReservation, (wallet_id, client_id)) is None:
        return False
    if await store.has_send_claim(client_id) or await store.has_venue_order(client_id):
        return False
    reader = SessionPlanSettlementReader(repository, session)
    return not await reader.get_order_lifecycle_events([client_id])


async def _write_expired_protective_refusal(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    command: TradeCommand,
    event: VenueEventInsertRow,
) -> None:
    """Close the command revision and persist id-less refusal evidence together."""
    now = max(event["timestamp"], command.timestamp)
    values = repository._trade_command_carry_kwargs(command)
    values.update(
        status=TradeCommandStatusEnum.FAILED,
        last_error=PROTECTIVE_DISPATCH_EXPIRED,
        attempt_count=command.attempt_count,
        dispatched_at=command.dispatched_at,
        terminal_at=now,
        session_id=event["session_id"],
        sequence_id=event["sequence_id"],
    )
    await close_and_insert_existing(
        session, TradeCommand, [TradeCommand.id == command.id], values, now
    )
    await repository.insert_venue_event_in_transaction(
        session, {**event, "command_public_id": command.public_id}
    )


async def replace_refused_protective_child(
    repository: SQLAlchemyRepository,
    previous: TradeCommandRow,
    replacement: TradeCommandInsertRow,
    admission: Callable[[AsyncSession], Awaitable[None]],
    plan_sequence: int,
) -> ExecutionPlanRow | None:
    """Atomically re-reserve a fired exit and advance its exact durable child.

    A terminal command alone is insufficient. While the wallet send fence is
    held, require an exclusive pre-venue refusal and no account evidence of a
    submit. The plan link and fresh reservation and command commit together.
    A lost comparison leaves the current child intact.
    """
    plan_id = replacement["plan_public_id"]
    assert plan_id is not None
    wallet_id = replacement["wallet_public_id"]
    async with repository.live_wallet_writer(wallet_id) as session:
        locked = await _lock_unplaced_protective_child(repository, session, plan_id, previous)
        if locked is None:
            return None
        plan = repository._plan_row_to_dict(locked)
        if plan["expires_at"] is not None and plan["expires_at"] <= replacement["created_at"]:
            return None
        await admission(session)
        await admit_live_create(session, replacement)
        session.add(TradeCommand(**replacement))
        params = dict(plan["params"])
        params.pop("child_client_order_id", None)
        params["child_client_order_ids"] = [replacement["client_order_id"]]
        values: dict[str, object] = dict(plan)
        values.update(
            params=params, session_id=replacement["session_id"], sequence_id=plan_sequence
        )
        timestamp = max(replacement["timestamp"], locked.timestamp)
        await close_and_insert_existing(
            session, ExecutionPlan, [ExecutionPlan.id == locked.id], values, timestamp
        )
        await session.commit()
        return {
            **plan,
            "params": params,
            "session_id": replacement["session_id"],
            "sequence_id": plan_sequence,
            "timestamp": timestamp,
        }


async def release_refused_protective_reservation(
    repository: SQLAlchemyRepository, plan: ExecutionPlanRow, previous: TradeCommandRow
) -> bool:
    """Clear the proven terminal reservation before the ordinary caps precheck.

    Wallet reconciliation may already have released it. The same wallet fence
    and proof guard either path. If admission fails later, the plan still owns
    the failed child and can retry when conditions permit.
    """
    wallet_id = plan["wallet_public_id"]
    async with repository.live_wallet_writer(wallet_id) as session:
        if (
            await _lock_unplaced_protective_child(repository, session, plan["public_id"], previous)
            is None
        ):
            return False
        await _close_unplaced_reservation(
            LiveWalletStore(session, wallet_id), previous["client_order_id"]
        )
        await session.commit()
        return True


async def _lock_unplaced_protective_child(
    repository: SQLAlchemyRepository, session: AsyncSession, plan_id: str, previous: TradeCommandRow
) -> ExecutionPlan | None:
    """Re-read the exact child and parent after taking their locks in order."""
    client_id = previous["client_order_id"]
    reader = SessionPlanSettlementReader(repository, session)
    command = await reader.get_active_create_command_by_client_order_id(
        client_id, previous["exchange"]
    )
    locked = (await lock_active_execution_plans(session, plan_public_ids=[plan_id])).get(plan_id)
    if command is None or command["public_id"] != previous["public_id"] or locked is None:
        return None
    plan = repository._plan_row_to_dict(locked)
    if not is_protective_retry_source(plan, command):
        return None
    store = LiveWalletStore(session, plan["wallet_public_id"])
    return locked if await _prove_unplaced_child(reader, store, command) else None


async def _prove_unplaced_child(
    reader: SessionPlanSettlementReader, store: LiveWalletStore, command: TradeCommandRow
) -> bool:
    """Require exact refusal evidence, no projected order and no permanent send fact."""
    client_id = command["client_order_id"]
    if await store.has_send_claim(client_id) or await store.has_venue_order(client_id):
        return False
    events = await reader.get_order_lifecycle_events([client_id])
    if not has_protective_retry_evidence(command, events):
        return False
    if _expired_in_outbox(command):
        return (
            await store.session.get(LiveWalletReservation, (store.wallet_id, client_id)) is not None
        )
    return True


def has_protective_retry_evidence(
    command: TradeCommandRow, events: Sequence[VenueEventRow]
) -> bool:
    """Check that the lifecycle matches a local expiry or exact pre-venue refusal.

    Args:
        command: Retryable command or retired child of a cancel-requested plan.
        events: The complete lifecycle history for that command's client order ID.

    Returns:
        True when the local terminal has no conflicting lifecycle evidence.
    """
    if _expired_in_outbox(command):
        return not events
    return bool(events) and all(
        event["event_type"] == "order_interlock_blocked"
        and event["exchange"] == command["exchange"]
        and event["instrument"] == command["instrument"]
        and event.get("wallet_public_id") == command["wallet_public_id"]
        and event["mode"] == command["mode"]
        and event["command_public_id"] in (None, command["public_id"])
        and event["exchange_order_id"] is None
        and event["error"] == command["last_error"]
        for event in events
    )


async def _close_unplaced_reservation(store: LiveWalletStore, client_id: str) -> None:
    """Release the previous reservation with the same basis as wallet reconciliation."""
    key = (store.wallet_id, client_id)
    if (
        await store.session.get(LiveWalletReservation, key) is not None
        and await store.session.get(LiveWalletReservationFact, (*key, "closed")) is None
    ):
        store.record_fact(client_id, "closed", {"basis": "never_sent"})
        await store.session.flush()
