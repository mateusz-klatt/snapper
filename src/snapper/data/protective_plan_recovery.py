"""Activate a protective plan and link its committed close in one revision."""

from collections.abc import Callable
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime

from sqlalchemy import select

from snapper.core.types import ExecutionPlanStatusEnum
from snapper.data.models import ExecutionPlan
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert_existing
from snapper.data.repository import where_open_version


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
