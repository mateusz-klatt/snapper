"""Classify execution-plan insert failures caused by a reused idempotency key.

Clients treat HTTP 409 on order and plan creation as "this idempotency key
already produced a plan". That answer is only true when the violated
constraint is the partial unique index ``uq_ep_idempotency_key``; any other
unique, check, foreign-key or driver failure must surface as a server error so
a client never assumes an order exists when it does not.

Detection is delegated to :func:`snapper.data.unique_violations.is_unique_violation_of`.
SQLite names the violated columns, not the index, so the message must be
exactly ``UNIQUE constraint failed: execution_plans.idempotency_key``; a
composite index that merely includes the column never matches.
"""

from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from snapper.data.models import ExecutionPlan
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.unique_violations import is_unique_violation_of

EXECUTION_PLAN_IDEMPOTENCY_INDEX = "uq_ep_idempotency_key"
IDEMPOTENCY_KEY_REUSED_ERROR_CODE = "idempotency_key_reused"
IDEMPOTENCY_KEY_REUSED_MESSAGE = "Idempotency key already used"

_SQLITE_IDEMPOTENCY_MESSAGE = "UNIQUE constraint failed: execution_plans.idempotency_key"

REQUEST_DIGEST_PARAM = "request_digest"
"""Plan params key under which a manual order stores the digest of its request."""

_ORDER_COMMAND_TYPES: tuple[str, ...] = ("create", "submit", "replace")


@dataclass(frozen=True, slots=True)
class StoredKeyPlan:
    """What the current plan of an idempotency key and its first order command record.

    Attributes:
        plan_public_id: Public ID of the plan that holds the key.
        created_by_user_id: User who created the plan, if recorded.
        status: Current plan status.
        last_error: Current plan error text, if any. Server-side only.
        request_digest: Digest of the request that created the plan, when the
            creating surface stored one.
        command_public_id: Public ID of the plan's first order command, or
            ``None`` when no order command exists for the plan.
        command_status: Current status of that command.
    """

    plan_public_id: str
    created_by_user_id: str | None
    status: str
    last_error: str | None
    request_digest: str | None
    command_public_id: str | None
    command_status: str | None


def is_execution_plan_idempotency_conflict(exc: IntegrityError) -> bool:
    """Return whether an insert failed only because its idempotency key exists.

    Args:
        exc: Integrity error raised by ``Repository.insert_execution_plan``.

    Returns:
        ``True`` only for a unique violation of ``uq_ep_idempotency_key``.
    """
    return is_unique_violation_of(
        exc,
        index_name=EXECUTION_PLAN_IDEMPOTENCY_INDEX,
        sqlite_message=_SQLITE_IDEMPOTENCY_MESSAGE,
    )


def idempotency_key_reused_detail() -> dict[str, str]:
    """Build the public HTTP 409 detail for a reused idempotency key.

    Returns:
        Detail object with a stable ``error_code`` and a human message.
    """
    return {
        "error_code": IDEMPOTENCY_KEY_REUSED_ERROR_CODE,
        "message": IDEMPOTENCY_KEY_REUSED_MESSAGE,
    }


async def execution_plan_idempotency_key_exists(
    repo: Repository,
    idempotency_key: str | None,
) -> bool:
    """Return whether a current execution plan already uses ``idempotency_key``.

    Matches the partial unique index ``uq_ep_idempotency_key`` scope so a
    submission rejected by local trader refusal still reports HTTP 409
    ``idempotency_key_reused`` when a retry already persisted a plan.
    Database errors propagate so admission never claims no plan was stored
    without checking.

    Args:
        repo: Active repository providing a database session.
        idempotency_key: Caller-supplied idempotency key, if any.

    Returns:
        ``True`` if a current ``ExecutionPlan`` row carries ``idempotency_key``.
    """
    if not idempotency_key:
        return False
    async with repo.session() as session:
        existing_id = await session.scalar(
            select(ExecutionPlan.id)
            .where(
                ExecutionPlan.idempotency_key == idempotency_key,
                where_current_revision(ExecutionPlan.known_to),
            )
            .limit(1)
        )
    return existing_id is not None


async def load_stored_key_plan(repo: Repository, idempotency_key: str) -> StoredKeyPlan | None:
    """Read the current plan that holds ``idempotency_key`` and its first order command.

    Uses the scope of ``uq_ep_idempotency_key``: the current revision of a plan
    with this key, whatever its status, because keys are never released. The
    command is the earliest current order command (``create``, ``submit`` or
    ``replace``) that names the plan. Database errors propagate, so a caller
    never mistakes a failed read for "nothing was stored".

    Args:
        repo: Active repository providing a database session.
        idempotency_key: Caller-supplied idempotency key.

    Returns:
        The stored plan and command facts, or ``None`` when no current plan
        carries the key.
    """
    async with repo.session() as session:
        plan = (
            await session.execute(
                select(
                    ExecutionPlan.public_id,
                    ExecutionPlan.created_by_user_id,
                    ExecutionPlan.status,
                    ExecutionPlan.last_error,
                    ExecutionPlan.params,
                )
                .where(
                    ExecutionPlan.idempotency_key == idempotency_key,
                    where_current_revision(ExecutionPlan.known_to),
                )
                .limit(1)
            )
        ).first()
        if plan is None:
            return None
        command = (
            await session.execute(
                select(TradeCommand.public_id, TradeCommand.status)
                .where(
                    TradeCommand.plan_public_id == plan.public_id,
                    TradeCommand.command_type.in_(_ORDER_COMMAND_TYPES),
                    where_current_revision(TradeCommand.known_to),
                )
                .order_by(TradeCommand.created_at, TradeCommand.id)
                .limit(1)
            )
        ).first()
    digest = plan.params.get(REQUEST_DIGEST_PARAM)
    return StoredKeyPlan(
        plan_public_id=plan.public_id,
        created_by_user_id=plan.created_by_user_id,
        status=plan.status,
        last_error=plan.last_error,
        request_digest=digest if isinstance(digest, str) else None,
        command_public_id=None if command is None else command.public_id,
        command_status=None if command is None else command.status,
    )
