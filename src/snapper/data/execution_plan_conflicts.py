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

from sqlalchemy.exc import IntegrityError

from snapper.data.unique_violations import is_unique_violation_of

EXECUTION_PLAN_IDEMPOTENCY_INDEX = "uq_ep_idempotency_key"
IDEMPOTENCY_KEY_REUSED_ERROR_CODE = "idempotency_key_reused"
IDEMPOTENCY_KEY_REUSED_MESSAGE = "Idempotency key already used"

_SQLITE_IDEMPOTENCY_MESSAGE = "UNIQUE constraint failed: execution_plans.idempotency_key"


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
