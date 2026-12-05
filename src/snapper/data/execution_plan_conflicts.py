"""Classify execution-plan insert failures caused by a reused idempotency key.

Clients treat HTTP 409 on order and plan creation as "this idempotency key
already produced a plan". That answer is only true when the violated
constraint is the partial unique index ``uq_ep_idempotency_key``; any other
unique, check, foreign-key or driver failure must surface as a server error so
a client never assumes an order exists when it does not.

Detection is structured and driver-specific:

- PostgreSQL (asyncpg behind SQLAlchemy's async adapter): SQLSTATE ``23505``
  plus the violated ``constraint_name``. SQLAlchemy 2.1 wraps the asyncpg
  exception in an adapter ``Error`` exposed as ``IntegrityError.orig``; the
  asyncpg exception carrying ``constraint_name`` is that adapter's ``orig``.
  When no driver layer reports a constraint name, the fallback reads only the
  primary message line (never DETAIL or HINT) and requires it to end with
  ``unique constraint "uq_ep_idempotency_key"``, so a longer constraint name
  or a value that merely mentions the index never matches.
- SQLite (aiosqlite): extended result code ``2067``
  (``SQLITE_CONSTRAINT_UNIQUE``). SQLite names the violated columns, not the
  index, so the whole message must be exactly
  ``UNIQUE constraint failed: execution_plans.idempotency_key``; a composite
  index that merely includes the column lists more columns and never matches.
"""

from sqlalchemy.exc import IntegrityError

EXECUTION_PLAN_IDEMPOTENCY_INDEX = "uq_ep_idempotency_key"
IDEMPOTENCY_KEY_REUSED_ERROR_CODE = "idempotency_key_reused"
IDEMPOTENCY_KEY_REUSED_MESSAGE = "Idempotency key already used"

_PG_UNIQUE_VIOLATION_SQLSTATE = "23505"
_SQLITE_CONSTRAINT_UNIQUE_EXTCODE = 2067
_PG_IDEMPOTENCY_MESSAGE_SUFFIX = f'unique constraint "{EXECUTION_PLAN_IDEMPOTENCY_INDEX}"'
_SQLITE_IDEMPOTENCY_MESSAGE = "UNIQUE constraint failed: execution_plans.idempotency_key"


def _driver_layers(orig: BaseException) -> list[BaseException]:
    """Return the driver exception and the exception it wraps, if any.

    Args:
        orig: ``IntegrityError.orig`` raised by the database layer.

    Returns:
        ``orig`` followed by its wrapped driver exception when present.
    """
    layers = [orig]
    inner = getattr(orig, "orig", None)
    if isinstance(inner, BaseException):
        layers.append(inner)
    return layers


def _postgres_constraint_name(orig: BaseException) -> str | None:
    """Return the violated constraint reported by any driver layer.

    Args:
        orig: ``IntegrityError.orig`` raised by the database layer.

    Returns:
        The first non-empty ``constraint_name``, or ``None``.
    """
    for layer in _driver_layers(orig):
        name = getattr(layer, "constraint_name", None)
        if isinstance(name, str) and name:
            return name
    return None


def _primary_message_line(orig: BaseException) -> str:
    """Return the first line of a driver message, without DETAIL or HINT.

    Args:
        orig: ``IntegrityError.orig`` raised by the database layer.

    Returns:
        The stripped primary message line, or an empty string.
    """
    lines = str(orig).splitlines()
    return lines[0].strip() if lines else ""


def is_execution_plan_idempotency_conflict(exc: IntegrityError) -> bool:
    """Return whether an insert failed only because its idempotency key exists.

    Args:
        exc: Integrity error raised by ``Repository.insert_execution_plan``.

    Returns:
        ``True`` only for a unique violation of ``uq_ep_idempotency_key``.
    """
    orig = exc.orig
    if orig is None:
        return False
    if getattr(orig, "pgcode", None) == _PG_UNIQUE_VIOLATION_SQLSTATE:
        name = _postgres_constraint_name(orig)
        if name is not None:
            return name == EXECUTION_PLAN_IDEMPOTENCY_INDEX
        return _primary_message_line(orig).endswith(_PG_IDEMPOTENCY_MESSAGE_SUFFIX)
    if getattr(orig, "sqlite_errorcode", None) == _SQLITE_CONSTRAINT_UNIQUE_EXTCODE:
        return str(orig).strip() == _SQLITE_IDEMPOTENCY_MESSAGE
    return False


def idempotency_key_reused_detail() -> dict[str, str]:
    """Build the public HTTP 409 detail for a reused idempotency key.

    Returns:
        Detail object with a stable ``error_code`` and a human message.
    """
    return {
        "error_code": IDEMPOTENCY_KEY_REUSED_ERROR_CODE,
        "message": IDEMPOTENCY_KEY_REUSED_MESSAGE,
    }
