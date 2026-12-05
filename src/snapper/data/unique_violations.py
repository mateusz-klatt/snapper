"""Identify which unique index an ``IntegrityError`` violated.

Callers that turn a unique violation into a domain answer (an HTTP 409, an
idempotency replay, a mismatch error) must be sure the violated index is the
one they expect. Any other unique, check, foreign-key or driver failure has to
surface unchanged, or a client may believe a row exists when it does not.

Detection is structured and driver-specific:

- PostgreSQL: SQLSTATE ``23505`` is required, read from ``sqlstate``
  (asyncpg, psycopg 3, SQLAlchemy's adapter) or ``pgcode`` (psycopg 2,
  SQLAlchemy's adapter). SQLAlchemy 2.1 wraps the asyncpg
  exception in an adapter ``Error`` exposed as ``IntegrityError.orig``. The
  adapter carries ``pgcode`` but not the constraint; the asyncpg exception
  carrying ``constraint_name`` is the adapter's own ``orig``. Both layers are
  inspected, as is psycopg's ``diag.constraint_name``. When no layer reports a
  constraint name, the fallback reads only the primary message line (never
  DETAIL or HINT) and requires it to end with the exact quoted identifier, so
  a longer constraint name, or a value that merely mentions the index, never
  matches.
- SQLite: extended result code ``2067`` (``SQLITE_CONSTRAINT_UNIQUE``) is
  required. SQLite names the violated columns, not the index, so the whole
  message must equal the caller-supplied text exactly. An index over a
  different column set lists different columns and never matches.
"""

from sqlalchemy.exc import IntegrityError

PG_UNIQUE_VIOLATION_SQLSTATE = "23505"
SQLITE_CONSTRAINT_UNIQUE_EXTCODE = 2067


def _sqlstate(orig: BaseException) -> str | None:
    """Return the SQLSTATE a driver error reports, if any.

    Args:
        orig: ``IntegrityError.orig`` raised by the database layer.

    Returns:
        ``sqlstate`` when it is a string, else ``pgcode`` when it is a
        string, else ``None``.
    """
    for attribute in ("sqlstate", "pgcode"):
        value = getattr(orig, attribute, None)
        if isinstance(value, str):
            return value
    return None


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


def _layer_constraint_name(layer: BaseException) -> str | None:
    """Return the constraint name one driver layer reports, if any.

    Args:
        layer: One driver exception layer.

    Returns:
        ``constraint_name`` (asyncpg) or ``diag.constraint_name``
        (psycopg) when it is a non-empty string, otherwise ``None``.
    """
    name = getattr(layer, "constraint_name", None)
    if isinstance(name, str) and name:
        return name
    diag_name = getattr(getattr(layer, "diag", None), "constraint_name", None)
    if isinstance(diag_name, str) and diag_name:
        return diag_name
    return None


def _postgres_constraint_name(orig: BaseException) -> str | None:
    """Return the violated constraint reported by any driver layer.

    Args:
        orig: ``IntegrityError.orig`` raised by the database layer.

    Returns:
        The first constraint name found across the layers, or ``None``.
    """
    for layer in _driver_layers(orig):
        name = _layer_constraint_name(layer)
        if name is not None:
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


def is_unique_violation_of(exc: IntegrityError, *, index_name: str, sqlite_message: str) -> bool:
    """Return whether ``exc`` is a unique violation of one specific index.

    Args:
        exc: Integrity error raised by the database layer.
        index_name: PostgreSQL name of the unique index or constraint.
        sqlite_message: Exact SQLite message for a violation of that index,
            for example ``UNIQUE constraint failed: table.col``.

    Returns:
        ``True`` only for a unique violation of ``index_name`` on
        PostgreSQL, or a ``2067`` error whose message equals
        ``sqlite_message`` on SQLite.
    """
    orig = exc.orig
    if orig is None:
        return False
    if _sqlstate(orig) == PG_UNIQUE_VIOLATION_SQLSTATE:
        name = _postgres_constraint_name(orig)
        if name is not None:
            return name == index_name
        return _primary_message_line(orig).endswith(f'unique constraint "{index_name}"')
    if getattr(orig, "sqlite_errorcode", None) == SQLITE_CONSTRAINT_UNIQUE_EXTCODE:
        return str(orig).strip() == sqlite_message
    return False
