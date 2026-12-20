"""Recognize a database that cannot be reached, apart from any other failure."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

_OUTAGE_SQLSTATES: Final = frozenset({"53300", "57P01", "57P02", "57P03"})
"""Too many connections, administrator shutdown, crash shutdown and still starting."""

_CONNECTION_SQLSTATE_CLASS: Final = "08"
"""SQLSTATE class of every connection exception."""


class DatabaseUnavailableError(RuntimeError):
    """The database could not be reached, so the work was not attempted or not confirmed."""


def _cause_chain(error: BaseException | None) -> Iterator[BaseException]:
    """Yield an exception and its explicit causes.

    Implicit context is left out on purpose. A refusal raised while an outage
    was being handled is still a refusal.

    Args:
        error: Exception to walk, if any.

    Yields:
        The exception, then each ``raise ... from`` cause once.
    """
    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        yield error
        error = error.__cause__


def _reports_outage(error: BaseException) -> bool:
    """Return whether one exception says that the database was unreachable.

    The asyncpg driver raises connection failures unwrapped: a refused
    connection is a plain ``OSError``, and a server that is still starting is
    a driver error which carries only its SQLSTATE.

    Args:
        error: One exception of a cause chain.

    Returns:
        Whether the exception describes a lost or refused connection.
    """
    if isinstance(error, OSError | PoolTimeoutError):
        return True
    if isinstance(error, DBAPIError) and error.connection_invalidated:
        return True
    source = error.orig if isinstance(error, DBAPIError) else error
    sqlstate = getattr(source, "sqlstate", None)
    return isinstance(sqlstate, str) and (
        sqlstate in _OUTAGE_SQLSTATES or sqlstate.startswith(_CONNECTION_SQLSTATE_CLASS)
    )


@contextmanager
def database_outage_boundary() -> Iterator[None]:
    """Name a database outage raised by the enclosed database work.

    Enclose only code whose network access is the database. The refused
    connection of a venue looks exactly the same.

    Yields:
        Control to the enclosed database work.

    Raises:
        DatabaseUnavailableError: The database could not be reached.
        Exception: Any other failure, unchanged.
    """
    try:
        yield
    except DatabaseUnavailableError:
        raise
    except Exception as error:
        if any(_reports_outage(cause) for cause in _cause_chain(error)):
            raise DatabaseUnavailableError(
                f"database unavailable: {type(error).__name__}"
            ) from error
        raise


def is_database_outage(error: BaseException | None) -> bool:
    """Return whether a failure was already named a database outage.

    Args:
        error: Failure to classify, if any.

    Returns:
        Whether the failure or one of its causes is the named outage.
    """
    return any(isinstance(cause, DatabaseUnavailableError) for cause in _cause_chain(error))
