"""Tests for the shared unique-index violation classifier."""

import pytest
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import IntegrityError

from snapper.data.unique_violations import is_unique_violation_of

_INDEX = "uq_widget_code"
_SQLITE_MESSAGE = "UNIQUE constraint failed: widgets.code"


class _PgError(Exception):
    """Driver error exposing only SQLSTATE ``23505``."""

    pgcode = "23505"


class _Diag:
    """psycopg-style diagnostics with a configurable constraint name."""

    def __init__(self, constraint_name: str | None) -> None:
        """Store the reported constraint name.

        Args:
            constraint_name: Constraint reported by the driver, if any.
        """
        self.constraint_name = constraint_name


class _PsycopgError(_PgError):
    """psycopg-style error reporting the constraint through ``diag``."""

    def __init__(self, constraint_name: str | None, message: str = "duplicate key") -> None:
        """Attach diagnostics.

        Args:
            constraint_name: Constraint reported through ``diag``.
            message: Primary driver message.
        """
        super().__init__(message)
        self.diag = _Diag(constraint_name)


class _Psycopg3Error(Exception):
    """psycopg 3-style error exposing ``sqlstate`` (no ``pgcode``) and ``diag``."""

    sqlstate = "23505"

    def __init__(self, constraint_name: str) -> None:
        """Attach diagnostics.

        Args:
            constraint_name: Constraint reported through ``diag``.
        """
        super().__init__("duplicate key")
        self.diag = _Diag(constraint_name)


class _CheckViolationError(Exception):
    """Non-unique error whose ``sqlstate`` differs from 23505."""

    sqlstate = "23514"
    constraint_name = _INDEX


class _SqliteError(Exception):
    """Driver error carrying ``SQLITE_CONSTRAINT_UNIQUE``."""

    sqlite_errorcode = 2067


def _adapter_error(constraint_name: str) -> BaseException:
    """Wrap a real asyncpg unique violation in SQLAlchemy 2.1's adapter error.

    Args:
        constraint_name: Constraint reported by asyncpg.

    Returns:
        Adapter error whose ``orig`` carries the constraint name.
    """
    driver = UniqueViolationError("duplicate key value violates unique constraint")
    driver.constraint_name = constraint_name
    return AsyncAdapt_asyncpg_dbapi.IntegrityError("duplicate key", driver)


def _native_asyncpg_error(constraint_name: str) -> BaseException:
    """Return a bare asyncpg unique violation, as an unwrapped ``orig``.

    Args:
        constraint_name: Constraint reported by asyncpg.

    Returns:
        asyncpg error carrying ``sqlstate`` and ``constraint_name``.
    """
    driver = UniqueViolationError("duplicate key value violates unique constraint")
    driver.constraint_name = constraint_name
    error: BaseException = driver
    return error


@pytest.mark.parametrize(
    ("orig", "expected"),
    [
        (_adapter_error(_INDEX), True),
        (_adapter_error("uq_other"), False),
        (_PsycopgError(_INDEX), True),
        (_PsycopgError("uq_other"), False),
        (_PsycopgError("", f'duplicate key value violates unique constraint "{_INDEX}"'), True),
        (_PsycopgError(None, 'duplicate key value violates unique constraint "uq_other"'), False),
        (_PgError(f'duplicate key value violates unique constraint "{_INDEX}"'), True),
        (_PgError(f'duplicate key value violates unique constraint "{_INDEX}_v2"'), False),
        (
            _PgError(
                'duplicate key value violates unique constraint "uq_other"\n'
                f'DETAIL:  Key (note)=(unique constraint "{_INDEX}") already exists.'
            ),
            False,
        ),
        (_PgError(""), False),
        (_Psycopg3Error(_INDEX), True),
        (_Psycopg3Error("uq_other"), False),
        (_native_asyncpg_error(_INDEX), True),
        (_native_asyncpg_error("uq_other"), False),
        (_CheckViolationError("check"), False),
        (_SqliteError(_SQLITE_MESSAGE), True),
        (_SqliteError(f"{_SQLITE_MESSAGE}, widgets.owner"), False),
        (Exception(f'duplicate key value violates unique constraint "{_INDEX}"'), False),
        (None, False),
    ],
)
def test_is_unique_violation_of(orig: BaseException | None, expected: bool) -> None:
    """Match only the named index on PostgreSQL and the exact message on SQLite.

    Given: driver errors from the asyncpg adapter, bare asyncpg, psycopg 2
        (``pgcode``), psycopg 3 (``sqlstate`` only), a message-only
        PostgreSQL error, SQLite, an error without codes, or none,
    When: they are classified against one index,
    Then: only a unique violation of that exact index matches.
    """
    exc = IntegrityError("stmt", params=None, orig=orig)
    assert (
        is_unique_violation_of(exc, index_name=_INDEX, sqlite_message=_SQLITE_MESSAGE) is expected
    )
