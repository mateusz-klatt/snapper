"""Tests for execution-plan idempotency conflict classification."""

import sqlite3

import pytest
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import IntegrityError

from snapper.data.execution_plan_conflicts import idempotency_key_reused_detail
from snapper.data.execution_plan_conflicts import is_execution_plan_idempotency_conflict


class _PgError(Exception):
    """Driver error exposing only a SQLSTATE, like a bare adapter error."""

    pgcode = "23505"


class _PgNamedError(_PgError):
    """Driver error exposing SQLSTATE and the violated constraint."""

    def __init__(self, constraint_name: str) -> None:
        """Store the violated constraint name.

        Args:
            constraint_name: Constraint reported by the driver.
        """
        super().__init__("duplicate key")
        self.constraint_name = constraint_name


class _SqliteError(Exception):
    """Driver error carrying ``SQLITE_CONSTRAINT_UNIQUE``."""

    sqlite_errorcode = 2067


class _CheckError(Exception):
    """Driver error for a non-unique integrity failure."""

    pgcode = "23514"


def _integrity(orig: BaseException | None) -> IntegrityError:
    """Wrap a driver error the way SQLAlchemy does.

    Args:
        orig: Driver-level exception.

    Returns:
        Integrity error carrying ``orig``.
    """
    return IntegrityError("INSERT failed", params=None, orig=orig)


def _asyncpg_adapter_error(constraint_name: str) -> BaseException:
    """Build SQLAlchemy 2.1's asyncpg adapter error around a real asyncpg error.

    Args:
        constraint_name: Constraint reported by asyncpg.

    Returns:
        Adapter ``IntegrityError`` whose ``orig`` is the asyncpg exception.
    """
    driver = UniqueViolationError("duplicate key value violates unique constraint")
    driver.constraint_name = constraint_name
    adapter = AsyncAdapt_asyncpg_dbapi.IntegrityError("duplicate key", driver)
    assert adapter.pgcode == "23505"
    return adapter


@pytest.mark.parametrize(
    ("orig", "expected"),
    [
        (_asyncpg_adapter_error("uq_ep_idempotency_key"), True),
        (_asyncpg_adapter_error("execution_plans_pkey"), False),
        (_PgNamedError("uq_ep_idempotency_key"), True),
        (_PgNamedError("uq_other"), False),
        (_PgError('duplicate key value violates unique constraint "uq_ep_idempotency_key"'), True),
        (_PgError('duplicate key value violates unique constraint "uq_other"'), False),
        (
            _PgError('duplicate key value violates unique constraint "uq_ep_idempotency_key_v2"'),
            False,
        ),
        (
            _PgError('duplicate key value violates unique constraint "x_uq_ep_idempotency_key"'),
            False,
        ),
        (_PgError("duplicate key value violates unique constraint uq_ep_idempotency_key"), False),
        (
            _PgError(
                'duplicate key value violates unique constraint "uq_other"\n'
                'DETAIL:  Key (note)=(unique constraint "uq_ep_idempotency_key") already exists.'
            ),
            False,
        ),
        (
            _PgError(
                'duplicate key value violates unique constraint "uq_ep_idempotency_key"\n'
                "DETAIL:  Key (idempotency_key)=(k) already exists."
            ),
            True,
        ),
        (_PgError(""), False),
        (_SqliteError("UNIQUE constraint failed: execution_plans.idempotency_key"), True),
        (
            _SqliteError(
                "UNIQUE constraint failed: execution_plans.idempotency_key, "
                "execution_plans.wallet_public_id"
            ),
            False,
        ),
        (
            _SqliteError(
                "UNIQUE constraint failed: execution_plans.wallet_public_id, "
                "execution_plans.idempotency_key"
            ),
            False,
        ),
        (_SqliteError("UNIQUE constraint failed: execution_plans.public_id"), False),
        (_CheckError("uq_ep_idempotency_key"), False),
        (None, False),
    ],
)
def test_is_execution_plan_idempotency_conflict(orig: BaseException | None, expected: bool) -> None:
    """Report a conflict only for the idempotency index on either backend.

    Given: An integrity error from PostgreSQL (adapter-wrapped, named or
        message-only), SQLite, a non-unique failure or no driver error,
    When: It is classified,
    Then: Only a unique violation of ``uq_ep_idempotency_key`` is a conflict.
    """
    assert is_execution_plan_idempotency_conflict(_integrity(orig)) is expected


def test_real_sqlite_unique_violation_is_classified() -> None:
    """Classify the message the real sqlite3 driver produces.

    Given: A real SQLite partial unique index named like production,
    When: A duplicate idempotency key is inserted,
    Then: The resulting driver error is recognised as a reused key.
    """
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE execution_plans (id INTEGER, idempotency_key TEXT)")
    connection.execute(
        "CREATE UNIQUE INDEX uq_ep_idempotency_key ON execution_plans (idempotency_key) "
        "WHERE idempotency_key IS NOT NULL"
    )
    connection.execute("INSERT INTO execution_plans VALUES (1, 'key')")
    with pytest.raises(sqlite3.IntegrityError) as failure:
        connection.execute("INSERT INTO execution_plans VALUES (2, 'key')")
    connection.close()

    assert is_execution_plan_idempotency_conflict(_integrity(failure.value)) is True


def test_idempotency_key_reused_detail() -> None:
    """Expose a stable machine-readable code with the human message.

    Given: A reused idempotency key,
    When: The HTTP detail is built,
    Then: It carries ``error_code`` and the legacy message text.
    """
    assert idempotency_key_reused_detail() == {
        "error_code": "idempotency_key_reused",
        "message": "Idempotency key already used",
    }
