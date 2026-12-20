"""Classification of an unreachable database."""

import pytest
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.database_outage import database_outage_boundary
from snapper.data.database_outage import is_database_outage


class _DriverError(Exception):
    """Driver failure that carries only its SQLSTATE."""

    def __init__(self, sqlstate: str | None) -> None:
        """Store the SQLSTATE.

        Args:
            sqlstate: Code reported by the server, if any.
        """
        super().__init__("driver")
        self.sqlstate = sqlstate


def _caused_by(cause: Exception) -> RuntimeError:
    """Return a store error raised from another failure."""
    error = RuntimeError("store")
    error.__cause__ = cause
    return error


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError("refused"),
        TimeoutError("connect"),
        PoolTimeoutError("pool"),
        _DriverError("57P03"),
        _DriverError("08006"),
        OperationalError("select 1", {}, _DriverError("57P01")),
        OperationalError("select 1", {}, Exception("closed"), connection_invalidated=True),
        _caused_by(ConnectionResetError("reset")),
    ],
)
def test_boundary_names_an_unreachable_database(error: Exception) -> None:
    """A lost, refused or starting database is named, also behind a wrapper.

    Given: A failure the driver raises while the database is unreachable.
    When: It leaves the boundary.
    Then: It is named an outage and keeps the original as its cause.
    """
    with pytest.raises(DatabaseUnavailableError) as raised, database_outage_boundary():
        raise error
    assert raised.value.__cause__ is error
    assert is_database_outage(_caused_by(raised.value)) is True


@pytest.mark.parametrize(
    "error",
    [
        ValueError("scope refused"),
        _DriverError("23505"),
        _DriverError(None),
        IntegrityError("insert", {}, _DriverError("23505")),
        OperationalError("select 1", {}, _DriverError("55P03")),
    ],
)
def test_boundary_leaves_every_other_failure_unchanged(error: Exception) -> None:
    """A refusal or a statement error is not an outage.

    Given: A failure reported by a reachable database or by the caller.
    When: It leaves the boundary.
    Then: The same exception is raised and is not an outage.
    """
    with pytest.raises(type(error)) as raised, database_outage_boundary():
        raise error
    assert raised.value is error
    assert is_database_outage(error) is False


def test_a_refusal_raised_while_handling_an_outage_stays_a_refusal() -> None:
    """Implicit context does not turn a refusal into an outage.

    Given: A refusal raised inside the handler of a lost connection.
    When: It leaves the boundary.
    Then: The refusal is raised unchanged.
    """
    refusal = ValueError("scope refused")
    refusal.__context__ = ConnectionRefusedError("refused")
    with pytest.raises(ValueError, match="scope refused") as raised, database_outage_boundary():
        raise refusal
    assert raised.value is refusal
    assert isinstance(refusal.__context__, ConnectionRefusedError)


def test_a_named_outage_passes_an_outer_boundary_and_a_cycle_ends() -> None:
    """Nested boundaries keep one name, and a cyclic cause chain terminates.

    Given: An outage already named by an inner boundary, and a cyclic chain.
    When: The outer boundary and the classifier see them.
    Then: The same outage is raised, and the cycle is not an outage.
    """
    named = DatabaseUnavailableError("inner")
    with pytest.raises(DatabaseUnavailableError) as raised, database_outage_boundary():
        raise named
    assert raised.value is named
    first, second = RuntimeError("first"), RuntimeError("second")
    first.__cause__, second.__cause__ = second, first
    assert is_database_outage(first) is False
    assert is_database_outage(None) is False
