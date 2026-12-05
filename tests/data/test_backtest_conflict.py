"""Tests for is_single_running_conflict — dialect-aware unique-violation detection."""

from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import IntegrityError

from snapper.data.backtest_conflict import SINGLE_RUNNING_INDEX
from snapper.data.backtest_conflict import is_single_running_conflict

ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"


class _PsycopgDiag:
    """Stub mimicking psycopg ``Diagnostic`` shape (constraint_name attr)."""

    def __init__(self, constraint_name: str | None) -> None:
        """Store the reported constraint name.

        Args:
            constraint_name: Constraint reported by the driver.
        """
        self.constraint_name = constraint_name


class _PsycopgUniqueViolationError(Exception):
    """Stub mimicking a psycopg unique violation: ``sqlstate`` plus ``diag``."""

    sqlstate = "23505"

    def __init__(self, *, constraint_name: str | None) -> None:
        """Attach diagnostics.

        Args:
            constraint_name: Constraint reported through ``diag``.
        """
        super().__init__("psycopg unique violation")
        self.diag = _PsycopgDiag(constraint_name)


class _NonUniqueSqlstateError(Exception):
    """Driver error naming the index but carrying a non-23505 SQLSTATE."""

    sqlstate = "99999"
    constraint_name = SINGLE_RUNNING_INDEX


class _SqliteUniqueError(Exception):
    """Driver error carrying ``SQLITE_CONSTRAINT_UNIQUE``."""

    sqlite_errorcode = 2067


def _asyncpg_adapter_error(constraint_name: str) -> BaseException:
    """Build SQLAlchemy 2.1's asyncpg adapter error around a real asyncpg error.

    Args:
        constraint_name: Constraint reported by asyncpg.

    Returns:
        Adapter ``IntegrityError`` whose ``orig`` carries the constraint name.
    """
    driver = UniqueViolationError("duplicate key value violates unique constraint")
    driver.constraint_name = constraint_name
    adapter = AsyncAdapt_asyncpg_dbapi.IntegrityError("duplicate key", driver)
    assert getattr(adapter, "constraint_name", None) is None
    return adapter


def _wrap(orig: BaseException) -> IntegrityError:
    """Wrap an underlying driver exception in SA's IntegrityError."""
    return IntegrityError("stmt", {}, orig)


class TestExceptionShapes:
    """Direct shape detection — does not need a real DB."""

    def test_asyncpg_adapter_error_returns_true(self) -> None:
        """The SQLAlchemy 2.1 asyncpg adapter error is detected via ``orig.orig``.

        This is the shape PostgreSQL produces in production; the adapter
        itself carries no ``constraint_name``.
        """
        assert is_single_running_conflict(_wrap(_asyncpg_adapter_error(SINGLE_RUNNING_INDEX)))

    def test_asyncpg_adapter_other_constraint_returns_false(self) -> None:
        """Different constraint name behind the adapter → not our conflict."""
        assert not is_single_running_conflict(_wrap(_asyncpg_adapter_error("some_other_unique")))

    def test_non_unique_sqlstate_returns_false(self) -> None:
        """The index name alone is not enough without SQLSTATE 23505."""
        assert not is_single_running_conflict(_wrap(_NonUniqueSqlstateError("check failed")))

    def test_psycopg_diag_constraint_match_returns_true(self) -> None:
        """Psycopg path (sqlstate + diag.constraint_name) is honoured."""
        exc = _wrap(_PsycopgUniqueViolationError(constraint_name=SINGLE_RUNNING_INDEX))
        assert is_single_running_conflict(exc)

    def test_psycopg_diag_other_constraint_returns_false(self) -> None:
        """Psycopg with a different constraint name → not our conflict."""
        exc = _wrap(_PsycopgUniqueViolationError(constraint_name="other_unique"))
        assert not is_single_running_conflict(exc)

    def test_sqlite_message_match_returns_true(self) -> None:
        """SQLite 2067 with exactly 'UNIQUE constraint failed: backtest_runs.status'."""
        exc = _wrap(_SqliteUniqueError("UNIQUE constraint failed: backtest_runs.status"))
        assert is_single_running_conflict(exc)

    def test_sqlite_message_without_errorcode_returns_false(self) -> None:
        """The SQLite text alone, without code 2067, is not trusted."""
        sqlite_exc = sa.exc.SQLAlchemyError("UNIQUE constraint failed: backtest_runs.status")
        assert not is_single_running_conflict(_wrap(sqlite_exc))

    def test_sqlite_message_for_other_table_returns_false(self) -> None:
        """SQLite message referring to a different column is not our conflict."""
        exc = _wrap(_SqliteUniqueError("UNIQUE constraint failed: orders.client_order_id"))
        assert not is_single_running_conflict(exc)

    def test_orig_none_returns_false(self) -> None:
        """No underlying driver exception → not our conflict."""
        exc = IntegrityError("stmt", {}, Exception("opaque"))
        exc.orig = None
        assert not is_single_running_conflict(exc)


def _insert_running_row(engine: sa.Engine, public_id: str) -> None:
    """Insert a backtest_runs row with status=running at known_to=MAX."""
    with engine.begin() as conn:
        conn.execute(
            sa.text(
                "INSERT INTO backtest_runs (public_id, session_id, sequence_id, "
                "timestamp, known_to, wallet_public_id, strategy_name, "
                "strategy_params, instrument_public_id, exchange, mode, timeframe, "
                "start_date, end_date, initial_cash, status, execution_mode, "
                "fill_model, slippage_bps, commission_bps) VALUES (:public_id, "
                "'sess', 1, '2026-01-01 00:00:00.000000', '9999-12-31 23:59:59.000000', "
                "'wallet', 'sma_cross', '{}', 'instr', 'kraken', 'paper', '1h', "
                "'2026-01-01 00:00:00.000000', '2026-01-01 00:00:00.000000', "
                "10000.0, 'running', 'direct_db', 'market', 0.0, 0.0)"
            ),
            {"public_id": public_id},
        )


@pytest.fixture
def migrated_db(migrated_db_path: Path) -> Iterator[sa.Engine]:
    """SQLite database upgraded through migration 0004 inclusive.

    The schema comes from the worker's session-scoped Alembic template,
    copied privately for this test.
    """
    engine = sa.create_engine(f"sqlite:///{migrated_db_path}", future=True)
    try:
        yield engine
    finally:
        engine.dispose()


class TestRealSqliteIntegrityError:
    """End-to-end: a real IntegrityError from migration 0004 is detected."""

    def test_real_sqlite_partial_index_violation_detected(self, migrated_db: sa.Engine) -> None:
        """Two running rows in real SQLite trigger detected conflict."""
        _insert_running_row(migrated_db, public_id="run-a")
        with pytest.raises(IntegrityError) as conflict:
            _insert_running_row(migrated_db, public_id="run-b")
        assert is_single_running_conflict(conflict.value)
