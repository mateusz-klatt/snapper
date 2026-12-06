"""Tests for the shared historical candle lock-timeout retry helper."""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock

import pytest
from asyncpg.exceptions import LockNotAvailableError
from asyncpg.exceptions import QueryCanceledError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import DBAPIError

import snapper.application.updaters.historical.candle_write_retry as candle_write_retry_module
from snapper.application.updaters.historical.candle_write_retry import is_retryable_lock_timeout
from snapper.application.updaters.historical.candle_write_retry import jittered_delay
from snapper.application.updaters.historical.candle_write_retry import (
    upsert_candles_with_lock_retry,
)
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleUpsertRow


def _row() -> CandleUpsertRow:
    """Build a candle upsert row with the caller-supplied keys.

    Returns:
        Candle row without the repository-generated ``public_id`` and ``known_to``.
    """
    open_at = datetime(2024, 1, 1, tzinfo=UTC)
    return CandleUpsertRow(
        instrument_public_id="inst-btc",
        open_at=open_at,
        timestamp=open_at,
        timeframe="5m",
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1.0,
        vwap=None,
        trades=None,
        source="polygon",
        complete=True,
        price_basis=None,
        session_id="session-1",
        sequence_id=1,
    )


def _adapter_error(driver_error: Exception) -> Exception:
    """Wrap an asyncpg error in SQLAlchemy 2.1's asyncpg adapter error.

    Production writes reach the classifier through this adapter, which copies
    the driver's ``sqlstate``; the raw asyncpg error is only its ``orig``.

    Args:
        driver_error: asyncpg exception raised by the server.

    Returns:
        The adapter ``OperationalError`` carrying ``driver_error``.
    """
    adapter: Exception = AsyncAdapt_asyncpg_dbapi.OperationalError(str(driver_error), driver_error)
    return adapter


@pytest.fixture(autouse=True)
def _no_jitter(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the jitter source to its midpoint so backoffs equal their nominal delay."""
    monkeypatch.setattr(candle_write_retry_module, "random", lambda: 0.5)


@pytest.mark.parametrize(
    ("driver_error", "invalidated", "expected"),
    [
        (LockNotAvailableError("locked"), False, True),
        (LockNotAvailableError("connection lost"), True, False),
        (QueryCanceledError("statement timed out"), False, False),
        (RuntimeError("no SQLSTATE"), False, False),
        (_adapter_error(LockNotAvailableError("locked")), False, True),
        (_adapter_error(LockNotAvailableError("connection lost")), True, False),
        (_adapter_error(QueryCanceledError("statement timed out")), False, False),
    ],
)
def test_is_retryable_lock_timeout_requires_55p03_on_valid_connection(
    driver_error: Exception, invalidated: bool, expected: bool
) -> None:
    """Classify only an intact ``55P03`` lock timeout as retryable.

    Given: A wrapped driver error with a given SQLSTATE and connection state,
    When: The classifier inspects it,
    Then: Only an intact lock timeout qualifies.
    """
    error = DBAPIError(None, None, driver_error, connection_invalidated=invalidated)

    assert is_retryable_lock_timeout(error) is expected


@pytest.mark.asyncio
async def test_retry_succeeds_with_fresh_row_copies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry a lock timeout once and resubmit untouched row copies.

    Given: The first attempt mutates its rows and fails with ``55P03``,
    When: The helper writes the batch,
    Then: The second attempt gets pristine copies and its count is returned.
    """
    attempts: list[list[CandleUpsertRow]] = []

    async def upsert(rows: list[CandleUpsertRow]) -> int:
        attempts.append([row.copy() for row in rows])
        if len(attempts) == 1:
            rows[0]["public_id"] = "rolled-back"
            raise DBAPIError(None, None, LockNotAvailableError("busy"))
        return len(rows)

    repository = AsyncMock(spec=Repository)
    repository.upsert_candles.side_effect = upsert
    backoff = AsyncMock()
    monkeypatch.setattr(candle_write_retry_module, "sleep", backoff)
    batch = [_row()]

    written = await upsert_candles_with_lock_retry(cast(Repository, repository), batch)

    assert written == 1
    assert attempts[0] == attempts[1]
    assert "public_id" not in batch[0]
    backoff.assert_awaited_once_with(0.25)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("draw", "expected_sleeps"),
    [
        (0.0, (0.125, 0.25, 0.5)),
        (0.999, (0.25 * 1.499, 0.5 * 1.499, 1.0 * 1.499)),
    ],
)
async def test_retry_loop_sleeps_the_jittered_delay(
    monkeypatch: pytest.MonkeyPatch, draw: float, expected_sleeps: tuple[float, ...]
) -> None:
    """Sleep the jittered delay at each retry, not the nominal one.

    Given: A write that hits a lock timeout on every attempt, and the jitter
        source pinned at its lowest or near its highest draw,
    When: The helper exhausts its retries,
    Then: Each sleep is the nominal delay times 0.5 or almost 1.5, and the
        attempt budget is unchanged, so a revert to ``sleep(delay)`` fails.
    """
    monkeypatch.setattr(candle_write_retry_module, "random", lambda: draw)
    repository = AsyncMock(spec=Repository)
    repository.upsert_candles.side_effect = DBAPIError(None, None, LockNotAvailableError("busy"))
    backoff = AsyncMock()
    monkeypatch.setattr(candle_write_retry_module, "sleep", backoff)

    with pytest.raises(DBAPIError):
        await upsert_candles_with_lock_retry(cast(Repository, repository), [_row()])

    slept = [call.args[0] for call in backoff.await_args_list]
    assert slept == pytest.approx(list(expected_sleeps))
    assert repository.upsert_candles.await_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("driver_error", "invalidated", "delays"),
    [
        (LockNotAvailableError("still locked"), False, (0.25, 0.5, 1.0)),
        (LockNotAvailableError("connection lost"), True, ()),
        (QueryCanceledError("statement timed out"), False, ()),
        (RuntimeError("no SQLSTATE"), False, ()),
    ],
)
async def test_retry_propagates_terminal_database_errors(
    monkeypatch: pytest.MonkeyPatch,
    driver_error: Exception,
    invalidated: bool,
    delays: tuple[float, ...],
) -> None:
    """Re-raise the database error when retry is exhausted or unsafe.

    Given: A repository repeatedly raises the supplied database failure,
    When: The helper submits the batch,
    Then: Only an intact lock timeout is retried and the original error propagates.
    """
    error = DBAPIError(None, None, driver_error, connection_invalidated=invalidated)
    repository = AsyncMock(spec=Repository)
    repository.upsert_candles.side_effect = error
    backoff = AsyncMock()
    monkeypatch.setattr(candle_write_retry_module, "sleep", backoff)

    with pytest.raises(DBAPIError) as failure:
        await upsert_candles_with_lock_retry(cast(Repository, repository), [])

    assert failure.value is error
    assert repository.upsert_candles.await_count == len(delays) + 1
    assert tuple(call.args[0] for call in backoff.await_args_list) == delays


@pytest.mark.parametrize(("draw", "expected"), [(0.0, 0.5), (0.5, 1.0), (0.999, 1.499)])
def test_jittered_delay_stays_within_half_to_one_and_a_half(
    monkeypatch: pytest.MonkeyPatch, draw: float, expected: float
) -> None:
    """Spread each backoff between half and one and a half times its nominal value.

    Given: A random draw at the low end, the midpoint, or the high end,
    When: A one-second nominal delay is jittered,
    Then: The result scales linearly from 0.5 s to just under 1.5 s.
    """
    monkeypatch.setattr(candle_write_retry_module, "random", lambda: draw)

    assert jittered_delay(1.0) == pytest.approx(expected)
