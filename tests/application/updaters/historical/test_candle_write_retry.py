"""Tests for the shared historical candle lock-timeout retry helper."""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock

import pytest
from asyncpg.exceptions import LockNotAvailableError
from asyncpg.exceptions import QueryCanceledError
from sqlalchemy.exc import DBAPIError

import snapper.application.updaters.historical.candle_write_retry as candle_write_retry_module
from snapper.application.updaters.historical.candle_write_retry import is_retryable_lock_timeout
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


@pytest.mark.parametrize(
    ("driver_error", "invalidated", "expected"),
    [
        (LockNotAvailableError("locked"), False, True),
        (LockNotAvailableError("connection lost"), True, False),
        (QueryCanceledError("statement timed out"), False, False),
        (RuntimeError("no SQLSTATE"), False, False),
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
