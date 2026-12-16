"""Prove that a slow lock on the candle writer's table is reported with its path."""

import time
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
from loguru import logger
from sqlalchemy.engine import Connection
from sqlalchemy.pool import ConnectionPoolEntry

from snapper.data import candle_fence_timing
from snapper.data.candle_fence_timing import FenceHold
from snapper.data.candle_fence_timing import install_candle_fence_timing
from snapper.data.candle_fence_timing import record_fence_granted
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleUpsertRow


@pytest.fixture
def warnings() -> Iterator[list[str]]:
    """Collect the warning messages logged during one test."""
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        yield messages
    finally:
        logger.remove(sink)


def _connection(info: dict[object, object]) -> Connection:
    """Wrap an info dictionary as the connection the commit hook receives."""
    return cast(Connection, SimpleNamespace(info=info, invalidated=False))


def test_a_slow_hold_is_logged_with_its_path(warnings: list[str]) -> None:
    """A lock held past the writer's wait names the path that held it.

    Given: A connection whose transaction got the fence 1.5 s ago without waiting.
    When: The transaction ends.
    Then: One warning names the path, table, mode and hold, and the hold is forgotten.
    """
    now = time.monotonic()
    info: dict[object, object] = {}
    record_fence_granted(
        info, FenceHold("catchup", "candles", "SHARE ROW EXCLUSIVE", now - 1.5, now - 1.5)
    )
    candle_fence_timing._report_fence_hold(_connection(info))
    assert len(warnings) == 1
    assert "path=catchup table=candles mode=SHARE ROW EXCLUSIVE held_s=1.5" in warnings[0]
    assert info == {}


def test_a_slow_wait_is_logged_even_when_the_hold_is_short(warnings: list[str]) -> None:
    """A path that waited past the writer's bound for the lock is reported too.

    Given: A fence granted just now after a 2 s wait.
    When: The transaction ends.
    Then: One warning reports the wait.
    """
    now = time.monotonic()
    info: dict[object, object] = {}
    record_fence_granted(
        info, FenceHold("rebuild", "candles", "SHARE ROW EXCLUSIVE", now - 2.0, now)
    )
    candle_fence_timing._report_fence_hold(_connection(info))
    assert len(warnings) == 1
    assert "path=rebuild" in warnings[0]
    assert "wait_s=2.0" in warnings[0]


def test_a_short_fence_and_a_plain_transaction_log_nothing(warnings: list[str]) -> None:
    """Fast fences and transactions that took none stay quiet.

    Given: One connection with a fence granted just now and one with none.
    When: Both transactions end.
    Then: Nothing is logged.
    """
    now = time.monotonic()
    info: dict[object, object] = {}
    record_fence_granted(info, FenceHold("repair", "candles", "IMMEDIATE", now, now))
    candle_fence_timing._report_fence_hold(_connection(info))
    candle_fence_timing._report_fence_hold(_connection({}))
    assert warnings == []


def test_an_invalidated_connection_is_skipped_without_reading_its_info() -> None:
    """The rollback of an invalidated connection must not raise from the hook.

    Given: An invalidated connection whose info cannot be read.
    When: Its rollback reports.
    Then: The hook returns without touching info.
    """
    connection = cast(Connection, SimpleNamespace(invalidated=True))
    candle_fence_timing._report_fence_hold(connection)


def test_a_hold_reset_by_the_pool_is_forgotten() -> None:
    """A connection returned to the pool without commit or rollback drops its hold.

    Given: A recorded hold on a pooled connection's info.
    When: The pool checks the connection in.
    Then: The hold is gone, so a later transaction cannot report it.
    """
    now = time.monotonic()
    info: dict[object, object] = {}
    record_fence_granted(info, FenceHold("restore", "candles", "IMMEDIATE", now, now))
    candle_fence_timing._forget_on_checkin(
        object(), cast(ConnectionPoolEntry, SimpleNamespace(info=info))
    )
    assert info == {}


def test_the_hooks_are_installed_once() -> None:
    """Installing twice registers each hook only once.

    Given: The hooks already installed by an earlier record.
    When: They are installed again.
    Then: The commit hook is still registered and nothing raises.
    """
    install_candle_fence_timing()
    install_candle_fence_timing()
    assert candle_fence_timing.event.contains(
        candle_fence_timing.Engine, "commit", candle_fence_timing._report_fence_hold
    )


@pytest.mark.asyncio
async def test_a_real_historical_write_reports_its_fence_by_method_name(
    tmp_path: Path, warnings: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The repository names the method that took the fence when its transaction commits.

    Given: A SQLite repository and a reporting threshold of zero.
    When: A historical synthesized candle is written.
    Then: The commit reports the fence under the writing method's name.
    """
    monkeypatch.setattr(candle_fence_timing, "SLOW_FENCE_SECONDS", 0.0)
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fence.db'}")
    await repo.create_all()
    row: CandleUpsertRow = {
        "instrument_public_id": "00000000-0000-4000-8000-000000000501",
        "open_at": datetime(2026, 1, 10, 12, tzinfo=UTC),
        "timestamp": datetime(2026, 7, 1, tzinfo=UTC),
        "timeframe": "5m",
        "open": 10.0,
        "high": 12.0,
        "low": 9.0,
        "close": 11.0,
        "volume": 3.0,
        "vwap": 10.75,
        "trades": 7,
        "source": "synthesized",
        "complete": True,
        "session_id": "00000000-0000-4000-8000-000000000502",
        "sequence_id": 1,
    }
    try:
        await repo.upsert_historical_synthesized_candles([row])
    finally:
        await repo.engine.dispose()
    assert any(
        "path=upsert_historical_synthesized_candles table=candles mode=IMMEDIATE" in message
        for message in warnings
    )
