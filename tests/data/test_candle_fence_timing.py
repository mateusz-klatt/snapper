"""Prove that a slow lock on the candle writer's table is reported with its path."""

import asyncio
import time
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from sqlalchemy import create_engine
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session
from sqlalchemy.pool import QueuePool

from snapper.data import candle_fence_timing
from snapper.data import daily_partitions
from snapper.data.candle_fence_timing import FenceHold
from snapper.data.candle_fence_timing import install_candle_fence_timing
from snapper.data.candle_fence_timing import record_fence_granted
from snapper.data.candle_fence_timing import report_fence_released
from snapper.data.candle_fence_timing import report_fence_request_failed
from snapper.data.candle_instrument_locks import candle_fence_sql
from snapper.data.repository import DatabaseRepository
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


@pytest.fixture
def always_slow(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report every fence, whatever its wait and hold."""
    monkeypatch.setattr(candle_fence_timing, "SLOW_FENCE_SECONDS", 0.0)


def _hold(path: str, wait_s: float, held_s: float) -> FenceHold:
    """Build a hold granted ``held_s`` ago after waiting ``wait_s``."""
    granted_at = time.monotonic() - held_s
    return FenceHold(path, "candles", "SHARE ROW EXCLUSIVE", granted_at - wait_s, granted_at)


def _row() -> CandleUpsertRow:
    """Build one complete historical synthesized candle."""
    return {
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


def test_a_slow_hold_is_logged_with_its_path_and_outcome(warnings: list[str]) -> None:
    """A lock held past the writer's wait names the path that held it.

    Given: A fence granted 1.5 s ago without waiting.
    When: Its transaction commits.
    Then: One warning names the path, table, mode, outcome and hold, and the hold is forgotten.
    """
    info: dict[object, object] = {}
    record_fence_granted(info, _hold("catchup", 0.0, 1.5))
    report_fence_released(info, "commit")
    assert len(warnings) == 1
    assert (
        "path=catchup table=candles mode=SHARE ROW EXCLUSIVE outcome=commit held_s=1.5"
        in warnings[0]
    )
    assert info == {}


def test_a_slow_wait_is_logged_even_when_the_hold_is_short(warnings: list[str]) -> None:
    """A path that waited past the writer's bound for the lock is reported too.

    Given: A fence granted just now after a 2 s wait.
    When: Its transaction rolls back.
    Then: One warning reports the wait and the rollback.
    """
    info: dict[object, object] = {}
    record_fence_granted(info, _hold("rebuild", 2.0, 0.0))
    report_fence_released(info, "rollback")
    assert len(warnings) == 1
    assert "path=rebuild" in warnings[0]
    assert "outcome=rollback" in warnings[0]
    assert "wait_s=2.0" in warnings[0]


def test_a_second_lock_in_the_same_transaction_keeps_the_first_hold(
    warnings: list[str],
) -> None:
    """A transaction that locks twice is measured from its first grant.

    Given: A fence granted 1.5 s ago and a second one granted just now in the same transaction.
    When: The transaction commits.
    Then: The report names the first path and its 1.5 s hold.
    """
    info: dict[object, object] = {}
    record_fence_granted(info, _hold("first", 0.0, 1.5))
    record_fence_granted(info, _hold("second", 0.0, 0.0))
    report_fence_released(info, "commit")
    assert len(warnings) == 1
    assert "path=first" in warnings[0]
    assert "held_s=1.5" in warnings[0]


def test_a_short_fence_and_a_plain_transaction_log_nothing(warnings: list[str]) -> None:
    """Fast fences and transactions that took none stay quiet.

    Given: One transaction with a fence granted just now and one with none.
    When: Both end.
    Then: Nothing is logged.
    """
    info: dict[object, object] = {}
    record_fence_granted(info, _hold("repair", 0.0, 0.0))
    report_fence_released(info, "commit")
    report_fence_released({}, "commit")
    assert warnings == []


def test_a_lock_request_that_failed_after_a_long_wait_is_reported(warnings: list[str]) -> None:
    """A fence that waited and never got its lock still queued the writer behind it.

    Given: One failed request that waited 1.2 s and one that failed at once.
    When: Both failures are reported.
    Then: Only the long one is logged, as lock_failed with its wait.
    """
    report_fence_request_failed("catchup", "candles", "SHARE ROW EXCLUSIVE", time.monotonic() - 1.2)
    report_fence_request_failed("catchup", "candles", "SHARE ROW EXCLUSIVE", time.monotonic())
    assert len(warnings) == 1
    assert "outcome=lock_failed held_s=0.000 wait_s=1.2" in warnings[0]


def test_the_hooks_are_installed_once() -> None:
    """Installing twice registers each hook only once.

    Given: The hooks already installed by an earlier record.
    When: They are installed again.
    Then: The root-transaction hook is still registered and nothing raises.
    """
    install_candle_fence_timing()
    install_candle_fence_timing()
    assert candle_fence_timing.event.contains(
        Session, "after_transaction_end", candle_fence_timing._report_session_transaction_end
    )


@pytest.mark.usefixtures("always_slow")
def test_a_savepoint_ending_does_not_report_the_outer_fence(
    tmp_path: Path, warnings: list[str]
) -> None:
    """A SAVEPOINT that commits while the outer transaction holds the fence reports nothing.

    Given: A session holding a fence that commits a SAVEPOINT.
    When: The outer transaction then rolls back.
    Then: Nothing is reported at the SAVEPOINT, and one rollback is reported at the end.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'nested.db'}")
    try:
        with Session(engine) as session:
            session.execute(text("SELECT 1"))
            record_fence_granted(session.info, _hold("nested", 0.0, 0.0))
            session.begin_nested().commit()
            assert warnings == []
            session.rollback()
    finally:
        engine.dispose()
    assert len(warnings) == 1
    assert "path=nested" in warnings[0]
    assert "outcome=rollback" in warnings[0]


@pytest.mark.usefixtures("always_slow")
def test_a_session_closed_without_commit_or_rollback_still_reports(
    tmp_path: Path, warnings: list[str]
) -> None:
    """Closing a session ends its transaction without a rollback event, and the fence is still reported.

    Given: A session holding a fence.
    When: It is closed without committing or rolling back.
    Then: The fence is reported with outcome ended.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'closed.db'}")
    try:
        session = Session(engine)
        session.execute(text("SELECT 1"))
        record_fence_granted(session.info, _hold("abandoned", 0.0, 0.0))
        session.close()
    finally:
        engine.dispose()
    assert any("path=abandoned" in m and "outcome=ended" in m for m in warnings)


@pytest.mark.usefixtures("always_slow")
def test_a_savepoint_commit_does_not_label_a_later_close_as_a_commit(
    tmp_path: Path, warnings: list[str]
) -> None:
    """A session closed after a SAVEPOINT commit is reported as ended, not committed.

    Given: A session holding a fence that commits a SAVEPOINT.
    When: The session is closed without committing the outer transaction.
    Then: The fence is reported once, with outcome ended.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'savepoint_close.db'}")
    try:
        session = Session(engine)
        session.execute(text("SELECT 1"))
        record_fence_granted(session.info, _hold("savepoint_close", 0.0, 0.0))
        session.begin_nested().commit()
        session.close()
    finally:
        engine.dispose()
    assert len(warnings) == 1
    assert "path=savepoint_close" in warnings[0]
    assert "outcome=ended" in warnings[0]


@pytest.mark.usefixtures("always_slow")
def test_a_partition_step_that_invalidates_its_connection_keeps_its_error_and_its_hold(
    tmp_path: Path, warnings: list[str]
) -> None:
    """A step whose failure invalidated the connection is reported without reconnecting.

    Given: A partition step that recorded its lock and then invalidated its connection.
    When: The step raises.
    Then: The step's own error propagates, and the recorded hold is reported as a rollback.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'invalidated.db'}")
    try:
        with (
            engine.connect() as connection,
            pytest.raises(RuntimeError, match="step failed"),
            daily_partitions._partition_step_transaction(connection),
        ):
            record_fence_granted(connection.info, _hold("daily_partition_cutover", 0.0, 0.0))
            connection.invalidate()
            raise RuntimeError("step failed")
    finally:
        engine.dispose()
    assert any("path=daily_partition_cutover" in m and "outcome=rollback" in m for m in warnings)


@pytest.mark.asyncio
@pytest.mark.usefixtures("always_slow")
async def test_a_cancelled_fence_request_is_reported(warnings: list[str]) -> None:
    """A fence request cancelled while waiting is reported before the cancellation propagates.

    Given: A session whose locking statement is cancelled.
    When: The fence is taken.
    Then: The cancellation propagates and the request is reported as lock_failed.
    """
    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await SQLAlchemyRepository._take_candle_fence(
            session, candle_fence_sql(("inst",), exclusive=True), "EXCLUSIVE", "catchup"
        )
    assert any("path=catchup" in m and "outcome=lock_failed" in m for m in warnings)


@pytest.mark.asyncio
@pytest.mark.usefixtures("always_slow")
async def test_a_real_historical_write_reports_its_fence_after_the_commit(
    tmp_path: Path, warnings: list[str]
) -> None:
    """The repository names the method that took the fence once the commit is acknowledged.

    Given: A SQLite repository and a reporting threshold of zero.
    When: A historical synthesized candle is written.
    Then: The fence is reported under the writing method's name with outcome commit.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fence.db'}")
    await repo.create_all()
    try:
        await repo.upsert_historical_synthesized_candles([_row()])
    finally:
        await repo.engine.dispose()
    assert any(
        "path=upsert_historical_synthesized_candles table=candles mode=IMMEDIATE outcome=commit"
        in message
        for message in warnings
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("always_slow")
async def test_a_fenced_session_that_rolls_back_reports_the_rollback(
    tmp_path: Path, warnings: list[str]
) -> None:
    """A fence whose transaction is abandoned is reported when the rollback ends it.

    Given: A SQLite repository session that took the fence.
    When: It rolls back instead of committing.
    Then: The fence is reported with outcome rollback.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fence.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            await repo._begin_candle_reconciliation_write(
                session, sqlite_write_lock=True, path="probe", instruments=()
            )
            await session.rollback()
    finally:
        await repo.engine.dispose()
    assert any("outcome=rollback" in message for message in warnings)


@pytest.mark.asyncio
@pytest.mark.usefixtures("always_slow")
async def test_a_failed_fence_request_is_reported_and_raised(warnings: list[str]) -> None:
    """The repository reports a fence request the database refused.

    Given: A session that gets the table lock and fails on the instrument locks.
    When: The fence is taken.
    Then: The error propagates and the request is reported as lock_failed.
    """
    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = [
        MagicMock(),
        OperationalError("LOCK", {}, Exception("lock timeout")),
    ]
    with pytest.raises(OperationalError):
        await SQLAlchemyRepository._take_candle_fence(
            session, candle_fence_sql(("inst",), exclusive=True), "EXCLUSIVE", "catchup"
        )
    assert session.execute.await_count == 2
    assert any("path=catchup" in m and "outcome=lock_failed" in m for m in warnings)


@pytest.mark.usefixtures("always_slow")
def test_the_restore_fence_is_reported_after_commit_and_on_a_failed_request(
    tmp_path: Path, warnings: list[str]
) -> None:
    """The synchronous restore fence is reported both when it commits and when it is refused.

    Given: A synchronous SQLite repository.
    When: A restore session takes the fence and commits, and another's request fails.
    Then: The first is reported as a committed candle_restore, the second as lock_failed.
    """
    repo = DatabaseRepository(f"sqlite:///{tmp_path / 'restore.db'}")
    try:
        with repo.session_factory() as session:
            repo._begin_sync_candle_fence(session, ())
            session.commit()
        failing = MagicMock(spec=Session)
        failing.execute.side_effect = OperationalError("BEGIN", {}, Exception("locked"))
        with pytest.raises(OperationalError):
            repo._begin_sync_candle_fence(failing, ())
    finally:
        repo.engine.dispose()
    assert any("path=candle_restore" in m and "outcome=commit" in m for m in warnings)
    assert any("path=candle_restore" in m and "outcome=lock_failed" in m for m in warnings)


@pytest.mark.usefixtures("always_slow")
def test_a_partition_step_reports_its_lock_after_its_transaction(
    tmp_path: Path, warnings: list[str]
) -> None:
    """A partition step's lock is reported once its transaction committed or rolled back.

    Given: A Core connection and a step that records a granted lock.
    When: One step commits and another raises inside its transaction.
    Then: The first is reported with outcome commit, the second with rollback.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'partitions.db'}")
    try:
        with engine.connect() as connection:
            with daily_partitions._partition_step_transaction(connection):
                connection.execute(text("SELECT 1"))
                record_fence_granted(connection.info, _hold("daily_partition_ensure", 0.0, 0.0))
            with (
                pytest.raises(RuntimeError),
                daily_partitions._partition_step_transaction(connection),
            ):
                record_fence_granted(connection.info, _hold("daily_partition_detach", 0.0, 0.0))
                raise RuntimeError("step failed")
    finally:
        engine.dispose()
    assert any("path=daily_partition_ensure" in m and "outcome=commit" in m for m in warnings)
    assert any("path=daily_partition_detach" in m and "outcome=rollback" in m for m in warnings)


@pytest.mark.usefixtures("always_slow")
def test_a_partition_lock_is_recorded_or_reported_as_failed(warnings: list[str]) -> None:
    """A partition step's lock request records its grant, or reports its refusal.

    Given: One connection that grants the lock and one that refuses it.
    When: Each asks for the step's ACCESS EXCLUSIVE lock.
    Then: The first holds a recorded fence, the second raises and is reported.
    """
    granted = MagicMock()
    granted.info = {}
    daily_partitions._lock_for_partition_step(granted, "candles", "daily_partition_cutover")
    report_fence_released(granted.info, "commit")
    refused = MagicMock()
    refused.execute.side_effect = OperationalError("LOCK", {}, Exception("lock timeout"))
    with pytest.raises(OperationalError):
        daily_partitions._lock_for_partition_step(refused, "candles", "daily_partition_cutover")
    assert any("mode=ACCESS EXCLUSIVE outcome=commit" in m for m in warnings)
    assert any("outcome=lock_failed" in m for m in warnings)


@pytest.mark.asyncio
@pytest.mark.usefixtures("always_slow")
async def test_a_real_write_reports_the_database_time_of_its_statements(
    tmp_path: Path, warnings: list[str]
) -> None:
    """The report splits the hold into the database time of the holder's statements.

    Given: A SQLite repository and a reporting threshold of zero.
    When: A historical synthesized candle is written under the fence.
    Then: The report counts at least one statement after the grant, with its database time.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'db_time.db'}")
    await repo.create_all()
    try:
        await repo.upsert_historical_synthesized_candles([_row()])
    finally:
        await repo.engine.dispose()
    reports = [m for m in warnings if "path=upsert_historical_synthesized_candles" in m]
    assert reports
    statements = int(reports[0].split("statements=")[1].split()[0])
    db_s = float(reports[0].split("db_s=")[1].split()[0])
    assert statements >= 1
    assert db_s >= 0.0


@pytest.mark.usefixtures("always_slow")
def test_statements_on_a_connection_without_a_fence_are_not_timed(
    tmp_path: Path, warnings: list[str]
) -> None:
    """Only a connection that times a fence holder adds statement time.

    Given: A connection timing a hold, and a statement end without a recorded start.
    When: One statement runs on a connection with no hold, and the stray end is reported.
    Then: The hold counts only the statements run while it was attached.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'untimed.db'}")
    try:
        with engine.connect() as plain:
            plain.execute(text("SELECT 1"))
            assert candle_fence_timing._STATEMENTS_KEY not in plain.info
        with engine.connect() as timed:
            hold = _hold("timed", 0.0, 0.0)
            with daily_partitions._partition_step_transaction(timed):
                record_fence_granted(timed.info, hold, timed.info)
                timed.execute(text("SELECT 1"))
                timed.execute(text("SELECT 2"))
            candle_fence_timing._stop_statement_timer(timed, None, "", None, None, False)
    finally:
        engine.dispose()
    assert hold.statements.count >= 2
    assert any("path=timed" in m and "statements=" in m for m in warnings)


@pytest.mark.parametrize("end", ["commit", "rollback"])
def test_a_reused_pooled_connection_is_no_longer_timed(tmp_path: Path, end: str) -> None:
    """The timer leaves the connection when the hold's transaction ends.

    Given: A pool of one connection and a session timing a hold on it.
    When: The session runs one statement and ends with ``end``, and an
        unrelated checkout of the same connection runs another.
    Then: The hold counts only its own statement.
    """
    engine = create_engine(
        f"sqlite:///{tmp_path / 'reused.db'}", poolclass=QueuePool, pool_size=1, max_overflow=0
    )
    hold = _hold("reused", 0.0, 0.0)
    try:
        with Session(engine) as session:
            record_fence_granted(session.info, hold, session.connection().info)
            session.execute(text("SELECT 1"))
            getattr(session, end)()
        with engine.connect() as unrelated:
            unrelated.execute(text("SELECT 1"))
            assert candle_fence_timing._STATEMENTS_KEY not in unrelated.info
    finally:
        engine.dispose()
    assert hold.statements.count == 1


def test_a_connection_back_in_the_pool_is_no_longer_timed(tmp_path: Path) -> None:
    """A connection returned without its hold being reported stops timing.

    Given: A pool of one connection timing a hold whose owner never reports it.
    When: The connection goes back to the pool and is checked out again.
    Then: Its statements are not added to the hold.
    """
    engine = create_engine(
        f"sqlite:///{tmp_path / 'checkin.db'}", poolclass=QueuePool, pool_size=1, max_overflow=0
    )
    hold = _hold("unreported", 0.0, 0.0)
    try:
        with engine.connect() as first:
            record_fence_granted({}, hold, first.info)
        with engine.connect() as second:
            second.execute(text("SELECT 1"))
    finally:
        engine.dispose()
    assert hold.statements.count == 0


def test_a_failed_statement_is_not_counted(tmp_path: Path) -> None:
    """A statement whose cursor raised leaves no pending start behind.

    Given: A connection timing a hold.
    When: A statement fails, and a valid one follows.
    Then: Only the valid statement is counted and no start is left pending.
    """
    engine = create_engine(f"sqlite:///{tmp_path / 'failed.db'}")
    hold = _hold("failed", 0.0, 0.0)
    try:
        with engine.connect() as connection:
            record_fence_granted({}, hold, connection.info)
            with pytest.raises(OperationalError):
                connection.execute(text("SELECT * FROM missing_table"))
            assert candle_fence_timing._STARTED_KEY not in connection.info
            connection.execute(text("SELECT 1"))
    finally:
        engine.dispose()
    assert hold.statements.count == 1


@pytest.mark.usefixtures("always_slow")
def test_a_report_leaves_a_timer_it_no_longer_owns(warnings: list[str]) -> None:
    """The report detaches only its own timer from the connection.

    Given: A hold whose connection was reattached to another hold before the report.
    When: The first hold is reported.
    Then: The other hold's timer stays on the connection.
    """
    info: dict[object, object] = {}
    connection_info: dict[object, object] = {}
    record_fence_granted(info, _hold("first", 0.0, 0.0), connection_info)
    other = _hold("other", 0.0, 0.0)
    record_fence_granted({}, other, connection_info)
    report_fence_released(info, "commit")
    assert connection_info[candle_fence_timing._STATEMENTS_KEY] is other.statements
    assert any("path=first" in m for m in warnings)


def test_a_failure_before_any_connection_is_ignored() -> None:
    """A connection error that has no connection leaves nothing to clean up.

    Given: An error context without a connection, as for a failed connect.
    When: The failure hook runs.
    Then: It returns without touching anything.
    """
    candle_fence_timing._forget_failed_statement(MagicMock(connection=None))
