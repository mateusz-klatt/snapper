"""Tests for the whole-pass scope exclusivity fence of the sample writer.

The fence must be an ENFORCED cross-process lock for the duration of one
logical snapshotter pass (reviewer-required): transaction-scoped locks only
serialize individual writes, so two processes could interleave passes and
overwrite or clear each other's durable recompute intent. File-backed SQLite
holds an ``EXCLUSIVE`` sidecar transaction (an OS-level file lock), an
in-memory database is process-private and trivially exclusive, and PostgreSQL
holds a session advisory lock on a dedicated connection.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncConnection

from snapper.data.repository import PnlScopePassLock
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import SQLAlchemyRepository

_WALLET = "0000face-0000-7000-8000-0000000000a1"
_OTHER_WALLET = "0000face-0000-7000-8000-0000000000b7"


@pytest.fixture
async def file_repositories(
    tmp_path: Path,
) -> AsyncIterator[tuple[SQLAlchemyRepository, SQLAlchemyRepository]]:
    """Yield two repositories over ONE file database, modelling two processes."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'fence.db'}"
    first = SQLAlchemyRepository(url)
    second = SQLAlchemyRepository(url)
    try:
        yield first, second
    finally:
        await first.engine.dispose()
        await second.engine.dispose()


async def test_a_held_file_fence_refuses_a_second_holder(
    file_repositories: tuple[SQLAlchemyRepository, SQLAlchemyRepository],
) -> None:
    """Exclusivity across engines is real: held blocks, released frees."""
    first, second = file_repositories
    held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
    assert held is not None
    assert await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD") is None
    await held.release()
    reacquired = await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
    assert reacquired is not None
    await reacquired.release()


async def test_distinct_scopes_hold_independent_fences(
    file_repositories: tuple[SQLAlchemyRepository, SQLAlchemyRepository],
) -> None:
    """One wallet's held fence never blocks a different wallet's pass."""
    first, second = file_repositories
    held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
    assert held is not None
    other = await second.try_acquire_pnl_scope_pass_lock(_OTHER_WALLET, "live", "USD")
    assert other is not None
    await other.release()
    await held.release()


async def test_release_is_idempotent(
    file_repositories: tuple[SQLAlchemyRepository, SQLAlchemyRepository],
) -> None:
    """A double release runs the unlock action exactly once."""
    first, second = file_repositories
    held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
    assert held is not None
    await held.release()
    await held.release()
    reacquired = await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
    assert reacquired is not None
    await reacquired.release()


async def test_an_in_memory_database_is_trivially_exclusive() -> None:
    """A process-private database needs no cross-process fence at all."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        held = await repo.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert held is not None
        await held.release()
        await held.release()
    finally:
        await repo.engine.dispose()


async def test_the_postgres_fence_uses_a_session_advisory_lock() -> None:
    """The PG path try-locks on a dedicated connection and unlocks on release."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        connection = AsyncMock()
        acquired_result = MagicMock()
        acquired_result.scalar_one.return_value = True
        connection.execute = AsyncMock(return_value=acquired_result)
        repo.engine = MagicMock()
        repo.engine.connect = AsyncMock(return_value=connection)
        held = await repo._try_acquire_postgres_pass_lock("scope-key")
        assert held is not None
        connection.execution_options.assert_awaited_with(isolation_level="AUTOCOMMIT")
        first_sql = str(connection.execute.await_args_list[0].args[0])
        assert "pg_try_advisory_lock" in first_sql
        await held.release()
        second_sql = str(connection.execute.await_args_list[1].args[0])
        assert "pg_advisory_unlock" in second_sql
        connection.close.assert_awaited()
    finally:
        pass


async def test_the_postgres_fence_refuses_and_closes_when_held_elsewhere() -> None:
    """A refused try-lock closes the dedicated connection and returns None."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    refused_result = MagicMock()
    refused_result.scalar_one.return_value = False
    connection.execute = AsyncMock(return_value=refused_result)
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    assert await repo._try_acquire_postgres_pass_lock("scope-key") is None
    connection.close.assert_awaited()


async def test_the_postgres_fence_closes_the_connection_on_a_probe_error() -> None:
    """An exploding try-lock probe still closes the dedicated connection."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=RuntimeError("probe failed"))
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    with pytest.raises(RuntimeError, match="probe failed"):
        await repo._try_acquire_postgres_pass_lock("scope-key")
    connection.invalidate.assert_awaited()
    connection.close.assert_awaited()


async def test_the_dialect_router_picks_the_postgres_branch() -> None:
    """A postgresql dialect routes through the advisory-lock acquisition."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        connection = AsyncMock()
        refused_result = MagicMock()
        refused_result.scalar_one.return_value = False
        connection.execute = AsyncMock(return_value=refused_result)
        engine = MagicMock()
        engine.connect = AsyncMock(return_value=connection)
        engine.url.get_dialect.return_value.name = "postgresql"
        repo.engine = engine
        assert await repo.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD") is None
    finally:
        pass


async def test_the_bare_lock_holder_tolerates_a_missing_action() -> None:
    """The trivial fence releases as a no-op, twice."""
    fence = PnlScopePassLock(None)
    await fence.release()
    await fence.release()


async def test_a_cancelled_postgres_probe_invalidates_the_pooled_session() -> None:
    """An uncertain probe outcome must terminate the session, not pool it.

    The connection is pooled and session advisory locks are reentrant, so
    returning a maybe-locked session to the pool would orphan the lock behind
    future checkouts; only invalidation provably drops it server-side.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=asyncio.CancelledError())
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    with pytest.raises(asyncio.CancelledError):
        await repo._try_acquire_postgres_pass_lock("scope-key")
    connection.invalidate.assert_awaited()
    connection.close.assert_awaited()


async def test_an_unconfirmed_postgres_unlock_invalidates_the_session() -> None:
    """A release whose unlock does not return true must kill the session."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    failed_unlock = MagicMock()
    failed_unlock.scalar_one.return_value = False
    connection.execute = AsyncMock(side_effect=[acquired_result, failed_unlock])
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    await held.release()
    connection.invalidate.assert_awaited()
    connection.close.assert_awaited()


async def test_a_cancelled_sqlite_probe_leaks_neither_connection_nor_engine(
    tmp_path: Path,
) -> None:
    """Cancellation landing in BEGIN EXCLUSIVE releases the sidecar resources."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'cancel.db'}")
    try:
        autocommit = AsyncMock()
        autocommit.exec_driver_sql = AsyncMock(side_effect=asyncio.CancelledError())
        connection = AsyncMock()
        connection.execution_options = AsyncMock(return_value=autocommit)
        lock_engine = MagicMock()
        lock_engine.connect = AsyncMock(return_value=connection)
        lock_engine.dispose = AsyncMock()
        with (
            patch("snapper.data.repository.create_async_engine", return_value=lock_engine),
            pytest.raises(asyncio.CancelledError),
        ):
            await repo._try_acquire_sqlite_pass_lock("scope-key")
        connection.close.assert_awaited()
        lock_engine.dispose.assert_awaited()
    finally:
        await repo.engine.dispose()


async def test_a_symlink_alias_fences_the_same_physical_database(tmp_path: Path) -> None:
    """Two spellings of one physical database must contend for ONE fence.

    The sidecar derives from the realpath of the data file: a repository
    opened through a symlink alias previously derived a different sidecar and
    both holders acquired the same-scope fence simultaneously
    (reviewer-reproduced bypass).
    """
    real = tmp_path / "real.db"
    real.touch()
    alias = tmp_path / "alias.db"
    alias.symlink_to(real)
    first = SQLAlchemyRepository(f"sqlite+aiosqlite:///{real}")
    second = SQLAlchemyRepository(f"sqlite+aiosqlite:///{alias}")
    try:
        held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert held is not None
        assert await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD") is None
        await held.release()
        reacquired = await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert reacquired is not None
        await reacquired.release()
    finally:
        await first.engine.dispose()
        await second.engine.dispose()


async def test_a_failed_release_keeps_the_action_for_a_retry() -> None:
    """A raising release retains the cleanup capability; a retry re-runs it.

    Consuming the action BEFORE awaiting it was reviewer-rejected: a
    cancellation inside the first release would strand the held fence with
    every later release a silent no-op. The action may only be discarded
    after the cleanup has actually returned.
    """
    calls = {"count": 0}

    async def cleanup() -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise asyncio.CancelledError()

    fence = PnlScopePassLock(cleanup)
    with pytest.raises(asyncio.CancelledError):
        await fence.release()
    assert calls["count"] == 1
    await fence.release()
    assert calls["count"] == 2
    await fence.release()
    assert calls["count"] == 2


async def test_a_failing_invalidate_still_closes_the_postgres_session() -> None:
    """The nested release cleanup reaches close even when invalidate raises."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    failed_unlock = MagicMock()
    failed_unlock.scalar_one.return_value = False
    connection.execute = AsyncMock(side_effect=[acquired_result, failed_unlock])
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = MagicMock()
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    with pytest.raises(RuntimeError, match="invalidate failed"):
        await held.release()
    connection.close.assert_awaited()


async def test_a_failing_probe_invalidate_still_closes_the_session() -> None:
    """The nested probe cleanup reaches close even when invalidate raises."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=asyncio.CancelledError())
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = MagicMock()
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    with pytest.raises(RuntimeError, match="invalidate failed"):
        await repo._try_acquire_postgres_pass_lock("scope-key")
    connection.close.assert_awaited()


async def test_a_failing_close_still_disposes_the_sqlite_engine(tmp_path: Path) -> None:
    """The nested sidecar cleanup reaches dispose even when close raises."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'nested.db'}")
    try:
        autocommit = AsyncMock()
        autocommit.exec_driver_sql = AsyncMock(return_value=None)
        connection = AsyncMock()
        connection.execution_options = AsyncMock(return_value=autocommit)
        connection.close = AsyncMock(side_effect=RuntimeError("close failed"))
        lock_engine = MagicMock()
        lock_engine.connect = AsyncMock(return_value=connection)
        lock_engine.dispose = AsyncMock()
        with patch("snapper.data.repository.create_async_engine", return_value=lock_engine):
            held = await repo._try_acquire_sqlite_pass_lock("scope-key")
        assert held is not None
        with pytest.raises(RuntimeError, match="close failed"):
            await held.release()
        lock_engine.dispose.assert_awaited()
    finally:
        await repo.engine.dispose()


async def test_a_failing_probe_close_still_disposes_the_sqlite_engine(tmp_path: Path) -> None:
    """A refused probe whose close raises still disposes the sidecar engine."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'refuse.db'}")
    try:
        autocommit = AsyncMock()
        autocommit.exec_driver_sql = AsyncMock(side_effect=asyncio.CancelledError())
        connection = AsyncMock()
        connection.execution_options = AsyncMock(return_value=autocommit)
        connection.close = AsyncMock(side_effect=RuntimeError("close failed"))
        lock_engine = MagicMock()
        lock_engine.connect = AsyncMock(return_value=connection)
        lock_engine.dispose = AsyncMock()
        with (
            patch("snapper.data.repository.create_async_engine", return_value=lock_engine),
            pytest.raises(RuntimeError, match="close failed"),
        ):
            await repo._try_acquire_sqlite_pass_lock("scope-key")
        lock_engine.dispose.assert_awaited()
    finally:
        await repo.engine.dispose()


async def test_a_failed_invalidate_terminates_at_the_driver_level() -> None:
    """A release whose invalidate fails must tear the socket down synchronously.

    A plain close after a failed invalidate would RETURN the still-locked
    session to the pool behind a closed facade (reviewer-caught); asyncpg's
    synchronous ``terminate`` is the only step no cancellation can interrupt.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    failed_unlock = MagicMock()
    failed_unlock.scalar_one.return_value = False
    connection.execute = AsyncMock(side_effect=[acquired_result, failed_unlock])
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = MagicMock()
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    with pytest.raises(RuntimeError, match="invalidate failed"):
        await held.release()
    connection.sync_connection.connection.dbapi_connection.terminate.assert_called_once_with()
    connection.close.assert_awaited()


async def test_a_failed_probe_invalidate_terminates_at_the_driver_level() -> None:
    """The probe's uncertain path gets the same driver-level teardown."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=asyncio.CancelledError())
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = MagicMock()
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    with pytest.raises(RuntimeError, match="invalidate failed"):
        await repo._try_acquire_postgres_pass_lock("scope-key")
    connection.sync_connection.connection.dbapi_connection.terminate.assert_called_once_with()
    connection.close.assert_awaited()


async def test_the_driver_terminate_helper_logs_when_unreachable() -> None:
    """A terminate-less or unreachable driver logs critically, never raises."""
    from snapper.data.repository import _terminate_pass_lock_connection

    bare = MagicMock()
    bare.sync_connection = None
    _terminate_pass_lock_connection(bare)
    no_terminate = MagicMock()
    del no_terminate.sync_connection.connection.dbapi_connection.terminate
    _terminate_pass_lock_connection(no_terminate)


async def test_a_cancelled_rollback_is_retryable_on_real_engines(tmp_path: Path) -> None:
    """REAL two-engine proof: a cancelled release retries to a clean handover.

    Cancellation lands inside ROLLBACK on the first release, so the EXCLUSIVE
    lock is still held; the retained action re-runs the terminal cleanup and
    a SECOND engine over the same file must then acquire — the mock suites
    cannot prove this handover (reviewer-caught).
    """
    url = f"sqlite+aiosqlite:///{tmp_path / 'retry.db'}"
    first = SQLAlchemyRepository(url)
    second = SQLAlchemyRepository(url)
    try:
        held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert held is not None
        assert await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD") is None
        original = AsyncConnection.exec_driver_sql
        calls = {"count": 0}

        async def cancelling_once(
            self: AsyncConnection, statement: str, *args: object, **kwargs: object
        ) -> object:
            if statement == "ROLLBACK":
                calls["count"] += 1
                if calls["count"] == 1:
                    raise asyncio.CancelledError()
            return await original(self, statement, *args, **kwargs)

        with patch.object(AsyncConnection, "exec_driver_sql", cancelling_once):
            with pytest.raises(asyncio.CancelledError):
                await held.release()
            await held.release()
        reacquired = await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert reacquired is not None
        await reacquired.release()
    finally:
        await first.engine.dispose()
        await second.engine.dispose()


async def test_a_failing_close_still_frees_the_file_lock_on_real_engines(
    tmp_path: Path,
) -> None:
    """REAL two-engine proof: the invalidate fallback frees the sidecar lock.

    ``dispose`` cannot end a checked-out connection (reviewer-caught pool
    contract), so a failing ``close`` falls back to ``invalidate``, which
    hard-closes the DBAPI connection — proven here by the second engine
    actually acquiring afterwards.
    """
    url = f"sqlite+aiosqlite:///{tmp_path / 'closefail.db'}"
    first = SQLAlchemyRepository(url)
    second = SQLAlchemyRepository(url)
    try:
        held = await first.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert held is not None
        original_close = AsyncConnection.close
        calls = {"count": 0}

        async def failing_once(self: AsyncConnection, *args: object, **kwargs: object) -> None:
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("close failed")
            await original_close(self, *args, **kwargs)

        with (
            patch.object(AsyncConnection, "close", failing_once),
            pytest.raises(RuntimeError, match="close failed"),
        ):
            await held.release()
        reacquired = await second.try_acquire_pnl_scope_pass_lock(_WALLET, "live", "USD")
        assert reacquired is not None
        await reacquired.release()
    finally:
        await first.engine.dispose()
        await second.engine.dispose()


async def test_a_released_postgres_fence_retries_as_a_no_op() -> None:
    """A retry after a confirmed unlock is a clean no-op inside the closure.

    The first release confirms the unlock (the lock is PROVABLY gone) but
    raises on the trailing close, so the holder retains the action; the
    retry must return cleanly without another unlock round-trip instead of
    erroring against the dead connection.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    confirmed_unlock = MagicMock()
    confirmed_unlock.scalar_one.return_value = True
    connection.execute = AsyncMock(side_effect=[acquired_result, confirmed_unlock])
    connection.close = AsyncMock(side_effect=[RuntimeError("close failed"), None])
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    with pytest.raises(RuntimeError, match="close failed"):
        await held.release()
    await held.release()
    assert connection.execute.await_count == 2


async def test_an_unterminatable_connection_quarantines_and_stays_retryable() -> None:
    """No proof of server-side death quarantines the connection (candidate-8).

    Given: an unlock returning ``False``, an ``invalidate`` that raises,
        and a driver connection whose sync half is unreachable (terminate
        returns ``False``),
    When: the release runs,
    Then: the connection is NOT closed — a pooled return could hand a
        still-advisory-locked session to a future checkout — nothing marks
        released, and the retained action stays retryable: the next
        attempt re-runs the full unlock ladder instead of no-opping.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    failed_unlock = MagicMock()
    failed_unlock.scalar_one.return_value = False
    confirmed_unlock = MagicMock()
    confirmed_unlock.scalar_one.return_value = True
    connection.execute = AsyncMock(side_effect=[acquired_result, failed_unlock, confirmed_unlock])
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = None
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    with pytest.raises(RuntimeError, match="invalidate failed"):
        await held.release()
    connection.close.assert_not_awaited()
    await held.release()
    assert connection.execute.await_count == 3
    connection.close.assert_awaited()


async def test_the_postgres_seal_branch_locks_the_epoch_row() -> None:
    """The PostgreSQL seal path takes FOR UPDATE on the epoch row.

    The dialect branch cannot run against SQLite, so the session is doubled
    just enough to walk the transaction: the epoch select must carry the
    row lock, and the clean outcome advances the cursor.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    repo.engine = MagicMock()
    repo.engine.url.get_dialect.return_value.name = "postgresql"
    statements: list[str] = []
    epoch_result = MagicMock()
    epoch_result.scalar_one.return_value = 5
    hits_result = MagicMock()
    hits_result.one.return_value = (0, None, None, 0)
    seal_row_result = MagicMock()
    seal_row_result.scalar_one_or_none.return_value = None
    session = AsyncMock()
    session.execute = AsyncMock(side_effect=[epoch_result, hits_result, seal_row_result])
    session.add = MagicMock()

    def record_statement(statement: object) -> None:
        statements.append(" ".join(str(statement).split()))

    original_execute = session.execute

    async def recording_execute(statement: object, *args: object, **kwargs: object) -> object:
        record_statement(statement)
        return await original_execute(statement, *args, **kwargs)

    session.execute = recording_execute

    @asynccontextmanager
    async def fake_session() -> AsyncIterator[AsyncMock]:
        yield session

    repo.session = fake_session
    outcome = await repo.seal_pnl_scope_pass(
        PnlScopeSealRequest(
            scope_key="pg-scope",
            wallet_public_id="w1",
            intent_key="pnl.recompute_intent.pg",
            expected_pass=None,
            journal_floor_epoch=0,
            sealed_through=datetime(2026, 7, 20, 12, 2, tzinfo=UTC),
            bus_time=datetime.now(UTC),
            session_id="s",
            sequence_id=1,
        )
    )
    assert outcome.sealed is True
    assert outcome.journal_epoch == 5
    assert "FOR UPDATE" in statements[0]
    session.add.assert_called_once()
    session.commit.assert_awaited()


async def test_a_connectionless_fence_is_never_lost() -> None:
    """A fence with no data-plane connection is never LOST.

    Given: a fence carrying no connection (SQLite sidecar, in-memory),
    When: its LOST state is read,
    Then: it is False. The sidecar's OS file lock and the in-memory
        database's process privacy both live and die with THIS process, so
        there is no dead-handle state to detect and refusing writes would
        be a false positive that stalls every SQLite pass.
    """

    async def cleanup() -> None:
        """Stand in for the sidecar release."""

    assert PnlScopePassLock(None).lost is False
    assert PnlScopePassLock(cleanup).lost is False
    assert PnlScopePassLock(cleanup).connection is None


async def test_mark_lost_latches_the_fence() -> None:
    """An explicit latch is permanent: an uncertain write can never un-lose a fence."""
    fence = PnlScopePassLock(None)
    assert fence.lost is False
    fence.mark_lost()
    assert fence.lost is True
    assert fence.lost is True


async def test_a_dead_fence_connection_reads_as_lost() -> None:
    """A dead data-plane connection makes the fence read LOST.

    Given: a fence owning a PostgreSQL data-plane connection,
    When: that connection is closed or invalidated,
    Then: the fence reads LOST. A dead advisory-lock session can no longer
        prove exclusivity — a successor may already hold the scope — so
        every further pass write must refuse on this same handle rather
        than reconnect from the pool and publish as a stale holder.
    """
    live = MagicMock(spec=AsyncConnection)
    live.closed = False
    live.invalidated = False
    fence = PnlScopePassLock(None, None, live)
    assert fence.connection is live
    assert fence.lost is False
    closed = MagicMock(spec=AsyncConnection)
    closed.closed = True
    closed.invalidated = False
    assert PnlScopePassLock(None, None, closed).lost is True
    invalidated = MagicMock(spec=AsyncConnection)
    invalidated.closed = False
    invalidated.invalidated = True
    assert PnlScopePassLock(None, None, invalidated).lost is True


async def test_a_fence_without_a_terminate_callback_cannot_force() -> None:
    """Without a sync teardown the forced terminate changes nothing.

    Given: a fence with no synchronous teardown (the SQLite sidecar),
    When: the release ladder escalates to a forced terminate,
    Then: it reports False and changes nothing — the fence is NOT latched
        LOST and the release action is still retained, because an abandoned
        sidecar keeps its EXCLUSIVE file lock until process exit, which is
        fail-closed busy rather than double-written.
    """
    calls = {"count": 0}

    async def cleanup() -> None:
        """Count the terminal cleanup invocations."""
        calls["count"] += 1

    fence = PnlScopePassLock(cleanup)
    assert fence.force_terminate() is False
    assert fence.lost is False
    await fence.release()
    assert calls["count"] == 1


async def test_a_refused_terminate_keeps_the_release_action() -> None:
    """Without proof of death the sole cleanup capability is retained.

    Given: a driver-level terminate that could NOT prove the session died,
    When: the forced terminate is attempted,
    Then: it reports False, the fence stays un-latched, and the release
        action survives for a retry — discarding the sole cleanup
        capability without proof of death would orphan the advisory lock.
    """
    calls = {"count": 0}

    async def cleanup() -> None:
        """Count the terminal cleanup invocations."""
        calls["count"] += 1

    fence = PnlScopePassLock(cleanup, lambda: False)
    assert fence.force_terminate() is False
    assert fence.lost is False
    await fence.release()
    assert calls["count"] == 1


async def test_a_forced_terminate_latches_lost_and_neutralizes_release() -> None:
    """A proven terminate latches LOST and neutralizes the release.

    Given: a driver-level terminate that PROVED the session died,
    When: the forced terminate runs and the abandoned release is retried,
    Then: it reports True, the fence latches LOST so no later pass write
        can ride the dead handle, and the retained release becomes a clean
        no-op — the server-side advisory lock is already gone, so re-running
        the unlock ladder against a terminated session would only raise.
    """
    calls = {"count": 0}

    async def cleanup() -> None:
        """Fail loudly if the neutralized release is ever re-run."""
        calls["count"] += 1

    fence = PnlScopePassLock(cleanup, lambda: True)
    assert fence.force_terminate() is True
    assert fence.lost is True
    await fence.release()
    await fence.release()
    assert calls["count"] == 0


async def test_the_postgres_probe_quarantines_when_nothing_proves_it_dead() -> None:
    """An unprovable probe connection is quarantined, never returned to the pool.

    Given: a try-lock probe that raises, an ``invalidate`` that also raises,
        and a connection whose sync half is unreachable so the driver-level
        terminate can prove nothing,
    When: the probe cleanup runs,
    Then: the connection is NOT closed and a CRITICAL line records the
        quarantine. The probe may already have taken the advisory lock
        before failing, so a pooled return could hand a still-locked session
        to a future checkout — the same hazard the release ladder guards,
        reached through the acquisition path instead.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=asyncio.CancelledError())
    connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
    connection.sync_connection = None
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    messages: list[str] = []
    sink_id = logger.add(lambda message: messages.append(str(message)), level="CRITICAL")
    try:
        with pytest.raises(RuntimeError, match="invalidate failed"):
            await repo._try_acquire_postgres_pass_lock("scope-key")
    finally:
        logger.remove(sink_id)
    connection.close.assert_not_awaited()
    assert any("quarantining the fence probe connection" in message for message in messages)


async def test_the_postgres_force_terminate_proves_then_short_circuits() -> None:
    """The real PG teardown proves the lock gone once, then answers from state.

    Given: a held PostgreSQL fence whose driver connection exposes
        ``terminate``,
    When: the forced teardown runs twice,
    Then: the first call tears the socket down exactly once and latches the
        fence LOST, and the second answers True from the closure's own
        terminal state without a second socket teardown — the ladder may
        escalate after an abandoned attempt has already terminated the
        session, and re-terminating a dead handle would raise inside the
        one path that must never raise.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    connection.execute = AsyncMock(return_value=acquired_result)
    connection.sync_connection = MagicMock()
    connection.closed = False
    connection.invalidated = False
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    terminate = connection.sync_connection.connection.dbapi_connection.terminate
    assert held.lost is False
    assert held.force_terminate() is True
    assert held.lost is True
    terminate.assert_called_once_with()
    assert held.force_terminate() is True
    terminate.assert_called_once_with()
    await held.release()
    assert connection.execute.await_count == 1


async def test_the_postgres_force_terminate_refuses_without_a_reachable_driver() -> None:
    """No driver socket means no proof, so the teardown must report failure.

    Given: a held PostgreSQL fence whose sync half is unreachable,
    When: the forced teardown runs,
    Then: it reports False, the fence stays un-latched, and the release
        action survives — reporting success here would let the ladder walk
        away from a fence whose server-side advisory lock is still held.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    connection = AsyncMock()
    acquired_result = MagicMock()
    acquired_result.scalar_one.return_value = True
    confirmed_unlock = MagicMock()
    confirmed_unlock.scalar_one.return_value = True
    connection.execute = AsyncMock(side_effect=[acquired_result, confirmed_unlock])
    connection.sync_connection = None
    connection.closed = False
    connection.invalidated = False
    repo.engine = MagicMock()
    repo.engine.connect = AsyncMock(return_value=connection)
    held = await repo._try_acquire_postgres_pass_lock("scope-key")
    assert held is not None
    assert held.force_terminate() is False
    assert held.lost is False
    await held.release()
    assert connection.execute.await_count == 2
    connection.close.assert_awaited()


async def test_an_unclosable_sidecar_probe_is_logged_critically(tmp_path: Path) -> None:
    """A sidecar probe that can be neither closed nor invalidated is announced.

    Given: a refused sidecar probe whose ``close`` AND ``invalidate`` both
        raise,
    When: the probe cleanup runs,
    Then: the original close failure still propagates, the sidecar engine is
        still disposed, and a CRITICAL line records that the ``EXCLUSIVE``
        file lock now holds until process exit. That outcome is fail-closed
        busy rather than double-written, but it is invisible without the
        log, so the log is the contract.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'stuck.db'}")
    try:
        autocommit = AsyncMock()
        autocommit.exec_driver_sql = AsyncMock(side_effect=asyncio.CancelledError())
        connection = AsyncMock()
        connection.execution_options = AsyncMock(return_value=autocommit)
        connection.close = AsyncMock(side_effect=RuntimeError("close failed"))
        connection.invalidate = AsyncMock(side_effect=RuntimeError("invalidate failed"))
        lock_engine = MagicMock()
        lock_engine.connect = AsyncMock(return_value=connection)
        lock_engine.dispose = AsyncMock()
        messages: list[str] = []
        sink_id = logger.add(lambda message: messages.append(str(message)), level="CRITICAL")
        try:
            with (
                patch("snapper.data.repository.create_async_engine", return_value=lock_engine),
                pytest.raises(RuntimeError, match="close failed"),
            ):
                await repo._try_acquire_sqlite_pass_lock("scope-key")
        finally:
            logger.remove(sink_id)
        lock_engine.dispose.assert_awaited()
        assert any("neither closed nor invalidated" in message for message in messages)
    finally:
        await repo.engine.dispose()
