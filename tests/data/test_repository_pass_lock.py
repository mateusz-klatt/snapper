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
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.data.repository import PnlScopePassLock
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
