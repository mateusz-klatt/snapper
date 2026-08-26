"""Tests for the whole-pass scope exclusivity fence of the sample writer.

The fence must be an ENFORCED cross-process lock for the duration of one
logical snapshotter pass (reviewer-required): transaction-scoped locks only
serialize individual writes, so two processes could interleave passes and
overwrite or clear each other's durable recompute intent. File-backed SQLite
holds an ``EXCLUSIVE`` sidecar transaction (an OS-level file lock), an
in-memory database is process-private and trivially exclusive, and PostgreSQL
holds a session advisory lock on a dedicated connection.
"""

from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.data.repository import PnlScopePassLock
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from tests.data.test_pnl_timeline_execution_prefix_repository import _AS_OF

_SCOPE = PortfolioPnlSampleScope(
    wallet_public_id="0000face-0000-7000-8000-0000000000a1",
    mode="live",
    valuation_ccy="USD",
    epoch_public_id="00000000-0000-7000-8000-000000000102",
    anchor_point_time=_AS_OF,
)

_OTHER_SCOPE = PortfolioPnlSampleScope(
    wallet_public_id="0000face-0000-7000-8000-0000000000a1",
    mode="live",
    valuation_ccy="USD",
    epoch_public_id="00000000-0000-7000-8000-000000000103",
    anchor_point_time=_AS_OF,
)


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
    held = await first.try_acquire_pnl_scope_pass_lock(_SCOPE)
    assert held is not None
    assert await second.try_acquire_pnl_scope_pass_lock(_SCOPE) is None
    await held.release()
    reacquired = await second.try_acquire_pnl_scope_pass_lock(_SCOPE)
    assert reacquired is not None
    await reacquired.release()


async def test_distinct_scopes_hold_independent_fences(
    file_repositories: tuple[SQLAlchemyRepository, SQLAlchemyRepository],
) -> None:
    """One scope's held fence never blocks a different scope's pass."""
    first, second = file_repositories
    held = await first.try_acquire_pnl_scope_pass_lock(_SCOPE)
    assert held is not None
    other = await second.try_acquire_pnl_scope_pass_lock(_OTHER_SCOPE)
    assert other is not None
    await other.release()
    await held.release()


async def test_release_is_idempotent(
    file_repositories: tuple[SQLAlchemyRepository, SQLAlchemyRepository],
) -> None:
    """A double release runs the unlock action exactly once."""
    first, second = file_repositories
    held = await first.try_acquire_pnl_scope_pass_lock(_SCOPE)
    assert held is not None
    await held.release()
    await held.release()
    reacquired = await second.try_acquire_pnl_scope_pass_lock(_SCOPE)
    assert reacquired is not None
    await reacquired.release()


async def test_an_in_memory_database_is_trivially_exclusive() -> None:
    """A process-private database needs no cross-process fence at all."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        held = await repo.try_acquire_pnl_scope_pass_lock(_SCOPE)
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
        assert await repo.try_acquire_pnl_scope_pass_lock(_SCOPE) is None
    finally:
        pass


async def test_the_bare_lock_holder_tolerates_a_missing_action() -> None:
    """The trivial fence releases as a no-op, twice."""
    fence = PnlScopePassLock(None)
    await fence.release()
    await fence.release()
