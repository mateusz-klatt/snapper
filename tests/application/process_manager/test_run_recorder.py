"""Tests for the running-strategy query over recorded process runs."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest

from snapper.application.process_manager.run_recorder import list_running_strategy_inputs
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import ProcessRun
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository

_LAUNCH = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)


def _run(name: str, topic: str, hour: int, status: ProcessRunStatusEnum) -> ProcessRun:
    """Build one active strategy run row launched at the given hour offset."""
    started_at = _LAUNCH + timedelta(hours=hour)
    return ProcessRun(
        public_id=str(uuid7()),
        process_name=name,
        role=ProcessRoleEnum.STRATEGY.value,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING.value,
        status=status.value,
        parameters={"parameters": {"inputs": [topic]}},
        tags=[],
        started_at=started_at,
        timestamp=started_at,
        session_id="run-recorder-test",
        sequence_id=hour,
    )


@pytest.mark.asyncio
async def test_only_newest_run_of_each_process_counts(tmp_path: Path) -> None:
    """Leftover running rows do not contribute input subscriptions.

    Given: A restarted strategy and a stopped strategy that each left an old running row,
        a strategy replaced by a task of the same name, and two launches recorded at the
        same instant whose older one is finalized last,
    When: The running strategy inputs are read,
    Then: Each process contributes only its newest run, and only if that run is running.
    """
    running = ProcessRunStatusEnum.RUNNING
    succeeded = ProcessRunStatusEnum.SUCCEEDED
    older_tied = _run("tied", "first", 1, succeeded)
    newer_tied = _run("tied", "second", 1, running)
    task = _run("repurposed", "task", 1, running)
    task.role = ProcessRoleEnum.TASK.value
    repository = get_repository(f"sqlite+aiosqlite:///{tmp_path / 'runs.db'}")
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    try:
        for row in (
            _run("restarted", "new", 2, running),
            _run("restarted", "leftover", 0, running),
            _run("stopped", "killed", 0, running),
            _run("stopped", "finished", 1, succeeded),
            _run("repurposed", "strategy", 0, running),
            task,
            newer_tied,
            older_tied,
        ):
            async with repository.session() as session:
                session.add(row)
                await session.commit()
        assert await list_running_strategy_inputs(repository) == {"new", "second"}
    finally:
        await repository.engine.dispose()
