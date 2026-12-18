"""Tests for the running-strategy query over recorded process runs."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.run_recorder import ProcessRunRecorder
from snapper.application.process_manager.run_recorder import list_running_strategy_inputs
from snapper.config.app import AppSettings
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import KNOWN_TO_MAX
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


@pytest.mark.asyncio
async def test_update_run_record_is_idempotent_after_terminal_status(tmp_path: Path) -> None:
    """Keep terminal process runs immutable across repeated update calls.

    Given: A persisted RUNNING process run on an isolated SQLite ledger,
    When: update_run_record transitions the run to FAILED and is called a second
        time with CANCELLED for the same public_id,
    Then: The first call returns True, the second call returns False without
        inserting another version, and the table retains one closed RUNNING row
        plus one active FAILED row.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'run_idempotent.db'}"
    repository = get_repository(db_url)
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    try:
        settings = MagicMock(spec=AppSettings)
        settings.db_url = db_url
        recorder = ProcessRunRecorder(cast(AppSettings, settings))
        config = ProcessConfigModel(
            name="kraken_symbol_updater",
            enabled=True,
            mode=ProcessModeEnum.THREAD,
            class_path="test.Updater",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.TASK,
            tags=("maintenance",),
            parameters_schema=None,
        )
        public_id = await recorder.create_run_record(config, {"mode": "thread", "parameters": {}})
        assert await recorder.update_run_record(
            public_id, ProcessRunStatusEnum.FAILED, error="no VPN route"
        )
        assert not await recorder.update_run_record(
            public_id, ProcessRunStatusEnum.CANCELLED, error="duplicate"
        )
        assert not await recorder.update_run_record("missing-run-id", ProcessRunStatusEnum.FAILED)
        async with repository.session() as session:
            rows = (
                await session.scalars(
                    select(ProcessRun)
                    .where(ProcessRun.public_id == public_id)
                    .order_by(ProcessRun.id)
                )
            ).all()
        assert len(rows) == 2
        assert rows[0].status == ProcessRunStatusEnum.RUNNING.value
        assert rows[0].known_to < KNOWN_TO_MAX
        assert rows[1].status == ProcessRunStatusEnum.FAILED.value
        assert rows[1].error == "no VPN route"
        assert rows[1].known_to == KNOWN_TO_MAX
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_update_run_record_aborts_when_close_update_matches_zero_rows() -> None:
    """Return False without inserting a successor if another writer closed the row first.

    Given: An active RUNNING row returned by SELECT whose conditional close
        UPDATE reports rowcount=0 because another session committed first,
    When: update_run_record executes,
    Then: It returns False, adds no successor row, and does not commit.
    """
    settings = MagicMock(spec=AppSettings)
    settings.db_url = "sqlite+aiosqlite:///:memory:"
    recorder = ProcessRunRecorder(cast(AppSettings, settings))
    mock_run = MagicMock()
    mock_run.id = 42
    mock_run.public_id = "run-race"
    mock_run.status = ProcessRunStatusEnum.RUNNING.value
    select_result = MagicMock()
    select_result.scalar_one_or_none.return_value = mock_run
    close_result = MagicMock()
    close_result.rowcount = 0
    mock_session = AsyncMock()
    mock_session.add = MagicMock()
    mock_session.execute = AsyncMock(side_effect=[select_result, close_result])
    mock_repo = MagicMock()
    mock_repo.session.return_value.__aenter__ = AsyncMock(return_value=mock_session)
    mock_repo.session.return_value.__aexit__ = AsyncMock(return_value=False)

    with patch(
        "snapper.application.process_manager.run_recorder.get_repository",
        return_value=mock_repo,
    ):
        updated = await recorder.update_run_record("run-race", ProcessRunStatusEnum.FAILED)

    assert updated is False
    mock_session.add.assert_not_called()
    mock_session.commit.assert_not_awaited()
