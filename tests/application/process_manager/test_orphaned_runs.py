"""Verify that every run gets an end, and that nobody ends the run of a live manager."""

import asyncio
import contextlib
import os
import signal
import sqlite3
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from sqlalchemy import select

from snapper.application.process_manager import manager_sessions
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.manager_sessions import ManagerSession
from snapper.application.process_manager.manager_sessions import dead_sessions
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.run_recorder import ProcessRunRecorder
from snapper.config.app import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ProcessRun
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository

CONFIG = ProcessConfigModel(
    name="orphan_test",
    enabled=True,
    mode=ProcessModeEnum.THREAD,
    class_path=f"{__name__}.Worker",
    method="start",
    parameters={},
    lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    role=ProcessRoleEnum.TASK,
    tags=(),
)


class Worker:
    """Process that runs until it is cancelled."""

    async def start(self) -> None:
        """Wait for the cancellation."""
        await asyncio.Event().wait()

    async def stop(self) -> None:
        """Supply the stop hook of a managed process."""


@pytest.fixture
def sessions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Give the test its own directory of lock files, which doesn't exist yet."""
    directory = tmp_path / "data" / "process-managers"
    monkeypatch.setattr(manager_sessions, "SESSION_DIRECTORY", directory)
    return directory


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty database for the runs of several managers."""
    database = get_repository(f"sqlite+aiosqlite:///{tmp_path / 'runs.db'}")
    assert isinstance(database, SQLAlchemyRepository)
    await database.create_all()
    yield database
    await database.engine.dispose()


def _settings(repository: SQLAlchemyRepository) -> AppSettings:
    """Build the settings of a manager on the test database."""
    settings = MagicMock(spec=AppSettings)
    settings.db_url = repository.db_url
    settings.process_autostart_profile = ProcessAutostartProfileEnum.ALL
    settings.coordinator_instance_id = 0
    return settings


async def _rows(repository: SQLAlchemyRepository, public_id: str) -> list[ProcessRun]:
    """Read all versions of a run, the oldest first."""
    async with repository.session() as session:
        statement = select(ProcessRun).where(ProcessRun.public_id == public_id)
        return list(await session.scalars(statement.order_by(ProcessRun.id)))


def _die(recorder: ProcessRunRecorder) -> None:
    """Free the lock of a manager, as the operating system does when it ends."""
    descriptor = recorder._session._descriptor
    assert descriptor is not None
    os.close(descriptor)


async def test_start_closes_only_the_runs_of_a_dead_manager(
    sessions: Path, repository: SQLAlchemyRepository
) -> None:
    """A run is ended by its own manager or after the death of this manager.

    Given: Four managers on one database that run the same process. One has died,
        one still runs, and one has left no lock file.
    When: The fourth one looks for orphaned runs, twice.
    Then: Only the run of the dead manager gets an end, as a new version of its row.
    """
    settings = _settings(repository)
    dead, live, unknown, starting = (ProcessRunRecorder(settings) for _ in range(4))
    for recorder in (dead, live):
        assert await recorder.close_orphaned_runs() == 0
    finished = await dead.create_run_record(CONFIG, {})
    assert await dead.update_run_record(finished, ProcessRunStatusEnum.SUCCEEDED)
    orphan = await dead.create_run_record(CONFIG, {})
    others = [await recorder.create_run_record(CONFIG, {}) for recorder in (live, unknown)]
    _die(dead)

    assert await starting.close_orphaned_runs() == 1
    assert await starting.close_orphaned_runs() == 0

    old, new = await _rows(repository, orphan)
    assert old.status == ProcessRunStatusEnum.RUNNING
    assert old.completed_at is None
    assert old.known_to < KNOWN_TO_MAX
    assert new.status == ProcessRunStatusEnum.FAILED
    assert new.started_at == old.started_at
    assert new.completed_at is not None
    assert new.known_to == KNOWN_TO_MAX
    assert "ended without recording the end" in str(new.error)
    for public_id in others:
        (row,) = await _rows(repository, public_id)
        assert row.status == ProcessRunStatusEnum.RUNNING
    assert (await _rows(repository, finished))[-1].status == ProcessRunStatusEnum.SUCCEEDED
    names = {f"{recorder._tracker.session_id}.lock" for recorder in (live, starting)}
    assert {path.name for path in sessions.iterdir()} == names


async def test_failed_clean_up_is_repeated_by_the_next_start(
    sessions: Path, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database error doesn't lose the orphaned runs.

    Given: A dead manager with a running row.
    When: The clean-up of one start fails, and another manager starts later.
    Then: The first start goes on, and the second one closes the row.
    """
    settings = _settings(repository)
    dead = ProcessRunRecorder(settings)
    await dead.close_orphaned_runs()
    orphan = await dead.create_run_record(CONFIG, {})
    _die(dead)
    messages: list[str] = []
    sink = logger.add(messages.append, format="{message}")

    failing = ProcessLauncherService(settings)
    monkeypatch.setattr(failing, "get_process_configs", AsyncMock(return_value=[]))
    with monkeypatch.context() as broken:
        error = AsyncMock(side_effect=ConnectionResetError("database gone"))
        broken.setattr(failing._run_recorder, "update_run_record", error)
        await failing.start_all_processes()
    assert "database gone" in "".join(messages)
    assert len(await _rows(repository, orphan)) == 1

    feed = ProcessLauncherService(settings)
    monkeypatch.setattr(feed, "get_process_configs", AsyncMock(return_value=[]))
    await feed.start_feed_publishers()
    logger.remove(sink)
    assert (await _rows(repository, orphan))[-1].status == ProcessRunStatusEnum.FAILED
    assert "Closed 1 runs that dead process managers had left" in "".join(messages)


def test_lock_ends_with_a_killed_process(sessions: Path) -> None:
    """The operating system tells whether another process still runs.

    Given: A session that another process has claimed.
    When: That process is killed.
    Then: The session counts as dead only after the kill, and is then forgotten.
    """
    program = (
        "import pathlib, sys, time\n"
        "from snapper.application.process_manager import manager_sessions\n"
        "manager_sessions.SESSION_DIRECTORY = pathlib.Path(sys.argv[1])\n"
        "manager_sessions.ManagerSession('other').claim()\n"
        "print('claimed', flush=True)\n"
        "time.sleep(60)\n"
    )
    command = [sys.executable, "-c", program, str(sessions)]
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    with subprocess.Popen(command, stdout=subprocess.PIPE, env=environment) as other:
        assert other.stdout is not None
        assert other.stdout.readline() == b"claimed\n"
        assert list(dead_sessions()) == []
        other.send_signal(signal.SIGKILL)
    assert list(dead_sessions()) == ["other"]
    assert list(sessions.iterdir()) == []


def test_session_has_its_final_name_only_when_it_is_locked(
    sessions: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A manager that is just starting can't be taken for dead.

    Given: A manager that claims its session.
    When: Another one looks for dead managers before and after the lock.
    Then: It never finds one, and claiming again changes nothing.
    """
    found: list[str] = []
    rename = Path.rename

    def look_before_and_after(path: Path, target: Path) -> Path:
        found.extend(dead_sessions())
        renamed = rename(path, target)
        found.extend(dead_sessions())
        return renamed

    monkeypatch.setattr(Path, "rename", look_before_and_after)
    session = ManagerSession("starting")
    session.claim()
    session.claim()
    assert found == []
    assert [path.name for path in sessions.iterdir()] == ["starting.lock"]


async def test_full_stop_records_the_end_of_every_run(
    sessions: Path,
    repository: SQLAlchemyRepository,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A container that is stopped leaves no running row.

    The event loop ends right after the stop, and with it every write that still
    runs. So the test reads the row without giving the loop another turn.

    Given: A manager with a running process, and a database that needs a moment.
    When: The manager stops all processes.
    Then: The run is cancelled and has its end time when the stop returns.
    """
    launcher = ProcessLauncherService(_settings(repository))
    write = launcher._update_process_run_record

    async def slow_write(
        public_id: str,
        status: ProcessRunStatusEnum,
        *,
        result: JsonObject | None = None,
        error: str | None = None,
    ) -> bool:
        await asyncio.sleep(0.05)
        return await write(public_id, status, result=result, error=error)

    monkeypatch.setattr(launcher, "_update_process_run_record", slow_write)
    await launcher.start_process(CONFIG)
    public_id = launcher.active_runs[CONFIG.name]
    await launcher.stop_all_processes()
    with contextlib.closing(sqlite3.connect(tmp_path / "runs.db")) as database:
        rows = database.execute(
            "SELECT status, completed_at IS NULL FROM process_runs WHERE public_id = ? ORDER BY id",
            (public_id,),
        ).fetchall()
    assert rows == [("running", 1), ("cancelled", 0)]


@pytest.mark.parametrize("hangs", [False, True])
async def test_full_stop_goes_on_when_the_end_is_not_recorded(
    monkeypatch: pytest.MonkeyPatch, hangs: bool
) -> None:
    """A broken database can't hold up the shutdown.

    Given: A run whose last write fails or hangs, even after a cancellation.
    When: The manager stops all processes.
    Then: The stop ends after its time limit and names the process in the log.
    """
    recovered = asyncio.Event()

    async def write(*_args: object, **_kwargs: object) -> bool:
        while hangs and not recovered.is_set():
            try:
                await recovered.wait()
            except asyncio.CancelledError:
                continue
        raise ConnectionResetError("database gone")

    launcher = ProcessLauncherService(MagicMock(spec=AppSettings, coordinator_instance_id=0))
    launcher.active_runs["stuck"] = "run-1"
    launcher._run_finalization_timeout_s = 0.05
    monkeypatch.setattr(launcher, "_update_process_run_record", write)
    messages: list[str] = []
    sink = logger.add(messages.append, format="{message}")
    stop = asyncio.create_task(launcher.stop_all_processes())
    done, _ = await asyncio.wait({stop}, timeout=5.0)
    logger.remove(sink)
    recovered.set()
    assert done
    assert "The end of the run of 'stuck' was not recorded in time" in "".join(messages)
    await asyncio.gather(*(asyncio.all_tasks() - {asyncio.current_task()}), return_exceptions=True)
