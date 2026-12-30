"""Exercise CLI backtest ownership and terminal races against SQLite."""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid7

import pytest
from typer import Exit
from typer.testing import CliRunner

from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.result_collector import ResultCollector
from snapper.application.process_manager import manager_sessions
from snapper.cli.app import _show_cli_backtest_outcome
from snapper.cli.app import app
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.backtest_repository import BacktestRunArtifacts
from snapper.data.backtest_repository import BacktestRunTransition
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import BacktestRunInsertRow
from snapper.strategies.factory import StrategyFactory

_START = datetime(2026, 1, 1, tzinfo=UTC)
_CLI_ARGS = [
    "backtest-run",
    "--strategy",
    "fixture",
    "--instrument",
    "BTC-USD",
    "--exchange",
    "kraken",
    "--start",
    "2026-01-01",
    "--end",
    "2026-02-01",
    "--commission-bps",
    "0",
]


def _database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SQLAlchemyRepository:
    """Point CLI commands and their runners at the same disposable database."""
    database = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'backtest.db'}")
    asyncio.run(database.create_all())
    monkeypatch.setattr(
        "snapper.cli.app.BootstrapSettingsLoader", Mock(return_value=Mock(db_url=database.db_url))
    )
    monkeypatch.setattr("snapper.cli.app.get_repository", Mock(return_value=database))
    monkeypatch.setattr(
        "snapper.application.backtest.runner.get_repository", Mock(return_value=database)
    )
    monkeypatch.setattr(
        database, "get_instrument_public_id_by_symbol", AsyncMock(return_value="BTC-USD")
    )
    monkeypatch.setitem(StrategyFactory.STRATEGY_CLASSES, "fixture", Mock())
    return database


def _row() -> BacktestRunInsertRow:
    """Construct an isolated run request for a worker or CLI owner."""
    return {
        "wallet_public_id": str(uuid7()),
        "strategy_name": "fixture",
        "instrument_public_id": "BTC-USD",
        "exchange": "kraken",
        "timeframe": "1h",
        "start_date": _START,
        "end_date": _START + timedelta(days=1),
    }


@pytest.mark.parametrize("cancel_first", [False, True])
def test_cli_run_keeps_ownership_and_respects_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_first: bool
) -> None:
    """Verify the actual CLI row and its atomic completion race.

    Given: The CLI owns a running backtest on the shared database.
    When: Both recovery sweeps run past the worker deadline and optionally an operator cancels.
    Then: The live owner survives recovery and only an uncancelled run publishes results.

    Args:
        tmp_path: Directory for the SQLite fixture.
        monkeypatch: Fixture for the CLI's engine and database dependencies.
        cancel_first: Whether cancellation is accepted before the engine returns.
    """
    database = _database(tmp_path, monkeypatch)
    repo = BacktestRepository(database.session_factory)
    runs: list[str] = []

    async def simulate(run_id: str, config: BacktestConfig, collector: ResultCollector) -> None:
        runs.append(run_id)
        row = await repo.get_current_run(run_id)
        assert row is not None and row["status"] == "running"
        started = row["started_at"]
        assert started is not None
        assert row["process_name"] and row["process_name"].startswith(
            manager_sessions.CLI_BACKTEST_OWNER_PREFIX
        )
        assert row["created_by_user_id"] == "cli"
        assert await repo.reconcile_stale_runs(started, "startup", 1) == 0
        assert (
            await repo.reconcile_stale_runs(
                started + timedelta(minutes=33),
                "periodic",
                1,
                expired_before=started + timedelta(minutes=1),
            )
            == 0
        )
        if cancel_first:
            assert await repo.request_cancel(run_id, datetime.now(UTC), "operator", 1)

    monkeypatch.setattr(
        "snapper.application.backtest.runner.DirectDbEngine", Mock(return_value=Mock(run=simulate))
    )

    async def verify() -> None:
        (run_id,) = runs
        row = await repo.get_current_run(run_id)
        assert row is not None and row["error"] is None
        assert row["status"] == ("cancelled" if cancel_first else "completed")
        assert (await repo.get_result(run_id, datetime.now(UTC)) is not None) != cancel_first

    try:
        result = CliRunner().invoke(app, _CLI_ARGS)
        assert result.exit_code == 0, (result.output, result.exception)
        assert ("Backtest cancelled" if cancel_first else "Backtest completed") in result.output
        asyncio.run(verify())
    finally:
        asyncio.run(database.engine.dispose())


def test_cli_cancel_loses_to_managed_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject cancellation when a managed worker commits between the read and write.

    Given: The CLI reads a running managed backtest.
    When: Its worker commits a result just before the cancellation compare-and-set.
    Then: The CLI reports a conflict and leaves the completed row and result visible.

    Args:
        tmp_path: Directory for the SQLite fixture.
        monkeypatch: Fixture for injecting the competing terminal write.
    """
    database = _database(tmp_path, monkeypatch)
    repo = BacktestRepository(database.session_factory)
    request = BacktestRepository.request_cancel

    async def running() -> str:
        _, run_id = await repo.create_run(_row(), _START, "creator", 1)
        assert await repo.reserve_worker(run_id, _START, "server", 1, worker_name="managed")
        assert await repo.start_run(run_id, _START, "worker", 1, worker_name="managed")
        return run_id

    async def competing_cancel(
        repository: BacktestRepository,
        public_id: str,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> bool:
        assert await repository.complete_run(
            BacktestRunTransition(public_id, bus_time, "worker", 2),
            BacktestRunArtifacts(result={"run_public_id": public_id}),
            worker_name="managed",
        )
        return await request(repository, public_id, bus_time, session_id, sequence_id)

    async def verify(run_id: str) -> None:
        row = await repo.get_current_run(run_id)
        assert row is not None and row["status"] == "completed"
        assert await repo.get_result(run_id, datetime.now(UTC)) is not None

    try:
        run_id = asyncio.run(running())
        monkeypatch.setattr(BacktestRepository, "request_cancel", competing_cancel)
        result = CliRunner().invoke(app, ["backtest-cancel", run_id])
        assert result.exit_code == 1 and "no longer cancellable" in result.output
        asyncio.run(verify(run_id))
    finally:
        asyncio.run(database.engine.dispose())


@pytest.mark.asyncio
@pytest.mark.parametrize("requested", [False, True])
async def test_cli_recovery_requires_positive_owner_death_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, requested: bool
) -> None:
    """Use a released CLI lock as proof of death, including after cancellation.

    Given: A CLI worker holding its published lock and a pending run with no visible lock.
    When: The CLI lock is released and recovery runs.
    Then: The proven dead run is settled and the unobservable owner is left alone.

    Args:
        tmp_path: Isolated SQLite and lock directory.
        monkeypatch: Fixture overriding the installation's shared session directory.
        requested: Whether the owner died after an operator requested cancellation.
    """
    database = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'recovery.db'}")
    await database.create_all()
    monkeypatch.setattr(manager_sessions, "SESSION_DIRECTORY", tmp_path / "sessions")
    repo = BacktestRepository(database.session_factory)
    prefix = manager_sessions.CLI_BACKTEST_OWNER_PREFIX
    owner = f"{prefix}{uuid7()}"
    marker = manager_sessions.ManagerSession(
        owner, directory=manager_sessions.cli_backtest_sessions_directory()
    )
    marker.claim()
    try:
        _, run_id = await repo.create_run(_row() | {"process_name": owner}, _START, "creator", 1)
        _, unknown_id = await repo.create_run(
            _row() | {"process_name": f"{prefix}{uuid7()}"}, _START, "creator", 2
        )
        assert await repo.start_run(run_id, _START, "worker", 1, worker_name=owner)
        if requested:
            assert await repo.request_cancel(run_id, _START, "operator", 1)
        now = _START + timedelta(minutes=45)
        assert await repo.reconcile_stale_runs(now, "sweep", 1, expired_before=now) == 0
        marker.close()
        assert await repo.reconcile_stale_runs(now, "sweep", 1, expired_before=now) == 1
        recovered = await repo.get_current_run(run_id)
        unknown = await repo.get_current_run(unknown_id)
        assert recovered is not None and recovered["status"] == (
            "cancelled" if requested else "failed"
        )
        assert unknown is not None and unknown["status"] == "pending"
        assert await repo.reconcile_stale_runs(now, "sweep", 2) == 0
    finally:
        marker.close()
        await database.engine.dispose()


@pytest.mark.asyncio
async def test_recovery_distinguishes_legacy_cli_from_api_username() -> None:
    """Recover abandoned API requests when their operator is named cli.

    Given: Two accepted cancellations share a username and have no owner field.
    When: Recovery compares their preceding revisions.
    Then: It cancels the abandoned API request and preserves the unobservable CLI run.
    """
    database = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await database.create_all()
    repo = BacktestRepository(database.session_factory)
    try:
        row = _row()
        row["created_by_user_id"] = "cli"
        _, api = await repo.create_run(row, _START, "api", 1)
        row["status"] = "running"
        _, legacy = await repo.create_run(row, _START, "old-cli", 1)
        assert await repo.reconcile_stale_runs(_START, "recovery", 1, expired_before=_START) == 0
        cancelled_at = _START + timedelta(seconds=1)
        assert await repo.request_cancel(api, cancelled_at, "operator", 1)
        assert await repo.request_cancel(legacy, cancelled_at, "operator", 2)
        now = _START + timedelta(minutes=45)
        assert await repo.reconcile_stale_runs(now, "recovery", 1, expired_before=now) == 1
        api_run = await repo.get_current_run(api)
        legacy_run = await repo.get_current_run(legacy)
        assert api_run is not None and api_run["status"] == "cancelled"
        assert legacy_run is not None and legacy_run["status"] == "cancel_requested"
    finally:
        await database.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [None, "failed", "completed"])
async def test_cli_reports_durable_outcome_without_a_result(
    status: str | None, capsys: pytest.CaptureFixture[str]
) -> None:
    """Use the durable state when the command has no result to display.

    Given: The runner returned without supplying a report to the CLI.
    When: The CLI reads a missing, failed, or completed row without summary metrics.
    Then: It preserves the failure exit code or reports the durable completion.

    Args:
        status: Status read from the database, or None for a missing run.
        capsys: Fixture capturing the command's output.
    """
    run = {"status": status, "error": "recorded failure"} if status is not None else None
    repo = Mock(
        get_current_run=AsyncMock(return_value=run), get_result=AsyncMock(return_value=None)
    )
    if status == "completed":
        await _show_cli_backtest_outcome(repo, "run")
        assert "Backtest completed: run" in capsys.readouterr().out
        repo.get_result.assert_awaited_once()
    else:
        with pytest.raises(Exit) as failure:
            await _show_cli_backtest_outcome(repo, "run")
        assert failure.value.exit_code == 1
        assert ("recorded failure" if status == "failed" else "unknown") in capsys.readouterr().err
        repo.get_result.assert_not_awaited()
