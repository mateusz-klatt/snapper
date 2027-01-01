"""Tests for BacktestRepository CRUD operations."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import ColumnElement
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

import snapper.data.backtest_repository as backtest_repository_module
import snapper.data.repository as repo_module
from snapper.core.types import ExchangeEnum
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.backtest_repository import BacktestRunArtifacts
from snapper.data.backtest_repository import BacktestRunTransition
from snapper.data.models import BacktestRun

NOW = datetime(2026, 4, 13, 12, 0, 0, tzinfo=UTC)


async def _make_repo(tmp_path: Path, name: str = "bt") -> BacktestRepository:
    """Create a BacktestRepository backed by a fresh SQLite DB."""
    db_path = tmp_path / f"{name}.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    return BacktestRepository(r.session_factory)


async def _create_transition_run(repo: BacktestRepository) -> str:
    """Create a pending run for lifecycle tests and return its public ID."""
    _, public_id = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "test",
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW + timedelta(hours=1),
        },
        bus_time=NOW,
        session_id="launcher",
        sequence_id=1,
    )
    return public_id


def _completion_artifacts(public_id: str) -> BacktestRunArtifacts:
    """Build matching signal, trade, equity, result and warning rows."""
    signal_id = str(uuid7())
    return BacktestRunArtifacts(
        result={"run_public_id": public_id, "total_trades": 1},
        signals=(
            {
                "public_id": signal_id,
                "run_public_id": public_id,
                "signal_time": NOW,
                "signal_type": "buy",
                "instrument": "BTC-USD",
                "price": 100.0,
                "indicators": {},
                "session_id": "worker",
                "sequence_id": 1,
                "timestamp": NOW,
            },
        ),
        trades=(
            {
                "run_public_id": public_id,
                "executed_at": NOW,
                "instrument": "BTC-USD",
                "side": "buy",
                "quantity": 1.0,
                "price": 100.0,
                "fee": 0.0,
                "pnl": None,
                "position_after": 1.0,
                "signal_public_id": signal_id,
                "session_id": "worker",
                "sequence_id": 2,
                "timestamp": NOW,
            },
        ),
        equity_points=(
            {
                "run_public_id": public_id,
                "point_time": NOW,
                "equity": 1000.0,
                "cash": 900.0,
                "position_value": 100.0,
                "drawdown": 0.0,
                "session_id": "worker",
                "sequence_id": 3,
                "timestamp": NOW,
            },
        ),
        events=(
            {
                "run_public_id": public_id,
                "event_type": "metric_warning",
                "detail": {"metric": "sharpe_ratio", "reason": "insufficient observations"},
                "session_id": "worker",
                "sequence_id": 4,
                "timestamp": NOW,
            },
        ),
    )


@pytest.mark.asyncio
async def test_worker_transitions_reject_artifacts_from_another_run(tmp_path: Path) -> None:
    """Keep a running revision when its terminal payload targets the wrong run.

    Given: The reserved child owns a running backtest.
    When: It submits a result or failure event for another run.
    Then: The transition rolls back and the correct artifacts can still be committed.

    Args:
        tmp_path: Directory for the disposable SQLite database.
    """
    repo = await _make_repo(tmp_path)
    run_id = await _create_transition_run(repo)
    assert not await repo.reserve_worker(run_id, NOW, "owner", 1, worker_name="")
    assert not await repo.record_worker_exit(
        BacktestRunTransition(run_id, NOW, "owner", 1), "unknown exit", worker_name=""
    )
    assert await repo.reserve_worker(run_id, NOW, "owner", 1, worker_name="worker")
    assert await repo.start_run(run_id, NOW, "worker", 1, worker_name="worker")
    transition = BacktestRunTransition(run_id, NOW + timedelta(seconds=1), "worker", 2)
    foreign = _completion_artifacts(str(uuid7()))
    with pytest.raises(ValueError, match="must belong to the failed run"):
        await repo.record_worker_failure(
            transition, "error", worker_name="worker", failure_event=foreign.events[0]
        )
    with pytest.raises(ValueError, match="must belong to the completed run"):
        await repo.complete_run(transition, foreign, worker_name="worker")
    current = await repo.get_current_run(run_id)
    assert current is not None and current["status"] == "running"
    assert await repo.complete_run(transition, _completion_artifacts(run_id), worker_name="worker")
    assert await repo.get_result(run_id, as_of=transition.bus_time) is not None


@pytest.mark.asyncio
async def test_backtest_cancel_and_completion_have_one_atomic_winner(tmp_path: Path) -> None:
    """Persist all artifacts only when completion wins a competing cancel.

    Given:
        A running backtest and its prepared artifacts.
    When:
        Independent transactions concurrently claim cancellation and completion.
    Then:
        Exactly one succeeds and artifacts exist only for a completed run.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    assert await repo.start_run(public_id, NOW + timedelta(seconds=2), "worker", 1)
    artifacts = _completion_artifacts(public_id)
    observed_at = NOW + timedelta(seconds=3)
    cancel_won, completion_won = await asyncio.gather(
        repo.request_cancel(public_id, observed_at, "operator", 1),
        repo.complete_run(BacktestRunTransition(public_id, observed_at, "worker", 2), artifacts),
    )
    assert cancel_won != completion_won
    run = await repo.get_run(public_id, as_of=observed_at)
    assert run is not None
    assert run["status"] == ("completed" if completion_won else "cancel_requested")
    signals = await repo.get_signals(public_id, as_of=observed_at)
    trades = await repo.get_trades(public_id, as_of=observed_at)
    assert bool(signals) is completion_won
    assert bool(trades) is completion_won
    assert bool(await repo.get_equity_points(public_id, as_of=observed_at)) is completion_won
    assert bool(await repo.get_result(public_id, as_of=observed_at)) is completion_won
    assert bool(await repo.get_events(public_id, as_of=observed_at)) is completion_won
    assert not await repo.request_cancel(public_id, observed_at, "operator", 2)
    assert not await repo.complete_run(
        BacktestRunTransition(public_id, observed_at, "worker", 3), artifacts
    )
    if completion_won:
        assert trades[0]["signal_public_id"] == signals[0]["public_id"]
        assert run["completed_at"] == observed_at
    else:
        assert await repo.finish_cancelled(
            BacktestRunTransition(public_id, observed_at, "worker", 4), claimed=True
        )


@pytest.mark.asyncio
async def test_pending_cancel_prevents_worker_claim_even_with_earlier_clock(tmp_path: Path) -> None:
    """Preserve a cancellation requested while the backtest waited to start.

    Given:
        A pending run with an accepted cancellation request.
    When:
        A delayed worker attempts to start and then acknowledges cancellation.
    Then:
        It cannot claim the run and its backwards clock does not reopen history.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    cancel_at = NOW + timedelta(seconds=2)
    assert await repo.request_cancel(public_id, cancel_at, "operator", 1)
    assert not await repo.start_run(public_id, NOW, "worker", 1)
    assert not await repo.complete_run(
        BacktestRunTransition(public_id, NOW, "worker", 2), _completion_artifacts(public_id)
    )
    assert await repo.finish_cancelled(BacktestRunTransition(public_id, NOW, "worker", 3))
    run = await repo.get_current_run(public_id)
    assert run is not None
    assert run["status"] == "cancelled"
    assert run["completed_at"] == cancel_at
    historical_run = await repo.get_run(public_id, as_of=NOW)
    assert historical_run is not None
    assert historical_run["status"] == "pending"


@pytest.mark.asyncio
async def test_interrupted_direct_task_can_cancel_its_own_running_revision(tmp_path: Path) -> None:
    """Settle a direct task interruption without requiring an API cancellation.

    Given:
        A direct worker owns a running revision without an accepted cancel request.
    When:
        A different session and the worker attempt to settle the interruption.
    Then:
        Only the owning worker with the explicit interruption flag can cancel the run.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    at = NOW + timedelta(seconds=1)
    assert await repo.start_run(public_id, at, "worker", 1)
    assert not await repo.finish_cancelled(
        BacktestRunTransition(public_id, at, "worker", 2), claimed=True
    )
    assert not await repo.finish_cancelled(
        BacktestRunTransition(public_id, at, "other", 1), claimed=True, allow_running=True
    )
    assert await repo.finish_cancelled(
        BacktestRunTransition(public_id, NOW, "worker", 3), claimed=True, allow_running=True
    )
    saved = await repo.get_current_run(public_id)
    assert saved is not None
    assert saved["status"] == "cancelled"
    assert saved["completed_at"] == at
    assert saved["error"] is None


@pytest.mark.asyncio
async def test_completion_insert_failure_rolls_back_status_and_artifacts(tmp_path: Path) -> None:
    """Retain a running revision when an artifact cannot be inserted.

    Given:
        A running backtest whose result repeats a signal public ID.
    When:
        The database rejects that result during publication.
    Then:
        No artifact and no completed status commits, so a valid retry can finish.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    assert await repo.start_run(public_id, NOW + timedelta(seconds=2), "worker", 1)
    artifacts = _completion_artifacts(public_id)
    invalid = replace(artifacts, signals=(*artifacts.signals, *artifacts.signals))
    completed_at = NOW + timedelta(seconds=3)
    with pytest.raises(IntegrityError):
        await repo.complete_run(
            BacktestRunTransition(public_id, completed_at, "worker", 2), invalid
        )
    run = await repo.get_run(public_id, as_of=completed_at)
    assert run is not None
    assert run["status"] == "running"
    assert not await repo.get_signals(public_id, as_of=completed_at)
    assert not await repo.get_result(public_id, as_of=completed_at)
    assert await repo.complete_run(
        BacktestRunTransition(public_id, completed_at, "worker", 3), artifacts
    )
    assert not await repo.request_cancel(public_id, completed_at, "operator", 1)


@pytest.mark.asyncio
async def test_create_and_get_run(tmp_path: Path) -> None:
    """Given: insert payload, When: create_run + get_run, Then: round-trip."""
    repo = await _make_repo(tmp_path)
    row_id, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "sma_cross",
            "strategy_params": {"fast": 10},
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW + timedelta(days=30),
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    assert row_id > 0
    run = await repo.get_run(pid, as_of=NOW + timedelta(seconds=1))
    assert run is not None
    assert run["strategy_name"] == "sma_cross"
    assert run["status"] == "pending"
    assert run["wallet_public_id"] == "w-1"
    assert run["target_execution_exchange"] is None


@pytest.mark.asyncio
async def test_create_and_get_run_cross_asset(tmp_path: Path) -> None:
    """Given: cross-asset insert payload, When: round-trip, Then: target venue persisted."""
    repo = await _make_repo(tmp_path)
    _, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "sma_cross",
            "strategy_params": {"fast": 10},
            "instrument_public_id": "inst-1",
            "exchange": "kraken_futures",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW + timedelta(days=30),
            "target_execution_exchange": ExchangeEnum.KRAKEN,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    run = await repo.get_run(pid, as_of=NOW + timedelta(seconds=1))
    assert run is not None
    assert run["exchange"] == "kraken_futures"
    assert run["target_execution_exchange"] == "kraken"
    claimed_at = NOW + timedelta(seconds=2)
    await repo.update_run_status(pid, "running", claimed_at, "s1", 2)
    await repo.update_run_status(
        pid, "failed", claimed_at + timedelta(seconds=1), "s1", 3, error="No candles"
    )
    saved = await repo.record_launch_failure(pid, NOW, "s1", 4, "Late launcher error")
    assert saved is not None
    assert saved["status"] == "failed"
    assert saved["error"] == "No candles"
    assert saved["target_execution_exchange"] == "kraken"
    assert await repo.get_run(pid, as_of=NOW) == run


@pytest.mark.asyncio
async def test_launch_failure_claims_only_the_pending_revision(tmp_path: Path) -> None:
    """Keep the original launch failure when a launcher retries.

    Given: A pending run in a fresh database.
    When: Two launchers report a failure and a separate run is missing.
    Then: The first diagnostic survives and the missing run is never created.
    """
    repo = await _make_repo(tmp_path)
    _, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "test",
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    failure = NOW + timedelta(seconds=1)
    assert await repo.record_launch_failure(pid, failure, "s1", 2, "No thread") is None
    saved = await repo.record_launch_failure(pid, failure, "s1", 3, "Duplicate")
    assert saved is not None
    assert saved["error"] == "No thread"
    assert saved["status"] == "failed"
    assert saved == await repo.get_run(pid, as_of=failure)
    assert await repo.record_launch_failure("missing", failure, "s1", 4, "Missing") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "can_record_exit"),
    [
        ("pending", True),
        ("running", True),
        ("cancel_requested", True),
        ("completed", False),
        ("failed", False),
        ("cancelled", False),
    ],
)
async def test_worker_exit_claims_only_a_current_nonterminal_run(
    tmp_path: Path, status: str, can_record_exit: bool
) -> None:
    """Keep a terminal result and preserve temporal order on a backwards clock.

    Given:
        A revision whose timestamp is ahead of the exit observer's clock.
    When:
        The observer reports the exit and then reports it again.
    Then:
        Only a nonterminal revision closes, at its own timestamp, once.

    Args:
        tmp_path: Private directory for disposable test files and databases.
        status: Initial state of the backtest revision.
        can_record_exit: Whether the run's initial status permits exit settlement.
    """
    repo = await _make_repo(tmp_path)
    _, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "test",
            "instrument_public_id": "inst-1",
            "exchange": "kraken_futures",
            "target_execution_exchange": ExchangeEnum.KRAKEN,
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW + timedelta(hours=1),
            "process_name": "worker-1",
        },
        bus_time=NOW,
        session_id="runner",
        sequence_id=1,
    )
    status_at = NOW + timedelta(seconds=2)
    await repo.update_run_status(pid, status, status_at, "runner", 2, error="Runner diagnostic")
    original = await repo.get_run(pid, as_of=status_at)
    assert original is not None

    observed_at = NOW + timedelta(seconds=1)
    assert (
        await repo.record_worker_exit(
            BacktestRunTransition(pid, observed_at, "observer", 1),
            "Worker exit",
            worker_name="worker-1",
        )
        is can_record_exit
    )
    assert not await repo.record_worker_exit(
        BacktestRunTransition(pid, status_at, "observer", 2), "Duplicate", worker_name="worker-1"
    )
    saved = await repo.get_run(pid, as_of=status_at)
    assert saved is not None
    assert saved["timestamp"] == status_at
    assert saved["target_execution_exchange"] == "kraken"
    if can_record_exit:
        assert saved["status"] == ("cancelled" if status == "cancel_requested" else "failed")
        assert saved["completed_at"] == status_at
        assert saved["error"] == (None if status == "cancel_requested" else "Worker exit")
    else:
        assert saved == original
    previous = await repo.get_run(pid, as_of=observed_at)
    assert previous is not None
    assert previous["status"] == "pending"


@pytest.mark.asyncio
async def test_stale_reconciliation_preserves_a_racing_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a terminal status committed between stale enumeration and failure.

    Given:
        A pending run included in the startup scan.
    When:
        Its runner commits completion just before the exit observer writes.
    Then:
        The observer leaves the completed run and reports zero failures.

    Args:
        tmp_path: Private directory for disposable test files and databases.
        monkeypatch: Fixture for temporary runtime patches.
    """
    repo = await _make_repo(tmp_path)
    _, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "test",
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW + timedelta(hours=1),
        },
        bus_time=NOW,
        session_id="runner",
        sequence_id=1,
    )
    scan_at = NOW + timedelta(seconds=1)
    completed_at = scan_at + timedelta(seconds=1)
    original_close = backtest_repository_module._close_after_competing_transition

    async def finish_before_claim(
        session: AsyncSession,
        public_id: str,
        bus_time: datetime,
        statuses: tuple[str, ...],
        predicates: tuple[ColumnElement[bool], ...],
    ) -> BacktestRun | None:
        """Commit the result after enumeration but before the conditional write."""
        await repo.update_run_status(pid, "completed", completed_at, "runner", 2)
        return await original_close(session, public_id, bus_time, statuses, predicates)

    monkeypatch.setattr(
        backtest_repository_module, "_close_after_competing_transition", finish_before_claim
    )
    assert await repo.reconcile_stale_runs(scan_at, "observer", 1) == 0
    saved = await repo.get_run(pid, as_of=completed_at)
    assert saved is not None
    assert saved["status"] == "completed"
    assert saved["error"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "running", "cancel_requested"])
async def test_startup_reconciliation_preserves_accepted_cancellation(
    tmp_path: Path, status: str
) -> None:
    """Settle orphaned runs according to the last durable state.

    Given:
        An orphaned pending, running, or cancel-requested run.
    When:
        The restarted server reconciles orphaned runs.
    Then:
        An accepted cancellation remains cancelled; the other runs keep a restart diagnostic.

    Args:
        tmp_path: Private directory for disposable test files and databases.
        status: Initial state of the backtest revision.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    at = NOW + timedelta(seconds=1)
    if status != "pending":
        assert await repo.start_run(public_id, at, "worker", 1)
    if status == "cancel_requested":
        assert await repo.request_cancel(public_id, at, "operator", 1)
    restart_at = at + timedelta(seconds=1)
    assert await repo.reconcile_stale_runs(restart_at, "server", 1) == 1
    saved = await repo.get_current_run(public_id)
    assert saved is not None
    assert saved["completed_at"] == restart_at
    if status == "cancel_requested":
        assert saved["status"] == "cancelled"
        assert saved["error"] is None
    else:
        assert saved["status"] == "failed"
        assert saved["error"] == "Orphaned run — process terminated before completion"


@pytest.mark.asyncio
async def test_shared_api_recovery_waits_for_worker_expiry(tmp_path: Path) -> None:
    """Settle only runs that a shared API server can safely consider abandoned.

    Given: A managed worker that accepted cancellation and an unrelated direct CLI run.
    When: Recovery runs before and after the managed worker's expiry.
    Then: The later sweep settles the cancellation and leaves the CLI run's ownership intact.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    direct_id = await _create_transition_run(repo)
    assert await repo.start_run(direct_id, NOW, "cli", 1)
    managed_id = await _create_transition_run(repo)
    assert await repo.reserve_worker(managed_id, NOW, "server", 1, worker_name="managed")
    at = NOW + timedelta(seconds=1)
    assert await repo.request_cancel(managed_id, at, "operator", 1)
    later = at + timedelta(hours=1)
    assert await repo.reconcile_stale_runs(at, "other-server", 1, expired_before=at) == 0
    assert await repo.reconcile_stale_runs(later, "other-server", 2, expired_before=later) == 1
    managed = await repo.get_current_run(managed_id)
    direct = await repo.get_current_run(direct_id)
    assert managed is not None and managed["status"] == "cancelled"
    assert direct is not None and direct["status"] == "running"


@pytest.mark.asyncio
async def test_worker_reservation_fences_other_launches_and_exit_observers(tmp_path: Path) -> None:
    """Keep a reserved run under the authority of its actual worker occurrence.

    Given:
        Two launcher instances competing to reserve the same pending run.
    When:
        The losing launcher tries to fail, start, complete and reap the run.
    Then:
        Only the winning occurrence may act, and its exit honors accepted cancellation.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    at = NOW + timedelta(seconds=1)
    first, second = await asyncio.gather(
        repo.reserve_worker(public_id, at, "first", 1, worker_name="first-worker"),
        repo.reserve_worker(public_id, at, "second", 1, worker_name="second-worker"),
    )
    assert first != second
    owner, other = ("first-worker", "second-worker") if first else ("second-worker", "first-worker")
    current = await repo.record_launch_failure(public_id, at, "observer", 1, "Launch failed")
    assert current is not None
    assert current["process_name"] == owner
    assert current["status"] == "pending"
    assert not await repo.start_run(public_id, at, "unassigned", 1)
    assert not await repo.start_run(public_id, at, "other", 1, worker_name=other)
    assert not await repo.record_worker_exit(
        BacktestRunTransition(public_id, at, "observer", 2), "Wrong exit", worker_name=other
    )
    assert await repo.start_run(public_id, at, "worker", 1, worker_name=owner)
    assert not await repo.finish_cancelled(
        BacktestRunTransition(public_id, at, "worker", 2),
        worker_name=owner,
        claimed=True,
        allow_running=True,
    )
    assert not await repo.complete_run(
        BacktestRunTransition(public_id, at, "other", 2),
        _completion_artifacts(public_id),
        worker_name=other,
    )
    assert await repo.request_cancel(public_id, at, "operator", 1)
    assert not await repo.finish_cancelled(
        BacktestRunTransition(public_id, at, "other", 2), worker_name=other
    )
    assert not await repo.record_worker_exit(
        BacktestRunTransition(public_id, at, "observer", 3), "Wrong exit", worker_name=other
    )
    assert await repo.record_worker_exit(
        BacktestRunTransition(public_id, at, "observer", 4), "Worker exit", worker_name=owner
    )
    settled = await repo.get_current_run(public_id)
    assert settled is not None
    assert settled["status"] == "cancelled"
    assert settled["error"] is None
    assert settled["process_name"] == owner
    assert not await repo.get_result(public_id, as_of=at)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_first", [False, True])
async def test_direct_worker_failure_respects_owner_and_records_only_a_real_failure(
    tmp_path: Path, cancel_first: bool
) -> None:
    """Resolve a worker exception against its own current claim and cancellation state.

    Given:
        A direct worker that owns a running run, optionally already cancelled by its operator.
    When:
        Another session and the actual worker both report exceptions.
    Then:
        Only the worker settles the run and only a committed failure emits its diagnostic.

    Args:
        tmp_path: Private directory for disposable test files and databases.
        cancel_first: Whether the operator accepts cancellation before the failure.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    at = NOW + timedelta(seconds=1)
    assert await repo.start_run(public_id, at, "worker", 1)
    if cancel_first:
        assert await repo.request_cancel(public_id, at, "operator", 1)
    event = _completion_artifacts(public_id).events[0].copy()
    event["event_type"] = "run_failed"
    assert (
        await repo.record_worker_failure(
            BacktestRunTransition(public_id, at, "other", 1), "Not the owner", failure_event=event
        )
        is None
    )
    assert await repo.record_worker_failure(
        BacktestRunTransition(public_id, at, "worker", 2), "Engine failed", failure_event=event
    ) == ("cancelled" if cancel_first else "failed")
    assert (
        await repo.record_worker_failure(
            BacktestRunTransition(public_id, at, "worker", 3), "Late failure", failure_event=event
        )
        is None
    )
    current = await repo.get_current_run(public_id)
    assert current is not None
    assert current["error"] == (None if cancel_first else "Engine failed")
    assert [row["event_type"] for row in await repo.get_events(public_id, as_of=at)] == (
        [] if cancel_first else ["run_failed"]
    )


@pytest.mark.asyncio
async def test_worker_exit_racing_cancel_resolves_the_accepted_state(tmp_path: Path) -> None:
    """Settle an accepted cancellation even when the observer simultaneously sees an exit.

    Given:
        A running managed backtest.
    When:
        The operator and observer start independent writes for cancellation and worker exit.
    Then:
        If the request commits first, exit settles cancelled. Otherwise cancel is refused.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    at = NOW + timedelta(seconds=1)
    assert await repo.reserve_worker(public_id, at, "launcher", 1, worker_name="worker-1")
    assert await repo.start_run(public_id, at, "runner", 1, worker_name="worker-1")
    accepted, settled = await asyncio.gather(
        repo.request_cancel(public_id, at, "operator", 1),
        repo.record_worker_exit(
            BacktestRunTransition(public_id, at, "observer", 1),
            "Worker exit",
            worker_name="worker-1",
        ),
    )
    assert settled
    current = await repo.get_current_run(public_id)
    assert current is not None
    assert current["status"] == ("cancelled" if accepted else "failed")
    assert current["error"] == (None if accepted else "Worker exit")


@pytest.mark.asyncio
async def test_launch_failure_acknowledges_unassigned_prestart_cancellation(tmp_path: Path) -> None:
    """Retain an accepted pre-start cancellation when no managed worker could launch.

    Given:
        An unassigned pending run with an accepted cancellation.
    When:
        The launcher reports its failure.
    Then:
        The response contains the cancelled state and no launch diagnostic.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    assert await repo.request_cancel(public_id, NOW, "operator", 1)
    run = await repo.record_launch_failure(public_id, NOW, "launcher", 2, "Cannot spawn")
    assert run is not None
    assert run["status"] == "cancelled"
    assert run["error"] is None


@pytest.mark.asyncio
async def test_direct_start_rejection_requires_the_observed_pending_revision(
    tmp_path: Path,
) -> None:
    """Settle a racing cancellation only for the exact pending revision.

    Given:
        A direct start saw a pending run that an operator then cancelled.
    When:
        Start failures claim the wrong and the actual pending sequence.
    Then:
        Only the exact pending claim can acknowledge cancellation.

    Args:
        tmp_path: Private directory for disposable test files and databases.
    """
    repo = await _make_repo(tmp_path)
    public_id = await _create_transition_run(repo)
    assert await repo.request_cancel(public_id, NOW, "operator", 1)
    assert (
        await repo.reject_worker_start(
            BacktestRunTransition(public_id, NOW, "runner", 1),
            "Rejected",
            pending_session_id="launcher",
            pending_sequence_id=2,
        )
        is None
    )
    assert (
        await repo.reject_worker_start(
            BacktestRunTransition(public_id, NOW, "runner", 2),
            "Rejected",
            pending_session_id="launcher",
            pending_sequence_id=1,
        )
        == "cancelled"
    )


@pytest.mark.asyncio
async def test_get_run_not_found(tmp_path: Path) -> None:
    """Given: no runs, When: get_run, Then: None."""
    repo = await _make_repo(tmp_path)
    result = await repo.get_run("nonexistent", as_of=NOW)
    assert result is None


@pytest.mark.asyncio
async def test_list_runs_with_filters(tmp_path: Path) -> None:
    """Given: two runs, When: list with wallet filter, Then: one returned."""
    repo = await _make_repo(tmp_path)
    await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "sma",
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    await repo.create_run(
        {
            "wallet_public_id": "w-2",
            "strategy_name": "rsi",
            "instrument_public_id": "inst-2",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=2,
    )
    all_runs = await repo.list_runs(as_of=NOW + timedelta(seconds=1))
    assert len(all_runs) == 2

    w1_runs = await repo.list_runs(as_of=NOW + timedelta(seconds=1), wallet_public_id="w-1")
    assert len(w1_runs) == 1
    assert w1_runs[0]["strategy_name"] == "sma"

    sma_runs = await repo.list_runs(as_of=NOW + timedelta(seconds=1), strategy="rsi")
    assert len(sma_runs) == 1

    pending_runs = await repo.list_runs(as_of=NOW + timedelta(seconds=1), status="pending")
    assert len(pending_runs) == 2


@pytest.mark.asyncio
async def test_update_run_status_scd2(tmp_path: Path) -> None:
    """Given: pending run, When: update to running, Then: SCD2 close-insert."""
    repo = await _make_repo(tmp_path)
    _, pid = await repo.create_run(
        {
            "wallet_public_id": "w-1",
            "strategy_name": "test",
            "instrument_public_id": "inst-1",
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": NOW,
            "end_date": NOW,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    t2 = NOW + timedelta(seconds=5)
    new_id = await repo.update_run_status(
        pid, "running", bus_time=t2, session_id="s1", sequence_id=2, started_at=t2
    )
    assert new_id is not None
    run = await repo.get_run(pid, as_of=t2 + timedelta(seconds=1))
    assert run is not None
    assert run["status"] == "running"
    assert run["started_at"] == t2


@pytest.mark.asyncio
async def test_update_run_status_not_found(tmp_path: Path) -> None:
    """Given: no run, When: update, Then: None."""
    repo = await _make_repo(tmp_path)
    result = await repo.update_run_status(
        "nonexistent", "running", bus_time=NOW, session_id="s1", sequence_id=1
    )
    assert result is None


@pytest.mark.asyncio
async def test_insert_event(tmp_path: Path) -> None:
    """Given: run, When: insert event, Then: retrievable."""
    repo = await _make_repo(tmp_path)
    event_pid = await repo.insert_event(
        {
            "run_public_id": "run-1",
            "event_type": "started",
            "detail": {"candles": 500},
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    assert event_pid
    events = await repo.get_events("run-1", as_of=NOW + timedelta(seconds=1))
    assert len(events) == 1
    assert events[0]["event_type"] == "started"


@pytest.mark.asyncio
async def test_insert_signals_batch(tmp_path: Path) -> None:
    """Given: signal rows, When: batch insert, Then: all retrievable."""
    repo = await _make_repo(tmp_path)
    signals = [
        {
            "run_public_id": "run-1",
            "public_id": "00000000-0000-7000-8000-00000000000a",
            "signal_time": NOW,
            "signal_type": "buy",
            "instrument": "BTC-USD",
            "price": 50000.0,
            "indicators": {"sma": 49000},
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        {
            "run_public_id": "run-1",
            "public_id": "00000000-0000-7000-8000-00000000000b",
            "signal_time": NOW + timedelta(hours=1),
            "signal_type": "sell",
            "instrument": "BTC-USD",
            "price": 51000.0,
            "indicators": {"sma": 50500},
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": NOW,
        },
    ]
    await repo.insert_signals_batch(signals, bus_time=NOW, session_id="s1", sequence_id=10)
    result = await repo.get_signals("run-1", as_of=NOW + timedelta(seconds=1))
    assert len(result) == 2
    assert result[0]["signal_type"] == "buy"
    assert result[1]["signal_type"] == "sell"
    assert {r["public_id"] for r in result} == {
        "00000000-0000-7000-8000-00000000000a",
        "00000000-0000-7000-8000-00000000000b",
    }


@pytest.mark.asyncio
async def test_insert_trades_batch(tmp_path: Path) -> None:
    """Given: trade rows, When: batch insert, Then: all retrievable."""
    repo = await _make_repo(tmp_path)
    trades = [
        {
            "run_public_id": "run-1",
            "executed_at": NOW,
            "instrument": "BTC-USD",
            "side": "buy",
            "quantity": 0.5,
            "price": 50000.0,
            "fee": 25.0,
            "pnl": None,
            "position_after": 0.5,
            "signal_public_id": "00000000-0000-7000-8000-00000000beef",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        {
            "run_public_id": "run-1",
            "executed_at": NOW + timedelta(minutes=5),
            "instrument": "BTC-USD",
            "side": "sell",
            "quantity": 0.5,
            "price": 51000.0,
            "fee": 25.0,
            "pnl": 475.0,
            "position_after": 0.0,
            "signal_public_id": None,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": NOW,
        },
    ]
    await repo.insert_trades_batch(trades, bus_time=NOW, session_id="s1", sequence_id=20)
    result = await repo.get_trades("run-1", as_of=NOW + timedelta(seconds=1))
    assert len(result) == 2
    assert result[0]["side"] == "buy"
    assert result[0]["signal_public_id"] == "00000000-0000-7000-8000-00000000beef"
    assert result[1]["signal_public_id"] is None


@pytest.mark.asyncio
async def test_insert_equity_points_batch(tmp_path: Path) -> None:
    """Given: equity rows, When: batch insert, Then: all retrievable."""
    repo = await _make_repo(tmp_path)
    points = [
        {
            "run_public_id": "run-1",
            "point_time": NOW,
            "equity": 10000.0,
            "cash": 10000.0,
            "position_value": 0.0,
            "drawdown": 0.0,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        {
            "run_public_id": "run-1",
            "point_time": NOW + timedelta(hours=1),
            "equity": 10500.0,
            "cash": 5500.0,
            "position_value": 5000.0,
            "drawdown": 0.0,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": NOW,
        },
    ]
    await repo.insert_equity_points_batch(points, bus_time=NOW, session_id="s1", sequence_id=30)
    result = await repo.get_equity_points("run-1", as_of=NOW + timedelta(seconds=1))
    assert len(result) == 2
    assert result[0]["equity"] == pytest.approx(10000.0)
    assert result[1]["equity"] == pytest.approx(10500.0)


@pytest.mark.asyncio
async def test_get_equity_points_pagination(tmp_path: Path) -> None:
    """get_equity_points respects limit and after cursor."""
    repo = await _make_repo(tmp_path)
    base_time = NOW
    points = [
        {
            "run_public_id": "run-1",
            "point_time": base_time + timedelta(minutes=i),
            "equity": 10000.0 + i,
            "cash": 10000.0,
            "position_value": 0.0,
            "drawdown": 0.0,
            "session_id": "s1",
            "sequence_id": i + 1,
            "timestamp": base_time,
        }
        for i in range(5)
    ]
    await repo.insert_equity_points_batch(
        points, bus_time=base_time, session_id="s1", sequence_id=99
    )
    limited = await repo.get_equity_points("run-1", as_of=base_time + timedelta(hours=1), limit=2)
    assert len(limited) == 2
    assert limited[0]["equity"] == pytest.approx(10000.0)
    cursor = base_time + timedelta(minutes=1)
    after = await repo.get_equity_points(
        "run-1", as_of=base_time + timedelta(hours=1), after=cursor
    )
    assert [p["equity"] for p in after] == pytest.approx([10002.0, 10003.0, 10004.0])


@pytest.mark.asyncio
async def test_insert_and_get_result(tmp_path: Path) -> None:
    """Given: result metrics, When: insert + get, Then: round-trip."""
    repo = await _make_repo(tmp_path)
    pid = await repo.insert_result(
        {
            "run_public_id": "run-1",
            "total_trades": 42,
            "winning_trades": 25,
            "losing_trades": 17,
            "total_pnl": 1500.0,
            "max_drawdown": 0.12,
            "final_equity": 11500.0,
            "max_equity": 12000.0,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=40,
    )
    assert pid
    result = await repo.get_result("run-1", as_of=NOW + timedelta(seconds=1))
    assert result is not None
    assert result["total_trades"] == 42
    assert result["total_pnl"] == pytest.approx(1500.0)


@pytest.mark.asyncio
async def test_insert_and_get_result_advanced_metrics_round_trip(tmp_path: Path) -> None:
    """Given: all 8 advanced typed metrics, When: insert + get, Then: non-null round-trip."""
    repo = await _make_repo(tmp_path)
    await repo.insert_result(
        {
            "run_public_id": "run-2",
            "total_trades": 5,
            "winning_trades": 3,
            "losing_trades": 2,
            "total_pnl": 100.0,
            "max_drawdown": 0.05,
            "sharpe_ratio": 1.2,
            "win_rate": 0.6,
            "profit_factor": 2.0,
            "final_equity": 10100.0,
            "max_equity": 10200.0,
            "sortino_ratio": 1.8,
            "cagr": 0.12,
            "calmar_ratio": 2.4,
            "expectancy": 20.0,
            "avg_trade_pnl": 20.0,
            "max_drawdown_duration_seconds": 3600.0,
            "exposure_ratio": 0.75,
            "turnover_ratio": 3.5,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=41,
    )
    result = await repo.get_result("run-2", as_of=NOW + timedelta(seconds=1))
    assert result is not None
    assert result["sortino_ratio"] == pytest.approx(1.8)
    assert result["cagr"] == pytest.approx(0.12)
    assert result["calmar_ratio"] == pytest.approx(2.4)
    assert result["expectancy"] == pytest.approx(20.0)
    assert result["avg_trade_pnl"] == pytest.approx(20.0)
    assert result["max_drawdown_duration_seconds"] == pytest.approx(3600.0)
    assert result["exposure_ratio"] == pytest.approx(0.75)
    assert result["turnover_ratio"] == pytest.approx(3.5)


@pytest.mark.asyncio
async def test_insert_result_advanced_metrics_default_none(tmp_path: Path) -> None:
    """Given: omitted advanced fields, When: insert + get, Then: all 8 read back as None."""
    repo = await _make_repo(tmp_path)
    await repo.insert_result(
        {
            "run_public_id": "run-3",
            "total_trades": 0,
            "winning_trades": 0,
            "losing_trades": 0,
            "total_pnl": 0.0,
            "max_drawdown": 0.0,
            "final_equity": 10000.0,
            "max_equity": 10000.0,
            "session_id": "s1",
            "sequence_id": 3,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=42,
    )
    result = await repo.get_result("run-3", as_of=NOW + timedelta(seconds=1))
    assert result is not None
    for name in (
        "sortino_ratio",
        "cagr",
        "calmar_ratio",
        "expectancy",
        "avg_trade_pnl",
        "max_drawdown_duration_seconds",
        "exposure_ratio",
        "turnover_ratio",
    ):
        assert result[name] is None, f"{name} should default to None"


@pytest.mark.asyncio
async def test_get_result_not_found(tmp_path: Path) -> None:
    """Given: no result, When: get_result, Then: None."""
    repo = await _make_repo(tmp_path)
    result = await repo.get_result("nonexistent", as_of=NOW)
    assert result is None


@pytest.mark.asyncio
async def test_create_and_get_comparison_round_trip(tmp_path: Path) -> None:
    """Insert a comparison row and read it back through both lookup paths.

    Given: A persisted backtest_comparisons row,
    When: get_comparison and get_comparison_by_pair are queried,
    Then: Both return the same projection with all fields preserved.
    """
    repo = await _make_repo(tmp_path)
    _id, public_id = await repo.create_comparison(
        row={
            "wallet_public_id": "wallet-1",
            "operator_public_id": "op-1",
            "created_by_user_id": "user-1",
            "run_a_public_id": "run-aa",
            "run_b_public_id": "run-bb",
            "config_hash": "h" * 64,
            "pairing_mode": "auto",
            "anchor_run_public_id": None,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": NOW,
        },
        bus_time=NOW,
        session_id="s1",
        sequence_id=1,
    )
    by_id = await repo.get_comparison(public_id, as_of=NOW + timedelta(seconds=1))
    assert by_id is not None
    assert by_id["run_a_public_id"] == "run-aa"
    assert by_id["run_b_public_id"] == "run-bb"
    assert by_id["pairing_mode"] == "auto"

    by_pair = await repo.get_comparison_by_pair(
        "run-aa", "run-bb", "wallet-1", as_of=NOW + timedelta(seconds=1)
    )
    assert by_pair is not None
    assert by_pair["public_id"] == public_id


@pytest.mark.asyncio
async def test_get_comparison_not_found(tmp_path: Path) -> None:
    """Unknown public_id returns None.

    Given: An empty backtest_comparisons table,
    When: get_comparison is called with a missing public_id,
    Then: None is returned.
    """
    repo = await _make_repo(tmp_path)
    result = await repo.get_comparison("missing", as_of=NOW)
    assert result is None


@pytest.mark.asyncio
async def test_get_comparison_by_pair_not_found(tmp_path: Path) -> None:
    """Unknown pair returns None.

    Given: An empty backtest_comparisons table,
    When: get_comparison_by_pair is called,
    Then: None is returned.
    """
    repo = await _make_repo(tmp_path)
    result = await repo.get_comparison_by_pair("a", "b", "wallet-1", as_of=NOW)
    assert result is None


@pytest.mark.asyncio
async def test_list_runs_filter_by_config_hash(tmp_path: Path) -> None:
    """list_runs accepts a config_hash filter and only returns matching rows.

    Given: Two runs with different config_hash values,
    When: list_runs is queried with one of the hashes,
    Then: Only the matching run is returned.
    """
    repo = await _make_repo(tmp_path)
    for i, ch in enumerate(("hash-aaaa" + "0" * 55, "hash-bbbb" + "0" * 55)):
        await repo.create_run(
            {
                "wallet_public_id": "w-1",
                "strategy_name": "test",
                "instrument_public_id": f"inst-{i}",
                "exchange": "kraken",
                "timeframe": "1h",
                "start_date": NOW,
                "end_date": NOW,
                "config_hash": ch,
                "session_id": "s1",
                "sequence_id": i,
                "timestamp": NOW,
            },
            bus_time=NOW,
            session_id="s1",
            sequence_id=i,
        )
    rows = await repo.list_runs(
        as_of=NOW + timedelta(seconds=1),
        wallet_public_id="w-1",
        config_hash="hash-aaaa" + "0" * 55,
    )
    assert len(rows) == 1
    assert rows[0]["instrument_public_id"] == "inst-0"


@pytest.mark.asyncio
async def test_list_comparisons_wallet_scoped(tmp_path: Path) -> None:
    """Listing only returns comparisons for the requested wallet.

    Given: Three comparisons across two wallets,
    When: list_comparisons is called for wallet-1,
    Then: Only the two wallet-1 rows are returned, newest first.
    """
    repo = await _make_repo(tmp_path)
    for i, wallet in enumerate(("wallet-1", "wallet-2", "wallet-1")):
        await repo.create_comparison(
            row={
                "wallet_public_id": wallet,
                "operator_public_id": None,
                "created_by_user_id": None,
                "run_a_public_id": f"a-{i}",
                "run_b_public_id": f"b-{i}",
                "config_hash": None,
                "pairing_mode": "manual",
                "anchor_run_public_id": None,
                "session_id": "s1",
                "sequence_id": i,
                "timestamp": NOW + timedelta(seconds=i),
            },
            bus_time=NOW + timedelta(seconds=i),
            session_id="s1",
            sequence_id=i,
        )
    rows = await repo.list_comparisons(
        as_of=NOW + timedelta(minutes=1), wallet_public_id="wallet-1"
    )
    assert len(rows) == 2
    assert all(r["wallet_public_id"] == "wallet-1" for r in rows)
    assert rows[0]["timestamp"] >= rows[1]["timestamp"]
