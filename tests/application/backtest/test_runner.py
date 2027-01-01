"""Tests for BacktestRunnerProcess lifecycle orchestration."""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import IntegrityError

import snapper.data.repository as repo_module
from snapper.application.backtest import runner as runner_module
from snapper.application.backtest.config import BacktestExecutionMode
from snapper.application.backtest.progress import publish_worker_progress
from snapper.application.backtest.runner import BacktestRunnerProcess
from snapper.application.backtest.runner import noop_publish
from snapper.application.backtest.runner import run_to_config_dict
from snapper.core.types import ExchangeEnum
from snapper.data.backtest_conflict import SINGLE_RUNNING_INDEX
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.repository_types import BacktestRunRow
from snapper.messaging.schemas.data import BacktestProgressData

NOW = datetime(2026, 4, 14, 12, 0, 0, tzinfo=UTC)


def _make_run_row(
    public_id: str = "run-1",
    status: str = "pending",
    strategy_name: str = "sma_cross",
) -> BacktestRunRow:
    """Build a minimal BacktestRunRow for tests."""
    return BacktestRunRow(
        public_id=public_id,
        timestamp=NOW,
        session_id="s1",
        sequence_id=1,
        wallet_public_id="w-1",
        operator_public_id=None,
        strategy_name=strategy_name,
        strategy_params={"fast": 10},
        instrument_public_id="019eda8d-9d34-73de-b365-920301e26549",
        instrument="BTC-USD",
        exchange="kraken",
        mode="paper",
        timeframe="1h",
        start_date=NOW,
        end_date=NOW + timedelta(days=30),
        initial_cash=10000.0,
        status=status,
        execution_mode="direct_db",
        fill_model="market",
        slippage_bps=0.0,
        commission_bps=0.0,
        config_hash=None,
        target_execution_exchange=None,
        created_by_user_id=None,
        started_at=None,
        completed_at=None,
        error=None,
        process_name=None,
    )


class TestRunToConfigDict:
    """Tests for run_to_config_dict helper."""

    def test_converts_flat_row_to_nested_instruments(self) -> None:
        """Flat exchange+instrument → nested dict for BacktestConfig."""
        row = _make_run_row()
        result = run_to_config_dict(row)
        assert result["instruments"] == {"kraken": ["BTC-USD"]}
        assert result["strategy_class"] == "sma_cross"
        assert result["initial_balance"] == 10000.0
        assert result["wallet_public_id"] == "w-1"
        assert result["timeframe"] == "1h"

    def test_preserves_strategy_params(self) -> None:
        """Strategy params round-trip correctly."""
        row = _make_run_row()
        result = run_to_config_dict(row)
        assert result["strategy_params"] == {"fast": 10}

    @pytest.mark.parametrize("stored", [None, True, False])
    def test_preserves_persisted_funding_policy(self, stored: bool | None) -> None:
        """Keep the funding policy that applied when a Futures run was created.

        Given: A stored Futures run with a legacy omission or an explicit funding switch.
        When: Translating the row into worker configuration.
        Then: A legacy omission uses the old default and explicit choices survive.
        """
        row = _make_run_row()
        row["exchange"] = ExchangeEnum.KRAKEN_FUTURES
        if stored is not None:
            row["strategy_params"]["_backtest"] = {"accrue_funding": stored}

        result = run_to_config_dict(row)

        assert result["strategy_params"] == {
            "fast": 10,
            "_backtest": {"accrue_funding": stored is True},
        }

    def test_operator_public_id_none(self) -> None:
        """None operator_public_id passes through."""
        row = _make_run_row()
        result = run_to_config_dict(row)
        assert result["operator_public_id"] is None

    def test_target_execution_exchange_none_passes_through(self) -> None:
        """Default-None target_execution_exchange round-trips."""
        row = _make_run_row()
        result = run_to_config_dict(row)
        assert result["target_execution_exchange"] is None

    def test_target_execution_exchange_persisted_round_trip(self) -> None:
        """Cross-asset target venue round-trips from DB row to config dict."""
        row = _make_run_row()
        row["target_execution_exchange"] = ExchangeEnum.KRAKEN
        result = run_to_config_dict(row)
        assert result["target_execution_exchange"] == ExchangeEnum.KRAKEN

    def test_archived_instrument_uuid_without_symbol_raises(self) -> None:
        """A UUID row whose Symbol join yields nothing (archived) raises.

        The candle read path keys off the native symbol, so an archived
        instrument public_id that no longer resolves cannot be re-executed.
        """
        row = _make_run_row()
        row["instrument"] = None
        with pytest.raises(ValueError, match="no resolvable instrument symbol"):
            run_to_config_dict(row)

    def test_legacy_symbol_row_uses_stored_value(self) -> None:
        """A legacy row (native symbol stored, no joined ticker) falls back to it.

        Rows created before instrument public_ids were persisted held the native
        symbol directly in ``instrument_public_id``; the config keys candles off
        that symbol rather than raising.
        """
        row = _make_run_row()
        row["instrument"] = None
        row["instrument_public_id"] = "BTC-USD"
        result = run_to_config_dict(row)
        assert result["instruments"] == {"kraken": ["BTC-USD"]}


class TestBacktestRunnerProcess:
    """Tests for BacktestRunnerProcess lifecycle."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("db_url", [None, "sqlite://"])
    @patch("snapper.application.backtest.runner.get_repository")
    async def test_run_not_found_aborts(self, mock_get_repo: MagicMock, db_url: str | None) -> None:
        """Resolve bootstrap locally unless overridden and abort if the run is absent.

        Args:
            mock_get_repo: Database repository factory patched for the runner.
            db_url: Database override passed to the runner.
        """
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        with (
            patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls,
            patch("snapper.application.backtest.runner.get_bootstrap_settings") as mock_bootstrap,
        ):
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=None)
            mock_bt_repo_cls.return_value = mock_bt_repo
            mock_bootstrap.return_value.db_url = "sqlite+aiosqlite:///worker-test.db"

            runner = BacktestRunnerProcess(run_public_id="nonexistent", db_url=db_url)
            await runner.start()

            mock_get_repo.assert_called_once_with(db_url or mock_bootstrap.return_value.db_url)
            mock_bt_repo.insert_event.assert_not_called()
            mock_bt_repo.record_worker_failure.assert_not_called()

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.BacktestRepository")
    async def test_lost_worker_claim_leaves_no_start_event(
        self, mock_bt_repo_cls: MagicMock, mock_get_repo: MagicMock
    ) -> None:
        """A worker which loses the reservation leaves the winner's lifecycle untouched.

        Args:
            mock_bt_repo_cls: Repository constructor patched for the runner.
            mock_get_repo: Database repository factory patched for the runner.
        """
        mock_get_repo.return_value.session_factory = MagicMock()
        repository = AsyncMock()
        repository.get_current_run.return_value = _make_run_row()
        repository.start_run.return_value = False
        repository.finish_cancelled.return_value = False
        mock_bt_repo_cls.return_value = repository

        runner = BacktestRunnerProcess(
            run_public_id="run-1", db_url="sqlite://", worker_name="duplicate"
        )
        await runner.start()

        repository.start_run.assert_awaited_once()
        assert repository.start_run.await_args.kwargs["worker_name"] == "duplicate"
        repository.insert_event.assert_not_awaited()
        repository.record_worker_failure.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    async def test_cancel_requested_before_start_short_circuits(
        self,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Cancel request received while pending must skip the engine entirely."""
        run = _make_run_row(status="cancel_requested")
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.finish_cancelled = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            await runner.start()

            mock_engine_cls.assert_not_called()
            mock_bt_repo.insert_event.assert_not_called()
            mock_bt_repo.finish_cancelled.assert_awaited_once()
            assert mock_bt_repo.finish_cancelled.await_args.args[0].public_id == "run-1"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", [None, "managed-worker"])
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_single_running_conflict_marks_failed_without_starting_engine(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
        owner: str | None,
    ) -> None:
        """Reject a concurrent run before the engine starts.

        Given: A direct or managed worker that attempts to claim a pending backtest.
        When: Another owner holds the single-running slot in the database.
        Then: The worker settles only its own attempt and skips the engine.

        Args:
            mock_config_cls: Configuration validator patched for the runner.
            mock_engine_cls: Engine constructor patched for the runner.
            mock_get_repo: Database repository factory patched for the runner.
            owner: Reserved managed occurrence, or None for a direct worker.
        """
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config_cls.model_validate.return_value = mock_config

        driver = UniqueViolationError("duplicate key value violates unique constraint")
        driver.constraint_name = SINGLE_RUNNING_INDEX
        orig = AsyncAdapt_asyncpg_dbapi.IntegrityError("duplicate key", driver)
        conflict = IntegrityError("UPDATE backtest_runs", {}, orig)

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.start_run = AsyncMock(side_effect=conflict)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(
                run_public_id="run-1", db_url="sqlite://", worker_name=owner
            )
            await runner.start()

            mock_engine_cls.assert_not_called()
            mock_bt_repo.start_run.assert_awaited_once()
            mock_bt_repo.insert_event.assert_not_awaited()
            write = (
                mock_bt_repo.reject_worker_start
                if owner is None
                else mock_bt_repo.record_worker_failure
            )
            write.assert_awaited_once()
            assert "another backtest is already running" in write.await_args.args[-1]

    @pytest.mark.asyncio
    async def test_interrupted_claim_preserves_occurrence_ownership(self) -> None:
        """Only a direct caller can settle its own interrupted running claim.

        Given: Cancellation interrupts the claim transaction for a direct or managed run.
        When: The runner is unwound.
        Then: The direct owner attempts to settle its claim and the managed owner defers to the supervisor.
        """
        row = _make_run_row()
        for owner in (None, "managed-worker"):
            repository = AsyncMock(spec=BacktestRepository)
            repository.start_run.side_effect = asyncio.CancelledError()
            repository.finish_cancelled.return_value = False
            worker = BacktestRunnerProcess(row["public_id"], worker_name=owner)
            with pytest.raises(asyncio.CancelledError):
                await worker._claim_pending_run(repository, row, NOW)
            assert repository.finish_cancelled.await_count == int(owner is None)
            repository.insert_event.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_unrelated_integrity_error_is_reraised(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """IntegrityError is re-raised when it is not the single-running conflict."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config_cls.model_validate.return_value = mock_config

        orig = MagicMock()
        orig.constraint_name = "uq_other"
        orig.sqlstate = "23505"
        unrelated = IntegrityError("UPDATE backtest_runs", {}, orig)

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.start_run = AsyncMock(side_effect=unrelated)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            with pytest.raises(IntegrityError):
                await runner.start()

        mock_engine_cls.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("terminal_notify_raises", [False, True])
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_happy_path_pending_to_completed(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
        terminal_notify_raises: bool,
    ) -> None:
        """Persist completion even if the terminal notification fails."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config.initial_balance = 10000.0
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_portfolio = MagicMock()
        mock_engine.run = AsyncMock(return_value=(mock_portfolio, {"BTC-USD": 50000.0}))
        mock_engine_cls.return_value = mock_engine

        async def publish(topic: str, _data: BacktestProgressData) -> None:
            """Simulate a notification failure only after artifacts are committed."""
            if terminal_notify_raises and topic.endswith(".completed"):
                raise OSError("progress pipe closed")

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.complete_run = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(
                run_public_id="run-1", db_url="sqlite://", progress_publish=publish
            )
            await runner.start()

            mock_bt_repo.insert_event.assert_awaited_once()
            assert mock_bt_repo.insert_event.await_args.kwargs["row"]["event_type"] == "run_started"
            mock_bt_repo.start_run.assert_awaited_once()
            mock_bt_repo.complete_run.assert_awaited_once()
            mock_bt_repo.record_worker_failure.assert_not_awaited()
            artifacts = mock_bt_repo.complete_run.await_args.args[1]
            assert {event["detail"]["metric"] for event in artifacts.events} == {
                "max_drawdown_duration_seconds",
                "exposure_ratio",
                "turnover_ratio",
            }

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.ZmqReplayEngine")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_zmq_replay_mode_selects_zmq_engine(
        self,
        mock_config_cls: MagicMock,
        mock_direct_engine_cls: MagicMock,
        mock_zmq_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """ZMQ replay runs instantiate ZmqReplayEngine instead of DirectDbEngine."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config.initial_balance = 10000.0
        mock_config.execution_mode = BacktestExecutionMode.ZMQ_REPLAY
        mock_config.cancel_poll_ms = 250
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_engine.run = AsyncMock(return_value=(MagicMock(), {}))
        mock_zmq_engine_cls.return_value = mock_engine

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.complete_run = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            await runner.start()

        mock_zmq_engine_cls.assert_called_once()
        mock_direct_engine_cls.assert_not_called()

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_failure_path_records_error(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Engine failure transitions run to failed with error."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_engine.run = AsyncMock(side_effect=RuntimeError("candle fetch failed"))
        mock_engine_cls.return_value = mock_engine

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            with pytest.raises(RuntimeError, match="candle fetch failed"):
                await runner.start()

            mock_bt_repo.start_run.assert_awaited_once()
            mock_bt_repo.record_worker_failure.assert_awaited_once()
            failure = mock_bt_repo.record_worker_failure.await_args.kwargs
            assert failure["error"] == "candle fetch failed"
            mock_bt_repo.insert_event.assert_awaited_once()
            assert failure["failure_event"]["event_type"] == "run_failed"
            assert failure["failure_event"]["detail"]["error"] == "candle fetch failed"

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_artifacts_persisted_with_metrics(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Persist the collected artifacts and computed performance metrics.

        Given: A completed run with collected signals, trades, and equity.
        When: The runner persists the simulation result.
        Then: The stored row contains the computed ratios and empty execution counters.
        """
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config.initial_balance = 10000.0
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_portfolio = MagicMock()
        mock_engine.run = AsyncMock(return_value=(mock_portfolio, {}))
        mock_engine_cls.return_value = mock_engine

        with (
            patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls,
            patch("snapper.application.backtest.runner.ResultCollector") as mock_collector_cls,
            patch("snapper.application.backtest.runner.compute_metrics") as mock_compute,
        ):
            mock_collector = MagicMock()
            mock_collector.signals = [{"signal": "data"}]
            mock_collector.trades = [{"trade": "data"}]
            mock_collector.equity_points = [{"eq": "data"}]
            mock_collector.result_extra_metrics.return_value = {}
            mock_collector_cls.return_value = mock_collector

            mock_metrics = MagicMock()
            mock_metrics.total_trades = 5
            mock_metrics.winning_trades = 3
            mock_metrics.losing_trades = 2
            mock_metrics.total_pnl = 500.0
            mock_metrics.max_drawdown = 0.1
            mock_metrics.sharpe_ratio = 1.5
            mock_metrics.win_rate = 0.6
            mock_metrics.profit_factor = 3.0
            mock_metrics.final_equity = 10500.0
            mock_metrics.max_equity = 11000.0
            mock_metrics.sortino_ratio = 2.0
            mock_metrics.cagr = 0.5
            mock_metrics.calmar_ratio = 5.0
            mock_metrics.expectancy = 100.0
            mock_metrics.avg_trade_pnl = 100.0
            mock_metrics.max_drawdown_duration_seconds = 3600.0
            mock_metrics.exposure_ratio = 0.8
            mock_metrics.turnover_ratio = 2.5
            mock_metrics.warnings = []
            mock_compute.return_value = mock_metrics

            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.complete_run = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            await runner.start()

            mock_bt_repo.complete_run.assert_awaited_once()
            artifacts = mock_bt_repo.complete_run.await_args.args[1]
            assert artifacts.signals and artifacts.trades and artifacts.equity_points
            result_row = artifacts.result
            assert result_row["total_trades"] == 5
            assert result_row["cagr"] == 0.5
            assert result_row["sortino_ratio"] == 2.0
            assert result_row["max_drawdown_duration_seconds"] == 3600.0
            assert result_row["exposure_ratio"] == 0.8
            assert result_row["turnover_ratio"] == 2.5
            assert result_row["extra_metrics"] == {}

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_artifacts_persisted_with_cross_asset_blocked_fill_metrics(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Persist the collector's additional execution metrics.

        Given: A completed run whose collector reports a blocked-fill count.
        When: The runner persists the simulation result.
        Then: The result row contains the collector's positive count.
        """
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config.initial_balance = 10000.0
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_portfolio = MagicMock()
        mock_engine.run = AsyncMock(return_value=(mock_portfolio, {}))
        mock_engine_cls.return_value = mock_engine

        with (
            patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls,
            patch("snapper.application.backtest.runner.ResultCollector") as mock_collector_cls,
            patch("snapper.application.backtest.runner.compute_metrics") as mock_compute,
        ):
            mock_collector = MagicMock()
            mock_collector.signals = []
            mock_collector.trades = []
            mock_collector.equity_points = []
            mock_collector.result_extra_metrics.return_value = {"cross_asset_blocked_fills": 3}
            mock_collector_cls.return_value = mock_collector

            mock_metrics = MagicMock()
            mock_metrics.total_trades = 0
            mock_metrics.winning_trades = 0
            mock_metrics.losing_trades = 0
            mock_metrics.total_pnl = 0.0
            mock_metrics.max_drawdown = 0.0
            mock_metrics.sharpe_ratio = 0.0
            mock_metrics.win_rate = 0.0
            mock_metrics.profit_factor = 0.0
            mock_metrics.final_equity = 10000.0
            mock_metrics.max_equity = 10000.0
            mock_metrics.sortino_ratio = 0.0
            mock_metrics.cagr = 0.0
            mock_metrics.calmar_ratio = 0.0
            mock_metrics.expectancy = 0.0
            mock_metrics.avg_trade_pnl = 0.0
            mock_metrics.max_drawdown_duration_seconds = 0.0
            mock_metrics.exposure_ratio = 0.0
            mock_metrics.turnover_ratio = 0.0
            mock_metrics.warnings = []
            mock_compute.return_value = mock_metrics

            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.complete_run = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            await runner.start()

            mock_bt_repo.complete_run.assert_awaited_once()
            result_row = mock_bt_repo.complete_run.await_args.args[1].result
            assert result_row["extra_metrics"] == {"cross_asset_blocked_fills": 3}

    def test_get_status_returns_run_id(self) -> None:
        """get_status() includes run_public_id."""
        runner = BacktestRunnerProcess(run_public_id="run-abc", db_url="sqlite://")
        assert runner.get_status() == {"run_public_id": "run-abc"}

    def test_get_default_parameters_empty(self) -> None:
        """Default parameters are empty — all params from API handler."""
        params = BacktestRunnerProcess.get_default_parameters(MagicMock())
        assert params == {}

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_empty_collector_skips_batch_inserts(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Empty collector buffers skip batch insert calls."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config.initial_balance = 10000.0
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_portfolio = MagicMock()
        mock_engine.run = AsyncMock(return_value=(mock_portfolio, {}))
        mock_engine_cls.return_value = mock_engine

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo.complete_run = AsyncMock(return_value=True)
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            await runner.start()

            mock_bt_repo.complete_run.assert_awaited_once()
            artifacts = mock_bt_repo.complete_run.await_args.args[1]
            assert not artifacts.signals
            assert not artifacts.trades
            assert not artifacts.equity_points

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_config_validation_failure_transitions_to_failed(
        self,
        mock_config_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """Invalid config after claiming the run records an owned failure."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config_cls.model_validate.side_effect = ValueError("bad strategy")

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            with pytest.raises(ValueError, match="bad strategy"):
                await runner.start()

            mock_bt_repo.start_run.assert_awaited_once()
            mock_bt_repo.insert_event.assert_not_awaited()
            mock_bt_repo.record_worker_failure.assert_awaited_once()
            assert mock_bt_repo.record_worker_failure.await_args.kwargs["error"] == "bad strategy"

    @pytest.mark.asyncio
    @patch("snapper.application.backtest.runner.get_repository")
    @patch("snapper.application.backtest.runner.DirectDbEngine")
    @patch("snapper.application.backtest.runner.BacktestConfig")
    async def test_cancellation_transitions_to_cancelled(
        self,
        mock_config_cls: MagicMock,
        mock_engine_cls: MagicMock,
        mock_get_repo: MagicMock,
    ) -> None:
        """A direct caller cancelling the task records cancellation and still receives the error."""
        run = _make_run_row()
        mock_repo = MagicMock()
        mock_repo.session_factory = MagicMock()
        mock_get_repo.return_value = mock_repo

        mock_config = MagicMock()
        mock_config.strategy_class = "sma_cross"
        mock_config_cls.model_validate.return_value = mock_config

        mock_engine = AsyncMock()
        mock_engine.run = AsyncMock(side_effect=asyncio.CancelledError())
        mock_engine_cls.return_value = mock_engine

        with patch("snapper.application.backtest.runner.BacktestRepository") as mock_bt_repo_cls:
            mock_bt_repo = AsyncMock()
            mock_bt_repo.get_current_run = AsyncMock(return_value=run)
            mock_bt_repo.insert_event = AsyncMock(return_value="evt-1")
            mock_bt_repo_cls.return_value = mock_bt_repo

            runner = BacktestRunnerProcess(run_public_id="run-1", db_url="sqlite://")
            with pytest.raises(asyncio.CancelledError):
                await runner.start()

            mock_bt_repo.start_run.assert_awaited_once()
            mock_bt_repo.finish_cancelled.assert_awaited_once()
            assert mock_bt_repo.finish_cancelled.await_args.kwargs["allow_running"] is True
            mock_bt_repo.complete_run.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("termination", ["commit", "cancel", "failure", "lost"])
async def test_managed_engine_settles_only_an_owned_cancellation(
    termination: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Publish cancellation only when the worker settles the current revision.

    Given: A managed runner owns a run and has started emitting progress.
    When: Its result loses the commit race, its engine is interrupted, or its engine fails.
    Then: The durable outcome determines the terminal event and entry-point outcome.

    Args:
        termination: Fault or rejected completion returned by the worker dependencies.
        monkeypatch: Fixture for the worker repository and engine stubs.
    """
    repository = AsyncMock(spec=BacktestRepository)
    repository.get_current_run.return_value = _make_run_row()
    repository.start_run.return_value = True
    repository.complete_run.return_value = False
    repository.finish_cancelled.return_value = termination != "lost"
    repository.record_worker_failure.return_value = (
        "cancelled" if termination == "failure" else None
    )
    monkeypatch.setattr(runner_module, "get_repository", MagicMock())
    monkeypatch.setattr(runner_module, "BacktestRepository", MagicMock(return_value=repository))
    config = MagicMock(execution_mode=BacktestExecutionMode.DIRECT_DB, strategy_class="sma_cross")
    monkeypatch.setattr(
        runner_module.BacktestConfig, "model_validate", MagicMock(return_value=config)
    )
    engine = AsyncMock()
    engine.run.side_effect = {
        "commit": None,
        "cancel": asyncio.CancelledError(),
        "failure": RuntimeError("engine failure after operator cancellation"),
        "lost": RuntimeError("engine failure after losing ownership"),
    }[termination]
    monkeypatch.setattr(runner_module, "DirectDbEngine", MagicMock(return_value=engine))
    publish = AsyncMock()
    worker = BacktestRunnerProcess("run-1", "sqlite://", publish, worker_name="owner")

    if termination == "lost":
        with pytest.raises(RuntimeError, match="losing ownership"):
            await worker.start()
        assert [call.args[1].event for call in publish.await_args_list] == ["started"]
    else:
        await worker.start()
        assert [call.args[1].event for call in publish.await_args_list] == ["started", "cancelled"]
    assert repository.complete_run.await_count == int(termination == "commit")
    assert repository.finish_cancelled.await_count == int(termination in {"commit", "cancel"})


class TestReconcileStaleRuns:
    """Tests for BacktestRepository.reconcile_stale_runs."""

    @pytest.mark.asyncio
    async def test_no_stale_runs(self, tmp_path: Path) -> None:
        """No stale runs returns 0."""
        repo = await _make_bt_repo(tmp_path)
        count = await repo.reconcile_stale_runs(bus_time=NOW, session_id="s1", sequence_id=1)
        assert count == 0

    @pytest.mark.asyncio
    async def test_pending_run_marked_failed(self, tmp_path: Path) -> None:
        """Pending run is transitioned to failed."""
        repo = await _make_bt_repo(tmp_path)
        _, pid = await repo.create_run(_insert_row(), bus_time=NOW, session_id="s1", sequence_id=1)
        count = await repo.reconcile_stale_runs(
            bus_time=NOW + timedelta(seconds=5),
            session_id="s1",
            sequence_id=10,
        )
        assert count == 1
        run = await repo.get_run(pid, as_of=NOW + timedelta(seconds=10))
        assert run is not None
        assert run["status"] == "failed"
        assert "Orphaned" in (run["error"] or "")

    @pytest.mark.asyncio
    async def test_running_run_marked_failed(self, tmp_path: Path) -> None:
        """Running run is transitioned to failed."""
        repo = await _make_bt_repo(tmp_path)
        _, pid = await repo.create_run(_insert_row(), bus_time=NOW, session_id="s1", sequence_id=1)
        t2 = NOW + timedelta(seconds=2)
        await repo.update_run_status(
            pid, "running", bus_time=t2, session_id="s1", sequence_id=2, started_at=t2
        )
        count = await repo.reconcile_stale_runs(
            bus_time=t2 + timedelta(seconds=5),
            session_id="s1",
            sequence_id=10,
        )
        assert count == 1
        run = await repo.get_run(pid, as_of=t2 + timedelta(seconds=10))
        assert run is not None
        assert run["status"] == "failed"

    @pytest.mark.asyncio
    async def test_completed_run_not_touched(self, tmp_path: Path) -> None:
        """Completed run is not affected by reconciliation."""
        repo = await _make_bt_repo(tmp_path)
        _, pid = await repo.create_run(_insert_row(), bus_time=NOW, session_id="s1", sequence_id=1)
        t2 = NOW + timedelta(seconds=2)
        await repo.update_run_status(
            pid, "completed", bus_time=t2, session_id="s1", sequence_id=2, completed_at=t2
        )
        count = await repo.reconcile_stale_runs(
            bus_time=t2 + timedelta(seconds=5),
            session_id="s1",
            sequence_id=10,
        )
        assert count == 0

    @pytest.mark.asyncio
    async def test_restart_finalizes_accepted_cancellation(self, tmp_path: Path) -> None:
        """Recover a run with an accepted cancellation as cancelled after restart.

        Args:
            tmp_path: Private directory for disposable test files and databases.
        """
        repo = await _make_bt_repo(tmp_path)
        _, pid = await repo.create_run(_insert_row(), bus_time=NOW, session_id="s1", sequence_id=1)
        t2 = NOW + timedelta(seconds=2)
        await repo.update_run_status(
            pid, "cancel_requested", bus_time=t2, session_id="s1", sequence_id=2
        )
        count = await repo.reconcile_stale_runs(
            bus_time=t2 + timedelta(seconds=5),
            session_id="s1",
            sequence_id=10,
        )
        assert count == 1
        run = await repo.get_current_run(pid)
        assert run is not None
        assert run["status"] == "cancelled"
        assert run["error"] is None

    @pytest.mark.asyncio
    async def test_multiple_stale_runs(self, tmp_path: Path) -> None:
        """Multiple stale runs all get reconciled."""
        repo = await _make_bt_repo(tmp_path)
        for i in range(3):
            await repo.create_run(
                _insert_row(),
                bus_time=NOW + timedelta(seconds=i),
                session_id="s1",
                sequence_id=i + 1,
            )
        count = await repo.reconcile_stale_runs(
            bus_time=NOW + timedelta(seconds=10),
            session_id="s1",
            sequence_id=100,
        )
        assert count == 3


def _insert_row() -> dict[str, Any]:
    """Build a minimal insert row for backtest_runs."""
    return {
        "wallet_public_id": "w-1",
        "strategy_name": "sma",
        "instrument_public_id": "BTC-USD",
        "exchange": "kraken",
        "timeframe": "1h",
        "start_date": NOW,
        "end_date": NOW + timedelta(days=30),
        "session_id": "s1",
        "sequence_id": 1,
        "timestamp": NOW,
    }


async def _make_bt_repo(tmp_path: Path) -> BacktestRepository:
    """Create a BacktestRepository backed by a fresh SQLite DB."""
    db_path = tmp_path / "bt.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    return BacktestRepository(r.session_factory)


class TestRunnerProgressPublisher:
    """Tests for selecting the runner's progress transport."""

    def test_managed_worker_uses_pipe_before_live_publisher(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Select stdout in a managed worker.

        Given: A backtest launched as a managed worker.
        When: It resolves its progress publisher.
        Then: It uses the parent pipe without constructing a broker socket.

        Args:
            monkeypatch: Fixture for temporary runtime patches.
        """
        monkeypatch.setenv("SNAPPER_MANAGED_BACKTEST_WORKER", "1")
        with patch("snapper.application.backtest.runner.zmq.asyncio.Context") as zmq_context:
            worker = BacktestRunnerProcess(run_public_id="run-x", db_url="sqlite://")
            assert worker._resolve_progress_publish() is publish_worker_progress
            zmq_context.assert_not_called()

    def test_override_is_used_verbatim(self) -> None:
        """Test-injected publish override replaces the owned publisher.

        Given:
            A ``progress_publish`` argument supplied to the runner
            constructor.

        When:
            ``_resolve_progress_publish`` is called.

        Then:
            The override is returned unchanged and no owned ZMQ
            context or socket is opened — explicit override wins.
        """

        async def override(_topic: str, _data: Any) -> None:
            await asyncio.sleep(0)

        runner = BacktestRunnerProcess(
            run_public_id="run-x",
            db_url="sqlite://",
            progress_publish=override,
        )
        resolved = runner._resolve_progress_publish()
        assert resolved is override
        assert runner._owned_zmq_context is None
        assert runner._owned_validated_publisher is None
        assert runner._owned_message_publisher is None

    def test_production_path_opens_owned_publisher(self) -> None:
        """Production default constructs a live ZMQ PUB socket.

        Given:
            No override passed (production entry point via
            ``ProcessFactory.start_process`` which cannot serialise a
            callable),

        When:
            ``_resolve_progress_publish`` is called,

        Then:
            An owned ``zmq.asyncio.Context`` + ``ValidatedPublisher`` +
            ``MessagePublisher`` are created and stored on the runner
            so the adapter can forward events through the real
            broker. ``_teardown_owned_publisher`` cleanly releases
            them.
        """
        runner = BacktestRunnerProcess(run_public_id="run-y", db_url="sqlite://")
        adapter = runner._resolve_progress_publish()
        assert adapter is not None
        assert runner._owned_zmq_context is not None
        assert runner._owned_validated_publisher is not None
        assert runner._owned_message_publisher is not None
        runner._teardown_owned_publisher()
        assert runner._owned_zmq_context is None
        assert runner._owned_validated_publisher is None
        assert runner._owned_message_publisher is None

    def test_wiring_failure_falls_back_to_noop_publish(self) -> None:
        """Publisher setup failure degrades to the noop progress sink.

        Given:
            The production path needs to create its own ZMQ publisher,

        When:
            Context construction raises during wiring,

        Then:
            ``_resolve_progress_publish`` returns ``noop_publish`` and
            no owned publisher state is retained on the runner.
        """
        runner = BacktestRunnerProcess(run_public_id="run-fallback", db_url="sqlite://")
        bootstrap = MagicMock()
        bootstrap.zmq_broker_xsub = "tcp://127.0.0.1:5555"

        with (
            patch(
                "snapper.application.backtest.runner.get_bootstrap_settings",
                return_value=bootstrap,
            ),
            patch(
                "snapper.application.backtest.runner.zmq.asyncio.Context",
                side_effect=RuntimeError("boom"),
            ),
        ):
            resolved = runner._resolve_progress_publish()

        assert resolved is noop_publish
        assert runner._owned_zmq_context is None
        assert runner._owned_validated_publisher is None
        assert runner._owned_message_publisher is None

    def test_teardown_without_owned_resources_is_noop(self) -> None:
        """Teardown keeps an uninitialised runner unchanged.

        Given:
            A runner that never opened its owned publisher,

        When:
            ``_teardown_owned_publisher`` is called,

        Then:
            The method returns cleanly and all owned handles stay
            ``None``.
        """
        runner = BacktestRunnerProcess(run_public_id="run-empty", db_url="sqlite://")

        runner._teardown_owned_publisher()

        assert runner._owned_zmq_context is None
        assert runner._owned_validated_publisher is None
        assert runner._owned_message_publisher is None

    @pytest.mark.asyncio
    async def test_publish_swallow_errors_dropped_event(self) -> None:
        """Publish failure downgrades to a log line, runner keeps going.

        Given:
            The owned ``MessagePublisher.send`` raises (e.g. the
            topic validator rejects a malformed wallet segment or
            the broker disappears mid-run),

        When:
            The adapter returned by ``_resolve_progress_publish`` is
            invoked with a payload that would fail validation,

        Then:
            The adapter catches the exception and returns without
            raising, so progress remains best-effort observability
            and a transient broker/topic issue never aborts the
            backtest.
        """
        runner = BacktestRunnerProcess(run_public_id="run-z", db_url="sqlite://")
        try:
            adapter = runner._resolve_progress_publish()
            payload = BacktestProgressData(
                public_id="p",
                timestamp=NOW,
                session_id="s",
                sequence_id=1,
                run_public_id="r",
                wallet_public_id="w",
                event="started",
                candles_done=0,
                total_candles=None,
                signals_count=0,
                trades_count=0,
                equity=0.0,
                progress_pct=0.0,
            )
            await adapter("definitely.not.a.valid.backtest.topic", payload)
        finally:
            runner._teardown_owned_publisher()
