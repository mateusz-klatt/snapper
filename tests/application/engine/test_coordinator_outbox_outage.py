"""Coordinator outbox outage recovery and database-aware restart tests."""

import asyncio
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

import snapper.application.process_manager.launcher as launcher_module
import snapper.application.trade.outbox as outbox_module
from snapper.application.engine import trader as trader_module
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.config.app import AppSettings
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandRow


def _command(public_id: str) -> TradeCommandRow:
    """Build one live command row ready for outbox dispatch.

    Args:
        public_id: Logical command UUID for the row.

    Returns:
        Undispatched command row dictionary.
    """
    now = datetime.now(UTC)
    return {
        "id": 1,
        "public_id": public_id,
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": 1,
        "command_type": "submit",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-buy",
        "client_order_id": f"cid-{public_id}",
        "venue_client_id": f"vcid-{public_id}",
        "idempotency_key": None,
        "side": "buy",
        "order_type": "market",
        "quantity": 0.1,
        "price": None,
        "stop_price": None,
        "leverage": None,
        "reduce_only": False,
        "post_only": False,
        "status": "created",
        "attempt_count": 0,
        "last_error": None,
        "created_at": now,
        "dispatched_at": None,
        "acked_at": None,
        "terminal_at": None,
        "exchange_order_id": None,
        "supersedes_command_id": None,
        "correlation_id": f"corr-{public_id}",
        "wallet_public_id": None,
        "operator_public_id": None,
        "user_public_id": None,
        "source_surface": "strategy",
    }


def _coordinator(monkeypatch: pytest.MonkeyPatch, outbox: OutboxDispatcher) -> TraderCoordinator:
    """Create a coordinator wired only with inert siblings and the provided outbox.

    Args:
        monkeypatch: Pytest patcher replacing setup and sibling loops.
        outbox: Real OutboxDispatcher under test.

    Returns:
        Coordinator ready to run ``start()``.
    """
    settings = MagicMock(spec=AppSettings)
    settings.db_url = "sqlite+aiosqlite:///:memory:"
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings)
    monkeypatch.setattr(trader_module, "get_repository", lambda _url: MagicMock())
    monkeypatch.setattr(TraderCoordinator, "_create_live_halt_sweeper_task", lambda _self: None)
    coordinator = TraderCoordinator()
    for name in (
        "_initialize_settings",
        "_recover_engine_state_with_retry",
        "_recover_paired_execution_leg_fills",
        "_recover_paired_execution_guard_state",
    ):
        monkeypatch.setattr(coordinator, name, AsyncMock())
    for name in (
        "_setup_external_execution",
        "_setup_trading_components",
        "_setup_signal_subscriber",
        "_setup_trade_services",
    ):
        monkeypatch.setattr(coordinator, name, MagicMock())
    monkeypatch.setattr(coordinator, "_build_ownership", lambda: ShardOwnership(0, 1))
    monkeypatch.setattr(coordinator, "_build_caps_enforcer", lambda: None)

    async def _wait_cancelled() -> None:
        await asyncio.Event().wait()

    for name in ("_listen_signals", "_signal_health_monitor", "_funding_accrual_loop"):
        monkeypatch.setattr(coordinator, name, _wait_cancelled)
    coordinator.outbox = outbox
    return coordinator


@pytest.mark.asyncio
async def test_coordinator_survives_single_outbox_timeout_and_sends_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A single outbox DB timeout keeps the coordinator alive and dispatches later work once.

    Given: A running coordinator whose outbox hits one bare TimeoutError before seeing a command.
    When: The next poll returns that command and subsequent polls return empty.
    Then: The coordinator stays running and publishes the command exactly once.
    """
    command = _command("cmd-once")
    first_failure = asyncio.Event()
    committed = asyncio.Event()
    calls = 0

    async def _fetch(**_kwargs: object) -> list[TradeCommandRow]:
        nonlocal calls
        calls += 1
        if calls == 1:
            first_failure.set()
            raise TimeoutError()
        if calls == 2:
            return [command]
        return []

    async def _commit(updates: list[object]) -> int:
        committed.set()
        return len(updates)

    repository = MagicMock(spec=SQLAlchemyRepository)
    repository.get_undispatched_commands = AsyncMock(side_effect=_fetch)
    repository.bulk_dispatch_trade_commands = AsyncMock(side_effect=_commit)
    publish = AsyncMock()
    outbox = OutboxDispatcher(repository, publish_fn=publish, poll_interval=0.005)
    monkeypatch.setattr(outbox_module, "_OUTBOX_OUTAGE_RETRY_S", 0.01)
    monkeypatch.setattr(outbox_module, "require_dispatch_guard", AsyncMock())
    coordinator = _coordinator(monkeypatch, outbox)

    owner = asyncio.create_task(coordinator.start())
    try:
        async with asyncio.timeout(5.0):
            await first_failure.wait()
            assert not owner.done()
            outbox.notify()
            await committed.wait()
        assert not owner.done()
        publish.assert_awaited_once_with(command)
        assert repository.bulk_dispatch_trade_commands.await_count == 1
    finally:
        owner.cancel()
        await asyncio.gather(owner, return_exceptions=True)


@pytest.mark.asyncio
async def test_coordinator_outbox_outage_exits_named_and_restarts_outside_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sustained outbox DB outage stops the coordinator cleanly without spending crash budget.

    Given: A coordinator whose outbox encounters bare TimeoutError beyond the outage limit.
    When: The outage limit expires and the launcher processes the completed task.
    Then: DatabaseUnavailableError escapes, all workers join, and only DB restart count rises.
    """
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository.get_undispatched_commands = AsyncMock(side_effect=TimeoutError())
    publish = AsyncMock()
    outbox = OutboxDispatcher(repository, publish_fn=publish, poll_interval=0.005)
    monkeypatch.setattr(outbox_module, "_OUTBOX_OUTAGE_MAX_S", 0.04)
    monkeypatch.setattr(outbox_module, "_OUTBOX_OUTAGE_RETRY_S", 0.01)
    monkeypatch.setattr(outbox_module, "require_dispatch_guard", AsyncMock())
    coordinator = _coordinator(monkeypatch, outbox)

    owner = asyncio.create_task(coordinator.start())
    async with asyncio.timeout(5.0):
        await asyncio.wait({owner})
    exc = owner.exception()
    assert isinstance(exc, DatabaseUnavailableError)
    assert isinstance(exc.__cause__, TimeoutError)
    assert not outbox._running
    assert all(worker.done() for worker in coordinator._lifetime.workers)
    publish.assert_not_awaited()

    name = "trader-coordinator"
    launcher = ProcessLauncherService(MagicMock())
    launcher._desired_state[name] = _DesiredState.RUNNING
    launcher._restart_configs[name] = ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="test.Coordinator",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_policy=ProcessRestartPolicyEnum.ALWAYS,
        tags=("core",),
    )
    launcher._restart_uptime_start[name] = 0.0
    launcher._launch_generation[name] = 1
    monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
    finalize = AsyncMock()
    monkeypatch.setattr(launcher, "_finalize_lineage_run", finalize)
    monkeypatch.setattr(launcher, "_delayed_restart", AsyncMock())

    await launcher._handle_task_completion(name, owner, run_public_id="run-9", launch_generation=1)
    await launcher._restart_tasks.pop(name)

    assert finalize.await_args is not None
    assert finalize.await_args.args[0].error == "database unavailable: TimeoutError"
    assert launcher._database_restart_attempts[name] == 1
    assert launcher._restart_attempts.get(name, 0) == 0
