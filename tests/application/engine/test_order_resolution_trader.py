"""Coordinator wiring of the order-resolution guard and the durable fill dedupe."""

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock

import pytest
from loguru import logger
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from snapper.application.engine import trader as trader_module
from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OrderRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import open_tracked


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a SQLite repository with the schema."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'trader.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def coordinator(monkeypatch: pytest.MonkeyPatch, repository: object) -> TraderCoordinator:
    """Build a coordinator on the given repository with its guard built."""
    settings = MagicMock()
    settings.db_url = "sqlite:///:memory:"
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings, raising=True)
    monkeypatch.setattr(trader_module, "get_repository", lambda _url: repository, raising=True)
    coord = TraderCoordinator()
    coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
    coord.order_resolution = coord._build_order_resolution()
    return coord


def engine() -> TradingEngineService:
    """Build a live Kraken engine for the test wallet."""
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    return TradingEngineService(
        "BTC-USD",
        cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )


def fill(trade_id: str | None = "T1", status: str = "filled") -> ExecutionData:
    """Build a live fill for the guarded order."""
    return ExecutionData(
        public_id="00000000-0000-7000-8000-000000000001",
        timestamp=NOW,
        session_id=SESSION,
        sequence_id=1,
        trade_id=trade_id,
        client_order_id="cid-1",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=1.0,
        price=100.0,
        last_size=1.0,
        last_price=100.0,
        fee=0.0,
        fee_asset="USD",
        status=status,
        executed_at=NOW,
        wallet_public_id=WALLET,
    )


def guard_of(coord: TraderCoordinator) -> OrderResolutionGuard:
    """Return the coordinator's guard."""
    assert coord.order_resolution is not None
    return coord.order_resolution


def active_order(cid: str, mode: str = "live", wallet: str | None = WALLET) -> OrderRow:
    """Build a recovered active order row."""
    return cast(
        OrderRow,
        {
            "client_order_id": cid,
            "mode": mode,
            "wallet_public_id": wallet,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "side": "buy",
            "size": 1.0,
            "created_at": NOW,
        },
    )


def test_guard_built_only_for_sql_repository(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Only a SQL repository gets a guard, and registered engines receive it.

    Given: coordinators on a mock and on a SQL repository,
    When: the guard is built and an engine registered,
    Then: the mock gets none and the SQL engine is attached.
    """
    assert coordinator(monkeypatch, MagicMock()).order_resolution is None
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["k"] = live
    assert live.order_resolution is guard_of(coord)


async def test_restart_rebuilds_guards_and_adopts_recovered_bookings(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Start-up rebuilds guards from durable state and never clears one.

    Given: an open guard from before the restart whose fill the recovered
        projection booked, and recovered live, paper and wallet-less orders,
    When: recovery rebuilds the guards,
    Then: the live order is guarded, the booked fill is recorded and the
        filled order is released by proof.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-1"))
    await add_event(
        repository,
        "fill_observed",
        status="filled",
        fill_size=1.0,
        cum_fill_size=1.0,
        exec_id="E1",
        fill_price=100.0,
    )
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["k"] = live
    coord.trade_service.restore_from_checkpoint(
        shard_key=live._shard_key,
        position_qty=1.0,
        entry_price=100.0,
        cash=9900.0,
        realized_pnl=0.0,
        turnover=100.0,
        peak_equity=10000.0,
        last_venue_event_id=0,
        open_command_ids=[],
        seen_exec_ids=OrderedDict.fromkeys(["E1"]),
    )
    coord._active_live_orders = [
        active_order("cid-live"),
        active_order("cid-paper", mode="paper"),
        active_order("cid-nowallet", wallet=None),
    ]
    await coord._rebuild_order_resolution()
    assert guard_of(coord).unresolved_orders() == ["cid-live"]
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"E1"}


async def test_rebuild_without_engine_or_projection_keeps_guard(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A guard without an engine or a recovered shard is kept as it is.

    Given: an open guard and first no engine, then an engine with no shard state,
    When: recovery rebuilds,
    Then: the guard stays unresolved and nothing is booked.
    """
    await OrderResolutionStore(repository).open_guard(guard_row("cid-1"))
    coord = coordinator(monkeypatch, repository)
    await coord._rebuild_order_resolution()
    coord.engines["k"] = engine()
    await coord._rebuild_order_resolution()
    assert guard_of(coord).unresolved_orders() == ["cid-1"]
    coord.order_resolution = None
    await coord._rebuild_order_resolution()


async def test_durable_dedupe_drops_fill_booked_before_restart(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A republished fill booked before a restart is dropped by the durable dedupe.

    Given: a fresh coordinator and engine whose in-memory dedupe is empty,
        and a fill booked durably before the restart,
    When: the executor republishes the fill,
    Then: the engine never books it again.
    """
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", "T1", 1.0)],
    )
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["k"] = live
    monkeypatch.setattr(coord, "_find_engine_for_fill", lambda _fill: live)
    monkeypatch.setattr(
        coord, "_engine_fill_with_durable_alias", AsyncMock(side_effect=lambda f, _e: f)
    )
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 0.0


async def test_new_fill_is_booked_with_its_checkpoint(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A new live fill is queued for booking and the checkpoint writes it.

    Given: a live engine and a fill not yet booked,
    When: the fill is handled and its checkpoint commits,
    Then: the booked-fill row commits and the pending list empties.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["k"] = live
    guard_of(coord).track(guard_row("cid-1"))
    monkeypatch.setattr(coord, "_find_engine_for_fill", lambda _fill: live)
    monkeypatch.setattr(
        coord, "_engine_fill_with_durable_alias", AsyncMock(side_effect=lambda f, _e: f)
    )
    monkeypatch.setattr(coord, "_resolve_contract_fill_units", AsyncMock())

    async def sync(_fill: ExecutionData, eng: TradingEngineService, _event: object) -> None:
        """Commit the shard checkpoint as the trade-service sync would."""
        await coord._commit_checkpoint(eng._shard_key)

    monkeypatch.setattr(coord, "_sync_fill_to_trade_service", sync)
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 1.0
    assert coord._unbooked_fills == {}
    assert guard_of(coord)._orders["cid-1"].booked == 1.0
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 1
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 1.0


async def test_pending_and_failed_dedupe_reads(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Pending bookings count as booked and a failed read refuses the fill.

    Given: a fill pending its checkpoint, and a store whose read fails,
    When: the dedupe is consulted,
    Then: the pending fill is booked and the failure quarantines and raises.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    row = coord._booked_fill_row(live, fill())
    assert row is not None
    coord._unbooked_fills[row["shard_key"]] = [row]
    assert await coord._fill_durably_booked(guard_of(coord), row) is True
    coord._unbooked_fills.clear()
    monkeypatch.setattr(guard_of(coord), "booked_exec_keys", AsyncMock(side_effect=OSError("down")))
    with pytest.raises(OSError):
        await coord._fill_durably_booked(guard_of(coord), row)
    assert coord._recovery_certification_failed is True
    coord.order_resolution = None
    assert coord._booked_fill_row(live, fill()) is None


async def test_duplicate_booking_fails_checkpoint_closed(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A duplicate booking refuses the checkpoint and keeps the fills pending.

    Given: a pending fill whose checkpoint write raises IntegrityError,
    When: the checkpoint commits,
    Then: nothing commits, the fill stays pending and certification fails.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["k"] = live
    row = coord._booked_fill_row(live, fill())
    assert row is not None
    coord._unbooked_fills[live._shard_key] = [row]
    monkeypatch.setattr(
        repository, "upsert_checkpoint", AsyncMock(side_effect=IntegrityError("x", {}, Exception()))
    )
    assert await coord._commit_checkpoint(live._shard_key) is None
    assert coord._unbooked_fills[live._shard_key] == [row]
    assert coord._recovery_certification_failed is True


async def test_partial_commit_keeps_fills_queued_meanwhile(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Only the fills a checkpoint carried are removed from the pending list.

    Given: two pending fills of which a checkpoint booked the first,
    When: the commit is noted,
    Then: the second stays pending.
    """
    coord = coordinator(monkeypatch, repository)
    first = booked_row("cid-1", "T1", 1.0)
    second = booked_row("cid-1", "T2", 1.0)
    coord._unbooked_fills["s"] = [first, second]
    coord._note_fills_booked("s", (first,))
    assert coord._unbooked_fills == {"s": [second]}
    coord._note_fills_booked("s", ())
    coord.order_resolution = None
    coord._note_fills_booked("s", (second,))
    assert coord._unbooked_fills == {}


async def test_cancel_event_offers_guard_to_proof_without_releasing(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A cancel triggers proof, which keeps a guard whose fills are unbooked.

    Given: a guarded order with a durable 0.4 fill and a cancel terminal,
    When: the cancelled event is handled,
    Then: the guard stays unresolved.
    """
    coord = coordinator(monkeypatch, repository)
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await add_event(repository, "fill_observed", status="partial", fill_size=0.4, cum_fill_size=0.4)
    await add_event(repository, "order_terminal", status="canceled")
    monkeypatch.setattr(coord, "_project_paired_execution_leg_terminal", AsyncMock())
    event = OrderEventData(
        public_id="00000000-0000-7000-8000-000000000003",
        timestamp=NOW,
        session_id=SESSION,
        sequence_id=2,
        exchange_order_id="X1",
        client_order_id="cid-1",
        exchange="kraken",
        instrument="BTC-USD",
        event="cancelled",
        wallet_public_id=WALLET,
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", event)
    assert guard_of(coord).is_unresolved("cid-1")
    monkeypatch.setattr(guard_of(coord), "resolve", AsyncMock(side_effect=OSError("down")))
    await coord._resolve_order_guard("cid-1")
    coord.order_resolution = None
    await coord._resolve_order_guard("cid-1")


async def test_acceptance_after_rejection_holds_before_rearm(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """An ACCEPTED after a released rejection reopens the guard before re-arming.

    Given: a guard released on a rejection,
    When: an adopted ACCEPTED arrives for the same order,
    Then: the order is unresolved again; wallet-less or unguarded frames are ignored.
    """
    coord = coordinator(monkeypatch, repository)
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await add_event(repository, "order_rejected")
    await coord._resolve_order_guard("cid-1")
    assert not guard_of(coord).is_unresolved("cid-1")
    status = OrderData(
        public_id="00000000-0000-7000-8000-000000000004",
        timestamp=NOW,
        session_id=SESSION,
        sequence_id=3,
        client_order_id="cid-1",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        status="accepted",
        order_type="market",
        size=1.0,
        filled_size=0.0,
        created_at=NOW,
        wallet_public_id=WALLET,
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", status)
    assert guard_of(coord).is_unresolved("cid-1")
    await coord._hold_contradicted_acceptance(status.model_copy(update={"wallet_public_id": ""}))
    coord.order_resolution = None
    await coord._hold_contradicted_acceptance(status)


async def test_sweep_task_and_reset(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """The sweep runs until cancelled and a failed sweep is retried.

    Given: a coordinator with a guard whose first sweep fails,
    When: the sweep task runs two cycles and partial recovery is discarded,
    Then: the task keeps going, and the mirror and pending fills are cleared.
    """
    coord = coordinator(monkeypatch, repository)
    guard = guard_of(coord)
    calls: list[int] = []

    async def sweep() -> None:
        """Fail once, then stop the loop."""
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        raise asyncio.CancelledError

    monkeypatch.setattr(guard, "sweep", sweep)
    monkeypatch.setattr(trader_module, "ORDER_RESOLUTION_SWEEP_SECONDS", 0.0)
    task = coord._create_order_resolution_task()
    assert task is not None
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(calls) == 2
    guard.track(guard_row())
    coord._unbooked_fills["s"] = [booked_row("cid-1", "T1", 1.0)]
    coord._discard_partial_recovery_state()
    assert coord._unbooked_fills == {} and guard_of(coord).unresolved_orders() == []
    coord.order_resolution = None
    assert coord._create_order_resolution_task() is None
    coord._discard_partial_recovery_state()


async def test_trading_loop_supervises_order_resolution_sweep(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """The trading loop runs the order-resolution sweep with its workers.

    Given: a coordinator with a guard and inert workers,
    When: the trading loop starts,
    Then: the sweep task is among the supervised workers.
    """
    coord = coordinator(monkeypatch, repository)
    supervised: list[asyncio.Task[None]] = []

    async def idle() -> None:
        """Do nothing."""

    async def supervise(workers: list[asyncio.Task[None]]) -> None:
        """Record the workers and stop them."""
        supervised.extend(workers)
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    for name in ("_listen_signals", "_signal_health_monitor", "_funding_accrual_loop"):
        monkeypatch.setattr(coord, name, idle)
    coord.outbox = None
    monkeypatch.setattr(coord, "_create_guard_scanner_task", lambda: None)
    monkeypatch.setattr(coord, "_create_reconciliation_tasks", lambda: [])
    monkeypatch.setattr(trader_module, "supervise_workers", supervise)
    await coord._run_trading_loop()
    assert len(supervised) == 4


@pytest.mark.parametrize(
    "event",
    [
        {"fill_size": None, "client_order_id": "cid-1", "exec_id": "E1", "trade_id": None},
        {"fill_size": 1.0, "client_order_id": None, "exec_id": "E1", "trade_id": None},
        {"fill_size": 1.0, "client_order_id": "cid-1", "exec_id": None, "trade_id": None},
    ],
)
def test_recovered_fill_without_size_order_or_id_is_not_booked(
    event: dict[str, str | float | None],
) -> None:
    """A recovered fill without a size, a client order id or an execution id is not booked.

    Given: durable fill events each missing one of them,
    When: the booking rows are built,
    Then: none is built, so no fallback key can merge two fills.
    """
    assert trader_module._booked_fill_from_event(cast(Any, event), "s") is None


def _wire_fill_path(
    monkeypatch: pytest.MonkeyPatch, coord: TraderCoordinator, live: TradingEngineService
) -> None:
    """Route fills to one engine and commit its checkpoint as the trade-service sync would."""
    coord.engines["k"] = live
    monkeypatch.setattr(coord, "_find_engine_for_fill", lambda _fill: live)
    monkeypatch.setattr(
        coord, "_engine_fill_with_durable_alias", AsyncMock(side_effect=lambda f, _e: f)
    )
    monkeypatch.setattr(coord, "_resolve_contract_fill_units", AsyncMock())

    async def sync(_fill: ExecutionData, eng: TradingEngineService, _event: object) -> None:
        """Commit the shard checkpoint."""
        await coord._commit_checkpoint(eng._shard_key)

    monkeypatch.setattr(coord, "_sync_fill_to_trade_service", sync)


async def test_fill_without_exec_id_is_refused_held_and_alerted(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A live fill without a venue execution id is never booked or merged.

    Given: a guarded live order and a fill without a trade id,
    When: the fill is handled,
    Then: it is not applied, the projection is no longer certified, the guard
        is held and an ERROR is logged.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    _wire_fill_path(monkeypatch, coord, live)
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    levels: list[str] = []
    sink = logger.add(lambda message: levels.append(message.record["level"].name))
    try:
        await coord._handle_execution_fill(
            "orders.events.kraken.BTC-USD.executed", fill(trade_id=None)
        )
    finally:
        logger.remove(sink)
    assert live.position_qty == 0.0
    assert coord._recovery_certification_failed is True
    assert "ERROR" in levels
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 0
        held = await session.scalar(
            select(OrderResolutionFact.kind).where(OrderResolutionFact.fact == "hold")
        )
    assert held == "fill_without_exec_id"


async def test_fill_after_release_reopens_guard_and_refuses_increase(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A fill booked after the release warns and reopens the guard for admission.

    Given: an order whose guard proof released after a rejection,
    When: a fill for it arrives and is booked,
    Then: a WARNING is logged, the guard reopens as generation 1, the fill is
        booked, and an exposure-increasing order is refused.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    _wire_fill_path(monkeypatch, coord, live)
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await add_event(repository, "order_rejected")
    await coord._resolve_order_guard("cid-1")
    assert not guard_of(coord).is_unresolved("cid-1")
    levels: list[str] = []
    sink = logger.add(lambda message: levels.append(message.record["level"].name))
    try:
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    finally:
        logger.remove(sink)
    assert "WARNING" in levels
    assert live.position_qty == 1.0
    assert guard_of(coord).key_of("cid-1") == GuardKey(WALLET, "kraken", "cid-1", 1)
    assert guard_of(coord).exposure_refusal(
        live.resolution_scope, "buy", 0.1, live.position_qty, reduce_only=False
    )
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 1


async def test_failed_reopen_refuses_fill_and_decertifies(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A fill whose guard cannot be reopened is not applied.

    Given: a store whose reopen fails,
    When: a fill arrives,
    Then: the error propagates, nothing is applied and certification fails.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    _wire_fill_path(monkeypatch, coord, live)
    monkeypatch.setattr(
        guard_of(coord), "reopen_after_late_fill", AsyncMock(side_effect=OSError("down"))
    )
    with pytest.raises(OSError):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 0.0
    assert coord._recovery_certification_failed is True
