"""Coordinator wiring of the order-resolution guard and the durable fill dedupe."""

import asyncio
import math
import os
from collections import OrderedDict
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import event as sa_event
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.engine import trader as trader_module
from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import InstrumentSpec as EngineInstrumentSpec
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import FUTURES_PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.core.types import ExchangeEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AccrualLedger
from snapper.data.models import Base
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import Order
from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.models import PairedExecutionLeg
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import RefusedFillEvidence
from snapper.data.order_resolution_store import ReviewedFillWitness
from snapper.data.order_resolution_store import ReviewEvidence
from snapper.data.order_resolution_store import _float_matches
from snapper.data.order_resolution_store import _valid_uuid_set
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.order_resolution_store import reviewed_fill_witnesses
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AccrualLedgerInsertRow
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import InstrumentSpecRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import PairedExecutionLegRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from tests.application.engine.live_strategy_fixtures import live_order_policy
from tests.application.engine.live_strategy_fixtures import wire_live_order_backend
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import ETH
from tests.helpers.candle_repair import XRP
from tests.helpers.candle_repair import seed_instrument
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import open_tracked
from tests.helpers.order_resolution import seed_trade_command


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
    coord.msg_publisher = MagicMock(tracker=Mock(session_id="s1"))
    coord.order_resolution = coord._build_order_resolution()
    return coord


def engine() -> TradingEngineService:
    """Build a live Kraken engine for the test wallet."""
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    return TradingEngineService(
        "BTC-USD",
        socket,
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


async def _record_recovery_fill(
    repository: SQLAlchemyRepository, shard_key: str, overrides: VenueEventInsertRow | None = None
) -> None:
    """Persist an execution observed on the given exact shard."""
    event: VenueEventInsertRow = {
        "event_type": "fill_observed",
        "shard_key": shard_key,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "mode": "live",
        "instrument": "BTC-USD",
        "client_order_id": "cid-1",
        "exec_id": "E1",
        "side": "buy",
        "status": "filled",
        "fill_size": 1.0,
        "cum_fill_size": 1.0,
        "fill_price": 100.0,
        "timestamp": NOW,
        "received_at": NOW,
        "session_id": SESSION,
        "sequence_id": 1,
    }
    if overrides:
        event.update(overrides)
    await repository.insert_venue_event(event)


async def _record_published_fill(repository: SQLAlchemyRepository, shard_key: str) -> None:
    """Persist the executor's witness before publishing the standard fill fixture."""
    await _record_recovery_fill(
        repository,
        shard_key,
        {"exec_id": "T1", "venue_timestamp": NOW, "fee": 0.0, "fee_asset": "USD"},
    )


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
    coord = coordinator(monkeypatch, repository)
    live = engine()
    await _record_recovery_fill(repository, live._shard_key)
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


async def test_recovery_adopts_the_proven_owner_despite_a_shared_client_id(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A later guard with a shared client id must not hide an earlier wallet's fill.

    Given: one wallet has a recovered fill and a second has a held order.
    When: the coordinator rebuilds both guards.
    Then: only the recovered wallet receives a booking and the hold survives.
    """
    coord = coordinator(monkeypatch, repository)
    owner = engine()
    coord.engines["owner"] = owner
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    other = guard_row()
    other["wallet_public_id"] = SESSION
    other["opened_at"] = NOW + timedelta(seconds=1)
    await store.park_for_review(other, "recovery failed", NOW)
    await _record_recovery_fill(repository, owner._shard_key)
    [event] = await repository.get_venue_events_after(owner._shard_key, 0)
    coord.trade_service.apply_venue_event(event)
    await coord._rebuild_order_resolution()
    held = GuardKey(SESSION, "kraken", "cid-1")
    assert guard_of(coord).unresolved_keys() == [held]
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"E1"}
    assert not await store.booked_exec_keys(held)


async def test_recovery_abandons_a_booking_if_the_generation_changes(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A delayed booking read may refer to a superseded generation.

    Given: a recovered fill with one open guard.
    When: an owner reset and a new hold commit during the receipt lookup.
    Then: the stale pass writes no checkpoint and leaves the new generation untouched.
    """
    coord = coordinator(monkeypatch, repository)
    owner = engine()
    coord.engines["owner"] = owner
    guard = guard_of(coord)
    await open_tracked(repository, guard, guard_row())
    await _record_recovery_fill(repository, owner._shard_key)
    [event] = await repository.get_venue_events_after(owner._shard_key, 0)
    coord.trade_service.apply_venue_event(event)
    read = guard.booked_exec_keys

    async def replace_generation(key: GuardKey) -> set[str]:
        """Commit a new generation before the stale receipt lookup returns."""
        booked = await read(key)
        guards = await guard._store.list_open()
        async with repository.session() as session:
            await release_by_owner(session, guards, ("owner", "verified"), NOW)
            await session.commit()
        await guard.park_unbookable_fill(guard_row())
        return booked

    monkeypatch.setattr(guard, "booked_exec_keys", replace_generation)
    original = GuardKey(WALLET, "kraken", "cid-1")
    await coord._adopt_recovered_bookings(guard, original)
    assert guard.unresolved_keys() == [GuardKey(WALLET, "kraken", "cid-1", 1)]
    assert guard.has_unbookable_fill(owner.resolution_scope)
    assert not await read(original)
    assert await repository.get_checkpoint(owner._shard_key, datetime.now(UTC)) is None


@pytest.mark.parametrize(
    ("identifiers", "expected"),
    [
        ({"exec_id": "E1"}, "E1"),
        ({"exec_id": None, "trade_id": "T1"}, "T1"),
        ({"exec_id": "E1", "trade_id": "T1"}, "E1"),
    ],
)
async def test_recovery_books_a_redelivered_execution_once(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    identifiers: VenueEventInsertRow,
    expected: str,
) -> None:
    """Repeated observations of one confirmed execution yield one durable receipt.

    Given: two durable deliveries and a recovered projection that applied the fill once,
    When: the guard adopts the recovered booking,
    Then: one checkpoint and receipt commit, the guard releases and certification holds.
    """
    coord = coordinator(monkeypatch, repository)
    owner = engine()
    coord.engines["owner"] = owner
    await OrderResolutionStore(repository).open_guard(guard_row())
    for _ in range(2):
        await _record_recovery_fill(repository, owner._shard_key, identifiers)
    for event in await repository.get_venue_events_after(owner._shard_key, 0):
        coord.trade_service.apply_venue_event(event)

    await coord._rebuild_order_resolution()

    async with repository.session() as session:
        [booking] = await session.scalars(select(OrderBookedFill))
        assert (booking.exec_key, booking.quantity) == (expected, 1.0)
    checkpoint = await repository.get_checkpoint(owner._shard_key, datetime.now(UTC))
    assert checkpoint is not None and checkpoint["position_qty"] == 1.0
    assert not coord._unbooked_fills
    assert not coord._recovery_certification_failed
    assert not guard_of(coord).is_unresolved("cid-1")


@pytest.mark.parametrize(
    "conflict",
    [
        {"fill_size": 0.5},
        {"fill_price": 99.0},
        {"side": "sell"},
        {"cum_fill_size": 2.0},
        {"trade_id": "T2"},
        {"exec_id": "E2"},
        {"fee": 0.1},
    ],
)
async def test_recovery_refuses_conflicting_execution_observations(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, conflict: VenueEventInsertRow
) -> None:
    """Deduplication must preserve evidence of contradictory deliveries.

    Given: a recovered fill and a second observation contradicting one of its native ids,
    When: recovery considers a receipt for the first observation,
    Then: no booking is queued or persisted and the guard stays open.
    """
    coord = coordinator(monkeypatch, repository)
    owner = engine()
    coord.engines["owner"] = owner
    await OrderResolutionStore(repository).open_guard(guard_row())
    identifiers: VenueEventInsertRow = {"exec_id": "E1", "trade_id": "T1"}
    await _record_recovery_fill(repository, owner._shard_key, identifiers)
    [original] = await repository.get_venue_events_after(owner._shard_key, 0)
    coord.trade_service.apply_venue_event(original)
    identifiers.update(conflict)
    await _record_recovery_fill(repository, owner._shard_key, identifiers)

    await coord._rebuild_order_resolution()

    assert not coord._unbooked_fills
    assert await repository.get_checkpoint(owner._shard_key, datetime.now(UTC)) is None
    assert not await guard_of(coord).booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1"))
    assert guard_of(coord).is_unresolved("cid-1")


@pytest.mark.parametrize("pending", [True, False])
async def test_recovery_does_not_repeat_a_receipt_under_its_other_id(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, pending: bool
) -> None:
    """A receipt under the native trade id also covers the execution id.

    Given: one partial execution with a committed or queued receipt under its trade id,
    When: recovery sees both native ids in the projection,
    Then: no second receipt is added and the partial order remains guarded.
    """
    coord = coordinator(monkeypatch, repository)
    owner = engine()
    coord.engines["owner"] = owner
    await OrderResolutionStore(repository).open_guard(guard_row())
    await _record_recovery_fill(
        repository, owner._shard_key, {"trade_id": "T1", "status": "partial"}
    )
    [original] = await repository.get_venue_events_after(owner._shard_key, 0)
    coord.trade_service.apply_venue_event(original)
    receipt = booked_row("cid-1", "T1", 1.0)
    receipt["shard_key"] = owner._shard_key
    if pending:
        coord._unbooked_fills[owner._shard_key] = [receipt]
    else:
        checkpoint = checkpoint_row(position=1.0)
        checkpoint["shard_key"] = owner._shard_key
        await repository.upsert_checkpoint(checkpoint, booked_fills=[receipt])

    await coord._rebuild_order_resolution()

    guard = guard_of(coord)
    keys = await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1"))
    queued = coord._unbooked_fills.get(owner._shard_key, [])
    assert sorted(keys) + [row["exec_key"] for row in queued] == ["T1"]
    assert guard.is_unresolved("cid-1")


@pytest.mark.parametrize("with_command", [True, False])
async def test_recovery_books_only_on_the_proven_shard(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, with_command: bool
) -> None:
    """Registration order cannot choose the destination of a recovered booking.

    Given: two live shards for a wallet and pair, with the older shard indexed first.
    When: only the second shard owns the durable fill and has consumed it.
    Then: its checkpoint and booking commit together and proof releases the guard.
    """
    coord = coordinator(monkeypatch, repository)
    sibling = engine()
    sibling._shard_key = "kraken.BTC-USD.live"
    coord.engines["older"] = sibling
    coord.trade_service._get_or_create_shard(sibling._shard_key)
    owner = engine()
    coord.engines["owner"] = owner
    await OrderResolutionStore(repository).open_guard(guard_row())
    if with_command:
        command = command_row("cid-1", "filled")
        command["shard_key"] = owner._shard_key
        await seed_trade_command(repository, command)
    await _record_recovery_fill(repository, owner._shard_key)
    [event] = await repository.get_venue_events_after(owner._shard_key, 0)
    coord.trade_service.apply_venue_event(event)
    await coord._rebuild_order_resolution()
    assert not guard_of(coord).is_unresolved("cid-1")
    async with repository.session() as session:
        [booking] = await session.scalars(select(OrderBookedFill))
        assert (booking.shard_key, booking.exec_key) == (owner._shard_key, "E1")
    assert await repository.get_checkpoint(sibling._shard_key, datetime.now(UTC)) is None
    checkpoint = await repository.get_checkpoint(owner._shard_key, datetime.now(UTC))
    assert checkpoint is not None and checkpoint["position_qty"] == 1.0


@pytest.mark.parametrize("conflict", ["missing", "no-engine", "unseen", "command", "events"])
async def test_recovery_cannot_borrow_a_siblings_execution_id(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, conflict: str
) -> None:
    """A consumed id on a sibling cannot prove a guarded order was booked.

    Given: a sibling engine has seen the id and the true owner lacks a complete proof.
    When: recovery checks the durable command, observations and recovered shard.
    Then: no checkpoint or booking is written and the guard remains open.
    """
    coord = coordinator(monkeypatch, repository)
    sibling = engine()
    sibling._shard_key = "kraken.BTC-USD.live"
    coord.engines["older"] = sibling
    coord.trade_service._get_or_create_shard(sibling._shard_key).seen_exec_ids["E1"] = None
    owner = engine()
    if conflict != "no-engine":
        coord.engines["owner"] = owner
    await OrderResolutionStore(repository).open_guard(guard_row())
    await _record_recovery_fill(repository, owner._shard_key)
    if conflict != "missing":
        state = coord.trade_service._get_or_create_shard(owner._shard_key)
        if conflict != "unseen":
            state.seen_exec_ids["E1"] = None
    if conflict == "command":
        command = command_row("cid-1", "filled")
        command["shard_key"] = sibling._shard_key
        await seed_trade_command(repository, command)
    if conflict == "events":
        await _record_recovery_fill(repository, sibling._shard_key)
    await coord._rebuild_order_resolution()
    guard = guard_of(coord)
    assert guard.is_unresolved("cid-1")
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == set()
    assert await repository.get_checkpoint(sibling._shard_key, datetime.now(UTC)) is None
    assert await repository.get_checkpoint(owner._shard_key, datetime.now(UTC)) is None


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
    await coord._adopt_recovered_bookings(guard_of(coord), GuardKey(WALLET, "kraken", "missing"))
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
    await _record_published_fill(repository, live._shard_key)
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
    _wire_fill_path(monkeypatch, coord, live)
    guard_of(coord).track(guard_row("cid-1"))
    await _record_published_fill(repository, live._shard_key)
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 1.0
    assert coord._unbooked_fills == {}
    assert guard_of(coord)._orders[GuardKey(WALLET, "kraken", "cid-1")].booked == 1.0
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
    aliases = {row["exec_key"]}
    assert await coord._fill_durably_booked(guard_of(coord), row, aliases) is True
    coord._unbooked_fills.clear()
    monkeypatch.setattr(guard_of(coord), "booked_exec_keys", AsyncMock(side_effect=OSError("down")))
    with pytest.raises(OSError):
        await coord._fill_durably_booked(guard_of(coord), row, aliases)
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
    sweeps: list[asyncio.Task[None]] = []
    create_sweep = coord._create_order_resolution_task

    async def idle() -> None:
        """Do nothing."""

    def capture_sweep() -> asyncio.Task[None]:
        """Capture the real order-resolution task for the supervision assertion."""
        sweep = create_sweep()
        assert sweep is not None
        sweeps.append(sweep)
        return sweep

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
    monkeypatch.setattr(coord, "_create_order_resolution_task", capture_sweep)
    monkeypatch.setattr(coord, "_create_reconciliation_tasks", lambda: [])
    monkeypatch.setattr(trader_module, "supervise_workers", supervise)
    await coord._run_trading_loop()
    assert len(sweeps) == 1
    assert sweeps[0] in supervised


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
    assert trader_module._booked_fill_from_event(cast(VenueEventRow, event), "s") is None


def _wire_fill_path(
    monkeypatch: pytest.MonkeyPatch, coord: TraderCoordinator, live: TradingEngineService
) -> None:
    """Route fills to one engine and commit its checkpoint as the trade-service sync would."""
    coord.engines["k"] = live
    monkeypatch.setattr(coord, "_find_engine_for_fill", lambda _fill: live)
    monkeypatch.setattr(coord, "_resolve_contract_fill_units", AsyncMock())

    async def sync(
        _fill: ExecutionData, eng: TradingEngineService, _event: object, _before: float
    ) -> None:
        """Commit the shard checkpoint."""
        await coord._commit_checkpoint(eng._shard_key)

    monkeypatch.setattr(coord, "_sync_fill_to_trade_service", sync)


@pytest.mark.parametrize("trade_id", [None, "terminal-t"])
async def test_status_only_execution_completes_intent_without_booking(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, trade_id: str | None
) -> None:
    """A terminal upgrade carries the prior cumulative quantity and no economics.

    Given: a pending order with one previously consumed fill and an unresolved guard.
    When: the executor sends a zero-delta terminal twice without a new durable fill.
    Then: only the matching lifecycle completes and proof still requires durable evidence.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    live.rearm_pending_intent("cid-1")
    live.mark_pending_unknown("cid-1")
    live.position_qty = 1.0
    state = coord.trade_service._get_or_create_shard(live._shard_key)
    state.position.position_qty = 1.0
    state.command.in_flight = True
    state.command.client_order_id = "cid-1"
    state.command.command_public_id = SESSION
    coord._consumed_venue_event_watermarks[live._shard_key] = 17
    guard = guard_of(coord)
    await open_tracked(repository, guard, guard_row())
    frame = fill(trade_id).model_copy(update={"last_size": 0.0, "last_price": 0.0})
    for _ in range(2):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", frame)
    assert not live.order_in_flight and live.pending_client_order_id is None
    assert not live._pending_unknown and "cid-1" in coord._rearm_retired_cids
    assert not state.command.in_flight and state.command.status == "filled"
    assert live.position_qty == state.position.position_qty == 1.0
    assert not live.seen_exec_ids and not state.seen_exec_ids
    checkpoint = await repository.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None and checkpoint["last_venue_event_id"] == 17
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == set()
    assert [row.hold_kind for row in await OrderResolutionStore(repository).list_open()] == [None]
    assert not guard.has_unbookable_fill(live.resolution_scope)


async def test_cancel_settles_a_guard_the_mirror_had_not_seen(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A cancel reads the durable guards before it offers its order to proof.

    Given: an open guard in the database that this process does not track yet, and a
        recorded terminal that proves nothing was filled.
    When: the order's cancel confirmation arrives.
    Then: the guard is found and released at once, without waiting for the sweep.
    """
    coord = coordinator(monkeypatch, repository)
    await OrderResolutionStore(repository).open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    assert not guard_of(coord).is_unresolved("cid-1")
    event = OrderEventData(
        public_id=SESSION,
        timestamp=NOW,
        session_id=SESSION,
        sequence_id=1,
        event="cancelled",
        client_order_id="cid-1",
        exchange_order_id="ex-1",
        instrument="BTC-USD",
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", event)
    assert await OrderResolutionStore(repository).list_open() == []


async def test_zero_delta_cannot_reopen_or_retire_another_order(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """An old status update has no effect on a newer order's intent.

    Given: a released guard and another pending order on the same live engine.
    When: a status-only partial and a terminal arrive for the released order.
    Then: neither opens a new generation or clears the pending order.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    live.rearm_pending_intent("cid-new")
    guard = guard_of(coord)
    await open_tracked(repository, guard, guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    await guard.resolve("cid-1")
    assert not guard.is_unresolved("cid-1")
    for status in ("partial", "filled"):
        frame = fill(None, status).model_copy(update={"last_size": 0.0, "size": 0.0})
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", frame)
    crossed = fill(None).model_copy(
        update={"client_order_id": "cid-new", "instrument": "ETH-USD", "last_size": 0.0}
    )
    await coord._handle_execution_fill("orders.events.kraken.ETH-USD.executed", crossed)
    assert "cid-new" not in coord._rearm_retired_cids
    assert live.order_in_flight and live.pending_client_order_id == "cid-new"
    assert not coord._unbooked_fills
    assert await OrderResolutionStore(repository).list_open() == []
    assert not guard.has_unbookable_fill(live.resolution_scope)
    assert await repository.get_checkpoint(live._shard_key, datetime.now(UTC)) is None


@pytest.mark.parametrize("amounts", [{"last_size": 0.0, "fee": 0.25}, {"last_price": math.nan}])
async def test_unusable_unidentified_fill_still_requires_review(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, amounts: dict[str, float]
) -> None:
    """Unusable amounts do not replace the durable hold of an unidentified fill.

    Given: a pending live order and a fill without an execution id.
    When: the fill carries a fee without a quantity, or a price that is not a number.
    Then: the unbookable fill remains held without clearing the pending order.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    live.rearm_pending_intent("cid-1")
    frame = fill(None).model_copy(update=amounts)
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", frame)
    assert live.order_in_flight
    assert guard_of(coord).has_unbookable_fill(live.resolution_scope)


async def test_fill_without_exec_id_is_refused_held_and_alerted(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A live fill without a venue execution id is never booked or merged.

    Given: a guarded live order and a fill without a trade id,
    When: the fill is handled,
    Then: only its scope is held and an ERROR is logged without applying the fill.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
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
    assert coord._recovery_certification_failed is False
    assert coord._unowned_fill_scopes == set()
    assert "ERROR" in levels
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 0
        held = await session.scalar(
            select(OrderResolutionFact.kind).where(OrderResolutionFact.fact == "hold")
        )
    assert held == "fill_without_exec_id"


@pytest.mark.parametrize("owner_reset", [False, True])
async def test_fill_after_release_reopens_guard_and_refuses_increase(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, owner_reset: bool
) -> None:
    """A fill booked after the release warns when the mirror sees the new guard.

    Given: a guard released after rejection by proof or by an external owner reset,
        and a second wallet with the same client order ID,
    When: the writer reopens the guard before the coordinator books the fill,
    Then: the coordinator adopts generation 1 and warns once, even on refresh.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    _wire_fill_path(monkeypatch, coord, live)
    guard = guard_of(coord)
    original = GuardKey(WALLET, "kraken", "cid-1")
    await open_tracked(repository, guard, guard_row("cid-1"))
    await add_event(repository, "order_rejected")
    if owner_reset:
        opened = await OrderResolutionStore(repository).list_open()
        async with repository.session() as session:
            await release_by_owner(session, opened, ("owner", "verified"), NOW)
            await session.commit()
        assert guard.key_of(original) == original
    else:
        await coord._resolve_order_guard("cid-1")
        assert guard.key_of(original) is None
    sibling = guard_row("cid-1")
    sibling["wallet_public_id"] = SESSION
    await open_tracked(repository, guard, sibling)
    await _record_published_fill(repository, live._shard_key)
    levels: list[str] = []
    sink = logger.add(lambda message: levels.append(message.record["level"].name))
    try:
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
        assert not await guard.reopen_after_late_fill(original)
        await guard.refresh()
    finally:
        logger.remove(sink)
    assert levels.count("WARNING") == 1
    assert live.position_qty == 1.0
    assert set(guard.unresolved_keys()) == {
        GuardKey(WALLET, "kraken", "cid-1", 1),
        GuardKey(SESSION, "kraken", "cid-1"),
    }
    assert guard.unresolved(live.resolution_scope) == ["cid-1"]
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
    await _record_published_fill(repository, live._shard_key)
    with pytest.raises(OSError):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill())
    assert live.position_qty == 0.0
    assert coord._recovery_certification_failed is True


@pytest.mark.parametrize("released", [False, True])
async def test_idless_fill_hold_scopes_projection_and_allows_exits(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, released: bool
) -> None:
    """An unbookable fill quarantines exactly its live wallet, venue and instrument.

    Given: no previous guard or one already released by proof.
    When: an id-less execution arrives twice and recovery rebuilds the guard.
    Then: entries and the stale projection are held, reductions can reach admission,
        unrelated scopes stay usable and only an audited reset clears the hold.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    wire_live_order_backend(live)
    live.position_qty = 1.0
    coord.engines["live"] = live
    coord.trade_service._get_or_create_shard(live._shard_key)
    guard = guard_of(coord)
    if released:
        await open_tracked(repository, guard, guard_row())
        await add_event(repository, "order_rejected")
        await guard.resolve("cid-1")
    assert guard.unresolved_orders() == []
    for _ in range(2):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill(None))
    assert live.position_qty == 1.0
    assert not coord._recovery_certification_failed
    assert not coord._unowned_fill_scopes
    assert guard.key_of("cid-1") == GuardKey(WALLET, "kraken", "cid-1", int(released))
    identity = coord._projection_identities[live._shard_key]
    assert coord._certified_projection_components(identity) is None
    guard.reset()
    await coord._rebuild_order_resolution()
    assert coord._certified_projection_components(identity) is None
    assert guard.unresolved(live.resolution_scope) == ["cid-1"]
    assert not coord._has_unbookable_fill(("instrument", "paper", WALLET), [live._shard_key])
    for wallet, venue, instrument in [
        (SESSION, "kraken", "BTC-USD"),
        (WALLET, "kraken", "ETH-USD"),
        (WALLET, "other", "BTC-USD"),
    ]:
        other = (wallet, venue, instrument)
        assert not guard.unresolved(other)
        assert not guard.has_unbookable_fill(other)
        assert not coord._has_unbookable_fill(
            ("instrument", "live", wallet), [f"{venue}.{instrument}.live"]
        )
    for target in (0.5, 0.0):
        assert live.prepare_desired_units(target, 100.0, live_order_policy()) is not None
    store = OrderResolutionStore(repository)
    rows = await store.list_open()
    assert [row.hold_kind for row in rows] == ["fill_without_exec_id"]
    async with repository.session() as session:
        await release_by_owner(session, rows, ("owner", "verified"), NOW)
        await session.commit()
    await guard.refresh()
    assert coord._certified_projection_components(identity) == [live._shard_key]


async def test_idless_fill_parking_failure_stops_uncertified_execution(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A storage outage is separate from the scoped id-less hold.

    Given: the database cannot commit the guard.
    When: a live fill lacks a unique execution id.
    Then: the error propagates and execution is not certified without a durable guard.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    monkeypatch.setattr(
        OrderResolutionStore, "park_for_review", AsyncMock(side_effect=OSError("down"))
    )
    with pytest.raises(OSError, match="down"):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill(None))
    assert coord._recovery_certification_failed
    assert live.position_qty == 0.0


async def test_live_fill_uses_proven_native_alias_before_parking(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A missing published id can be supplied only by a matching durable row.

    Given: a live publication missing its id and a durable row with an execution id.
    When: the engine resolves the publication before booking.
    Then: it adopts the native id and does not park the fill, while an identified
        execution with no witness still fails certification.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    unidentified = fill(None)
    event = coord._live_fill_event(unidentified, live)
    witness = event.copy()
    witness["exec_id"] = "native-1"
    monkeypatch.setattr(
        repository, "get_fill_venue_events_for_order_identity", AsyncMock(return_value=[witness])
    )
    resolved = await coord._engine_fill_with_durable_alias(unidentified, live, event)
    assert resolved.trade_id == "native-1"
    assert guard_of(coord).unresolved_orders() == []
    with pytest.raises(ValueError, match="no durable fill witness"):
        await coord._resolve_live_fill_aliases(coord._live_fill_event(fill(), live))
    assert coord._recovery_certification_failed


async def _record_restart_alias(
    repository: SQLAlchemyRepository, shard: str, sequence: int, trade_id: str
) -> ExecutionData:
    """Persist a native observation and return its matching publication."""
    client_order_id = f"cid-{sequence}"
    exchange_order_id = f"native-order-{sequence}"
    exec_id = f"E{sequence}"
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": client_order_id,
            "exchange_order_id": exchange_order_id,
            "exec_id": exec_id,
            "trade_id": trade_id,
            "sequence_id": sequence,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    return fill(exec_id).model_copy(
        update={
            "client_order_id": client_order_id,
            "exchange_order_id": exchange_order_id,
            "sequence_id": sequence,
        }
    )


async def _seed_booked_alias_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
) -> TradeProjectionCheckpointRow:
    """Book a first fill and persist the checkpoint the next coordinator will recover."""
    await seed_instrument(repository, BTC, "BTC-USD", None)
    previous = coordinator(monkeypatch, repository)
    live = engine()
    previous.engines["live"] = live
    first = await _record_restart_alias(repository, live._shard_key, 1, "T1")
    await previous._handle_execution_fill("orders.events.kraken.BTC-USD.executed", first)
    original = await repository.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert original is not None
    assert original["position_qty"] == 1.0
    assert original["last_venue_event_id"] is not None
    return original


def _restart_coordinator(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> TraderCoordinator:
    """Supply local risk settings so startup can recreate its live engine."""
    restarted = coordinator(monkeypatch, repository)
    monkeypatch.setattr(restarted.settings, "risk_r_per_trade", 0.01)
    monkeypatch.setattr(restarted.settings, "risk_max_leverage", 2.0)
    monkeypatch.setattr(restarted.settings, "risk_max_drawdown", 0.15)
    return restarted


async def test_restart_refuses_durable_alias_reused_by_another_order(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Keep live booking after startup from consuming another order's alias.

    Given: A fresh coordinator recovers a real checkpoint for one booked fill.
    When: A conflicting fill arrives after both runtime caches are cleared.
    Then: The second order has no booking and the position and checkpoint stay unchanged.
    """
    original = await _seed_booked_alias_checkpoint(monkeypatch, repository)
    shard = original["shard_key"]
    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()

    assert shard in restarted._trusted_recovery_shards
    assert restarted.trade_service.get_position(shard).position_qty == 1.0
    checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == original["last_venue_event_id"]
    recovered = next(engine for engine in restarted.engines.values() if engine._shard_key == shard)
    recovered.seen_exec_ids.clear()
    restarted.trade_service._shards[shard].seen_exec_ids.clear()
    second = await _record_restart_alias(repository, shard, 2, "T1")
    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await restarted._handle_execution_fill("orders.events.kraken.BTC-USD.executed", second)

    assert restarted._recovery_certification_failed
    assert recovered.position_qty == 1.0
    assert restarted.trade_service.get_position(shard).position_qty == 1.0
    store = OrderResolutionStore(repository)
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"E1"}
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-2")) == set()
    assert await repository.get_checkpoint(shard, datetime.now(UTC)) == checkpoint
    async with repository.session() as session:
        assert await session.scalar(select(Position.quantity)) == 1.0


@pytest.mark.parametrize("unavailable", [False, True], ids=["ambiguous", "unavailable"])
async def test_failed_alias_recovery_refuses_later_bookings(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, unavailable: bool
) -> None:
    """A failed alias ownership check quarantines the shard across recovery and admission.

    Given: A checkpoint delta has either a conflicting alias or an unavailable ownership read.
    When: Startup encounters the delta and the shard later receives a separate valid fill.
    Then: Recovery never publishes the shard, and even the valid fill cannot advance its state.
    """
    original = await _seed_booked_alias_checkpoint(monkeypatch, repository)
    shard = original["shard_key"]
    await _record_restart_alias(repository, shard, 2, "T2" if unavailable else "T1")
    restarted = _restart_coordinator(monkeypatch, repository)
    with monkeypatch.context() as during_recovery:
        lookup = AsyncMock(side_effect=RuntimeError("alias evidence unavailable"))
        if unavailable:
            during_recovery.setattr(
                repository, "get_live_fill_venue_events_touching_aliases", lookup
            )
        await restarted._recover_engine_state()
    if unavailable:
        lookup.assert_awaited_once_with(shard, {"E2", "T2"}, WALLET)

    assert shard in restarted._checkpoint_recovered_shard_keys
    assert shard not in restarted._trusted_recovery_shards
    assert shard not in restarted.trade_service.known_shard_keys()
    assert await repository.get_checkpoint(shard, datetime.now(UTC)) == original
    live = engine()
    assert live._shard_key == shard
    restarted.engines["live"] = live
    third = await _record_restart_alias(repository, shard, 3, "T3")
    with pytest.raises(ValueError, match="unverified live fill checkpoint for order cid-3"):
        await restarted._handle_execution_fill("orders.events.kraken.BTC-USD.executed", third)

    assert restarted._recovery_certification_failed
    assert live.position_qty == 0.0
    assert shard not in restarted.trade_service.known_shard_keys()
    store = OrderResolutionStore(repository)
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"E1"}
    for client_order_id in ("cid-2", "cid-3"):
        assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", client_order_id)) == set()
    assert await repository.get_checkpoint(shard, datetime.now(UTC)) == original
    async with repository.session() as session:
        assert await session.scalar(select(Position.quantity)) is None


async def test_restart_retries_transient_delta_alias_lookup(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A temporary alias lookup outage retries recovery from the durable checkpoint.

    Given: One booked fill and a second distinct fill durably recorded after its checkpoint.
    When: Ownership lookup for the delta fails until the database readiness check.
    Then: The clean retry books the second fill once and publishes the recovered position.
    """
    original = await _seed_booked_alias_checkpoint(monkeypatch, repository)
    shard = original["shard_key"]
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-2"))
    await repository.insert_venue_event(
        {
            "event_type": "order_accepted",
            "shard_key": shard,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "client_order_id": "cid-2",
            "exchange_order_id": "native-order-2",
            "timestamp": NOW,
            "received_at": NOW,
            "session_id": SESSION,
            "sequence_id": 2,
        }
    )
    await _record_restart_alias(repository, shard, 2, "T2")
    durable_lookup = repository.get_live_fill_venue_events_touching_aliases
    ready = AsyncMock()

    async def lookup(shard_key: str, aliases: set[str], wallet: str) -> list[VenueEventRow]:
        """Return the real evidence once the temporary outage has cleared."""
        if not ready.await_count:
            raise ConnectionRefusedError("temporary alias lookup outage")
        return await durable_lookup(shard_key, aliases, wallet)

    read = AsyncMock(side_effect=lookup)
    monkeypatch.setattr(repository, "get_live_fill_venue_events_touching_aliases", read)
    monkeypatch.setattr(repository, "wait_until_ready", ready)
    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state_with_retry()

    ready.assert_awaited_once_with()
    assert read.await_count == 2
    assert not restarted._recovery_certification_failed
    assert shard in restarted._trusted_recovery_shards
    recovered = next(engine for engine in restarted.engines.values() if engine._shard_key == shard)
    assert recovered.position_qty == restarted.trade_service.get_position(shard).position_qty == 2.0
    assert set(recovered.seen_exec_ids) == {"E1", "T1", "E2", "T2"}
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"E1"}
    assert await store.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-2")) == {"E2"}
    delta = await repository.get_venue_events_after(shard, original["last_venue_event_id"] or 0)
    assert [event["event_type"] for event in delta] == ["order_accepted", "fill_observed"]
    checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
    assert checkpoint is not None and checkpoint["position_qty"] == 2.0
    assert checkpoint["last_venue_event_id"] == delta[1]["id"]
    async with repository.session() as session:
        position = (
            await session.execute(select(Position.quantity, Position.source_venue_event_id))
        ).one()
    assert position == (2.0, delta[1]["id"])


async def test_restart_parks_unpublished_fill_before_replay(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A crash between recording an unidentified fill and publishing it retains the hold.

    Given: a cancelled order released at zero and two trailing venue observations.
    When: only the first has an execution id and neither reached the coordinator.
    Then: recovery books only the identified fill and holds the reopened generation.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    wire_live_order_backend(live)
    coord.engines["live"] = live
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    key = GuardKey(WALLET, "kraken", "cid-1")
    assert (await store.prove_and_release(key, NOW)).released
    for sequence, exec_id in enumerate(("native-1", None), start=1):
        await repository.insert_venue_event(
            {
                "event_type": "fill_observed",
                "shard_key": live._shard_key,
                "wallet_public_id": WALLET,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "BTC-USD",
                "client_order_id": "cid-1",
                "exec_id": exec_id,
                "side": "buy",
                "status": "filled" if sequence == 2 else "partially_filled",
                "fill_size": 0.5,
                "cum_fill_size": 0.5 * sequence,
                "fill_price": 100.0,
                "timestamp": NOW,
                "received_at": NOW,
                "venue_timestamp": NOW,
                "session_id": SESSION,
                "sequence_id": sequence,
            }
        )
    await coord._recover_engine_state()
    guard = guard_of(coord)
    await guard.sweep()
    assert not coord._recovery_certification_failed
    assert guard.key_of("cid-1") == GuardKey(WALLET, "kraken", "cid-1", 1)
    assert [row.hold_kind for row in await store.list_open()] == ["fill_without_exec_id"]
    assert await store.booked_exec_keys(key) == {"native-1"}
    assert list(live.seen_exec_ids) == ["native-1"]
    checkpoint = await repository.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["position_qty"] == live.position_qty == 0.5
    identity = coord._projection_identities[live._shard_key]
    assert coord._certified_projection_components(identity) is None


async def test_restart_restores_hold_before_projection(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Restart cannot publish the affected position before restoring durable holds.

    Given: a previous run parked an unbookable fill.
    When: the coordinator recovers its engines.
    Then: the hold already suppresses the affected projection on the first write.
    """
    await OrderResolutionStore(repository).park_for_review(
        guard_row(), "unidentified", NOW, ("fill_without_exec_id", "engine")
    )
    coord = coordinator(monkeypatch, repository)
    live = engine()
    wire_live_order_backend(live)
    coord.engines["live"] = live
    identity = coord._projection_identities[live._shard_key]
    for phase in (
        "_recover_from_checkpoints",
        "_recover_from_executions",
        "_recover_venue_event_gaps",
        "_recover_active_orders",
        "_reconcile_position_cycles",
    ):
        monkeypatch.setattr(coord, phase, AsyncMock())

    async def verify_projection() -> None:
        """Check the hold before the first projection write."""
        assert coord._has_unbookable_fill(identity, [live._shard_key])

    monkeypatch.setattr(coord, "_rebuild_position_projections", verify_projection)
    await coord._recover_engine_state()


async def test_restart_books_late_fill_and_keeps_stale_terminal_guarded(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Recover the booked quantity even when the last fill never reached the trader.

    Given: a release on 0.4 units and a second 0.1 fill committed by the executor,
    When: a new coordinator replays the shard before rebuilding its guard mirror,
    Then: both executions are booked once and the old final cannot release generation one.
    """
    owner = engine()
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await _record_recovery_fill(
        repository, owner._shard_key, {"fill_size": 0.4, "cum_fill_size": 0.4}
    )
    receipt = booked_row("cid-1", "E1", 0.4)
    receipt["shard_key"] = owner._shard_key
    checkpoint = checkpoint_row(1, position=0.4)
    checkpoint["shard_key"] = owner._shard_key
    await repository.upsert_checkpoint(checkpoint, booked_fills=[receipt])
    original = GuardKey(WALLET, "kraken", "cid-1")
    assert (await store.prove_and_release(original, NOW)).released
    await _record_recovery_fill(
        repository,
        owner._shard_key,
        {
            "exec_id": "E2",
            "sequence_id": 2,
            "fill_size": 0.1,
            "cum_fill_size": 0.5,
            "status": "partial",
        },
    )

    await repository.engine.dispose()
    coord = coordinator(monkeypatch, repository)
    coord.engines["owner"] = owner
    for event in await repository.get_venue_events_after(owner._shard_key, 0):
        coord.trade_service.apply_venue_event(event)
    await coord._rebuild_order_resolution()
    await coord._rebuild_order_resolution()

    assert guard_of(coord).unresolved_keys() == [GuardKey(WALLET, "kraken", "cid-1", 1)]
    assert await store.booked_exec_keys(original) == {"E1", "E2"}
    [reopened] = await store.list_open()
    assert reopened.booked == 0.5
    recovered = await repository.get_checkpoint(owner._shard_key, datetime.now(UTC))
    assert recovered is not None and recovered["position_qty"] == 0.5
    assert not coord._recovery_certification_failed


@pytest.mark.parametrize(
    "amounts",
    [
        {"last_size": 0.0, "fee": 0.25},
        {"last_size": 0.5, "last_price": 100.0, "size": math.nan},
    ],
)
async def test_id_bearing_unusable_live_fill_parks_durable_guard_and_survives_restart(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    amounts: dict[str, float],
) -> None:
    """Park a durable review guard for every ID-bearing unusable live fill.

    Given: a live engine with an order resolution guard and an ID-bearing fill
        whose delta amounts or cumulative size are unusable,
    When: _handle_execution_fill refuses the fill and the guard rebuilds after restart,
    Then: an unusable_fill_amounts hold persists with finite sanitized quantity,
        suppresses position publication, blocks new live orders and survives restart.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    live.rearm_pending_intent("cid-1")
    frame = fill("E-unusable").model_copy(update=amounts)

    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", frame)

    guard = guard_of(coord)
    assert live.order_in_flight
    assert guard.has_unbookable_fill(live.resolution_scope)
    store = OrderResolutionStore(repository)
    [held] = await store.list_open()
    assert held.hold_kind == "unusable_fill_amounts"
    assert math.isfinite(held.quantity) and held.quantity >= 0.0

    restarted = OrderResolutionGuard(store)
    await restarted.rebuild(())
    assert restarted.has_unbookable_fill(live.resolution_scope)
    assert restarted.is_unresolved("cid-1")


async def test_unusable_fill_guard_coexists_with_existing_holds_and_handles_store_failure(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Keep unbookable facts idempotent alongside other holds and fail closed on DB errors.

    Given: an order already held by fill_recovery_blocked, a second order with an
        unusable_fill_amounts hold, a paper engine, and a failing guard store,
    When: unusable and unidentified fills are parked and an owner reset releases the hold,
    Then: no duplicate-fact conflict occurs, paper engines skip live guard parking,
        and a store failure marks recovery certification failed.
    """
    coord = coordinator(monkeypatch, repository)
    live = engine()
    paper_socket = MagicMock()
    paper_socket.tracker = SequenceTracker()
    paper = TradingEngineService(
        "BTC-USD",
        paper_socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="paper",
        wallet_public_id=WALLET,
    )
    coord.engines["live"] = live
    coord.engines["paper"] = paper
    guard = guard_of(coord)
    store = OrderResolutionStore(repository)

    await open_tracked(repository, guard, guard_row("cid-1"))
    assert await guard.hold("cid-1", "fill_recovery_blocked", "watermark") is True
    await guard.park_unusable_fill(guard_row("cid-1"))
    assert guard.has_unbookable_fill(live.resolution_scope)
    await guard.park_unbookable_fill(guard_row("cid-1"))
    await guard.park_unusable_fill(guard_row("cid-1"))

    await guard.park_unusable_fill(guard_row("cid-2"))
    await guard.park_unbookable_fill(guard_row("cid-2"))
    async with repository.session() as session:
        open_guards = await store.list_open()
        cid2_guards = [item for item in open_guards if item.key.client_order_id == "cid-2"]
        released = await release_by_owner(session, open_guards, ("operator", "reconciled"), NOW)
        await session.commit()
        assert len(cid2_guards) == 1
        assert "cid-1" in released and "cid-2" in released

    await coord._hold_unusable_fill(
        paper, fill("E-paper").model_copy(update={"last_price": math.nan})
    )
    assert not guard.is_unresolved("cid-paper")

    monkeypatch.setattr(guard, "park_unusable_fill", AsyncMock(side_effect=OSError("db down")))
    with pytest.raises(OSError, match="db down"):
        await coord._hold_unusable_fill(
            live, fill("E-fail").model_copy(update={"last_price": math.nan})
        )
    assert coord._recovery_certification_failed is True


@pytest.mark.parametrize(
    ("bad_size", "bad_price", "bad_cum"),
    [
        (1e200, 1e200, 1e200),
        (math.nan, 100.0, math.inf),
    ],
)
async def test_unusable_id_bearing_fill_recovers_and_certifies_after_owner_reset(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    bad_size: float,
    bad_price: float,
    bad_cum: float,
) -> None:
    """Certify a shard after an audited owner reset of an unusable ID-bearing fill.

    Given: a sound checkpoint followed by an ID-bearing malformed live fill in both
        fill-gap (1e200) and no-gap (NaN/+inf) shapes,
    When: restart 1 runs before review, the owner executes release_by_owner, restart 2
        recovers, and later a brand-new unreviewed malformed fill arrives on restart 3,
    Then: restart 1 parks the order and keeps the shard uncertified, restart 2 certifies
        the shard and publishes its position without replaying the malformed fill, and
        restart 3 still blocks certification on the new unreviewed observation.
    """
    original = await _seed_booked_alias_checkpoint(monkeypatch, repository)
    shard = original["shard_key"]
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-bad",
            "exchange_order_id": "native-bad",
            "exec_id": "E-bad-1",
            "trade_id": "T-bad-1",
            "sequence_id": 2,
            "fill_size": bad_size,
            "cum_fill_size": bad_cum,
            "fill_price": bad_price,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )

    first_restart = _restart_coordinator(monkeypatch, repository)
    await first_restart._recover_engine_state()
    assert shard not in first_restart._trusted_recovery_shards
    assert guard_of(first_restart).has_unbookable_fill((WALLET, "kraken", "BTC-USD"))
    store = OrderResolutionStore(repository)
    open_guards = await store.list_open()
    assert [row.key.client_order_id for row in open_guards] == ["cid-bad"]

    async with repository.session() as session:
        await release_by_owner(session, open_guards, ("owner", "reconciled"), NOW)
        await session.commit()

    second_restart = _restart_coordinator(monkeypatch, repository)
    await second_restart._recover_engine_state()
    assert not second_restart._recovery_certification_failed
    assert shard in second_restart._trusted_recovery_shards
    assert not guard_of(second_restart).has_unbookable_fill((WALLET, "kraken", "BTC-USD"))
    recovered = next(item for item in second_restart.engines.values() if item._shard_key == shard)
    assert recovered.position_qty == 1.0
    assert "E-bad-1" not in recovered.seen_exec_ids
    identity = second_restart._projection_identities[shard]
    assert second_restart._certified_projection_components(identity) == [shard]
    async with repository.session() as session:
        position = (
            await session.execute(select(Position.quantity, Position.source_venue_event_id))
        ).one()
    assert position == (1.0, original["last_venue_event_id"])

    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-bad",
            "exchange_order_id": "native-bad-2",
            "exec_id": "E-bad-2",
            "trade_id": "T-bad-2",
            "sequence_id": 3,
            "fill_size": bad_size,
            "cum_fill_size": bad_cum,
            "fill_price": bad_price,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    third_restart = _restart_coordinator(monkeypatch, repository)
    await third_restart._recover_engine_state()
    assert shard not in third_restart._trusted_recovery_shards
    assert guard_of(third_restart).has_unbookable_fill((WALLET, "kraken", "BTC-USD"))


async def test_startup_recovery_isolates_cross_instrument_guard_conflict_from_healthy_shards(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Quarantine only the conflicted shard while healthy shards recover and certify.

    Given: an existing guard on BTC-USD for cid-conflict, a malformed fill reusing
        cid-conflict on ETH-USD, and a healthy checkpointed XRP-USD shard,
    When: a restarted coordinator runs _recover_engine_state,
    Then: recovery completes without raising, ETH-USD is quarantined, and XRP-USD
        recovers and certifies its position cleanly.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    await seed_instrument(repository, ETH, "ETH-USD", None)
    await seed_instrument(repository, XRP, "XRP-USD", None)
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-conflict"))

    previous = coordinator(monkeypatch, repository)
    xrp_socket = MagicMock()
    xrp_socket.tracker = SequenceTracker()
    xrp_engine = TradingEngineService(
        "XRP-USD",
        xrp_socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    previous.engines["xrp"] = xrp_engine
    await _record_recovery_fill(
        repository,
        xrp_engine._shard_key,
        {
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-1",
            "exchange_order_id": "native-xrp-1",
            "exec_id": "E-xrp-1",
            "trade_id": "T-xrp-1",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    xrp_fill = fill("E-xrp-1").model_copy(
        update={
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-1",
            "exchange_order_id": "native-xrp-1",
        }
    )
    await previous._handle_execution_fill("orders.events.kraken.XRP-USD.executed", xrp_fill)

    eth_shard = f"kraken.ETH-USD.live.w{WALLET[-12:]}"
    await _record_recovery_fill(
        repository,
        eth_shard,
        {
            "instrument": "ETH-USD",
            "client_order_id": "cid-conflict",
            "exchange_order_id": "native-eth-bad",
            "exec_id": "E-eth-bad",
            "trade_id": "T-eth-bad",
            "sequence_id": 2,
            "fill_size": 0.0,
            "cum_fill_size": 0.0,
            "fill_price": 100.0,
            "fee": 0.5,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()

    assert not restarted._recovery_certification_failed
    assert guard_of(restarted).has_unbookable_fill((WALLET, "kraken", "ETH-USD"))
    assert eth_shard not in restarted._trusted_recovery_shards
    assert xrp_engine._shard_key in restarted._trusted_recovery_shards
    xrp_identity = restarted._projection_identities[xrp_engine._shard_key]
    assert restarted._certified_projection_components(xrp_identity) == [xrp_engine._shard_key]


async def _seed_futures_instrument_windows(
    repository: SQLAlchemyRepository,
    native_symbol: str,
    windows: list[tuple[datetime, datetime, Decimal]],
) -> str:
    """Seed one Kraken Futures instrument with bitemporal linear contract specs."""
    symbol_pid = str(uuid7())
    inst_pid = str(uuid7())
    base, quote = native_symbol.split("-", 1)
    first_start = windows[0][0]
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=symbol_pid,
                native_symbol=native_symbol,
                base=base,
                quote=quote,
                created_at=first_start,
                timestamp=first_start,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=inst_pid,
                symbol_public_id=symbol_pid,
                exchange="kraken_futures",
                timestamp=first_start,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        for seq, (valid_from, known_to, contract_size) in enumerate(windows, start=3):
            session.add(
                InstrumentSpec(
                    public_id=str(uuid7()),
                    instrument_public_id=inst_pid,
                    timestamp=valid_from,
                    known_to=known_to,
                    session_id=SESSION,
                    sequence_id=seq,
                    quantity_unit="contract_count",
                    contract_payoff_model="linear",
                    contract_value_currency="USD",
                    settlement_currency="USD",
                    contract_size=contract_size,
                )
            )
        await session.commit()
    return inst_pid


async def test_futures_historical_multiplier_resolved_before_checkpoint_and_live_validation(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Load historical event-time multipliers before fill refusal in recovery and live ingress.

    Given: a Kraken Futures instrument whose contract size was 0.1 at t0 and changed to 1.0
        at t1, with a durable 1e150 @ 1e159 delta fill at t0+1m and a delayed live fill at t0+2m
        arriving while the live engine caches the newer 1.0 contract size,
    When: checkpoint recovery runs without pre-injected multipliers and then the delayed live
        fill arrives alongside an overflowing historical-window fill,
    Then: checkpoint recovery enriches the historical 0.1 multiplier and certifies cleanly,
        the delayed valid fill is admitted and booked using event-time 0.1, and an overflowing
        historical-window fill is refused before booking.
    """
    t0 = NOW - timedelta(hours=2)
    t1 = NOW - timedelta(hours=1)
    await _seed_futures_instrument_windows(
        repository,
        "BTC-USD-PERP",
        [(t0, t1, Decimal("0.1")), (t1, KNOWN_TO_MAX, Decimal("1.0"))],
    )
    fut_shard = f"kraken_futures.BTC-USD-PERP.live.w{WALLET[-12:]}"
    base_cp = checkpoint_row(1, position=0.0)
    base_cp["shard_key"] = fut_shard
    base_cp["cash"] = 10000.0
    base_cp["peak_equity"] = 10000.0
    base_cp["last_venue_event_id"] = 0
    base_cp["projection_calc_version"] = FUTURES_PROJECTION_CALC_VERSION
    await repository.upsert_checkpoint(base_cp)

    await _record_recovery_fill(
        repository,
        fut_shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "client_order_id": "cid-fut-cp",
            "exchange_order_id": "native-fut-cp",
            "exec_id": "E-fut-cp",
            "trade_id": "T-fut-cp",
            "fill_size": 1e150,
            "cum_fill_size": 1e150,
            "fill_price": 1e159,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=1),
            "received_at": t0 + timedelta(minutes=1),
            "timestamp": t0 + timedelta(minutes=1),
        },
    )

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()
    assert not restarted._recovery_certification_failed
    assert fut_shard in restarted._checkpoint_recovered_shard_keys
    assert fut_shard in restarted._trusted_recovery_shards
    recovered = next(item for item in restarted.engines.values() if item._shard_key == fut_shard)
    assert recovered.position_qty == 1e150
    assert recovered.entry_price == 1e159

    recovered.instrument_specs["BTC-USD-PERP"] = EngineInstrumentSpec(
        quantity_unit="contract_count",
        contract_payoff_model="linear",
        contract_size=Decimal("1.0"),
    )
    await _record_recovery_fill(
        repository,
        fut_shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "client_order_id": "cid-fut-delayed",
            "exchange_order_id": "native-fut-delayed",
            "exec_id": "E-fut-delayed",
            "trade_id": "T-fut-delayed",
            "sequence_id": 2,
            "side": "sell",
            "fill_size": 1e150,
            "cum_fill_size": 1e150,
            "fill_price": 1e158,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=2),
            "received_at": NOW,
            "timestamp": NOW,
        },
    )
    delayed_fill = fill("E-fut-delayed").model_copy(
        update={
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "client_order_id": "cid-fut-delayed",
            "exchange_order_id": "native-fut-delayed",
            "side": "sell",
            "size": 1e150,
            "price": 1e158,
            "last_size": 1e150,
            "last_price": 1e158,
            "fee": 0.0,
            "executed_at": t0 + timedelta(minutes=2),
        }
    )
    await restarted._handle_execution_fill(
        "orders.events.kraken_futures.BTC-USD-PERP.executed", delayed_fill
    )
    assert recovered.position_qty == 0.0
    assert recovered.portfolio.positions["BTC-USD-PERP"].realized_pnl == pytest.approx(-9e307)

    overflow_fill = delayed_fill.model_copy(
        update={
            "trade_id": "E-fut-ovf-new",
            "client_order_id": "cid-fut-ovf-new",
            "last_price": 1e159,
            "executed_at": t1 + timedelta(minutes=1),
        }
    )
    await restarted._handle_execution_fill(
        "orders.events.kraken_futures.BTC-USD-PERP.executed", overflow_fill
    )
    assert guard_of(restarted).is_unresolved("cid-fut-ovf-new")


@pytest.mark.parametrize("terms_cover_fill", [True, False])
async def test_startup_recovery_holds_only_the_futures_shard_without_contract_terms(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, terms_cover_fill: bool
) -> None:
    """Hold only the futures shard whose fill has no contract terms while XRP-USD recovers.

    Given: a healthy checkpointed XRP-USD shard next to a BTC-USD-PERP checkpoint that has not
        consumed its one fill, and contract terms that cover the time of this fill or have a
        hole there,
    When: a restarted coordinator runs _recover_engine_state,
    Then: recovery completes without raising or failing the whole certification, and XRP-USD is
        trusted with its position in both cases. BTC-USD-PERP is trusted with its contracts only
        when the terms cover the fill. With the hole it gets no engine, is the only failed
        recovery identity and has its orders refused.
    """
    await seed_instrument(repository, XRP, "XRP-USD", None)
    previous = coordinator(monkeypatch, repository)
    xrp_socket = MagicMock()
    xrp_socket.tracker = SequenceTracker()
    xrp_engine = TradingEngineService(
        "XRP-USD",
        xrp_socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    previous.engines["xrp"] = xrp_engine
    xrp_shard = xrp_engine._shard_key
    await _record_recovery_fill(
        repository,
        xrp_shard,
        {
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-1",
            "exchange_order_id": "native-xrp-1",
            "exec_id": "E-xrp-1",
            "trade_id": "T-xrp-1",
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    xrp_fill = fill("E-xrp-1").model_copy(
        update={
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-1",
            "exchange_order_id": "native-xrp-1",
        }
    )
    await previous._handle_execution_fill("orders.events.kraken.XRP-USD.executed", xrp_fill)

    t0 = NOW - timedelta(hours=2)
    t1 = NOW - timedelta(hours=1)
    filled_at = t0 + timedelta(minutes=30)
    first_terms_end = t1 if terms_cover_fill else t0 + timedelta(minutes=10)
    fut_instrument = await _seed_futures_instrument_windows(
        repository,
        "BTC-USD-PERP",
        [(t0, first_terms_end, Decimal("0.1")), (t1, KNOWN_TO_MAX, Decimal("1.0"))],
    )
    fut_shard = f"kraken_futures.BTC-USD-PERP.live.w{WALLET[-12:]}"
    fut_checkpoint = checkpoint_row()
    fut_checkpoint["shard_key"] = fut_shard
    fut_checkpoint["last_venue_event_id"] = 0
    fut_checkpoint["projection_calc_version"] = FUTURES_PROJECTION_CALC_VERSION
    await repository.upsert_checkpoint(fut_checkpoint)
    await _record_recovery_fill(
        repository,
        fut_shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "client_order_id": "cid-fut-1",
            "exchange_order_id": "native-fut-1",
            "exec_id": "E-fut-1",
            "trade_id": "T-fut-1",
            "sequence_id": 2,
            "fill_size": 5.0,
            "cum_fill_size": 5.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": filled_at,
            "received_at": filled_at,
            "timestamp": filled_at,
        },
    )

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()

    recovered = {xrp_shard: 1.0, fut_shard: 5.0} if terms_cover_fill else {xrp_shard: 1.0}
    failed = set() if terms_cover_fill else {(fut_instrument, "live", WALLET)}
    assert not restarted._recovery_certification_failed
    assert restarted._trusted_recovery_shards == set(recovered)
    assert {item._shard_key: item.position_qty for item in restarted.engines.values()} == recovered
    assert restarted._failed_recovery_identities == failed
    assert not restarted._refuse_failed_recovery_shard(xrp_shard)
    assert restarted._refuse_failed_recovery_shard(fut_shard) == bool(failed)


async def test_state_dependent_refusal_audit_persists_across_checkpoint_execution_and_paired_recovery(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Preserve audited owner-reset exclusion across state-dependent, execution and paired recovery.

    Given: a sound 1e308 position followed by a state-dependent overflowing 1e308 fill on the
        same order plus an already-booked fill, a synthetic Execution replay row lacking public_id,
        and a paired leg whose durable observation carries unusable cum_fill_size=inf,
    When: the owner audits and resets each guard and fresh coordinators recover via checkpoint,
        no-checkpoint execution replay, and paired-leg startup,
    Then: _review_detail snapshots only the unbooked refused fill (never the booked fill),
        checkpoint and execution replay skip the reviewed fill and certify, and paired-leg
        startup skips the reviewed unusable witness without setting global certification failure.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    previous = coordinator(monkeypatch, repository)
    live = engine()
    previous.engines["live"] = live
    shard = live._shard_key
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-state",
            "exchange_order_id": "native-state",
            "exec_id": "E-state-1",
            "trade_id": "T-state-1",
            "sequence_id": 1,
            "fill_size": 1e308,
            "cum_fill_size": 1e308,
            "fill_price": 0.1,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    first_fill = fill("E-state-1").model_copy(
        update={
            "client_order_id": "cid-state",
            "exchange_order_id": "native-state",
            "size": 1e308,
            "price": 0.1,
            "last_size": 1e308,
            "last_price": 0.1,
        }
    )
    await previous._handle_execution_fill("orders.events.kraken.BTC-USD.executed", first_fill)
    assert live.position_qty == 1e308

    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-state",
            "exchange_order_id": "native-state",
            "exec_id": "E-state-2",
            "trade_id": "T-state-2",
            "sequence_id": 2,
            "fill_size": 1e308,
            "cum_fill_size": 1e308,
            "fill_price": 0.1,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    second_fill = first_fill.model_copy(update={"trade_id": "E-state-2", "sequence_id": 2})
    await previous._handle_execution_fill("orders.events.kraken.BTC-USD.executed", second_fill)
    store = OrderResolutionStore(repository)
    open_guards = await store.list_open()
    assert [row.key.client_order_id for row in open_guards] == ["cid-state"]
    async with repository.session() as session:
        await release_by_owner(session, open_guards, ("owner", "reconciled"), NOW)
        await session.commit()

    cp_restart = _restart_coordinator(monkeypatch, repository)
    await cp_restart._recover_engine_state()
    assert not cp_restart._recovery_certification_failed
    assert shard in cp_restart._trusted_recovery_shards
    cp_engine = next(item for item in cp_restart.engines.values() if item._shard_key == shard)
    assert cp_engine.position_qty == 1e308
    assert "E-state-2" not in cp_engine.seen_exec_ids

    order_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Order(
                public_id=order_pid,
                instrument_public_id=BTC,
                mode="live",
                wallet_public_id=WALLET,
                client_order_id="cid-state",
                exchange_order_id="native-state",
                created_at=NOW,
                side="buy",
                order_type="market",
                size=1e308,
                status="filled",
                timestamp=NOW,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=10,
            )
        )
        await session.commit()
    await repository.insert_execution(
        order_public_id=order_pid,
        timestamp=NOW,
        executed_at=NOW,
        side="buy",
        status="filled",
        price=0.1,
        size=1e308,
        fee=0.0,
        fee_asset="USD",
        session_id=SESSION,
        sequence_id=11,
        wallet_public_id=WALLET,
        exec_id="E-state-1",
        trade_id="T-state-1",
    )
    await repository.insert_execution(
        order_public_id=order_pid,
        timestamp=NOW,
        executed_at=NOW,
        side="buy",
        status="filled",
        price=0.1,
        size=1e308,
        fee=0.0,
        fee_asset="USD",
        session_id=SESSION,
        sequence_id=12,
        wallet_public_id=WALLET,
        exec_id="E-state-2",
        trade_id="T-state-2",
    )
    exec_restart = _restart_coordinator(monkeypatch, repository)
    monkeypatch.setattr(exec_restart, "_recover_from_checkpoints", AsyncMock(return_value=set()))
    await exec_restart._recover_engine_state()
    assert not exec_restart._recovery_certification_failed
    assert shard in exec_restart._trusted_recovery_shards
    exec_engine = next(item for item in exec_restart.engines.values() if item._shard_key == shard)
    assert exec_engine.position_qty == 1e308
    assert "E-state-2" not in exec_engine.seen_exec_ids


async def test_paired_leg_startup_skips_owner_reviewed_unusable_witness_and_fails_unreviewed(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Skip owner-reviewed unusable paired-leg witnesses while keeping unreviewed ones fail-closed.

    Given: two paired legs with durable cum_fill_size=inf observations, where only the first
        order was audited and released via release_by_owner,
    When: _reproject_leg_fill runs for the reviewed leg and then for the unreviewed leg,
    Then: the reviewed leg does not set global certification failure, and the unreviewed leg
        still fails global certification.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = _restart_coordinator(monkeypatch, repository)
    store = OrderResolutionStore(repository)
    shard = engine()._shard_key
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-paired-rev",
            "exec_id": "E-paired-rev-ok",
            "sequence_id": 19,
            "fill_size": 2.0,
            "cum_fill_size": 2.0,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-paired-rev",
            "exec_id": "E-paired-rev",
            "sequence_id": 20,
            "fill_size": 1.0,
            "cum_fill_size": math.inf,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    await guard_of(coord).restore_unbookable_fills(repository, lambda _s: True)
    paired_open = [
        row for row in await store.list_open() if row.key.client_order_id == "cid-paired-rev"
    ]
    async with repository.session() as session:
        await release_by_owner(session, paired_open, ("owner", "reconciled"), NOW)
        await session.commit()
    await guard_of(coord).restore_unbookable_fills(repository, lambda _s: True)
    leg_row = cast(
        PairedExecutionLegRow,
        {
            "public_id": str(uuid7()),
            "shard_key": shard,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "side": "buy",
            "client_order_id": "cid-paired-rev",
        },
    )
    project_fill = AsyncMock()
    monkeypatch.setattr(repository, "project_paired_execution_leg_fill", project_fill)
    await coord._reproject_leg_fill(repository, leg_row, "cid-paired-rev", NOW)
    assert coord._recovery_certification_failed is False
    project_fill.assert_awaited_once()
    assert project_fill.await_args is not None
    assert project_fill.await_args.args[1] == 2.0

    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-paired-unrev",
            "exec_id": "E-paired-unrev",
            "sequence_id": 21,
            "fill_size": 1.0,
            "cum_fill_size": math.inf,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    unrev_leg = cast(
        PairedExecutionLegRow,
        {
            "public_id": str(uuid7()),
            "shard_key": shard,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "side": "buy",
            "client_order_id": "cid-paired-unrev",
        },
    )
    await coord._reproject_leg_fill(repository, unrev_leg, "cid-paired-unrev", NOW)
    assert coord._recovery_certification_failed is True


async def test_startup_recovery_isolates_retired_symbol_guard_conflict_using_observation_anchor(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Resolve conflicted historical symbols at observation time without global certification failure.

    Given: a symbol OLDETH-USD active only in [t0, t1) before being renamed to ETH-USD at t1,
        a cross-instrument CID guard conflict observed on OLDETH-USD at t0+10m, and a healthy
        checkpointed XRP-USD shard,
    When: startup recovery runs at current time after t1,
    Then: conflict attribution resolves ETH at the observation anchor, _recovery_certification_failed
        stays False, ETH is quarantined, and XRP-USD recovers and certifies cleanly.
    """
    t0 = NOW - timedelta(days=2)
    t1 = NOW - timedelta(days=1)
    await seed_instrument(repository, BTC, "BTC-USD", None)
    await seed_instrument(repository, XRP, "XRP-USD", None)
    eth_symbol_pid = ETH[:-4] + "5" + ETH[-3:]
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=eth_symbol_pid,
                native_symbol="OLDETH-USD",
                base="OLDETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Symbol(
                public_id=eth_symbol_pid,
                native_symbol="ETH-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t1,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=eth_symbol_pid,
                exchange="kraken",
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=3,
            )
        )
        await session.commit()

    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-renamed-conflict"))

    previous = coordinator(monkeypatch, repository)
    xrp_socket = MagicMock()
    xrp_socket.tracker = SequenceTracker()
    xrp_engine = TradingEngineService(
        "XRP-USD",
        xrp_socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    previous.engines["xrp"] = xrp_engine
    await _record_recovery_fill(
        repository,
        xrp_engine._shard_key,
        {
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-ok",
            "exchange_order_id": "native-xrp-ok",
            "exec_id": "E-xrp-ok",
            "trade_id": "T-xrp-ok",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    xrp_fill = fill("E-xrp-ok").model_copy(
        update={
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-ok",
            "exchange_order_id": "native-xrp-ok",
        }
    )
    await previous._handle_execution_fill("orders.events.kraken.XRP-USD.executed", xrp_fill)

    old_eth_shard = f"kraken.OLDETH-USD.live.w{WALLET[-12:]}"
    await _record_recovery_fill(
        repository,
        old_eth_shard,
        {
            "instrument": "OLDETH-USD",
            "client_order_id": "cid-renamed-conflict",
            "exchange_order_id": "native-oldeth-bad",
            "exec_id": "E-oldeth-bad",
            "trade_id": "T-oldeth-bad",
            "sequence_id": 2,
            "fill_size": 0.0,
            "cum_fill_size": 0.0,
            "fill_price": 100.0,
            "fee": 0.5,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=10),
            "received_at": t0 + timedelta(minutes=10),
            "timestamp": t0 + timedelta(minutes=10),
        },
    )

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()

    assert not restarted._recovery_certification_failed
    assert (ETH, "live", WALLET) in restarted._failed_recovery_identities
    assert guard_of(restarted).has_unbookable_fill((WALLET, "kraken", "OLDETH-USD"))
    assert xrp_engine._shard_key in restarted._trusted_recovery_shards
    xrp_identity = restarted._projection_identities[xrp_engine._shard_key]
    assert restarted._certified_projection_components(xrp_identity) == [xrp_engine._shard_key]


def _expired_sibling_command(shard_key: str, client_order_id: str) -> TradeCommandRow:
    """Build an expired same-shard command for outbox expiry interleaving tests."""
    return cast(
        TradeCommandRow,
        {
            "id": 901,
            "public_id": str(uuid7()),
            "timestamp": NOW,
            "session_id": SESSION,
            "sequence_id": 901,
            "command_type": "submit",
            "shard_key": shard_key,
            "wallet_public_id": WALLET,
            "operator_public_id": None,
            "user_public_id": None,
            "plan_public_id": None,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": client_order_id,
            "venue_client_id": client_order_id,
            "exchange_order_id": None,
            "side": "buy",
            "order_type": "limit",
            "quantity": 1.0,
            "price": 100.0,
            "stop_price": None,
            "leverage": None,
            "reduce_only": False,
            "post_only": False,
            "status": "expired",
            "created_at": NOW,
            "correlation_id": client_order_id,
        },
    )


async def test_live_fill_and_same_shard_outbox_expiry_stay_consistent_across_restart(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """A same-shard outbox expiry during awaited fill intake must not drop the shadow fold.

    Given: a live Kraken shard with an active order, its durable fill observation,
        and a sibling command on the same shard expiring via the outbox while
        live fill intake awaits its durable alias lookup,
    When: the fill completes, the coordinator restarts from persisted state, and
        the same fill is redelivered,
    Then: engine, shadow, checkpoint, durable booking, and consumed DB watermark
        all reflect the fill, restart preserves the exact position cleanly, and
        redelivery is deduplicated.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    coord.msg_publisher = AsyncMock(tracker=Mock(session_id="s1"))
    live = engine()
    coord.engines["live"] = live
    shard_key = live._shard_key
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await _record_recovery_fill(
        repository,
        shard_key,
        {
            "instrument": "BTC-USD",
            "client_order_id": "cid-1",
            "exchange_order_id": "native-848-1",
            "exec_id": "E-848-1",
            "trade_id": "T-848-1",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    sibling = _expired_sibling_command(shard_key, "cid-expired-sibling")
    original_lookup = repository.get_fill_venue_events_for_order_identity
    expired_once = False

    async def interleaved_lookup(*args: object, **kwargs: object) -> list[VenueEventRow]:
        nonlocal expired_once
        result = await original_lookup(*args, **kwargs)
        if not expired_once:
            expired_once = True
            await coord._on_command_expired(sibling)
        return result

    monkeypatch.setattr(repository, "get_fill_venue_events_for_order_identity", interleaved_lookup)
    live_fill = fill("E-848-1").model_copy(update={"exchange_order_id": "native-848-1"})
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", live_fill)

    assert expired_once
    assert math.isclose(live.position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12)
    assert math.isclose(
        coord.trade_service.get_position(shard_key).position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12
    )
    checkpoint = await repository.get_checkpoint(shard_key, as_of=None)
    assert checkpoint is not None
    assert math.isclose(checkpoint["position_qty"], 1.0, rel_tol=0.0, abs_tol=1e-12)
    durable_events = await repository.get_venue_events_after(shard_key, 0)
    assert checkpoint["last_venue_event_id"] == durable_events[0]["id"]
    assert coord.trade_service.last_venue_event_id(shard_key) > durable_events[0]["id"]
    booked = await guard_of(coord).booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1"))
    assert booked == {"E-848-1"}

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()
    assert not restarted._recovery_certification_failed
    assert shard_key in restarted._trusted_recovery_shards
    assert math.isclose(
        restarted.trade_service.get_position(shard_key).position_qty,
        1.0,
        rel_tol=0.0,
        abs_tol=1e-12,
    )
    await restarted._handle_execution_fill("orders.events.kraken.BTC-USD.executed", live_fill)
    assert math.isclose(
        restarted.trade_service.get_position(shard_key).position_qty,
        1.0,
        rel_tol=0.0,
        abs_tol=1e-12,
    )


async def test_live_spot_dust_fill_with_concurrent_outbox_expiry_keeps_shadow_aligned(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """An outbox expiry during spot-dust cycle sync cannot skip the incoming shadow fold.

    Given: a live Kraken Spot shard holding a one-step margin dust remainder
        and a spot BUY fill superseding that dust while a sibling command
        expires during position-cycle closure,
    When: the fill is processed,
    Then: both dust closure and the new fill fold synchronously before the
        cycle await, so shadow and checkpoint record the exact 1.0 position.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    coord.msg_publisher = AsyncMock(tracker=Mock(session_id="s1"))
    live = engine()
    coord.engines["live"] = live
    shard_key = live._shard_key
    live.position_qty = 1e-8
    live.entry_price = 100.0
    live.pool_spot_financing = "margin"
    live.portfolio.update_fill("BTC-USD", "buy", 1e-8, 100.0, 0.0)
    shard = coord.trade_service._get_or_create_shard(shard_key)
    shard.position.position_qty = 1e-8
    shard.position.entry_price = 100.0
    shard.pool_spot_financing = "margin"
    await seed_trade_command(
        repository, {**command_row("cid-1", "accepted"), "shard_key": shard_key}
    )
    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await _record_recovery_fill(
        repository,
        shard_key,
        {
            "instrument": "BTC-USD",
            "client_order_id": "cid-1",
            "exchange_order_id": "native-848-dust",
            "exec_id": "E-848-dust",
            "trade_id": "T-848-dust",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    sibling = _expired_sibling_command(shard_key, "cid-dust-sibling")
    original_cycle = coord._sync_position_cycle_on_fill
    expired_during_dust = False

    async def interleaved_cycle(
        eng: TradingEngineService, old_qty: float, new_qty: float, exec_fill: ExecutionData
    ) -> None:
        nonlocal expired_during_dust
        await original_cycle(eng, old_qty, new_qty, exec_fill)
        if not expired_during_dust and math.isclose(new_qty, 0.0, rel_tol=0.0, abs_tol=1e-12):
            expired_during_dust = True
            await coord._on_command_expired(sibling)

    monkeypatch.setattr(coord, "_sync_position_cycle_on_fill", interleaved_cycle)
    live_fill = fill("T-848-dust").model_copy(update={"exchange_order_id": "native-848-dust"})
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", live_fill)

    assert expired_during_dust
    assert math.isclose(live.position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12)
    assert math.isclose(
        coord.trade_service.get_position(shard_key).position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12
    )
    checkpoint = await repository.get_checkpoint(shard_key, as_of=None)
    assert checkpoint is not None
    assert math.isclose(checkpoint["position_qty"], 1.0, rel_tol=0.0, abs_tol=1e-12)


async def test_live_fill_shadow_skip_fails_closed_and_blocks_later_checkpoints(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Silent shadow skip after engine fold withholds booking and blocks future checkpoints.

    Given: a live Kraken shard where TradeService rejects stale unseen ids and
        a shadow fold silently skips an engine-applied fill,
    When: the fill is processed and a later checkpoint write is attempted,
    Then: no booking or checkpoint commits, certification fails closed, unrelated
        pending bookings stay intact, and later checkpoints on the shard fail closed.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    shard_key = live._shard_key
    shard = coord.trade_service._get_or_create_shard(shard_key)
    shard.last_venue_event_id = 500
    stale_unseen = coord._live_fill_event(fill("T-stale"), live)
    stale_unseen["id"] = 400
    assert not coord.trade_service.can_apply_venue_event(stale_unseen)
    shard.seen_exec_ids["T-stale"] = None
    assert coord.trade_service.can_apply_venue_event(stale_unseen)

    await open_tracked(repository, guard_of(coord), guard_row("cid-1"))
    await _record_recovery_fill(
        repository,
        shard_key,
        {
            "instrument": "BTC-USD",
            "client_order_id": "cid-1",
            "exchange_order_id": "native-div-1",
            "exec_id": "E-div-1",
            "trade_id": "T-div-1",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    other_pending = booked_row("cid-other", "E-other", 1.0)
    coord._unbooked_fills[shard_key] = [other_pending]
    monkeypatch.setattr(coord.trade_service, "apply_venue_event", lambda _event: None)
    live_fill = fill("T-div-1").model_copy(update={"exchange_order_id": "native-div-1"})
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", live_fill)

    assert not coord._recovery_certification_failed
    assert shard_key in coord._diverged_live_fill_shards
    assert coord._refuse_failed_recovery_shard(shard_key)
    assert coord._unbooked_fills[shard_key] == [other_pending]
    assert await repository.get_checkpoint(shard_key, as_of=None) is None
    assert await coord._commit_checkpoint(shard_key) is None
    assert await guard_of(coord).booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == set()


async def test_live_fill_shadow_exception_fails_closed_and_clears_diverged_booking(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """An exception during shadow folding quarantines the shard and drops its pending booking.

    Given: a live Kraken shard with a pending unbooked fill and a TradeService
        fold that raises unexpectedly after engine mutation,
    When: _sync_fill_to_trade_service runs,
    Then: the failed fold is contained, its unbooked fill is cleared, and later
        checkpoints on this shard are refused without disabling unrelated shards.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    shard_key = live._shard_key
    live_fill = fill("T-div-err").model_copy(update={"exchange_order_id": "native-div-err"})
    coord._unbooked_fills[shard_key] = [booked_row("cid-1", "E-div-err", 1.0)]
    event_err = coord._live_fill_event(live_fill, live)
    event_err["exec_id"] = "E-div-err"
    monkeypatch.setattr(
        coord.trade_service,
        "apply_venue_event",
        Mock(side_effect=RuntimeError("injected shadow failure")),
    )
    await coord._sync_fill_to_trade_service(live_fill, live, event_err, 0.0)
    assert not coord._recovery_certification_failed
    assert shard_key in coord._diverged_live_fill_shards
    assert shard_key not in coord._unbooked_fills
    assert await coord._commit_checkpoint(shard_key) is None


async def test_paper_fill_resolves_aliases_before_synchronous_shadow_fold(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Paper fills fold synchronously without awaiting alias resolution mid-fold.

    Given: a paper engine with an incoming execution carrying a trade_id,
    When: the fill is processed through _handle_execution_fill,
    Then: engine and TradeService both advance to the exact position and
        last_venue_event_id reports the folded synthetic watermark.
    """
    coord = coordinator(monkeypatch, repository)
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    paper_engine = TradingEngineService(
        "BTC-USD",
        socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="paper",
        wallet_public_id=WALLET,
    )
    coord.engines["paper"] = paper_engine
    shard_key = paper_engine._shard_key
    assert coord.trade_service.last_venue_event_id(shard_key) == 0
    await _record_recovery_fill(
        repository,
        shard_key,
        {
            "exchange": "paper",
            "mode": "paper",
            "instrument": "BTC-USD",
            "client_order_id": "cid-1",
            "exchange_order_id": "native-paper-848",
            "exec_id": "E-paper-848",
            "trade_id": "T-paper-848",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    paper_fill = fill("T-paper-848").model_copy(
        update={"exchange": "paper", "exchange_order_id": "native-paper-848"}
    )
    await coord._handle_execution_fill("orders.events.paper.BTC-USD.executed", paper_fill)
    assert math.isclose(paper_engine.position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12)
    assert math.isclose(
        coord.trade_service.get_position(shard_key).position_qty, 1.0, rel_tol=0.0, abs_tol=1e-12
    )
    assert coord.trade_service.last_venue_event_id(shard_key) > 0


async def test_commit_checkpoint_rechecks_failed_shard_after_watermark_await(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """An in-flight checkpoint refuses to advance watermark or commit after shard failure.

    Given: a shard whose watermark lookup awaits while the shard becomes quarantined,
    When: _commit_checkpoint resumes from get_consumed_fill_venue_event_id,
    Then: neither the durable watermark nor the checkpoint commit proceeds.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    live = engine()
    coord.engines["live"] = live
    shard_key = live._shard_key
    await _record_recovery_fill(
        repository,
        shard_key,
        {
            "client_order_id": "cid-1",
            "exec_id": "E-race",
            "trade_id": "T-race",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    original_lookup = repository.get_consumed_fill_venue_event_id

    async def fail_during_lookup(*args: object, **kwargs: object) -> int | None:
        resolved = await original_lookup(*args, **kwargs)
        await coord._record_recovery_shard_failure(
            shard_key, durable_wallet_public_id=WALLET, anchor=NOW
        )
        return resolved

    monkeypatch.setattr(repository, "get_consumed_fill_venue_event_id", fail_during_lookup)
    assert await coord._commit_checkpoint(shard_key, consumed_fill=fill("E-race")) is None
    assert coord._consumed_venue_event_watermarks.get(shard_key, 0) == 0
    assert await repository.get_checkpoint(shard_key, as_of=None) is None


async def test_owner_reset_omits_sound_unbooked_sibling_and_protects_booked_alias(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Owner resets exclude only explicitly refused or raw-invalid observations.

    Given: an order held for an unusable fill with a distinct sound unbooked sibling
        plus a raw-invalid redelivery reusing an already-booked sound alias,
    When: the owner releases the guard and a restarted coordinator scans resets,
    Then: the sound unbooked sibling stays unreviewed, the booked sound alias is
        not suppressed in synthetic execution replay, and a mismatched synthetic
        payload sharing an unbooked alias is not suppressed.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = _restart_coordinator(monkeypatch, repository)
    store = OrderResolutionStore(repository)
    shard = engine()._shard_key
    await open_tracked(repository, guard_of(coord), guard_row("cid-r6-4"))
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-r6-4",
            "exec_id": "E-booked-ok",
            "trade_id": "T-booked-ok",
            "sequence_id": 1,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-r6-4",
            "exec_id": "E-sibling-sound",
            "trade_id": "T-sibling-sound",
            "sequence_id": 2,
            "fill_size": 2.0,
            "cum_fill_size": 3.0,
            "fill_price": 101.0,
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-r6-4",
            "exec_id": "E-booked-ok",
            "trade_id": "T-booked-ok",
            "sequence_id": 3,
            "fill_size": 1.0,
            "cum_fill_size": math.inf,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-r6-4",
            "exec_id": "E-unbooked-bad",
            "trade_id": "T-unbooked-bad",
            "sequence_id": 4,
            "fill_size": 5.0,
            "cum_fill_size": math.inf,
            "fill_price": 99.0,
            "venue_timestamp": NOW,
        },
    )
    await repository.upsert_checkpoint(
        {**checkpoint_row(1, 0.0), "shard_key": shard},
        booked_fills=(booked_row("cid-r6-4", "E-booked-ok", 1.0),),
    )
    await guard_of(coord).park_unusable_fill(
        guard_row("cid-r6-4"),
        refused_fill=RefusedFillEvidence(
            exec_id="E-unbooked-bad",
            trade_id="T-unbooked-bad",
            fill_size=5.0,
            fill_price=99.0,
            fee=0.0,
            fee_asset="USD",
            cum_fill_size=math.inf,
        ),
    )
    open_guards = await store.list_open()
    async with repository.session() as session:
        await release_by_owner(session, open_guards, ("owner", "reconciled"), NOW)
        await session.commit()
    restarted = _restart_coordinator(monkeypatch, repository)
    await guard_of(restarted).restore_unbookable_fills(repository, lambda _s: True)
    durable = await repository.get_venue_events_after(shard, 0)
    by_exec = {row["exec_id"]: row for row in durable if row["cum_fill_size"] == 3.0}
    sibling_event = by_exec["E-sibling-sound"]
    assert not guard_of(restarted).is_owner_reviewed(sibling_event)
    booked_exec = cast(
        VenueEventRow,
        dict(sibling_event)
        | {
            "public_id": "",
            "exec_id": "E-booked-ok",
            "trade_id": "T-booked-ok",
            "fill_size": 1.0,
            "fill_price": 100.0,
        },
    )
    assert not guard_of(restarted).is_owner_reviewed(booked_exec)
    mismatch_exec = cast(
        VenueEventRow,
        dict(sibling_event)
        | {
            "public_id": "",
            "exec_id": "E-unbooked-bad",
            "trade_id": "T-unbooked-bad",
            "fill_size": 6.0,
            "fill_price": 99.0,
        },
    )
    assert not guard_of(restarted).is_owner_reviewed(mismatch_exec)
    _assert_witness_and_anchor_helpers(restarted, sibling_event, mismatch_exec)


def _assert_witness_and_anchor_helpers(
    restarted: TraderCoordinator,
    sibling_event: VenueEventRow,
    mismatch_exec: VenueEventRow,
) -> None:
    """Verify edge cases on reviewed witness matching, UUID filtering, and anchor fallback."""
    assert (
        guard_of(restarted).reviewed_fill_ids_for("", "kraken", "cid-r6-4", "BTC-USD")
        == frozenset()
    )
    assert _valid_uuid_set(["not-a-uuid", sibling_event["public_id"]]) == {
        sibling_event["public_id"]
    }
    assert _float_matches(math.nan, math.nan)
    assert not _float_matches(math.nan, 1.0)
    witness = ReviewedFillWitness(
        aliases=frozenset({"E-unbooked-bad"}),
        side="buy",
        fill_size=5.0,
        fill_price=99.0,
        fee=0.0,
        fee_asset="USD",
        exchange_order_id="oid-a",
    )
    assert not witness.matches_synthetic_execution(
        cast(VenueEventRow, dict(mismatch_exec) | {"exchange_order_id": "oid-b"})
    )
    assert TraderCoordinator._event_recovery_anchor([], NOW) == NOW


async def test_funding_accrual_skips_quarantined_shard_while_healthy_sibling_accrues(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Quarantined shards write no funding accruals while healthy siblings accrue once.

    Given: two perpetual engines with one due funding boundary each, where the
        first shard is held before scanning and a second held shard fails during
        the awaited get_funding_rates lookup,
    When: _accrue_all_due_boundaries runs,
    Then: neither quarantined shard inserts an AccrualLedger row and the
        healthy sibling records exactly one accrual.
    """
    coord = coordinator(monkeypatch, repository)
    coord.msg_publisher = None
    held_entry = engine()
    held_entry.exchange = ExchangeEnum.KRAKEN_FUTURES
    held_entry.instrument = "BTC-USD-PERP"
    held_entry._shard_key = f"kraken_futures.BTC-USD-PERP.live.w{WALLET[-12:]}"
    held_lookup = engine()
    held_lookup.exchange = ExchangeEnum.KRAKEN_FUTURES
    held_lookup.instrument = "ETH-USD-PERP"
    held_lookup._shard_key = f"kraken_futures.ETH-USD-PERP.live.w{WALLET[-12:]}"
    healthy = engine()
    healthy.exchange = ExchangeEnum.KRAKEN_FUTURES
    healthy.instrument = "XRP-USD-PERP"
    healthy._shard_key = f"kraken_futures.XRP-USD-PERP.live.w{WALLET[-12:]}"
    coord.engines["held_entry"] = held_entry
    coord.engines["held_lookup"] = held_lookup
    coord.engines["healthy"] = healthy
    coord._failed_recovery_shard_prefixes.add(
        ("kraken_futures", "BTC-USD-PERP", "live", WALLET[-12:])
    )
    clock = Mock(wraps=datetime)
    clock.now.return_value = NOW + timedelta(hours=1)
    monkeypatch.setattr(trader_module, "datetime", clock)
    for eng in (held_entry, held_lookup, healthy):
        shard = coord.trade_service._get_or_create_shard(eng._shard_key)
        shard.position.position_qty = 1.0
        shard.position.entry_price = 100.0
        shard.position.position_opened_at = NOW - timedelta(hours=2)
    inserted: list[str] = []
    monkeypatch.setattr(
        repository,
        "get_instrument_public_id_by_symbol",
        AsyncMock(
            side_effect=lambda native_symbol, **_kw: {
                "BTC-USD-PERP": BTC,
                "ETH-USD-PERP": ETH,
                "XRP-USD-PERP": XRP,
            }[native_symbol]
        ),
    )
    monkeypatch.setattr(
        repository,
        "get_instrument_spec",
        AsyncMock(
            return_value={
                "funding_type": "perpetual_funding",
                "funding_frequency_hours": 4,
                "quantity_unit": "contract_count",
                "contract_payoff_model": "linear",
                "contract_size": 1.0,
            }
        ),
    )
    monkeypatch.setattr(repository, "get_last_accrual", AsyncMock(return_value=None))

    async def delayed_rates(instrument_public_id: str, **_kw: object) -> list[dict[str, object]]:
        if instrument_public_id == ETH:
            coord._failed_recovery_shard_prefixes.add(
                ("kraken_futures", "ETH-USD-PERP", "live", WALLET[-12:])
            )
        return [{"rate": 0.01, "notional_asset": "USD"}]

    async def capture_insert(row: dict[str, object], session: object = None) -> int:
        assert session is not None
        inserted.append(str(row["instrument_public_id"]))
        return len(inserted)

    monkeypatch.setattr(repository, "get_funding_rates", delayed_rates)
    monkeypatch.setattr(repository, "insert_accrual", capture_insert)
    monkeypatch.setattr(coord, "_persist_checkpoint", AsyncMock())
    await coord._accrue_all_due_boundaries()
    assert inserted == [XRP]


async def test_refused_fill_merges_and_matches_by_public_id_and_alias_presence(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Cover merging refused observation IDs onto open holds and alias-presence checks.

    Given: an order with one persisted fill observation parked twice with its public_id,
    When: additional refused-fill evidence omits or contradicts the observation aliases,
    Then: duplicate public_id evidence merges cleanly while mismatched aliases stay excluded.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    store = OrderResolutionStore(repository)
    shard = engine()._shard_key
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-merge",
            "exec_id": "E-merge-1",
            "trade_id": "T-merge-1",
            "sequence_id": 1,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "venue_timestamp": NOW,
        },
    )
    durable = (await repository.get_venue_events_after(shard, 0))[0]
    await store.park_for_review(
        guard_row("cid-merge"),
        "first refusal",
        NOW,
        ("unusable_fill_amounts", "engine"),
        evidence=ReviewEvidence(refused_fill=RefusedFillEvidence(public_id=durable["public_id"])),
    )
    await store.park_for_review(
        guard_row("cid-merge"),
        "second refusal",
        NOW,
        ("unusable_fill_amounts", "engine"),
        evidence=ReviewEvidence(refused_fill=RefusedFillEvidence(public_id=durable["public_id"])),
    )
    no_alias = RefusedFillEvidence(fill_size=1.0, fill_price=100.0, fee=0.0, cum_fill_size=1.0)
    wrong_alias = RefusedFillEvidence(
        exec_id="E-other", fill_size=1.0, fill_price=100.0, fee=0.0, cum_fill_size=1.0
    )
    assert (
        await store.park_for_review(
            guard_row("cid-merge"),
            "mismatched aliases",
            NOW,
            ("unusable_fill_amounts", "engine"),
            evidence=ReviewEvidence(refused_fill=no_alias),
        )
        is not None
    )
    assert (
        await store.park_for_review(
            guard_row("cid-merge"),
            "disjoint aliases",
            NOW,
            ("unusable_fill_amounts", "engine"),
            evidence=ReviewEvidence(refused_fill=wrong_alias),
        )
        is not None
    )
    del monkeypatch


async def test_retired_symbol_positive_gross_gap_keeps_healthy_shard_certified(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Preserve historical symbol identity on subsequent venue-gap passes.

    Given: a retired symbol OLDETH-USD renamed to ETH-USD with a positive-gross
        malformed fill (cum=1.0, price=0.0) creating a venue-only gap alongside
        a healthy unrelated XRP-USD shard,
    When: startup recovery runs both initial unbookable scan and gap recovery,
    Then: attribution stays scoped to (ETH, live, WALLET), global certification
        stays True, and XRP-USD remains certified.
    """
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    eth_symbol_pid = str(uuid7())
    await seed_instrument(repository, XRP, "XRP-USD", None)
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=eth_symbol_pid,
                native_symbol="OLDETH-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Symbol(
                public_id=eth_symbol_pid,
                native_symbol="ETH-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t1,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=eth_symbol_pid,
                exchange="kraken",
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=3,
            )
        )
        await session.commit()
    previous = coordinator(monkeypatch, repository)
    xrp_socket = MagicMock()
    xrp_socket.tracker = SequenceTracker()
    xrp_engine = TradingEngineService(
        "XRP-USD",
        xrp_socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    previous.engines["xrp"] = xrp_engine
    await _record_recovery_fill(
        repository,
        xrp_engine._shard_key,
        {
            "instrument": "XRP-USD",
            "client_order_id": "cid-xrp-gap-ok",
            "exchange_order_id": "native-xrp-gap-ok",
            "exec_id": "E-xrp-gap-ok",
            "trade_id": "T-xrp-gap-ok",
            "sequence_id": 1,
            "venue_timestamp": NOW,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    await previous._handle_execution_fill(
        "orders.events.kraken.XRP-USD.executed",
        fill("E-xrp-gap-ok").model_copy(
            update={
                "instrument": "XRP-USD",
                "client_order_id": "cid-xrp-gap-ok",
                "exchange_order_id": "native-xrp-gap-ok",
            }
        ),
    )
    old_eth_shard = f"kraken.OLDETH-USD.live.w{WALLET[-12:]}"
    await _record_recovery_fill(
        repository,
        old_eth_shard,
        {
            "instrument": "OLDETH-USD",
            "client_order_id": "cid-oldeth-gap",
            "exchange_order_id": "native-oldeth-gap",
            "exec_id": "E-oldeth-gap",
            "trade_id": "T-oldeth-gap",
            "sequence_id": 2,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 0.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=10),
            "received_at": t0 + timedelta(minutes=10),
            "timestamp": t0 + timedelta(minutes=10),
        },
    )
    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()
    assert not restarted._recovery_certification_failed
    assert (ETH, "live", WALLET) in restarted._failed_recovery_identities
    assert xrp_engine._shard_key in restarted._trusted_recovery_shards


async def test_shadow_and_live_fill_accept_finite_base_rebate_with_context(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Shadow validation uses FillUsabilityContext so base rebates match ingress.

    Given: a BTC-USD sell of 1e308 @ 0.99 with a -9e307 BTC base rebate,
    When: ingress, TradeService.can_apply_venue_event, and live booking run,
    Then: all gates accept the fill and keep shadow state finite.
    """
    coord = coordinator(monkeypatch, repository)
    eng = engine()
    eng.exchange = ExchangeEnum.KRAKEN
    eng.instrument = "BTC-USD"
    rebate_fill = fill("E-base-rebate").model_copy(
        update={
            "side": "sell",
            "last_size": 1e308,
            "size": 1e308,
            "last_price": 0.99,
            "fee": -9e307,
            "fee_asset": "BTC",
        }
    )
    assert not fill_amounts_are_usable(
        rebate_fill.last_size, rebate_fill.last_price, rebate_fill.fee
    )
    assert fill_amounts_are_usable(
        rebate_fill.last_size,
        rebate_fill.last_price,
        rebate_fill.fee,
        context=FillUsabilityContext(
            instrument="BTC-USD",
            exchange=ExchangeEnum.KRAKEN,
            side="sell",
            fee_asset="BTC",
        ),
    )
    event = coord._live_fill_event(rebate_fill, eng)
    event["spot_financing"] = "spot"
    assert coord.trade_service.can_apply_venue_event(event)
    assert await coord._apply_live_fill(rebate_fill, rebate_fill, eng, event) is True
    event["id"] = coord.trade_service.next_synthetic_event_id(eng._shard_key)
    coord.trade_service.apply_venue_event(event)
    pos = coord.trade_service.get_position(eng._shard_key)
    assert math.isfinite(pos.position_qty) and pos.position_qty == 0.0
    assert math.isfinite(pos.realized_pnl) and pos.realized_pnl == pytest.approx(8.91e307)


@pytest.mark.parametrize("failure_mode", ["terms", "engine", "accruals", "unregistered"])
async def test_gap_recovery_preserves_historical_scope_on_retired_futures_symbol(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    failure_mode: str,
) -> None:
    """Retired futures gap failures preserve observation wallet and anchor.

    Given: a positive 1 @ 100 venue-only gap on a retired futures symbol
        alongside a healthy XRP-USD shard,
    When: contract terms, engine creation, accrual check, or identity
        registration fails after wallet and anchor resolution,
    Then: only the retired futures scope is quarantined and the global flag
        stays clear so the healthy sibling certifies.
    """
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    fut_symbol_pid = str(uuid7())
    await seed_instrument(repository, XRP, "XRP-USD", None)
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=fut_symbol_pid,
                native_symbol="PF_OLD-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=fut_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        await session.commit()
    old_shard = f"kraken_futures.PF_OLD-USD.live.w{WALLET[-12:]}"
    await _record_recovery_fill(
        repository,
        old_shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "PF_OLD-USD",
            "client_order_id": "cid-pf-old",
            "exchange_order_id": "native-pf-old",
            "exec_id": "E-pf-old",
            "trade_id": "T-pf-old",
            "sequence_id": 1,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=10),
            "received_at": t0 + timedelta(minutes=10),
            "timestamp": t0 + timedelta(minutes=10),
        },
    )
    coord = _restart_coordinator(monkeypatch, repository)
    coord._wallet_short_to_id[WALLET[-12:]] = WALLET
    monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=True))
    fake_eng = engine()
    fake_eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    fake_eng.instrument = "PF_OLD-USD"
    fake_eng._shard_key = old_shard
    if failure_mode == "terms":
        monkeypatch.setattr(
            coord, "_resolve_gap_recovery_engine", AsyncMock(return_value=(fake_eng, False))
        )
        monkeypatch.setattr(
            coord,
            "_resolve_contract_fill_units",
            AsyncMock(side_effect=ValueError("missing historical terms")),
        )
    elif failure_mode == "engine":
        monkeypatch.setattr(
            coord,
            "_resolve_gap_recovery_engine",
            AsyncMock(side_effect=RuntimeError("catalog unavailable")),
        )
    elif failure_mode == "accruals":
        monkeypatch.setattr(
            repository,
            "shard_has_accruals",
            AsyncMock(side_effect=RuntimeError("accrual read failed")),
        )
    else:
        monkeypatch.setattr(
            coord, "_resolve_gap_recovery_engine", AsyncMock(return_value=(fake_eng, False))
        )
        monkeypatch.setattr(coord, "_resolve_contract_fill_units", AsyncMock())
        monkeypatch.setattr(coord, "_resolve_spot_fill_financing", AsyncMock())
        monkeypatch.setattr(coord, "_apply_gap_recovery", MagicMock())
    await coord._recover_venue_event_gap(old_shard, t1 + timedelta(days=5))
    await coord._recover_venue_event_gap(old_shard, t1 + timedelta(days=5))
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities
    assert old_shard not in coord._trusted_recovery_shards


async def test_execution_replay_uses_executed_at_anchor_for_delayed_retired_fill(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Execution replay anchors failures on executed_at before receipt timestamp.

    Given: a retired futures symbol active at executed_at but retired before delayed receipt,
    When: _execution_recovery_shard_matches and _sound_execution_replay_events quarantine it,
    Then: attribution uses executed_at so only that historical scope fails without global halt.
    """
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    delayed = t1 + timedelta(days=5)
    fut_symbol_pid = str(uuid7())
    other_symbol_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=fut_symbol_pid,
                native_symbol="PF_DELAY-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=fut_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        session.add(
            Symbol(
                public_id=other_symbol_pid,
                native_symbol="PF_OTHER-USD",
                base="BTC",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=3,
            )
        )
        session.add(
            Instrument(
                public_id=BTC,
                symbol_public_id=other_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=4,
            )
        )
        await session.commit()
    coord = coordinator(monkeypatch, repository)
    eng = engine()
    eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    eng.instrument = "PF_DELAY-USD"
    eng._shard_key = f"kraken_futures.PF_DELAY-USD.live.w{WALLET[-12:]}"
    fill_row = cast(
        ExecutionRow,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "PF_DELAY-USD",
            "exchange_order_id": "native-delay",
            "client_order_id": "cid-delay",
            "side": "buy",
            "status": "filled",
            "price": 100.0,
            "size": 1.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "E-delay",
            "trade_id": "T-delay",
            "executed_at": t0 + timedelta(minutes=10),
            "timestamp": delayed,
        },
    )
    assert TraderCoordinator._execution_recovery_anchor([]) is None
    assert TraderCoordinator._execution_recovery_anchor([fill_row]) == t0 + timedelta(minutes=10)
    assert (
        await coord._execution_recovery_shard_matches(
            eng,
            f"kraken_futures.PF_OTHER-USD.live.w{WALLET[-12:]}",
            WALLET,
            fill_row,
            anchor=None,
        )
        is False
    )
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities
    coord._failed_recovery_identities.clear()
    coord._failed_recovery_shard_prefixes.clear()
    assert await coord._sound_execution_replay_events(eng, [fill_row], WALLET) is None
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities


async def test_refused_fill_and_reviewed_witness_protect_native_order_and_booked_aliases(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Reject ambiguous native order IDs and protect whole executions with any booked alias.

    Given: durable fills matched via live alias enrichment, colliding native order IDs,
        and a reviewed unbookable row sharing one alias with an OrderBookedFill record,
    When: live enrichment feeds _refused_fill_evidence, matchers compare identities, and
        reviewed_fill_witnesses loads witnesses,
    Then: live enrichment retains durable public_id, contradictory or missing native order IDs
        fail to match, and any execution sharing a protected alias emits no witness.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    coord = coordinator(monkeypatch, repository)
    eng = engine()
    shard = eng._shard_key
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-live-pub",
            "exchange_order_id": "native-live-pub",
            "exec_id": "E-live-pub",
            "trade_id": "T-live-pub",
            "sequence_id": 99,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    async with repository.session() as session:
        durable_live = await session.scalar(
            select(VenueEvent).where(VenueEvent.client_order_id == "cid-live-pub")
        )
        assert durable_live is not None
    live_pub_fill = fill("E-live-pub").model_copy(
        update={
            "client_order_id": "cid-live-pub",
            "exchange_order_id": "native-live-pub",
            "last_size": 1.0,
            "size": 1.0,
            "last_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
        }
    )
    live_ev = coord._live_fill_event(live_pub_fill, eng)
    assert live_ev["public_id"] == ""
    await coord._engine_fill_with_durable_alias(live_pub_fill, eng, live_ev)
    assert live_ev["public_id"] == durable_live.public_id
    assert (
        TraderCoordinator._refused_fill_evidence(live_pub_fill, live_ev).public_id
        == durable_live.public_id
    )
    refused = RefusedFillEvidence(
        exec_id="E-coll",
        trade_id="T-coll",
        exchange_order_id="native-1",
        fill_size=1.0,
        fill_price=100.0,
        fee=0.0,
        fee_asset="USD",
        cum_fill_size=1.0,
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-coll",
            "exchange_order_id": "native-2",
            "exec_id": "E-coll",
            "trade_id": "T-coll",
            "sequence_id": 1,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-coll",
            "exchange_order_id": None,
            "exec_id": "E-coll",
            "trade_id": "T-coll",
            "sequence_id": 2,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": "cid-coll",
            "exchange_order_id": "native-1",
            "exec_id": "E-coll",
            "trade_id": "T-coll",
            "sequence_id": 3,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    async with repository.session() as session:
        stored = list(await session.scalars(select(VenueEvent).order_by(VenueEvent.sequence_id)))
    assert not refused.matches_event(stored[0])
    assert not refused.matches_event(stored[1])
    assert refused.matches_event(stored[2])

    witness = ReviewedFillWitness(
        aliases=frozenset({"T-alt"}),
        side="buy",
        fill_size=1.0,
        fill_price=100.0,
        fee=0.0,
        fee_asset="USD",
        exchange_order_id="native-1",
        protected_aliases=frozenset({"E-protected"}),
    )
    synth = cast(
        VenueEventRow,
        {
            "exec_id": "E-other",
            "trade_id": "T-alt",
            "exchange_order_id": None,
            "side": "buy",
            "fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    assert not witness.matches_synthetic_execution(synth)
    assert not witness.matches_synthetic_execution(
        cast(
            VenueEventRow, dict(synth) | {"exchange_order_id": "native-1", "exec_id": "E-protected"}
        )
    )

    dual_cid = "cid-dual-protected"
    await _record_recovery_fill(
        repository,
        shard,
        {
            "client_order_id": dual_cid,
            "exchange_order_id": "native-dual",
            "exec_id": "E-booked-dual",
            "trade_id": "T-alt-dual",
            "sequence_id": 4,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": NOW,
        },
    )
    async with repository.session() as session:
        dual_row = await session.scalar(
            select(VenueEvent).where(VenueEvent.client_order_id == dual_cid)
        )
        assert dual_row is not None
        session.add(
            OrderBookedFill(
                wallet_public_id=WALLET,
                exchange="kraken",
                client_order_id=dual_cid,
                exec_key="E-booked-dual",
                quantity=1.0,
                shard_key=shard,
                booked_at=NOW,
            )
        )
        await session.commit()
        key = GuardKey(WALLET, "kraken", dual_cid)
        witnesses = await reviewed_fill_witnesses(
            session, {(key, "BTC-USD"): {dual_row.public_id}}, {}
        )
    assert witnesses == {}


async def test_funding_accrual_rolls_back_real_sqlite_write_if_quarantined_during_flush(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Quarantine observed during a real DB flush rolls back before commit.

    Given: a funding accrual flushed inside a caller-managed SQLite session paused mid-flight,
    When: the shard is quarantined before commit, plus duplicate and non-SQLAlchemy cases run,
    Then: the paused SQLite write rolls back to zero rows while duplicates return False.
    """
    coord = coordinator(monkeypatch, repository)
    shard_key = f"kraken_futures.BTC-USD-PERP.live.w{WALLET[-12:]}"
    row = cast(
        AccrualLedgerInsertRow,
        {
            "instrument_public_id": BTC,
            "mode": "live",
            "accrual_type": "funding",
            "accrued_at": NOW,
            "amount": -1.5,
            "amount_asset": "USD",
            "rate": 0.001,
            "notional": 1500.0,
            "position_quantity_at_accrual": 1.0,
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "session_id": SESSION,
            "sequence_id": 1,
            "timestamp": NOW,
            "wallet_public_id": WALLET,
            "operator_public_id": None,
        },
    )
    orig_insert = repository.insert_accrual
    entered = asyncio.Event()
    release = asyncio.Event()

    async def paused_flush(payload: AccrualLedgerInsertRow, session: object = None) -> int:
        accrual_id = await orig_insert(payload, session=cast(AsyncMock, session))
        entered.set()
        await release.wait()
        return accrual_id

    monkeypatch.setattr(repository, "insert_accrual", paused_flush)
    task = asyncio.create_task(coord._persist_funding_accrual(shard_key, row))
    await entered.wait()
    coord._failed_recovery_shard_prefixes.add(
        ("kraken_futures", "BTC-USD-PERP", "live", WALLET[-12:])
    )
    release.set()
    assert await task is False
    async with repository.session() as session:
        rows = list(await session.scalars(select(AccrualLedger)))
    assert rows == []

    monkeypatch.setattr(repository, "insert_accrual", orig_insert)
    coord._failed_recovery_shard_prefixes.clear()
    assert await coord._persist_funding_accrual(shard_key, row) is True
    assert await coord._persist_funding_accrual(shard_key, row) is False
    coord._failed_recovery_shard_prefixes.add(
        ("kraken_futures", "BTC-USD-PERP", "live", WALLET[-12:])
    )
    assert await coord._persist_funding_accrual(shard_key, row) is False
    async with repository.session() as session:
        rows = list(await session.scalars(select(AccrualLedger)))
    assert len(rows) == 1

    coord._failed_recovery_shard_prefixes.clear()
    stub_repo = MagicMock()
    stub_repo.insert_accrual = AsyncMock(return_value=1)
    coord.repository = stub_repo
    assert await coord._persist_funding_accrual(shard_key, row) is True
    stub_repo.insert_accrual = AsyncMock(side_effect=IntegrityError("dup", {}, Exception("dup")))
    assert await coord._persist_funding_accrual(shard_key, row) is False


async def test_accrue_one_boundary_and_pg_savepoint_respect_quarantine(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """_accrue_one_boundary skips post-write state on rollback; PG uses SAVEPOINT.

    Given: a due perpetual funding boundary paused during SQLite flush and a PostgreSQL mock,
    When: the shard is quarantined mid-flush and insert_accrual runs on the PostgreSQL session,
    Then: no SQLite row or checkpoint persists on rollback and PostgreSQL enters begin_nested().
    """
    coord = coordinator(monkeypatch, repository)
    shard_key = f"kraken_futures.BTC-USD-PERP.live.w{WALLET[-12:]}"
    orig_insert = repository.insert_accrual
    accrue_eng = engine()
    accrue_eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    accrue_eng.instrument = "BTC-USD-PERP"
    accrue_eng._shard_key = shard_key
    monkeypatch.setattr(
        repository,
        "get_funding_rates",
        AsyncMock(return_value=[{"rate": 0.01, "notional_asset": "USD"}]),
    )
    persist_cp = AsyncMock()
    monkeypatch.setattr(coord, "_persist_checkpoint", persist_cp)
    entered_boundary = asyncio.Event()
    release_boundary = asyncio.Event()

    async def paused_boundary_flush(payload: AccrualLedgerInsertRow, session: object = None) -> int:
        accrual_id = await orig_insert(payload, session=cast(AsyncMock, session))
        entered_boundary.set()
        await release_boundary.wait()
        return accrual_id

    monkeypatch.setattr(repository, "insert_accrual", paused_boundary_flush)
    shard = coord.trade_service._get_or_create_shard(shard_key)
    shard.position.position_qty = 1.0
    shard.position.entry_price = 100.0
    shard.position.position_opened_at = NOW - timedelta(hours=5)
    boundary_task = asyncio.create_task(
        coord._accrue_one_boundary(
            engine=accrue_eng,
            instrument_public_id=ETH,
            spec=cast(
                InstrumentSpecRow,
                {
                    "funding_type": "perpetual_funding",
                    "funding_frequency_hours": 4,
                    "quantity_unit": "contract_count",
                    "contract_payoff_model": "linear",
                    "contract_size": Decimal("1.0"),
                },
            ),
            accrual_type="funding",
            boundary=NOW - timedelta(hours=1),
            position=shard.position,
            now=NOW,
        )
    )
    await entered_boundary.wait()
    coord._failed_recovery_shard_prefixes.add(
        ("kraken_futures", "BTC-USD-PERP", "live", WALLET[-12:])
    )
    release_boundary.set()
    await boundary_task
    persist_cp.assert_not_called()
    async with repository.session() as session:
        eth_rows = list(
            await session.scalars(
                select(AccrualLedger).where(AccrualLedger.instrument_public_id == ETH)
            )
        )
    assert eth_rows == []

    pg_nested = MagicMock()
    pg_nested.__aenter__ = AsyncMock(return_value=None)
    pg_nested.__aexit__ = AsyncMock(return_value=False)
    pg_session = MagicMock()
    pg_session.get_bind.return_value.dialect.name = "postgresql"
    pg_session.begin_nested.return_value = pg_nested

    def assign_id(obj: AccrualLedger) -> None:
        obj.id = 42

    pg_session.add.side_effect = assign_id
    pg_session.flush = AsyncMock()
    pg_row = cast(
        AccrualLedgerInsertRow,
        {
            "instrument_public_id": ETH,
            "mode": "live",
            "accrual_type": "funding",
            "accrued_at": NOW,
            "amount": -1.5,
            "amount_asset": "USD",
            "rate": 0.001,
            "notional": 1500.0,
            "position_quantity_at_accrual": 1.0,
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "session_id": SESSION,
            "sequence_id": 1,
            "timestamp": NOW,
            "wallet_public_id": WALLET,
            "operator_public_id": None,
        },
    )
    assert await orig_insert(pg_row, session=pg_session) == 42
    pg_session.begin_nested.assert_called_once()


async def test_gap_recovery_keeps_lineage_anchor_when_reviewed_row_precedes_post_retirement_fill(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Gap recovery keeps the pre-filter lineage anchor after excluding reviewed rows.

    Given: a retired futures symbol with an owner-reviewed in-window observation and a
        sole bookable fill carrying venue_timestamp=None and a post-retirement received_at,
    When: _recover_venue_event_gap filters the reviewed row and fails contract-term lookup,
    Then: failure attribution keeps the in-window lineage anchor instead of shifting to the
        post-retirement receipt timestamp, so global certification stays clear.
    """
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    post_retire = t1 + timedelta(days=5)
    fut_symbol_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=fut_symbol_pid,
                native_symbol="PF_REV-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=fut_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        await session.commit()
    shard = f"kraken_futures.PF_REV-USD.live.w{WALLET[-12:]}"
    await _record_recovery_fill(
        repository,
        shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "PF_REV-USD",
            "client_order_id": "cid-rev-old",
            "exchange_order_id": "native-rev-old",
            "exec_id": "E-rev-old",
            "trade_id": "T-rev-old",
            "sequence_id": 1,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": t0 + timedelta(minutes=10),
            "received_at": t0 + timedelta(minutes=10),
            "timestamp": t0 + timedelta(minutes=10),
        },
    )
    await _record_recovery_fill(
        repository,
        shard,
        {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "PF_REV-USD",
            "client_order_id": "cid-rev-late",
            "exchange_order_id": "native-rev-late",
            "exec_id": "E-rev-late",
            "trade_id": "T-rev-late",
            "sequence_id": 2,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "venue_timestamp": None,
            "received_at": post_retire,
            "timestamp": post_retire,
        },
    )
    coord = _restart_coordinator(monkeypatch, repository)
    coord._wallet_short_to_id[WALLET[-12:]] = WALLET
    monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=True))
    fake_eng = engine()
    fake_eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    fake_eng.instrument = "PF_REV-USD"
    fake_eng._shard_key = shard
    monkeypatch.setattr(
        coord, "_resolve_gap_recovery_engine", AsyncMock(return_value=(fake_eng, False))
    )
    monkeypatch.setattr(
        coord,
        "_bookable_recovery_events",
        lambda events: [ev for ev in events if ev.get("exec_id") == "E-rev-late"],
    )
    await coord._recover_venue_event_gap(shard, post_retire)
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities
    assert shard not in coord._trusted_recovery_shards


async def test_gap_recovery_resolves_inverse_pre_catalog_anchor(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Gap recovery isolates a retired symbol when only a later sibling resolves.

    Given: a retired futures symbol active starting 2026-11-01 00:00 UTC with a reviewed
        pre-catalog observation at 2026-10-31 23:50 UTC and a bookable fill at 2026-11-01 00:01,
    When: _recover_venue_event_gap hits missing linear contract terms,
    Then: failure attribution checks candidate anchors, finds the single canonical ETH
        identity, and leaves global certification clear.
    """
    pre_catalog = datetime(2026, 10, 31, 23, 50, tzinfo=UTC)
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    in_window = datetime(2026, 11, 1, 0, 1, tzinfo=UTC)
    t1 = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    fut_symbol_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=fut_symbol_pid,
                native_symbol="PF_INV-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=t1,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=fut_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        await session.commit()
    shard = f"kraken_futures.PF_INV-USD.live.w{WALLET[-12:]}"
    for seq, eid, ts in ((1, "E-inv-pre", pre_catalog), (2, "E-inv-ok", in_window)):
        await _record_recovery_fill(
            repository,
            shard,
            {
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "PF_INV-USD",
                "client_order_id": f"cid-{eid}",
                "exchange_order_id": f"native-{eid}",
                "exec_id": eid,
                "trade_id": f"T-{eid}",
                "sequence_id": seq,
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 0.0,
                "fee_asset": "USD",
                "venue_timestamp": ts,
                "received_at": ts,
                "timestamp": ts,
            },
        )
    coord = _restart_coordinator(monkeypatch, repository)
    coord._wallet_short_to_id[WALLET[-12:]] = WALLET
    monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=True))
    fake_eng = engine()
    fake_eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    fake_eng.instrument = "PF_INV-USD"
    fake_eng._shard_key = shard
    monkeypatch.setattr(
        coord, "_resolve_gap_recovery_engine", AsyncMock(return_value=(fake_eng, False))
    )
    monkeypatch.setattr(
        coord,
        "_bookable_recovery_events",
        lambda events: [ev for ev in events if ev.get("exec_id") == "E-inv-ok"],
    )
    await coord._recover_venue_event_gap(shard, t1 + timedelta(days=5))
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities
    assert shard not in coord._trusted_recovery_shards


async def test_resolve_failure_instrument_rejects_contradictory_or_db_error(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Ambiguous candidate anchors and lookup errors fail closed to None.

    Given: two timestamps resolving to different canonical instrument IDs and a lookup error,
    When: _resolve_failure_instrument_public_id evaluates candidate anchors,
    Then: both contradictory resolution and DB exceptions return None.
    """
    coord = coordinator(monkeypatch, repository)
    t_a = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t_b = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(
        repository,
        "get_instrument_public_id_by_symbol",
        AsyncMock(side_effect=[ETH, BTC]),
    )
    assert (
        await coord._resolve_failure_instrument_public_id(
            "PF_REUSED-USD", ExchangeEnum.KRAKEN_FUTURES, (t_a, t_b)
        )
        is None
    )
    monkeypatch.setattr(
        repository,
        "get_instrument_public_id_by_symbol",
        AsyncMock(side_effect=RuntimeError("db down")),
    )
    assert (
        await coord._resolve_failure_instrument_public_id(
            "PF_REUSED-USD", ExchangeEnum.KRAKEN_FUTURES, (t_a,)
        )
        is None
    )


async def test_reviewed_fill_witnesses_transitively_protect_chained_aliases(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Transitive alias closure preserves booked legacy exposure across chained redeliveries.

    Given: OrderBookedFill on E-booked plus reviewed observations [E-booked, T-alt],
        [E-other, T-alt], [E-other, T-alt2], and an unrelated [E-unrel, T-unrel],
    When: reviewed_fill_witnesses builds synthetic replay witnesses,
    Then: every chained observation is suppressed while only E-unrel/T-unrel remains,
        leaving a legacy execution carrying only T-alt unmasked during full replay.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    shard = engine()._shard_key
    cid = "cid-chain-booked"
    for seq, eid, tid in (
        (1, "E-booked", "T-alt"),
        (2, "E-other", "T-alt"),
        (3, "E-other", "T-alt2"),
        (4, "E-unrel", "T-unrel"),
    ):
        await _record_recovery_fill(
            repository,
            shard,
            {
                "client_order_id": cid,
                "exchange_order_id": "native-chain",
                "exec_id": eid,
                "trade_id": tid,
                "sequence_id": seq,
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 0.0,
                "fee_asset": "USD",
                "venue_timestamp": NOW,
            },
        )
    async with repository.session() as session:
        rows = list(
            await session.scalars(
                select(VenueEvent)
                .where(VenueEvent.client_order_id == cid)
                .order_by(VenueEvent.sequence_id)
            )
        )
        session.add(
            OrderBookedFill(
                wallet_public_id=WALLET,
                exchange="kraken",
                client_order_id=cid,
                exec_key="E-booked",
                quantity=1.0,
                shard_key=shard,
                booked_at=NOW,
            )
        )
        await session.commit()
        key = GuardKey(WALLET, "kraken", cid)
        witnesses = await reviewed_fill_witnesses(
            session, {(key, "BTC-USD"): {row.public_id for row in rows}}, {}
        )
    assert list(witnesses) == [(key, "BTC-USD")]
    only = witnesses[(key, "BTC-USD")]
    assert len(only) == 1
    assert only[0].aliases == frozenset({"E-unrel", "T-unrel"})
    assert {"E-booked", "T-alt", "E-other", "T-alt2"} <= only[0].protected_aliases
    legacy_t_alt = cast(
        VenueEventRow,
        {
            "exec_id": None,
            "trade_id": "T-alt",
            "exchange_order_id": "native-chain",
            "side": "buy",
            "fill_size": 1.0,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    assert not any(w.matches_synthetic_execution(legacy_t_alt) for w in only)


@pytest.mark.parametrize(
    ("sound_original", "extra_legacy", "expected_qty"),
    [(None, False, 1.0), ("exec", False, 1.0), ("both", False, 1.0), ("exec", True, 2.0)],
)
async def test_full_startup_preserves_booked_position_with_reviewed_venue_rows(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    sound_original: str | None,
    extra_legacy: bool,
    expected_qty: float,
) -> None:
    """Full startup never erases recovered exposure when gap rows are all reviewed.

    Given: A booked T-alt execution and two owner-reviewed malformed venue rows
        [E-booked, T-alt] and [E-other, T-alt], optionally with a sound original
        venue row and an extra legacy execution,
    When: _recover_engine_state executes full startup recovery,
    Then: Execution exposure survives. A replacement relying on an alias link
        found only in malformed observations stays uncertified.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    shard = engine()._shard_key
    cid = "cid-alternate-r10"
    obs = {
        "shard_key": shard,
        "exchange_order_id": "native-r10",
        "side": "buy",
        "status": "filled",
        "fill_size": 1.0,
        "fill_price": 100.0,
        "fee": 0.0,
        "fee_asset": "USD",
        "venue_timestamp": NOW,
    }
    if sound_original:
        await add_event(
            repository,
            "fill_observed",
            cid,
            **obs,
            exec_id="E-booked",
            trade_id="T-alt" if sound_original == "both" else None,
            cum_fill_size=1.0,
        )
    await add_event(
        repository,
        "fill_observed",
        cid,
        **obs,
        exec_id="E-booked",
        trade_id="T-alt",
        cum_fill_size=math.inf,
        sequence_id=2,
    )
    await add_event(
        repository,
        "fill_observed",
        cid,
        **obs,
        exec_id="E-other",
        trade_id="T-alt",
        cum_fill_size=math.inf,
        sequence_id=3,
    )
    order_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Order(
                public_id=order_pid,
                instrument_public_id=BTC,
                mode="live",
                wallet_public_id=WALLET,
                client_order_id=cid,
                exchange_order_id="native-r10",
                created_at=NOW,
                side="buy",
                order_type="market",
                size=expected_qty,
                status="filled",
                timestamp=NOW,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=10,
            )
        )
        booking = booked_row(cid, "E-booked", 1.0)
        session.add(
            OrderBookedFill(
                wallet_public_id=booking["wallet_public_id"],
                exchange=booking["exchange"],
                client_order_id=booking["client_order_id"],
                exec_key=booking["exec_key"],
                quantity=booking["quantity"],
                shard_key=booking["shard_key"],
                booked_at=booking["booked_at"],
            )
        )
        await session.commit()
    await repository.insert_execution(
        order_public_id=order_pid,
        timestamp=NOW,
        executed_at=NOW,
        side="buy",
        status="filled",
        price=100.0,
        size=1.0,
        fee=0.0,
        fee_asset="USD",
        session_id=SESSION,
        sequence_id=11,
        wallet_public_id=WALLET,
        trade_id="T-alt",
    )
    if extra_legacy:
        await repository.insert_execution(
            order_public_id=order_pid,
            timestamp=NOW,
            executed_at=NOW,
            side="buy",
            status="filled",
            price=100.0,
            size=1.0,
            fee=0.0,
            fee_asset="USD",
            session_id=SESSION,
            sequence_id=12,
            wallet_public_id=WALLET,
            exec_id="E-extra-legacy",
            trade_id="T-extra-legacy",
        )
    store = OrderResolutionStore(repository)
    parked = await store.park_for_review(
        guard_row(cid),
        "unusable cumulative fill size",
        NOW,
        ("unusable_fill_amounts", "engine"),
    )
    assert parked is not None
    open_guards = await store.list_open()
    async with repository.session() as session:
        await release_by_owner(session, open_guards, ("owner", "reconciled"), NOW)
        await session.commit()

    restarted = _restart_coordinator(monkeypatch, repository)
    await restarted._recover_engine_state()
    assert not restarted._recovery_certification_failed
    if sound_original == "exec" and not extra_legacy:
        assert restarted._refuse_failed_recovery_shard(shard)
        assert shard not in restarted._trusted_recovery_shards
        assert await repository.get_checkpoint(shard, as_of=None) is None
    else:
        assert shard in restarted._trusted_recovery_shards
    assert await store.list_open() == []
    recovered = [eng.position_qty for eng in restarted.engines.values() if eng._shard_key == shard]
    assert recovered == [expected_qty]


async def test_execution_replay_isolates_inverse_pre_catalog_anchor(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Execution replay isolates a shard when only a later execution resolves its symbol.

    Given: Two sound futures executions where the first predates catalog creation
        by one minute and the second resolves the canonical ETH instrument,
    When: _sound_execution_replay_events fails missing contract-term resolution,
    Then: Only (ETH, live, WALLET) is quarantined and global certification stays clear.
    """
    pre_catalog = datetime(2026, 10, 31, 23, 59, tzinfo=UTC)
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    in_window = datetime(2026, 11, 1, 0, 1, tzinfo=UTC)
    fut_symbol_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=fut_symbol_pid,
                native_symbol="PF_EXINV-USD",
                base="ETH",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=ETH,
                symbol_public_id=fut_symbol_pid,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=t0,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        await session.commit()
    coord = coordinator(monkeypatch, repository)
    eng = engine()
    eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    eng.instrument = "PF_EXINV-USD"
    eng._shard_key = f"kraken_futures.PF_EXINV-USD.live.w{WALLET[-12:]}"
    fills = [
        cast(
            ExecutionRow,
            {
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "PF_EXINV-USD",
                "exchange_order_id": f"native-{idx}",
                "client_order_id": f"cid-{idx}",
                "side": "buy",
                "status": "filled",
                "price": 100.0,
                "size": 1.0,
                "fee": 0.0,
                "fee_asset": "USD",
                "exec_id": f"E-exinv-{idx}",
                "trade_id": f"T-exinv-{idx}",
                "executed_at": ts,
                "timestamp": ts,
            },
        )
        for idx, ts in ((1, pre_catalog), (2, in_window))
    ]
    assert await coord._sound_execution_replay_events(eng, fills, WALLET) is None
    assert not coord._recovery_certification_failed
    assert (ETH, "live", WALLET) in coord._failed_recovery_identities


async def test_gap_recovery_refuses_reused_symbol_spanning_two_instruments(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Venue-gap rebuild refuses to combine sound fills across reused symbol identities.

    Given: Two successive catalog entries reusing PF_REUSE-USD for ETH then BTC,
        with one sound fill observed in each window,
    When: _recover_venue_event_gap validates symbol lineage before applying the rebuild,
    Then: Global certification fails, trust is denied, and DB lookup errors also block recovery.
    """
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 10, 0, 0, tzinfo=UTC)
    sym_eth, sym_btc = str(uuid7()), str(uuid7())
    async with repository.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=sym_eth,
                    native_symbol="PF_REUSE-USD",
                    base="ETH",
                    quote="USD",
                    created_at=t0,
                    timestamp=t0,
                    known_to=t1,
                    session_id=SESSION,
                    sequence_id=1,
                ),
                Instrument(
                    public_id=ETH,
                    symbol_public_id=sym_eth,
                    exchange=ExchangeEnum.KRAKEN_FUTURES,
                    timestamp=t0,
                    known_to=KNOWN_TO_MAX,
                    session_id=SESSION,
                    sequence_id=2,
                ),
                Symbol(
                    public_id=sym_btc,
                    native_symbol="PF_REUSE-USD",
                    base="BTC",
                    quote="USD",
                    created_at=t1,
                    timestamp=t1,
                    known_to=KNOWN_TO_MAX,
                    session_id=SESSION,
                    sequence_id=3,
                ),
                Instrument(
                    public_id=BTC,
                    symbol_public_id=sym_btc,
                    exchange=ExchangeEnum.KRAKEN_FUTURES,
                    timestamp=t1,
                    known_to=KNOWN_TO_MAX,
                    session_id=SESSION,
                    sequence_id=4,
                ),
            ]
        )
        await session.commit()
    shard = f"kraken_futures.PF_REUSE-USD.live.w{WALLET[-12:]}"
    for seq, ts in ((1, t0 + timedelta(minutes=5)), (2, t1 + timedelta(minutes=5))):
        await _record_recovery_fill(
            repository,
            shard,
            {
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "PF_REUSE-USD",
                "client_order_id": f"cid-reuse-{seq}",
                "exchange_order_id": f"native-reuse-{seq}",
                "exec_id": f"E-reuse-{seq}",
                "trade_id": f"T-reuse-{seq}",
                "sequence_id": seq,
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 0.0,
                "fee_asset": "USD",
                "venue_timestamp": ts,
                "received_at": ts,
                "timestamp": ts,
            },
        )
    coord = _restart_coordinator(monkeypatch, repository)
    coord._wallet_short_to_id[WALLET[-12:]] = WALLET
    monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=True))
    fake_eng = engine()
    fake_eng.exchange = ExchangeEnum.KRAKEN_FUTURES
    fake_eng.instrument = "PF_REUSE-USD"
    fake_eng._shard_key = shard
    monkeypatch.setattr(
        coord, "_resolve_gap_recovery_engine", AsyncMock(return_value=(fake_eng, False))
    )
    assert not await coord._has_conflicting_symbol_lineage(fake_eng, (t0,))
    await coord._recover_venue_event_gap(shard, t1 + timedelta(days=2))
    assert coord._recovery_certification_failed
    assert shard not in coord._trusted_recovery_shards
    monkeypatch.setattr(
        repository,
        "get_recovery_symbol_owners",
        AsyncMock(side_effect=RuntimeError("db error")),
    )
    assert await coord._has_conflicting_symbol_lineage(fake_eng, (t0, t1))


async def _seed_reassigned_spot_symbol(
    repository: SQLAlchemyRepository, *, successor_start: datetime = NOW
) -> None:
    """Give one native symbol successive owners on the same exchange."""
    async with repository.session() as session:
        for index, owner, start, end in (
            (1, ETH, NOW - timedelta(days=2), NOW),
            (2, BTC, successor_start, KNOWN_TO_MAX),
        ):
            symbol = str(uuid7())
            session.add_all(
                [
                    Symbol(
                        public_id=symbol,
                        native_symbol="BTC-USD",
                        base="BTC",
                        quote="USD",
                        created_at=start,
                        timestamp=start,
                        known_to=end,
                        session_id=SESSION,
                        sequence_id=index,
                    ),
                    Instrument(
                        public_id=owner,
                        symbol_public_id=symbol,
                        exchange="kraken",
                        timestamp=start,
                        known_to=KNOWN_TO_MAX,
                        session_id=SESSION,
                        sequence_id=index,
                    ),
                ]
            )
        await session.commit()


async def _seed_reassigned_order(
    repository: SQLAlchemyRepository, when: datetime, path: str, shard: str
) -> None:
    """Use late receipts so only the venue or execution time identifies the old owner."""
    order_id = str(uuid7())
    async with repository.session() as session:
        session.add(
            Order(
                public_id=order_id,
                instrument_public_id=BTC,
                mode="live",
                wallet_public_id=WALLET,
                client_order_id="cid-1",
                exchange_order_id="native-1",
                created_at=NOW,
                side="buy",
                order_type="market",
                size=1.0,
                status="filled",
                timestamp=NOW,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=10,
            )
        )
        await session.commit()
    if path == "execution":
        await repository.insert_execution(
            order_public_id=order_id,
            timestamp=NOW,
            executed_at=when,
            side="buy",
            status="filled",
            price=100.0,
            size=1.0,
            fee=0.0,
            fee_asset="USD",
            session_id=SESSION,
            sequence_id=11,
            wallet_public_id=WALLET,
            exec_id="E1",
        )
        return
    await _record_recovery_fill(
        repository,
        shard,
        {
            "exchange_order_id": "native-1",
            "venue_timestamp": when,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    if path in {"checkpoint", "delta"}:
        cp = checkpoint_row()
        cp["shard_key"] = shard
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
        cp["last_venue_event_id"] = 0 if path == "delta" else 1
        cp["cash"] = 10000.0
        cp["peak_equity"] = 10000.0
        await repository.upsert_checkpoint(cp)


@pytest.mark.parametrize("old_owner", [True, False])
@pytest.mark.parametrize("path", ["gap", "execution", "checkpoint", "delta"])
async def test_restart_requires_engine_to_own_single_historical_fill(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, path: str, old_owner: bool
) -> None:
    """Refuse a single historical owner different from the selected engine.

    Given: a spot symbol transferred between instruments before a delayed receipt.
    When: checkpoint, gap, or execution recovery selects the current instrument.
    Then: only observations at or after the handover are certified and persisted.
    """
    await _seed_reassigned_spot_symbol(repository)
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    when = NOW - timedelta(seconds=int(old_owner))
    await _seed_reassigned_order(repository, when, path, shard)
    prior = await repository.get_checkpoint(shard, datetime.now(UTC))
    coord = _restart_coordinator(monkeypatch, repository)
    await coord._recover_engine_state()
    stored = await repository.get_checkpoint(shard, datetime.now(UTC))
    assert (shard in coord._checkpoint_recovered_shard_keys) is (path in {"checkpoint", "delta"})
    assert coord._recovery_certification_failed is old_owner
    assert (shard in coord._trusted_recovery_shards) is not old_owner
    if old_owner:
        assert stored == prior
        assert coord._consumed_venue_event_watermarks.get(shard, 0) == 0
        assert not any(e._shard_key == shard for e in coord.engines.values())
    else:
        assert stored and stored["position_qty"] == 1.0
        assert coord._projection_identities[shard] == (BTC, "live", WALLET)


async def test_symbol_history_without_sql_does_not_grant_trust(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the non-SQL recovery adapter outside durable certification.

    Given: a repository without temporal catalog support.
    When: checking for a symbol conflict.
    Then: no contradiction is asserted and no trust is granted.
    """
    coord = coordinator(monkeypatch, object())
    assert not await coord._has_conflicting_symbol_lineage(engine(), (NOW,))
    assert not coord._trusted_recovery_shards


@pytest.mark.parametrize("case", ["invalid-delta", "realized-only", "reviewed-gap"])
async def test_reused_symbol_cannot_skip_historical_owner_on_early_return(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, case: str
) -> None:
    """Refuse a stale owner even if the fill cannot be replayed.

    Given: an old fill or realized-only checkpoint before a symbol changed hands.
    When: delta validation fails, review removes every fill or only realized P&L remains.
    Then: neither instrument is certified from the contradictory shard evidence.
    """
    await _seed_reassigned_spot_symbol(repository)
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    old_time = NOW - timedelta(seconds=1)
    if case != "realized-only":
        await _record_recovery_fill(
            repository, shard, {"venue_timestamp": old_time, "cum_fill_size": math.inf}
        )
    coord = _restart_coordinator(monkeypatch, repository)
    if case == "reviewed-gap":
        guard = guard_of(coord)
        monkeypatch.setattr(guard, "is_owner_reviewed", lambda event: True)
        monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=True))
        coord._trusted_recovery_shards.add(shard)
        await coord._recover_venue_event_gap(shard, datetime.now(UTC))
    else:
        cp = checkpoint_row()
        cp["shard_key"] = shard
        cp["last_venue_event_id"] = 0
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
        if case == "realized-only":
            cp["checkpoint_at"] = old_time
            cp["realized_pnl"] = 12.0
        await repository.upsert_checkpoint(cp)
        checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
        assert checkpoint is not None
        assert await coord._recover_checkpoint_row(checkpoint, datetime.now(UTC)) is None
    assert coord._recovery_certification_failed
    assert shard not in coord._trusted_recovery_shards
    assert shard not in coord.trade_service.known_shard_keys()


@pytest.mark.parametrize(
    "history", ["before-handover", "split", "current", "retired", "unavailable"]
)
@pytest.mark.parametrize("rejection", ["delta", "future", "funding"])
async def test_failed_delta_checks_checkpoint_history_and_restart_owner(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, history: str, rejection: str
) -> None:
    """Attribute a rejected restore against the whole checkpoint history and restart catalog.

    Given: a prior booked fill, a checkpoint and a malformed delta on a reused symbol.
    When: only the prior fill or only the restart catalog belongs to a different owner.
    Then: incomplete or ambiguous evidence blocks certification, while a single
        owner retains a scope-local hold.
    """
    await _seed_reassigned_spot_symbol(
        repository, successor_start=NOW + timedelta(days=1) if history == "retired" else NOW
    )
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    checkpoint_at = NOW + timedelta(hours=-1 if history in {"before-handover", "retired"} else 1)
    prior_time = (
        NOW - timedelta(hours=2) if history == "split" else checkpoint_at - timedelta(minutes=1)
    )
    await _record_recovery_fill(
        repository,
        shard,
        {"venue_timestamp": prior_time, "timestamp": prior_time, "received_at": prior_time},
    )
    (prior,) = await repository.get_venue_events_after(shard, 0)
    cp = checkpoint_row(position=1.0)
    cp["shard_key"] = shard
    cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
    cp["checkpoint_at"] = cp["bus_time"] = checkpoint_at
    cp["last_venue_event_id"] = prior["id"]
    cp["last_venue_event_at"] = prior_time
    cp["entry_price"] = 100.0
    cp["cash"] = 9900.0
    cp["peak_equity"] = 10000.0
    cp["turnover"] = 100.0
    cp["seen_exec_ids"] = '["E1"]'
    if rejection == "future":
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION + 1
    elif rejection == "funding":
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION - 1
        monkeypatch.setattr(repository, "shard_has_any_accruals", AsyncMock(return_value=True))
    await repository.upsert_checkpoint(cp)
    delta_time = checkpoint_at + timedelta(minutes=1)
    await _record_recovery_fill(
        repository,
        shard,
        {
            "exec_id": "E2",
            "sequence_id": 2,
            "client_order_id": "cid-2",
            "venue_timestamp": delta_time,
            "timestamp": delta_time,
            "received_at": delta_time,
            "cum_fill_size": math.inf,
        },
    )
    checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
    assert checkpoint is not None
    coord = _restart_coordinator(monkeypatch, repository)
    if history == "unavailable":
        monkeypatch.setattr(
            repository,
            "get_recovery_symbol_owners",
            AsyncMock(side_effect=OSError("lookup failed")),
        )
    assert await coord._recover_checkpoint_row(checkpoint, NOW + timedelta(hours=2)) is None
    assert coord._refuse_failed_recovery_shard(shard)
    assert coord._recovery_certification_failed is (history not in {"current", "retired"})
    if history == "retired":
        assert coord._failed_recovery_identities == {(ETH, "live", WALLET)}
    elif history == "current":
        assert coord._failed_recovery_identities == {(BTC, "live", WALLET)}
    assert shard not in coord.trade_service.known_shard_keys()
    assert await repository.get_checkpoint(shard, datetime.now(UTC)) == checkpoint


@pytest.mark.parametrize("rejection", ["restore", "unexpected", "future", "projection"])
async def test_empty_checkpoint_before_handover_does_not_own_rejected_fill(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, rejection: str
) -> None:
    """Keep an unambiguous post-handover failure local.

    Given: an empty checkpoint before reassignment and a single new-owner fill.
    When: checkpoint recovery refuses the shard.
    Then: only the new instrument is held.
    """
    await _seed_reassigned_spot_symbol(repository)
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    cp = checkpoint_row(position=0.0)
    cp["shard_key"] = shard
    cp["last_venue_event_id"] = 0
    cp["checkpoint_at"] = cp["bus_time"] = NOW - timedelta(hours=1)
    cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION + int(
        rejection == "future"
    )
    await repository.upsert_checkpoint(cp)
    await _record_recovery_fill(repository, shard, {"venue_timestamp": NOW})
    coord = _restart_coordinator(monkeypatch, repository)
    failure = Mock(side_effect=trader_module.UnusableFillAmountError("unusable delta"))
    if rejection == "projection":
        monkeypatch.setattr(coord.trade_service, "project_fill_state_from_events", failure)
        checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
        assert checkpoint is not None
        context = trader_module.CheckpointGapContext(
            shard, WALLET, "kraken", "live", datetime.now(UTC), checkpoint
        )
        assert not await coord._overlay_checkpoint_fill_gap(
            context, await repository.get_venue_events_after(shard, 0)
        )
    elif rejection == "restore":
        monkeypatch.setattr(coord, "_restore_trade_service_from_checkpoint", failure)
    elif rejection == "unexpected":
        monkeypatch.setattr(
            coord, "_recover_checkpoint_row", AsyncMock(side_effect=RuntimeError("unexpected"))
        )
    if rejection != "projection":
        assert not await coord._recover_from_checkpoints(datetime.now(UTC))
    if rejection in {"restore", "projection"}:
        failure.assert_called_once()
    assert not coord._recovery_certification_failed
    assert coord._failed_recovery_identities == {(BTC, "live", WALLET)}


@pytest.mark.parametrize("evidence", ["funding", "alias", "corrupt", "order-only"])
async def test_zero_totals_checkpoint_ownership(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, evidence: str
) -> None:
    """Distinguish prior exposure from an order-only watermark.

    Given: a zero-total checkpoint before reassignment with funding or execution metadata.
    When: version rejection or a corrupt execution list prevents restoration.
    Then: only a genuine order-only checkpoint can be attributed solely to the new owner.
    """
    await _seed_reassigned_spot_symbol(repository)
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    cp = checkpoint_row()
    cp["shard_key"] = shard
    cp["checkpoint_at"] = cp["bus_time"] = NOW - timedelta(hours=1)
    cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION + 1
    if evidence == "funding":
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION - 1
        monkeypatch.setattr(repository, "shard_has_any_accruals", AsyncMock(return_value=True))
    elif evidence == "alias":
        cp["seen_exec_ids"] = '["E1"]'
    elif evidence == "corrupt":
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
        cp["last_venue_event_id"] = 0
        cp["seen_exec_ids"] = '["E1"'
    else:
        cp["seen_exec_ids"] = "[ ]"
        cp["last_venue_event_id"] = 1
        cp["open_command_ids"] = '["order-1"]'
    await repository.upsert_checkpoint(cp)
    coord = _restart_coordinator(monkeypatch, repository)
    assert not await coord._recover_from_checkpoints(datetime.now(UTC))
    assert coord._recovery_certification_failed is (evidence != "order-only")
    if evidence == "order-only":
        assert coord._failed_recovery_identities == {(BTC, "live", WALLET)}


@pytest.mark.parametrize("path", ["overlay", "digest", "fresh"])
async def test_rejected_gap_fold_keeps_hold_on_recorded_owner(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, path: str
) -> None:
    """A rejected projection must retain the identity of the observed fill.

    Given: one unambiguous owner at recovery and a durable fill on its shard.
    When: the overlay, the checkpoint digest or the initial fold rejects the history.
    Then: recovery holds just the owner and never trusts the failed projection.
    """
    retired = path != "fresh"
    await _seed_reassigned_spot_symbol(
        repository, successor_start=NOW + timedelta(days=1) if retired else NOW
    )
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    now = NOW + timedelta(hours=2)
    observed = NOW - timedelta(hours=1) if retired else NOW
    await _record_recovery_fill(repository, shard, {"venue_timestamp": observed})
    events = await repository.get_venue_events_after(shard, 0)
    coord = _restart_coordinator(monkeypatch, repository)
    failure = trader_module.AmbiguousSpotFinancingError("uncertain financing")
    if path == "digest":
        cp = checkpoint_row()
        cp["shard_key"] = shard
        cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
        await repository.upsert_checkpoint(cp)
        checkpoint = await repository.get_checkpoint(shard, datetime.now(UTC))
        assert checkpoint is not None
        project = AsyncMock(side_effect=failure)
        monkeypatch.setattr(coord, "_checkpoint_fill_projection", project)
        assert not await coord._checkpoint_fill_evidence_certain(shard, WALLET, checkpoint, now=now)
        project.assert_awaited_once()
    else:
        fold = Mock(side_effect=failure)
        monkeypatch.setattr(coord.trade_service, "project_fill_state_from_events", fold)
        if path == "overlay":
            context = trader_module.CheckpointGapContext(shard, WALLET, "kraken", "live", now, None)
            assert not await coord._overlay_checkpoint_fill_gap(context, events)
        else:
            assert not await coord._rebuild_shard_if_gapped(shard, now)
        fold.assert_called_once()
    assert shard not in coord._trusted_recovery_shards
    assert not coord._recovery_certification_failed
    assert coord._failed_recovery_identities == {(ETH if retired else BTC, "live", WALLET)}


async def test_checkpoint_digest_holds_owner_on_aggregate_overflow(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository
) -> None:
    """Keep the live shard closed when only the combined position overflows.

    Given: Two distinct finite fills are already covered by the checkpoint watermark.
    When: Replaying them to verify the checkpoint overflows the position.
    Then: The affected wallet cannot trade or checkpoint the unverified projection.
    """
    await _seed_reassigned_spot_symbol(repository)
    shard = f"kraken.BTC-USD.live.w{WALLET[-12:]}"
    for sequence in (1, 2):
        await _record_recovery_fill(
            repository,
            shard,
            {
                "client_order_id": f"cid-{sequence}",
                "exec_id": f"E{sequence}",
                "sequence_id": sequence,
                "fill_size": 1e308,
                "cum_fill_size": 1e308,
                "fill_price": 0.1,
                "fee": 0.0,
                "fee_asset": "USD",
                "venue_timestamp": NOW,
            },
        )
    events = await repository.get_venue_events_after(shard, 0)
    assert len(events) == 2
    cp = checkpoint_row()
    cp["shard_key"] = shard
    cp["last_venue_event_id"] = events[-1]["id"]
    cp["projection_calc_version"] = trader_module.PROJECTION_CALC_VERSION
    await repository.upsert_checkpoint(cp)
    monkeypatch.setattr(repository, "shard_has_fill_gap", AsyncMock(return_value=False))
    coord = _restart_coordinator(monkeypatch, repository)
    assert await coord._recover_from_checkpoints(NOW + timedelta(hours=2))
    assert shard not in coord._trusted_recovery_shards
    assert coord._refuse_failed_recovery_shard(shard)
    assert coord._failed_recovery_identities == {(BTC, "live", WALLET)}
    assert not coord._recovery_certification_failed


async def _run_paired_leg_synthetic_id_and_scope_suite(
    monkeypatch: pytest.MonkeyPatch,
    repo: SQLAlchemyRepository,
) -> None:
    """Exercise synthetic live IDs, missing evidence, scope, replay, and restart."""
    coord = coordinator(monkeypatch, repo)
    coord._tracker = SequenceTracker()
    eng = engine()
    coord.engines[eng._shard_key] = eng
    live_fill = fill(trade_id="T-paired-850", status="filled")
    synthetic_event = coord._live_fill_event(live_fill, eng)
    assert synthetic_event["id"] > 2_147_483_647

    await coord._project_paired_execution_leg_fill(live_fill, synthetic_event)

    foreign_wallet = str(uuid7())
    foreign_group_id = str(uuid7())
    foreign_leg_id = str(uuid7())
    await repo.insert_paired_execution_group(
        {
            "public_id": foreign_group_id,
            "wallet_public_id": foreign_wallet,
            "operator_public_id": None,
            "strategy_id": "pairs-alpha",
            "policy": "simultaneous",
            "expected_leg_count": 2,
            "group_key": "kraken:BTC-USD:live|kraken:ETH-USD:live",
            "status": "armed",
            "assembly_deadline": NOW + timedelta(seconds=10),
            "fill_deadline": NOW + timedelta(seconds=20),
            "failure_reason": None,
            "halted_at": None,
            "created_at": NOW,
            "session_id": SESSION,
            "sequence_id": 1,
            "timestamp": NOW,
        }
    )
    await repo.insert_paired_execution_leg(
        {
            "public_id": foreign_leg_id,
            "group_public_id": foreign_group_id,
            "leg_index": 0,
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "shard_key": f"kraken.BTC-USD.live.w{foreign_wallet[-12:]}",
            "side": "buy",
            "target_qty": 1.0,
            "signal_public_id": str(uuid7()),
            "command_public_id": None,
            "client_order_id": live_fill.client_order_id,
            "status": "armed",
            "filled_signed_qty": 0.0,
            "compensated_signed_qty": 0.0,
            "compensation_seq": 0,
            "last_venue_event_id": None,
            "wallet_public_id": foreign_wallet,
            "operator_public_id": None,
            "created_at": NOW,
            "session_id": SESSION,
            "sequence_id": 2,
            "timestamp": NOW,
        }
    )
    await coord._project_paired_execution_leg_fill(live_fill, synthetic_event)
    foreign_legs = await repo.get_current_paired_execution_legs(foreign_group_id)
    assert foreign_legs[0]["filled_signed_qty"] == 0.0
    assert foreign_legs[0]["last_venue_event_id"] is None

    own_group_id = str(uuid7())
    own_leg_id = str(uuid7())
    await repo.insert_paired_execution_group(
        {
            "public_id": own_group_id,
            "wallet_public_id": WALLET,
            "operator_public_id": None,
            "strategy_id": "pairs-alpha",
            "policy": "simultaneous",
            "expected_leg_count": 2,
            "group_key": "kraken:BTC-USD:live|kraken:ETH-USD:live",
            "status": "armed",
            "assembly_deadline": NOW + timedelta(seconds=10),
            "fill_deadline": NOW + timedelta(seconds=20),
            "failure_reason": None,
            "halted_at": None,
            "created_at": NOW,
            "session_id": SESSION,
            "sequence_id": 3,
            "timestamp": NOW,
        }
    )
    await repo.insert_paired_execution_leg(
        {
            "public_id": own_leg_id,
            "group_public_id": own_group_id,
            "leg_index": 0,
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "shard_key": eng._shard_key,
            "side": "buy",
            "target_qty": 1.0,
            "signal_public_id": str(uuid7()),
            "command_public_id": None,
            "client_order_id": live_fill.client_order_id,
            "status": "armed",
            "filled_signed_qty": 0.0,
            "compensated_signed_qty": 0.0,
            "compensation_seq": 0,
            "last_venue_event_id": None,
            "wallet_public_id": WALLET,
            "operator_public_id": None,
            "created_at": NOW,
            "session_id": SESSION,
            "sequence_id": 4,
            "timestamp": NOW,
        }
    )

    await coord._project_paired_execution_leg_fill(live_fill, synthetic_event)
    after_missing = await repo.get_current_paired_execution_legs(own_group_id)
    assert after_missing[0]["filled_signed_qty"] == live_fill.size
    assert after_missing[0]["status"] == "filled"
    assert after_missing[0]["last_venue_event_id"] is None

    durable_id = await repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": eng._shard_key,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": live_fill.client_order_id,
            "exchange_order_id": live_fill.exchange_order_id,
            "side": "buy",
            "status": "filled",
            "exec_id": live_fill.trade_id,
            "trade_id": live_fill.trade_id,
            "fill_price": live_fill.last_price,
            "fill_size": live_fill.last_size,
            "cum_fill_size": live_fill.size,
            "fee": live_fill.fee,
            "fee_asset": live_fill.fee_asset,
            "venue_timestamp": NOW,
            "received_at": NOW,
            "session_id": SESSION,
            "sequence_id": 5,
            "timestamp": NOW,
        }
    )

    restarted = coordinator(monkeypatch, repo)
    restarted._tracker = SequenceTracker()
    await restarted._reproject_leg_fill(
        repo,
        after_missing[0],
        live_fill.client_order_id,
        NOW + timedelta(seconds=5),
    )
    after_restart = await repo.get_current_paired_execution_legs(own_group_id)
    assert after_restart[0]["filled_signed_qty"] == live_fill.size
    assert after_restart[0]["last_venue_event_id"] == durable_id

    async with repo.session() as session:
        version_count_before = await session.scalar(
            select(func.count())
            .select_from(PairedExecutionLeg)
            .where(PairedExecutionLeg.public_id == own_leg_id)
        )
    await coord._project_paired_execution_leg_fill(live_fill, synthetic_event)
    async with repo.session() as session:
        version_count_after = await session.scalar(
            select(func.count())
            .select_from(PairedExecutionLeg)
            .where(PairedExecutionLeg.public_id == own_leg_id)
        )
    assert version_count_after == version_count_before
    assert (await repo.get_current_paired_execution_legs(own_group_id))[0][
        "last_venue_event_id"
    ] == durable_id


async def test_paired_leg_projection_resolves_durable_id_and_isolates_synthetic_id(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
) -> None:
    """Keep synthetic nanosecond IDs local and persist only verified durable watermarks.

    Given: A live coordinator, BTC-USD engine, synthetic nanosecond _live_fill_event,
        foreign-wallet and own-wallet paired legs, and late/replayed durable witnesses.
    When: _project_paired_execution_leg_fill and _reproject_leg_fill run.
    Then: Foreign legs stay untouched, missing evidence leaves last_venue_event_id None,
        restart heals the durable venue_events.id, and duplicate replay is a no-op.
    """
    await _run_paired_leg_synthetic_id_and_scope_suite(monkeypatch, repository)


@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL", "").strip(),
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a scratch PostgreSQL database",
)
async def test_postgresql_paired_leg_projection_rejects_synthetic_id_and_verifies_durable_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify paired-leg synthetic ID isolation and durable watermark proof on PostgreSQL.

    Given: An isolated private PostgreSQL schema with VenueEvent, Symbol, Instrument,
        PairedExecutionGroup, and PairedExecutionLeg tables.
    When: The full synthetic-nanosecond live fill, missing evidence, scope isolation,
        restart healing, direct durable projection, and duplicate replay suite runs.
    Then: No asyncpg int32 DataError occurs and only verified durable venue_events IDs
        are persisted on matching legs.
    """
    pg_url = os.environ["PNL_TEST_POSTGRES_URL"].strip()
    control = SQLAlchemyRepository(pg_url)
    pg_repo = SQLAlchemyRepository(pg_url)
    schema = f"paired_850_{uuid7().hex}"

    def configure(dbapi_connection: object, _record: object) -> None:
        cursor = getattr(dbapi_connection, "cursor")()
        try:
            cursor.execute(f'SET search_path TO "{schema}"')
        finally:
            cursor.close()

    sa_event.listen(pg_repo.engine.sync_engine, "connect", configure)
    try:
        async with control.engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
        async with pg_repo.engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        await _run_paired_leg_synthetic_id_and_scope_suite(monkeypatch, pg_repo)

        direct_group = str(uuid7())
        direct_leg = str(uuid7())
        direct_cid = "cid-direct-pg"
        coord = coordinator(monkeypatch, pg_repo)
        coord._tracker = SequenceTracker()
        eng = engine()
        coord.engines[eng._shard_key] = eng
        direct_fill = fill(trade_id="T-direct-pg", status="filled").model_copy(
            update={"client_order_id": direct_cid}
        )
        direct_durable_id = await pg_repo.insert_venue_event(
            {
                "event_type": "fill_observed",
                "shard_key": eng._shard_key,
                "wallet_public_id": WALLET,
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "client_order_id": direct_cid,
                "exchange_order_id": direct_fill.exchange_order_id,
                "side": "buy",
                "status": "filled",
                "exec_id": "T-direct-pg",
                "trade_id": "T-direct-pg",
                "fill_price": direct_fill.last_price,
                "fill_size": direct_fill.last_size,
                "cum_fill_size": direct_fill.size,
                "fee": direct_fill.fee,
                "fee_asset": direct_fill.fee_asset,
                "venue_timestamp": NOW,
                "received_at": NOW,
                "session_id": SESSION,
                "sequence_id": 9,
                "timestamp": NOW,
            }
        )
        await pg_repo.insert_paired_execution_group(
            {
                "public_id": direct_group,
                "wallet_public_id": WALLET,
                "operator_public_id": None,
                "strategy_id": "pairs-alpha",
                "policy": "simultaneous",
                "expected_leg_count": 2,
                "group_key": "kraken:BTC-USD:live|kraken:ETH-USD:live",
                "status": "armed",
                "assembly_deadline": NOW + timedelta(seconds=10),
                "fill_deadline": NOW + timedelta(seconds=20),
                "failure_reason": None,
                "halted_at": None,
                "created_at": NOW,
                "session_id": SESSION,
                "sequence_id": 10,
                "timestamp": NOW,
            }
        )
        await pg_repo.insert_paired_execution_leg(
            {
                "public_id": direct_leg,
                "group_public_id": direct_group,
                "leg_index": 0,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "BTC-USD",
                "shard_key": eng._shard_key,
                "side": "buy",
                "target_qty": 1.0,
                "signal_public_id": str(uuid7()),
                "command_public_id": None,
                "client_order_id": direct_cid,
                "status": "armed",
                "filled_signed_qty": 0.0,
                "compensated_signed_qty": 0.0,
                "compensation_seq": 0,
                "last_venue_event_id": None,
                "wallet_public_id": WALLET,
                "operator_public_id": None,
                "created_at": NOW,
                "session_id": SESSION,
                "sequence_id": 11,
                "timestamp": NOW,
            }
        )
        await coord._project_paired_execution_leg_fill(
            direct_fill, coord._live_fill_event(direct_fill, eng)
        )
        direct_rows = await pg_repo.get_current_paired_execution_legs(direct_group)
        assert direct_rows[0]["filled_signed_qty"] == direct_fill.size
        assert direct_rows[0]["last_venue_event_id"] == direct_durable_id
    finally:
        await pg_repo.engine.dispose()
        try:
            async with control.engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await control.engine.dispose()
