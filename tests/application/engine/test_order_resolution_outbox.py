"""Live command ownership from the durable outbox through checkpoint and guard proof."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.engine import trader as trader_module
from snapper.application.engine.trader import TraderCoordinator
from snapper.core.partitioning import compute_shard_key
from snapper.core.types import TradeSide
from snapper.data.models import Position
from snapper.data.models import where_current_revision
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import command_row

_INSTRUMENT = "01975a8b-3c7d-7000-8000-cccccccccccc"
_SHARD = compute_shard_key(
    instrument="BTC-USD", exchange="kraken", mode="live", wallet_public_id=WALLET, strategy_tag=None
)


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Use a private database for each round trip."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'outbox.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _coordinator(monkeypatch: pytest.MonkeyPatch, repo: SQLAlchemyRepository) -> TraderCoordinator:
    """Wire the SQL coordinator and real outbox with a local transport and fixed catalog."""
    settings = MagicMock(
        db_url="sqlite:///:memory:",
        risk_r_per_trade=0.01,
        risk_max_leverage=2.0,
        risk_max_drawdown=0.15,
        coordinator_outbox_max_scan_rows=None,
        trade_command_dispatch_ttl_s=0.0,
    )
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings)
    monkeypatch.setattr(trader_module, "get_repository", lambda _url: repo)
    coord = TraderCoordinator()
    coord.msg_publisher = MagicMock(tracker=SequenceTracker(), send=AsyncMock())
    coord.order_resolution = coord._build_order_resolution()
    coord._setup_trade_services()
    monkeypatch.setattr(coord, "_ensure_instrument", AsyncMock())
    specs = {"BTC-USD": {"public_id": _INSTRUMENT, "lot_size": 0.001}}
    monkeypatch.setattr(coord, "_resolve_instrument_specs", AsyncMock(return_value=specs))
    monkeypatch.setattr(
        repo, "get_instrument_public_id_by_symbol", AsyncMock(return_value=_INSTRUMENT)
    )
    return coord


def _command(producer: str, side: TradeSide) -> TradeCommandInsertRow:
    """Represent the committed shape of a manual order, protective child or journal leg."""
    row = command_row(str(uuid7()), "created")
    row["shard_key"] = _SHARD
    row["operator_public_id"] = SESSION
    row["side"] = side
    row["source_surface"] = "strategy"
    if producer == "oneshot":
        row["signal_public_id"] = str(uuid7())
        row["strategy_id"] = f"engine-{side}"
        if side == "buy":
            row["order_type"] = "limit"
            row["price"] = 20.0
    else:
        row["command_type"] = "create"
        row["plan_public_id"] = str(uuid7())
        if producer in {"rest", "mcp"}:
            row["source_surface"] = producer
            row["strategy_id"] = "manual"
        else:
            row["strategy_id"] = producer
            row["reduce_only"] = True
    return row


async def _observe_fill(
    repo: SQLAlchemyRepository, cid: str, side: TradeSide, command_id: str
) -> ExecutionData:
    """Commit the matching venue witness before simulating the executor publication."""
    trade_id = str(uuid7())
    executed_at = NOW if side == "buy" else NOW + timedelta(minutes=1)
    await repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "wallet_public_id": WALLET,
            "shard_key": _SHARD,
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "client_order_id": cid,
            "command_public_id": command_id,
            "exchange_order_id": "venue-" + cid,
            "exec_id": trade_id,
            "side": side,
            "status": "filled",
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fill_price": 20.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "timestamp": NOW,
            "venue_timestamp": executed_at,
            "received_at": NOW,
            "session_id": SESSION,
            "sequence_id": 1,
        }
    )
    return ExecutionData(
        public_id=str(uuid7()),
        timestamp=NOW,
        session_id=SESSION,
        sequence_id=1,
        trade_id=trade_id,
        exchange_order_id="venue-" + cid,
        client_order_id=cid,
        instrument="BTC-USD",
        exchange="kraken",
        side=side,
        size=1.0,
        price=20.0,
        last_size=1.0,
        last_price=20.0,
        fee=0.0,
        fee_asset="USD",
        status="filled",
        executed_at=executed_at,
        wallet_public_id=WALLET,
    )


async def _dispatch_and_fill(
    coord: TraderCoordinator, repo: SQLAlchemyRepository, producer: str, side: TradeSide
) -> None:
    """Drive one outbox dispatch and a redelivered fill through the production handlers."""
    row = _command(producer, side)
    cid = row["client_order_id"]
    _, command_id = await repo.insert_trade_command(row)
    store = OrderResolutionStore(repo)
    key = GuardKey(WALLET, "kraken", cid)
    assert [g.key for g in await store.list_open()] == [key]
    assert coord.outbox is not None
    await coord.outbox._dispatch_batch()
    assert coord.msg_publisher is not None
    sent = coord.msg_publisher.send
    assert isinstance(sent, AsyncMock)
    sent.assert_awaited_once()
    assert sent.await_args is not None
    payload = sent.await_args.args[1]
    assert isinstance(payload, OrderRequestData)
    assert payload.client_order_id == cid
    sent.reset_mock()
    assert coord._order_shard_keys[cid] == _SHARD
    assert coord._order_shard_wallets[cid] == WALLET
    fill = await _observe_fill(repo, cid, side, command_id)
    owner = coord._find_engine_for_fill(fill)
    assert owner is not None
    assert owner._shard_key == _SHARD
    assert owner.wallet_public_id == WALLET
    for _ in range(2):
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
    assert await store.booked_exec_keys(key) == {fill.trade_id}
    checkpoint = await repo.get_checkpoint(_SHARD, datetime.now(UTC))
    assert checkpoint is not None
    expected = 1.0 if side == "buy" else 0.0
    assert checkpoint["position_qty"] == owner.position_qty == expected
    assert coord.order_resolution is not None
    await coord.order_resolution.sweep()
    assert await store.list_open() == []
    async with repo.session() as session:
        positions = await session.scalars(
            select(Position.quantity).where(
                Position.wallet_public_id == WALLET,
                Position.instrument_public_id == _INSTRUMENT,
                Position.mode == "live",
                where_current_revision(Position.known_to),
            )
        )
        assert list(positions) == ([expected] if expected else [])


@pytest.mark.parametrize(
    ("entry", "exit_source"),
    [("rest", "bracket"), ("mcp", "trailing_stop"), ("oneshot", "oneshot")],
)
async def test_live_outbox_booking_for_every_producer(
    monkeypatch: pytest.MonkeyPatch, repository: SQLAlchemyRepository, entry: str, exit_source: str
) -> None:
    """The common outbox binds each producer to the wallet's exact booking engine.

    Given: the committed command shapes of manual orders, plan children and journal legs.
    When: the outbox dispatches each order and the executor republishes its fill.
    Then: each leg books once, its guard releases on proof and the position closes.
    """
    coord = _coordinator(monkeypatch, repository)
    assert not coord.engines
    await _dispatch_and_fill(coord, repository, entry, "buy")
    await _dispatch_and_fill(coord, repository, exit_source, "sell")
    assert len(coord.engines) == 1
    assert not coord._unowned_fill_scopes
    assert not coord._recovery_certification_failed
