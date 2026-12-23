"""Exercise wallet-scoped paper orders from the signal bus to the SQLite ledger.

A simulated BTC costs USD 5,000 so a full unit fits the engine's USD 10,000
starting balance. All prices are supplied by signals. The paper client has
no reason to look up external market data. Most scenarios trade BTC-USD. The
perpetual pays the futures fee and has no paper instrument before its first signal.
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import pytest
import pytest_asyncio
import zmq
import zmq.asyncio
from sqlalchemy import select

from snapper.application.services.signals.service import SignalReadService
from snapper.core.partitioning import compute_shard_key
from snapper.core.types import TradeSideEnum
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies.models import StrategySignal
from tests.integration.conftest import PaperE2EStack

pytestmark = pytest.mark.integration

_STRATEGY = "e2e_test"
_FEE_RATES = {"BTC-USD": 0.001, "BTC-USD-PERP": 0.0005}


@dataclass
class _PaperBus:
    """Keep ordered signal delivery and the same observer for the whole scenario."""

    stack: PaperE2EStack
    publisher: zmq.asyncio.Socket
    observer: zmq.asyncio.Socket
    instrument: str
    sequence: int = 0

    @property
    def submitted(self) -> bytes:
        """Topic of the coordinator's orders."""
        return f"orders.commands.paper.{self.instrument}.submit".encode()

    @property
    def executed(self) -> bytes:
        """Topic of the executor's fills."""
        return f"orders.events.paper.{self.instrument}.executed".encode()

    @property
    def rejected(self) -> bytes:
        """Topic of the executor's refusals."""
        return f"orders.events.paper.{self.instrument}.rejected".encode()

    async def publish(self, target: float, price: float, *, previous: float = 0.0) -> SignalData:
        """Publish a signed target, using the closing side for a zero-strength signal."""
        self.sequence += 1
        now = datetime.now(UTC)
        signal = SignalData(
            sequence_id=self.sequence,
            public_id=str(uuid7()),
            timestamp=now,
            session_id="paper-short-e2e",
            instrument=self.instrument,
            exchange="paper",
            side=TradeSideEnum.SELL if target < previous else TradeSideEnum.BUY,
            strength=abs(target),
            reason="paper position target",
            price=price,
            strategy_name=_STRATEGY,
            fired_at=now,
            wallet_public_id=self.stack.wallet_public_id,
            operator_public_id=self.stack.operator_public_id,
        )
        self.stack.assert_running()
        topic = f"signals.paper.{self.instrument}.{_STRATEGY}".encode()
        await self.publisher.send_multipart([topic, signal.to_json().encode()])
        return signal

    async def receive(self, expected: bytes) -> str:
        """Fail on rejection, duplicate submission, premature service exit or timeout."""
        async with asyncio.timeout(5):
            while not await self.observer.poll(timeout=50):
                self.stack.assert_running()
            topic, payload = await self.observer.recv_multipart()
        assert topic == expected, f"Expected {expected!r}, received {topic!r}: {payload!r}"
        return payload.decode()


@pytest_asyncio.fixture
async def paper_bus(
    paper_e2e_stack: PaperE2EStack, request: pytest.FixtureRequest
) -> AsyncIterator[_PaperBus]:
    """Wait for forwarded XPUB subscriptions before sending the first signal."""
    stack = paper_e2e_stack
    publisher = stack.client_context.socket(zmq.XPUB)
    observer = stack.client_context.socket(zmq.SUB)
    bus = _PaperBus(stack, publisher, observer, getattr(request, "param", "BTC-USD"))
    try:
        publisher.connect(stack.xsub_endpoint)
        observer.connect(stack.xpub_endpoint)
        for topic in (bus.submitted, bus.executed, bus.rejected):
            observer.subscribe(topic)
        waiting = {
            b"signals.",
            b"orders.commands.paper.",
            b"orders.events.",
            bus.submitted,
            bus.executed,
            bus.rejected,
        }
        async with asyncio.timeout(5):
            while waiting or not stack.executor.running or not stack.trader._lifetime.workers:
                stack.assert_running()
                if await publisher.poll(timeout=50):
                    frame = await publisher.recv()
                    if frame.startswith(b"\x01"):
                        waiting.discard(frame[1:])
        assert stack.trader.repository is stack.executor.repository is stack.repository
        assert stack.repository.dialect_name == "sqlite"
        yield bus
    finally:
        observer.close(linger=0)
        publisher.close(linger=0)


@dataclass(frozen=True)
class _Target:
    """Expected signed inventory and accumulated quote-currency economics."""

    quantity: float
    price: float
    cash: float
    realized: float = 0.0


async def _await_settlement(stack: PaperE2EStack, target: _Target) -> TradeProjectionCheckpoint:
    """Wait through executor persistence and the coordinator's checkpoint and position writes."""
    async with asyncio.timeout(5):
        while True:
            stack.assert_running()
            if not stack.executor.pending_orders:
                async with stack.repository.session() as session:
                    checkpoint = (
                        await session.scalars(
                            select(TradeProjectionCheckpoint).where(
                                where_current_revision(TradeProjectionCheckpoint.known_to)
                            )
                        )
                    ).one_or_none()
                    position = (
                        await session.scalars(
                            select(Position).where(where_current_revision(Position.known_to))
                        )
                    ).one_or_none()
                quantity = position.quantity if position is not None else 0.0
                if (
                    checkpoint is not None
                    and checkpoint.position_qty == target.quantity == quantity
                ):
                    if position is not None:
                        assert position.wallet_public_id == stack.wallet_public_id
                        assert position.mode == "paper"
                        assert position.average_price == pytest.approx(target.price)
                        assert position.realized_pnl == pytest.approx(target.realized)
                    else:
                        assert target.quantity == 0
                    return checkpoint
            await asyncio.sleep(0.02)


async def _assert_ledger(
    stack: PaperE2EStack, signal: SignalData, request: OrderRequestData, count: int
) -> None:
    """Verify one current command, order, fill and immutable execution per changed target."""
    async with stack.repository.session() as session:
        commands = (
            await session.scalars(
                select(TradeCommand).where(where_current_revision(TradeCommand.known_to))
            )
        ).all()
        orders = (
            await session.scalars(select(Order).where(where_current_revision(Order.known_to)))
        ).all()
        fills = (
            await session.scalars(
                select(VenueEvent).where(VenueEvent.event_type == "fill_observed")
            )
        ).all()
        executions = (await session.scalars(select(Execution))).all()
    assert len(commands) == len(orders) == len(fills) == len(executions) == count
    client_id = request.client_order_id
    (command,) = [row for row in commands if row.client_order_id == client_id]
    (order,) = [row for row in orders if row.client_order_id == client_id]
    (fill,) = [row for row in fills if row.client_order_id == client_id]
    (execution,) = [row for row in executions if row.order_public_id == order.public_id]
    assert command.signal_public_id == signal.public_id
    assert (
        command.wallet_public_id
        == order.wallet_public_id
        == fill.wallet_public_id
        == execution.wallet_public_id
        == stack.wallet_public_id
    )
    assert command.operator_public_id == execution.operator_public_id == stack.operator_public_id
    assert (
        command.shard_key
        == fill.shard_key
        == compute_shard_key(
            exchange="paper",
            mode="paper",
            instrument=request.instrument,
            wallet_public_id=stack.wallet_public_id,
            strategy_tag=_STRATEGY,
        )
    )
    assert command.mode == order.mode == fill.mode == "paper"
    assert command.reduce_only is order.reduce_only is request.reduce_only
    assert order.status == "closed"
    assert execution.status == "filled"
    assert fill.side == execution.side == request.side
    assert order.filled_size == fill.fill_size == execution.size == request.quantity
    assert fill.fill_price == execution.price == signal.price
    assert fill.fee_asset == execution.fee_asset == "USD"
    fee = request.quantity * execution.price * _FEE_RATES[request.instrument]
    assert fill.fee == execution.fee == pytest.approx(fee)


async def _trade(bus: _PaperBus, target: _Target, *, previous: float = 0.0) -> None:
    """Check the wire request and fill, then independently compare both accounting books."""
    stack = bus.stack
    count = 1 if previous == 0 else 2
    signal = await bus.publish(target.quantity, target.price, previous=previous)
    request = OrderRequestData.from_json(await bus.receive(bus.submitted))
    assert request.instrument == bus.instrument
    assert request.mode == request.exchange == "paper"
    assert request.wallet_public_id == stack.wallet_public_id
    assert request.strategy_tag == _STRATEGY
    assert request.side == ("buy" if target.quantity > previous else "sell")
    assert request.quantity == abs(target.quantity - previous)
    assert request.reduce_only is (target.quantity == 0)
    fill = ExecutionData.from_json(await bus.receive(bus.executed))
    assert fill.client_order_id == request.client_order_id
    assert fill.wallet_public_id == stack.wallet_public_id
    assert fill.side == request.side
    assert fill.status == "filled"
    assert fill.size == fill.last_size == request.quantity
    assert fill.last_price == target.price
    assert fill.fee_asset == "USD"
    assert fill.fee == pytest.approx(request.quantity * target.price * _FEE_RATES[bus.instrument])
    checkpoint = await _await_settlement(stack, target)
    (engine,) = stack.trader.engines.values()
    assert not engine.order_in_flight and engine.pending_client_order_id is None
    assert (
        engine.position_qty
        == engine.portfolio.positions[bus.instrument].quantity
        == target.quantity
    )
    assert checkpoint.wallet_public_id == stack.wallet_public_id
    assert checkpoint.shard_key == engine._shard_key
    assert (
        checkpoint.entry_price == engine.entry_price == (target.price if target.quantity else None)
    )
    assert checkpoint.cash == pytest.approx(target.cash)
    assert engine.portfolio.cash == pytest.approx(target.cash)
    assert checkpoint.realized_pnl == pytest.approx(target.realized)
    await _assert_ledger(stack, signal, request, count)
    stack.assert_running()


async def _store_flat_signal(bus: _PaperBus) -> None:
    """Store a signal without a position, as a strategy does with its first bar."""
    service = SignalReadService()
    assert service.repo is bus.stack.repository
    tracker = SequenceTracker()
    signal = StrategySignal(bus.instrument, "sell", 0.0, "no position", 5000.0)
    now = datetime.now(UTC)
    assert await service.store_signal(signal, "paper", tracker.session_id, 1, tracker, now)


_SHORT = _Target(-1.0, 5000.0, 14995.0, -5.0)
_LONG = _Target(1.0, 5000.0, 4995.0, -5.0)


class TestShortSellingE2E:
    """Exercise independent opens, exact closes and a crossing trade."""

    async def test_short_open_via_paper_executor(self, paper_bus: _PaperBus) -> None:
        """A sell opens a paper short and books one fee.

        Given: A funded paper wallet with no position.
        When: The coordinator receives a target of minus one unit.
        Then: A single sell fills and both projections show a one-unit short.
        """
        await _trade(paper_bus, _SHORT)

    async def test_long_open_emits_buy_order(self, paper_bus: _PaperBus) -> None:
        """A buy opens a paper long and books one fee.

        Given: A funded paper wallet with no position.
        When: The coordinator receives a target of one unit.
        Then: A single buy fills and cash falls by the notional plus the USD fee.
        """
        await _trade(paper_bus, _LONG)

    async def test_short_cover_via_paper_executor(self, paper_bus: _PaperBus) -> None:
        """Cover exactly the outstanding short.

        Given: One unit sold short at 5,000 USD.
        When: The target returns to zero at 4,900 USD.
        Then: One buy closes the short and both projections are flat after two fees.
        """
        await _trade(paper_bus, _SHORT)
        await _trade(paper_bus, _Target(0.0, 4900.0, 10090.1, 90.1), previous=-1.0)

    @pytest.mark.parametrize("paper_bus", ["BTC-USD-PERP"], indirect=True)
    @pytest.mark.parametrize("is_strategy_first", [True, False])
    async def test_perpetual_short_pays_the_futures_fee(
        self, paper_bus: _PaperBus, is_strategy_first: bool
    ) -> None:
        """A perpetual pays 5 basis points a side and gets its price source by itself.

        Given: A perpetual that only Kraken Futures lists, without a paper instrument.
            Either the strategy creates that one, by storing a signal that wants no
            position, or the trader does it with the first order.
        When: A strategy sells one unit at 5,000 USD and closes at 4,900 USD.
        Then: Both fills pay the futures fee, and the new paper instrument names
            Kraken Futures as its source, so that its position has a market value.
        """
        if is_strategy_first:
            await _store_flat_signal(paper_bus)
        await _trade(paper_bus, _Target(-1.0, 5000.0, 14997.5, -2.5))
        await _trade(paper_bus, _Target(0.0, 4900.0, 10095.05, 95.05), previous=-1.0)
        async with paper_bus.stack.repository.session() as session:
            sources = await session.scalars(
                select(Instrument.source_exchange)
                .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
                .where(Instrument.exchange == "paper", Symbol.native_symbol == "BTC-USD-PERP")
            )
            assert sources.all() == ["kraken_futures"]

    async def test_long_close_to_flat_via_sell(self, paper_bus: _PaperBus) -> None:
        """Sell exactly the outstanding long.

        Given: One unit bought at 5,000 USD.
        When: The target returns to zero at 5,100 USD.
        Then: One sell closes the long and both projections are flat after two fees.
        """
        await _trade(paper_bus, _LONG)
        await _trade(paper_bus, _Target(0.0, 5100.0, 10089.9, 89.9), previous=1.0)

    async def test_short_reversal_after_repeated_target(self, paper_bus: _PaperBus) -> None:
        """Repeating the settled target leaves the position unchanged before reversal.

        Given: A paper short of one unit.
        When: The same target repeats and the next signal requests a one-unit long.
        Then: A single two-unit buy reverses the position and the ledger contains two fills.
        """
        await _trade(paper_bus, _SHORT)
        trader = paper_bus.stack.trader
        processed = trader.last_signal_time.copy()
        await paper_bus.publish(_SHORT.quantity, _SHORT.price)
        async with asyncio.timeout(5):
            while trader.last_signal_time == processed:
                paper_bus.stack.assert_running()
                await asyncio.sleep(0.02)
        await _trade(paper_bus, _Target(1.0, 4900.0, 5185.2, 85.2), previous=-1.0)
