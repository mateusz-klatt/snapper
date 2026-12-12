"""Tests for TradingEngineService and EngineConfigModel."""

import asyncio
import contextlib
import dataclasses
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from loguru import logger

from snapper.application.engine import trader as trader_module
from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.service import InstrumentSpecMissingError
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _OrderDispatch
from snapper.application.engine.service import _StrategyOrderProvenance
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.models import PositionStateModel
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.cancel_target import CancelTargetUnresolvedError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.application.trade.trade_service import TradeService
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import OrderExchange
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import SignalData
from tests.application.engine.live_strategy_fixtures import WALLET
from tests.application.engine.live_strategy_fixtures import live_order_policy
from tests.application.engine.live_strategy_fixtures import stub_live_signal_policy
from tests.application.engine.live_strategy_fixtures import wire_live_order_backend


def _constructed_coordinator() -> TraderCoordinator:
    """Build real coordinator lifetime state with an inert repository boundary.

    Returns:
        Normally constructed coordinator with no database resource acquisition.
    """
    with patch("snapper.application.engine.trader.get_repository", return_value=MagicMock()):
        return TraderCoordinator()


class FakeSocket:
    """Fake socket that collects sent messages."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.sent: list[Any] = []
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Expose sequence tracker for provenance stamping."""
        return self._tracker

    async def send(self, stream_key: str, data: Any, *, flags: int = 0) -> None:
        """Collect sent data objects."""
        self.sent.append(data)


class StubRisk(RiskEvaluator):
    """Risk evaluator stub that records method calls."""

    def __init__(self, stop_pct_value: float = 0.05) -> None:
        """Initialize the instance."""
        super().__init__(RiskConfigModel())
        self.stop_pct_value = stop_pct_value
        self.can_open_calls: list[tuple[float, float]] = []
        self.cap_calls: list[tuple[float, float, float, float]] = []
        self.round_size_calls: list[tuple[float, float, float, float]] = []

    def stop_pct(self) -> float:
        """Return configured stop percentage."""
        return self.stop_pct_value

    def can_open_new_trade(self, equity: float, peak_equity: float) -> bool:
        """Record call and always return True."""
        self.can_open_calls.append((equity, peak_equity))
        return True

    def cap_size_by_leverage(
        self, current_notional: float, equity: float, price: float, desired_size: float
    ) -> float:
        """Record call and return desired size unchanged."""
        self.cap_calls.append((current_notional, equity, price, desired_size))
        return desired_size

    def round_size(
        self, desired_size: float, lot_size: float, price: float, tick_size: float
    ) -> float:
        """Record call and delegate to parent."""
        self.round_size_calls.append((desired_size, lot_size, price, tick_size))
        result = super().round_size(desired_size, lot_size, price, tick_size)
        return result


@pytest.mark.asyncio
async def test_engine_execute_desired_units_buy_flow() -> None:
    """Verify buy order execution updates position and sends order message.

    Given: An engine with initial cash and risk configuration,
    When: execute_desired_units is called with positive units,
    Then: Buy order is sent and position is opened at current price.
    """
    socket = FakeSocket()
    risk = StubRisk()
    cfg = EngineConfigModel(initial_cash=1_000.0, fee_bps=2.0)
    engine = TradingEngineService(
        "BTC-USD",
        cast(Any, socket),
        risk=risk,
        cfg=cfg,
        exchange="paper",
        instrument_specs={"BTC-USD": {"lot_size": 0.1, "tick_size": 0.01}},
    )
    engine.portfolio.cash = 1_000.0
    await engine.execute_desired_units(1.0, current_price=100.0)
    assert len(socket.sent) == 1
    order = socket.sent[0]
    assert order.side == "buy"
    assert order.instrument == "BTC-USD"
    assert order.strategy_id == "engine-buy"
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id is not None
    assert engine.position_qty == pytest.approx(0.0)
    assert engine.entry_price is None
    assert risk.can_open_calls


@pytest.mark.asyncio
async def test_engine_maybe_stop_triggers_sell() -> None:
    """Verify stop-loss triggers sell when price drops below threshold.

    Given: An engine with open long position,
    When: Price drops significantly from previous close,
    Then: Position is closed with stop-loss order.
    """
    socket = FakeSocket()
    risk = StubRisk(stop_pct_value=0.05)
    engine = TradingEngineService(
        "BTC-USD",
        cast(Any, socket),
        risk=risk,
        cfg=EngineConfigModel(initial_cash=5_000.0),
    )
    engine.position_qty = 1.0
    engine.entry_price = None
    engine.portfolio.positions["BTC-USD"] = PositionStateModel(quantity=1.0, average_price=110.0)
    triggered: bool = await engine._maybe_stop(last_close=100.0, prev_close=120.0)
    assert triggered is True
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id is not None
    assert engine.position_qty == pytest.approx(1.0)
    assert engine.entry_price is None
    assert len(socket.sent) == 1
    order = socket.sent[0]
    assert order.side == "sell"
    assert order.strategy_id == "engine-stop"


@pytest.mark.asyncio
async def test_engine_execute_desired_units_sell_flow() -> None:
    """Verify sell order execution closes position and clears entry price.

    Given: An engine with existing long position,
    When: execute_desired_units is called with negative units,
    Then: Sell order is sent and position is closed.
    """
    socket = FakeSocket()
    risk = StubRisk()
    engine = TradingEngineService(
        "BTC-USD",
        cast(Any, socket),
        risk=risk,
        cfg=EngineConfigModel(initial_cash=5_000.0),
        exchange="paper",
        instrument_specs={"BTC-USD": {"lot_size": 0.1, "tick_size": 0.01}},
    )
    engine.position_qty = 0.3
    engine.entry_price = 100.0
    engine.portfolio.positions["BTC-USD"] = PositionStateModel(quantity=0.3, average_price=100.0)
    await engine.execute_desired_units(-1.0, current_price=120.0)
    assert len(socket.sent) == 1
    order = socket.sent[0]
    assert order.side == "sell"
    assert order.instrument == "BTC-USD"
    assert order.strategy_id == "engine-sell"
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id is not None
    assert engine.position_qty == pytest.approx(0.3)
    assert engine.entry_price == pytest.approx(100.0)


def _replace_execution_publisher_with_async_stub(trader: TraderCoordinator) -> MagicMock:
    """Replace the trader msg_publisher with an async stub."""
    async_publisher = MagicMock()
    async_publisher.send = AsyncMock(return_value=None)
    async_publisher.tracker = SequenceTracker()
    async_publisher.session_id = async_publisher.tracker.session_id
    async_publisher.close = MagicMock()
    trader.msg_publisher = cast(Any, async_publisher)
    return async_publisher


class TestEngineApplyFillShortSelling:
    """Tests for TradingEngineService.apply_fill with short positions."""

    def _make_engine(self) -> TradingEngineService:
        """Create a minimal engine for apply_fill testing."""
        socket = FakeSocket()
        risk = StubRisk()
        return TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            risk=risk,
            cfg=EngineConfigModel(initial_cash=10_000.0),
            exchange="kraken",
            instrument_specs={},
        )

    def _make_fill(
        self,
        side: str,
        last_size: float,
        last_price: float,
        trade_id: str = "t1",
        fee: float = 0.0,
        fee_asset: str = "USD",
    ) -> ExecutionData:
        """Create an ExecutionData fill event."""
        return ExecutionData(
            public_id="pub-1",
            timestamp=datetime.now(UTC),
            session_id="sess-1",
            sequence_id=1,
            trade_id=trade_id,
            exchange_order_id="exch-1",
            client_order_id="cli-1",
            instrument="BTC-USD",
            exchange="kraken",
            side=side,
            size=last_size,
            price=last_price,
            last_size=last_size,
            last_price=last_price,
            fee=fee,
            fee_asset=fee_asset,
            status="filled",
            executed_at=datetime.now(UTC),
        )

    def test_base_fee_single_counts_quantity_and_cash(self) -> None:
        """A base-asset fee reduces booked quantity and never re-hits cash.

        Given: A 1.0 BTC BUY at 100 with a 0.01 BTC base fee,
        When: the live engine applies the fill,
        Then: quantity is the received 0.99 BTC and cash falls by the notional
            only, so equity counts the base fee exactly once.
        """
        engine = self._make_engine()
        fill = self._make_fill("buy", 1.0, 100.0, fee=0.01, fee_asset="BTC")
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(0.99)
        assert engine.portfolio.cash == pytest.approx(10_000.0 - 100.0)

    def test_sell_from_flat_opens_short(self) -> None:
        """Verify SELL from flat opens a short position.

        Given: Engine with position_qty=0,
        When: SELL fill applied,
        Then: position_qty goes negative, entry_price set.
        """
        engine = self._make_engine()
        fill = self._make_fill("sell", 0.5, 100.0)
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(-0.5)
        assert engine.entry_price == pytest.approx(100.0)

    def test_buy_covers_short_to_flat(self) -> None:
        """Verify BUY covering short brings position to flat.

        Given: Engine with position_qty=-0.5,
        When: BUY fill of 0.5,
        Then: position_qty=0, entry_price=None.
        """
        engine = self._make_engine()
        engine.position_qty = -0.5
        engine.entry_price = 100.0
        fill = self._make_fill("buy", 0.5, 90.0, trade_id="t2")
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(0.0)
        assert engine.entry_price is None

    def test_sell_adds_to_short_vwaps_entry(self) -> None:
        """Verify additional SELL increases short magnitude with VWAP entry_price.

        Given: Engine with position_qty=-0.5 at entry_price=100,
        When: SELL fill of 0.3 at 110,
        Then: position_qty=-0.8, entry_price = (0.5*100 + 0.3*110)/0.8 = 103.75.
        """
        engine = self._make_engine()
        engine.position_qty = -0.5
        engine.entry_price = 100.0
        fill = self._make_fill("sell", 0.3, 110.0, trade_id="t3")
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(-0.8)
        assert engine.entry_price == pytest.approx(103.75)

    def test_buy_flips_short_to_long(self) -> None:
        """Verify oversized BUY flips from short to long.

        Given: Engine with position_qty=-0.5,
        When: BUY fill of 0.8,
        Then: position_qty=+0.3, entry_price reset to fill price.
        """
        engine = self._make_engine()
        engine.position_qty = -0.5
        engine.entry_price = 100.0
        fill = self._make_fill("buy", 0.8, 90.0, trade_id="t4")
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(0.3)
        assert engine.entry_price == pytest.approx(90.0)

    def test_sell_flips_long_to_short(self) -> None:
        """Verify oversized SELL flips from long to short.

        Given: Engine with position_qty=+0.5,
        When: SELL fill of 0.8,
        Then: position_qty=-0.3, entry_price reset to fill price.
        """
        engine = self._make_engine()
        engine.position_qty = 0.5
        engine.entry_price = 100.0
        fill = self._make_fill("sell", 0.8, 110.0, trade_id="t5")
        engine.apply_fill(fill)
        assert engine.position_qty == pytest.approx(-0.3)
        assert engine.entry_price == pytest.approx(110.0)


class TestEngineConfigModelDefaults:
    """Tests for EngineConfigModel default values and leverage field."""

    def test_defaults(self) -> None:
        """Verify default values for EngineConfigModel.

        Given: Default EngineConfigModel,
        When: Inspecting fields,
        Then: initial_cash=10000, fee_bps=2.0, leverage=None.
        """
        cfg = EngineConfigModel()
        assert cfg.initial_cash == pytest.approx(10_000.0)
        assert cfg.fee_bps == pytest.approx(2.0)
        assert cfg.leverage is None

    def test_leverage_set(self) -> None:
        """Verify leverage can be configured.

        Given: EngineConfigModel with leverage=3,
        When: Inspecting leverage,
        Then: leverage=3.
        """
        cfg = EngineConfigModel(leverage=3)
        assert cfg.leverage == 3


class TestEngineExecuteDesiredUnits:
    """Tests for TradingEngineService execute_desired_units method."""

    @pytest.mark.asyncio
    async def test_execute_buy_signal_with_sufficient_cash(self) -> None:
        """Verify buy execution with sufficient cash sends correct order.

        Given: Engine with 10000 initial cash and risk limits,
        When: Buy signal for 0.1 units at 50000 price is processed,
        Then: Buy order is published with correct topic and quantity.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel(r_per_trade=0.02, max_leverage=1.0)),
            cfg=EngineConfigModel(initial_cash=10000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        desired_units = 0.1
        current_price = 50000.0
        await engine.execute_desired_units(desired_units, current_price)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.instrument == "BTC-USD"
        assert order.side == "buy"
        assert order.mode == "paper"
        assert order.quantity > 0
        assert order.quantity <= desired_units
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id is not None
        assert engine.portfolio.cash == pytest.approx(10000.0)
        assert engine.position_qty == pytest.approx(0.0)
        assert engine.entry_price is None

    @pytest.mark.asyncio
    async def test_execute_desired_units_zero_signal(self) -> None:
        """Verify zero signal closes existing position.

        Given: Engine with existing position of 0.1 units,
        When: execute_desired_units is called with 0.0 units,
        Then: Entire position is sold and entry price is cleared.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel()),
            cfg=EngineConfigModel(initial_cash=10000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        engine.position_qty = 0.1
        engine.entry_price = 48000.0
        engine.portfolio.update_fill("BTC-USD", "buy", 0.1, 48000.0, 9.6)
        desired_units = 0.0
        current_price = 52000.0
        await engine.execute_desired_units(desired_units, current_price)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.instrument == "BTC-USD"
        assert order.side == "sell"
        assert order.quantity == pytest.approx(0.1)
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id is not None
        assert engine.position_qty == pytest.approx(0.1)
        assert engine.entry_price == pytest.approx(48000.0)

    @pytest.mark.asyncio
    async def test_execute_buy_signal_respects_risk_limits(self) -> None:
        """Verify buy execution respects risk and leverage limits.

        Given: Engine with small initial cash (100) and risk limits,
        When: Large buy signal is processed,
        Then: Cash never goes negative and position is constrained.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel(r_per_trade=0.50, max_leverage=1.0)),
            cfg=EngineConfigModel(initial_cash=100.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        desired_units = 1.0
        current_price = 50000.0
        initial_cash = engine.portfolio.cash
        await engine.execute_desired_units(desired_units, current_price)
        assert engine.portfolio.cash == pytest.approx(initial_cash)
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id is not None

    @pytest.mark.asyncio
    async def test_execute_buy_signal_when_already_in_position(self) -> None:
        """Verify buy signal increases existing position.

        Given: Engine with existing position of 0.05 units,
        When: Buy signal for 0.1 units is processed,
        Then: Position quantity increases.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel()),
            cfg=EngineConfigModel(initial_cash=10000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        engine.position_qty = 0.05
        desired_units = 0.1
        current_price = 50000.0
        initial_qty = engine.position_qty
        await engine.execute_desired_units(desired_units, current_price)
        assert engine.position_qty >= initial_qty

    @pytest.mark.asyncio
    async def test_execute_sell_signal_when_already_flat(self) -> None:
        """Verify sell signal with no position sends no order.

        Given: Engine with zero position,
        When: Sell signal (0.0 units) is processed,
        Then: No order is sent and position remains zero.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel()),
            cfg=EngineConfigModel(initial_cash=10000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        assert engine.position_qty == pytest.approx(0.0)
        desired_units = 0.0
        current_price = 50000.0
        await engine.execute_desired_units(desired_units, current_price)
        assert not mock_socket.send.called
        assert engine.position_qty == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_execute_with_lot_size_rounding(self) -> None:
        """Verify order quantity is rounded to lot size.

        Given: Engine with lot_size=0.001 specification,
        When: Buy signal for 0.0123 units is processed,
        Then: Order quantity is rounded to valid lot size.
        """
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel(r_per_trade=0.02)),
            cfg=EngineConfigModel(initial_cash=10000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.001}},
            exchange="paper",
        )
        desired_units = 0.0123
        current_price = 50000.0
        await engine.execute_desired_units(desired_units, current_price)
        if mock_socket.send.called:
            order = mock_socket.send.call_args[0][1]
            lot_size = 0.001
            qty = order.quantity
            assert qty % lot_size == pytest.approx(0.0) or abs(qty % lot_size) < 1e-10


class TestExecuteDesiredUnitsShortSelling:
    """Tests for execute_desired_units short selling transitions."""

    def _make_engine(self) -> tuple[TradingEngineService, MagicMock]:
        """Create engine with mock socket for short selling tests."""
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        engine = TradingEngineService(
            instrument="BTC-USD",
            execution_socket=mock_socket,
            risk=RiskEvaluator(RiskConfigModel(r_per_trade=0.02, max_leverage=1.0)),
            cfg=EngineConfigModel(initial_cash=10_000.0, fee_bps=2.0),
            instrument_specs={"BTC-USD": {"tick_size": 0.01, "lot_size": 0.0001}},
            exchange="paper",
        )
        return engine, mock_socket

    @pytest.mark.asyncio
    async def test_open_short_from_flat(self) -> None:
        """Verify negative desired_units opens a short position.

        Given: Flat engine (position_qty=0),
        When: desired_units=-0.1,
        Then: SELL order sent.
        """
        engine, mock_socket = self._make_engine()
        await engine.execute_desired_units(-0.1, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "sell"
        assert order.quantity > 0
        assert engine.order_in_flight is True

    @pytest.mark.asyncio
    async def test_cover_short_to_flat(self) -> None:
        """Verify desired_units=0 closes a short position.

        Given: Engine with position_qty=-0.1,
        When: desired_units=0,
        Then: BUY order sent for 0.1.
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = -0.1
        engine.entry_price = 50_000.0
        engine.portfolio.update_fill("BTC-USD", "sell", 0.1, 50_000.0, 0.0)
        await engine.execute_desired_units(0.0, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "buy"
        assert order.quantity == pytest.approx(0.1)

    @pytest.mark.asyncio
    async def test_flip_long_to_short(self) -> None:
        """Verify desired_units < 0 when long sends SELL for full flip.

        Given: Engine with position_qty=+0.05,
        When: desired_units=-0.05,
        Then: SELL order for closing(0.05) + opening(<=0.05).
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = 0.05
        engine.entry_price = 50_000.0
        engine.portfolio.update_fill("BTC-USD", "buy", 0.05, 50_000.0, 0.0)
        await engine.execute_desired_units(-0.05, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "sell"
        assert order.quantity >= 0.05

    @pytest.mark.asyncio
    async def test_flip_short_to_long(self) -> None:
        """Verify desired_units > 0 when short sends BUY for full flip.

        Given: Engine with position_qty=-0.05,
        When: desired_units=+0.05,
        Then: BUY order for covering(0.05) + opening(<=0.05).
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = -0.05
        engine.entry_price = 50_000.0
        engine.portfolio.update_fill("BTC-USD", "sell", 0.05, 50_000.0, 0.0)
        await engine.execute_desired_units(0.05, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "buy"
        assert order.quantity >= 0.05

    @pytest.mark.asyncio
    async def test_short_drawdown_gate_blocks(self) -> None:
        """Verify drawdown gate blocks new short position.

        Given: Flat engine with drawdown exceeding limit,
        When: desired_units=-0.1,
        Then: No order sent.
        """
        engine, mock_socket = self._make_engine()
        engine.peak_equity = 20_000.0
        await engine.execute_desired_units(-0.1, current_price=50_000.0)
        assert not mock_socket.send.called

    @pytest.mark.asyncio
    async def test_close_short_no_drawdown_check(self) -> None:
        """Verify closing a short skips drawdown gate.

        Given: Short position with drawdown exceeding limit,
        When: desired_units=0 (close short),
        Then: BUY order sent (closing is always allowed).
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = -0.1
        engine.entry_price = 50_000.0
        engine.portfolio.update_fill("BTC-USD", "sell", 0.1, 50_000.0, 0.0)
        engine.peak_equity = 20_000.0
        await engine.execute_desired_units(0.0, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "buy"

    @pytest.mark.asyncio
    async def test_flip_long_to_short_drawdown_closes_only(self) -> None:
        """Verify flip under drawdown still closes the long but skips opening short.

        Given: Engine with position_qty=+0.05 and drawdown exceeding limit,
        When: desired_units=-0.05,
        Then: SELL order sent for closing portion (0.05) only, no short opened.
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = 0.05
        engine.entry_price = 50_000.0
        engine.portfolio.update_fill("BTC-USD", "buy", 0.05, 50_000.0, 0.0)
        engine.peak_equity = 20_000.0
        await engine.execute_desired_units(-0.05, current_price=50_000.0)
        assert mock_socket.send.called
        order = mock_socket.send.call_args[0][1]
        assert order.side == "sell"
        assert order.quantity == pytest.approx(0.05)

    @pytest.mark.asyncio
    async def test_already_at_target_no_order(self) -> None:
        """Verify no order when already at desired position.

        Given: Engine with position_qty=-0.1,
        When: desired_units=-0.1,
        Then: No order sent (delta is zero).
        """
        engine, mock_socket = self._make_engine()
        engine.position_qty = -0.1
        await engine.execute_desired_units(-0.1, current_price=50_000.0)
        assert not mock_socket.send.called


@pytest.mark.asyncio
class TestTraderSignalHandling:
    """Tests for TraderCoordinator signal handling."""

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    @patch("snapper.application.engine.trader.zmq.Context")
    async def test_on_signal_executes_buy_signal(
        self, mock_zmq_context: MagicMock, mock_get_settings: MagicMock, mock_get_repo: MagicMock
    ) -> None:
        """Verify buy signal triggers engine execution with correct parameters.

        Given: TraderCoordinator with mocked engine for BTC-USD,
        When: Buy signal with strength 0.8 and price 50000 is received,
        Then: Engine execute_desired_units is called with units=0.8 and price=50000.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_get_settings.return_value = mock_settings
        mock_repo = AsyncMock()
        mock_get_repo.return_value = mock_repo
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        mock_zmq_context.return_value.socket.return_value = mock_socket
        trader = TraderCoordinator(
            signal_topics=["signals."],
        )
        trader._setup_external_execution()
        _replace_execution_publisher_with_async_stub(trader)
        trader._setup_trading_components()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@paper-test_strategy-waaaaaaaaaaaa"] = mock_engine
        signal = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=50000.0,
            reason="Test buy signal",
            strategy_name="test_strategy",
            exchange="paper",
        )
        trader._current_topic = "signals.paper.BTC-USD.test_strategy"
        await trader._on_signal(signal)
        assert mock_engine.execute_desired_units.called
        call_args = mock_engine.execute_desired_units.call_args
        desired_units = call_args[0][0]
        price = call_args[0][1]
        assert desired_units == pytest.approx(0.8)
        assert price == pytest.approx(50000.0)
        await trader._on_signal(signal)
        assert mock_engine.execute_desired_units.called
        call_args = mock_engine.execute_desired_units.call_args
        desired_units = call_args[0][0]
        price = call_args[0][1]
        assert desired_units == pytest.approx(0.8)
        assert price == pytest.approx(50000.0)

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    @patch("snapper.application.engine.trader.zmq.Context")
    async def test_on_signal_executes_sell_signal(
        self, mock_zmq_context: MagicMock, mock_get_settings: MagicMock, mock_get_repo: MagicMock
    ) -> None:
        """Verify sell signal triggers engine execution with zero desired units.

        Given: TraderCoordinator with mocked engine for BTC-USD,
        When: Sell signal with strength 1.0 and price 52000 is received,
        Then: Engine execute_desired_units is called with units=0 and price=52000.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_get_settings.return_value = mock_settings
        mock_repo = AsyncMock()
        mock_get_repo.return_value = mock_repo
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        mock_zmq_context.return_value.socket.return_value = mock_socket
        trader = TraderCoordinator(
            signal_topics=["signals."],
        )
        trader._setup_external_execution()
        _replace_execution_publisher_with_async_stub(trader)
        trader._setup_trading_components()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@paper-test_strategy-waaaaaaaaaaaa"] = mock_engine
        signal = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            instrument="BTC-USD",
            side="sell",
            strength=1.0,
            price=52000.0,
            reason="Test sell signal",
            strategy_name="test_strategy",
            exchange="paper",
        )
        trader._current_topic = "signals.paper.BTC-USD.test_strategy"
        await trader._on_signal(signal)
        assert mock_engine.execute_desired_units.called
        call_args = mock_engine.execute_desired_units.call_args
        desired_units = call_args[0][0]
        price = call_args[0][1]
        assert desired_units == pytest.approx(-1.0)
        assert price == pytest.approx(52000.0)

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    @patch("snapper.application.engine.trader.zmq.Context")
    async def test_on_signal_ignores_invalid_signal(
        self, mock_zmq_context: MagicMock, mock_get_settings: MagicMock, mock_get_repo: MagicMock
    ) -> None:
        """Verify invalid signal without price is ignored.

        Given: TraderCoordinator with mocked engine for BTC-USD,
        When: Signal with price=None is received,
        Then: Engine execute_desired_units is not called.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_get_settings.return_value = mock_settings
        mock_repo = AsyncMock()
        mock_get_repo.return_value = mock_repo
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        mock_zmq_context.return_value.socket.return_value = mock_socket
        trader = TraderCoordinator(
            signal_topics=["signals."],
        )
        trader._setup_external_execution()
        _replace_execution_publisher_with_async_stub(trader)
        trader._setup_trading_components()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@paper-test_strategy"] = mock_engine
        invalid_signal = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            instrument="BTC-USD",
            side="buy",
            strength=0.5,
            price=None,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.paper.BTC-USD.test_strategy"
        await trader._on_signal(invalid_signal)
        assert not mock_engine.execute_desired_units.called

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    @patch("snapper.application.engine.trader.zmq.Context")
    async def test_on_signal_routes_wallet_tagged_signal_to_wallet_engine(
        self,
        mock_zmq_context: MagicMock,
        mock_get_settings: MagicMock,
        mock_get_repo: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A signal with a populated wallet routes to its own engine.

        Given: A live signal whose wallet_public_id is populated AND a
            pre-existing flat-key engine entry for the same instrument
            (representing the legacy single-wallet template path),
        When: ``_on_signal`` is invoked,
        Then: The flat-key engine is NOT touched, and the wallet
            filter routes the signal to a separate wallet-keyed engine
            (``BTC-USD@kraken-live-w{wallet_short}``). The
            fail-closed guard is gone — wallet identity is now
            first-class through the engine key.
        """
        stub_live_signal_policy(monkeypatch)
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_get_settings.return_value = mock_settings
        mock_get_repo.return_value = AsyncMock()
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        mock_zmq_context.return_value.socket.return_value = mock_socket
        trader = TraderCoordinator(signal_topics=["signals."])
        trader._setup_external_execution()
        _replace_execution_publisher_with_async_stub(trader)
        trader._setup_trading_components()
        legacy_engine = MagicMock()
        legacy_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@kraken-live"] = legacy_engine
        wallet_engine = MagicMock()
        wallet_engine.execute_desired_units = AsyncMock()
        wallet_engine.pending_client_order_id = None
        wallet_engine.wallet_public_id = WALLET
        wallet_engine._shard_key = "kraken.BTC-USD.live.waaaaaaaaaaaa"
        trader.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"] = wallet_engine
        wallet_signal = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            instrument="BTC-USD",
            side="buy",
            strength=0.5,
            price=50000.0,
            exchange="kraken",
            reason="wallet-routing",
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        )
        trader._current_topic = "signals.kraken.BTC-USD.live"
        await trader._on_signal(wallet_signal)
        assert not legacy_engine.execute_desired_units.called
        assert wallet_engine.execute_desired_units.called

    @patch("snapper.application.engine.trader.resolve_symbol_public_id", new_callable=AsyncMock)
    @patch("snapper.application.engine.trader.ValidatedPublisher")
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    @patch("snapper.application.engine.trader.zmq.Context")
    async def test_on_signal_creates_paper_engine_dynamically(
        self,
        mock_zmq_context: MagicMock,
        mock_get_settings: MagicMock,
        mock_get_repo: MagicMock,
        mock_validated_publisher: MagicMock,
        mock_resolve_spid: AsyncMock,
    ) -> None:
        """Verify paper engine is created dynamically for unknown instrument.

        Given: TraderCoordinator with no engine for ETH-USD,
        When: Signal for ETH-USD is received,
        Then: Paper engine is created dynamically and registered.
        """
        mock_resolve_spid.return_value = "fake-symbol-public-id"
        mock_publisher_instance = MagicMock()
        mock_publisher_instance.send_multipart = AsyncMock(return_value=None)
        mock_publisher_instance.close = MagicMock()
        mock_validated_publisher.return_value = mock_publisher_instance
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.risk_r_per_trade = 0.02
        mock_settings.risk_max_leverage = 1.0
        mock_settings.risk_max_drawdown = 0.1
        mock_get_settings.return_value = mock_settings
        mock_repo = AsyncMock()
        mock_get_repo.return_value = mock_repo
        mock_socket = MagicMock()
        mock_socket.send = AsyncMock()
        mock_socket.tracker = SequenceTracker()
        mock_socket.session_id = mock_socket.tracker.session_id
        mock_zmq_context.return_value.socket.return_value = mock_socket
        trader = TraderCoordinator(
            signal_topics=["signals."],
        )
        trader._setup_external_execution()
        trader._setup_trading_components()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@paper-test_strategy"] = mock_engine
        signal = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            instrument="ETH-USD",
            side="buy",
            strength=0.5,
            price=3000.0,
            reason="Test ETH signal",
            strategy_name="test_strategy",
            exchange="paper",
        )
        trader._current_topic = "signals.paper.ETH-USD.test_strategy"
        await trader._on_signal(signal)
        assert not mock_engine.execute_desired_units.called
        assert "ETH-USD@paper-test_strategy-waaaaaaaaaaaa" in trader.engines


class _SocketStub:
    """Test stub for MessagePublisher."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.sent: list[Any] = []
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Expose sequence tracker for provenance stamping."""
        return self._tracker

    async def send(self, stream_key: str, data: Any, *, flags: int = 0) -> None:
        """Collect sent data objects."""
        self.sent.append(data)


@dataclass
class _RiskStub:
    """Test stub for risk manager."""

    stop_value: float = 0.01
    allow_trade: bool = True
    round_size_override: float | None = None
    round_down_override: float | None = None

    def stop_pct(self) -> float:
        return self.stop_value

    def can_open_new_trade(self, _equity: float, _peak: float) -> bool:
        return self.allow_trade

    def cap_size_by_leverage(
        self,
        _current_notional: float,
        _equity: float,
        _price: float,
        desired_size: float,
    ) -> float:
        return desired_size

    def round_size(
        self,
        desired_size: float,
        _lot_size: float,
        _price: float,
        _tick_size: float,
    ) -> float:
        if self.round_size_override is not None:
            return self.round_size_override
        return desired_size

    def round_down_to_step(self, value: float, step: float) -> float:
        if self.round_down_override is not None:
            return self.round_down_override
        if step <= 0:
            return max(value, 0.0)
        units = int((value + 1e-12) // step)
        return max(units * step, 0.0)


def _make_engine(
    *,
    risk: _RiskStub | None = None,
    instrument_specs: dict[str, dict[str, float]] | None = None,
    instrument: str = "BTC-USD",
    exchange: OrderExchange = "paper",
) -> tuple[TradingEngineService, _SocketStub]:
    socket = _SocketStub()
    engine = TradingEngineService(
        instrument=instrument,
        execution_socket=cast(Any, socket),
        risk=cast(Any, risk),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        instrument_specs=instrument_specs,
        exchange=exchange,
    )
    return engine, socket


@pytest.mark.asyncio
async def test_maybe_stop_returns_false_when_flat() -> None:
    """Verify stop check returns False when position is flat.

    Given a TradingEngine with no open position,
    When _maybe_stop is called,
    Then it returns False as no stop action is needed.
    """
    engine, _ = _make_engine(risk=_RiskStub())
    assert await engine._maybe_stop(last_close=100.0) is False


@pytest.mark.asyncio
async def test_maybe_stop_uses_portfolio_avg_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify stop check uses portfolio average price as fallback.

    Given a TradingEngine with a position but no entry_price set,
    When _maybe_stop is called,
    Then it uses the portfolio's average price for threshold calculation.
    """
    risk = _RiskStub(stop_value=0.05)
    engine, _ = _make_engine(risk=risk)
    engine.position_qty = 1.0
    engine.entry_price = None
    engine.portfolio.positions[engine.instrument] = PositionStateModel(
        quantity=1.0, average_price=100.0
    )
    send_order = SimpleNamespace(called=False)

    async def _dummy_send(*_args: Any, **_kwargs: Any) -> None:
        send_order.called = True

    monkeypatch.setattr(engine, "_send_order", _dummy_send)
    assert await engine._maybe_stop(last_close=120.0, prev_close=118.0) is False
    assert send_order.called is False


@pytest.mark.asyncio
async def test_maybe_stop_triggers_using_entry_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify stop triggers sell when price drops below entry threshold.

    Given a TradingEngine with an open long position and entry price,
    When the price drops below the stop threshold,
    Then a stop order is sent and position is closed.
    """
    risk = _RiskStub(stop_value=0.02)
    engine, _ = _make_engine(risk=risk)
    engine.position_qty = 2.0
    engine.entry_price = 100.0
    captured: list[tuple[Any, ...]] = []

    async def _capture_send(*args: Any, **kwargs: Any) -> _OrderDispatch:
        captured.append((args, kwargs))
        return _OrderDispatch(
            client_order_id="test-client-order-id", command_public_id="test-client-order-id"
        )

    monkeypatch.setattr(engine, "_send_order", _capture_send)
    assert await engine._maybe_stop(last_close=90.0, prev_close=95.0) is True
    assert captured, "Stop order should be sent when threshold is breached"
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id == "test-client-order-id"
    assert engine.position_qty == pytest.approx(2.0)
    assert engine.entry_price == pytest.approx(100.0)


@pytest.mark.asyncio
async def test_maybe_stop_short_triggers_on_price_rise(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify stop triggers BUY when short position and price rises.

    Given: Short position at entry_price=100 with 2% stop,
    When: Price rises to 103 (>2% above entry),
    Then: BUY order sent with size=abs(position_qty).
    """
    risk = _RiskStub(stop_value=0.02)
    engine, _ = _make_engine(risk=risk)
    engine.position_qty = -2.0
    engine.entry_price = 100.0
    captured: list[tuple[Any, ...]] = []

    async def _capture_send(*args: Any, **kwargs: Any) -> _OrderDispatch:
        captured.append((args, kwargs))
        return _OrderDispatch(
            client_order_id="test-stop-short", command_public_id="test-stop-short"
        )

    monkeypatch.setattr(engine, "_send_order", _capture_send)
    assert await engine._maybe_stop(last_close=103.0) is True
    assert engine.order_in_flight is True
    call_kwargs = captured[0][1]
    assert call_kwargs["side"] == "buy"
    assert call_kwargs["size"] == pytest.approx(2.0)


@pytest.mark.asyncio
async def test_maybe_stop_short_no_trigger_on_price_fall(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify no stop when short position and price falls (favorable).

    Given: Short position at entry_price=100 with 2% stop,
    When: Price falls to 97,
    Then: No stop triggered.
    """
    risk = _RiskStub(stop_value=0.02)
    engine, _ = _make_engine(risk=risk)
    engine.position_qty = -2.0
    engine.entry_price = 100.0

    async def _noop_send(*_args: Any, **_kwargs: Any) -> str:
        raise AssertionError("Should not send order")

    monkeypatch.setattr(engine, "_send_order", _noop_send)
    assert await engine._maybe_stop(last_close=97.0) is False


@pytest.mark.asyncio
async def test_maybe_stop_short_uses_portfolio_avg_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify short stop uses portfolio avg_price when entry_price is None.

    Given: Short position with entry_price=None, portfolio avg_price=100,
    When: Price rises above stop threshold,
    Then: Stop triggers using portfolio avg_price as reference.
    """
    risk = _RiskStub(stop_value=0.05)
    engine, _ = _make_engine(risk=risk)
    engine.position_qty = -1.0
    engine.entry_price = None
    engine.portfolio.positions[engine.instrument] = PositionStateModel(
        quantity=-1.0, average_price=100.0
    )
    captured: list[tuple[Any, ...]] = []

    async def _capture_send(*args: Any, **kwargs: Any) -> _OrderDispatch:
        captured.append((args, kwargs))
        return _OrderDispatch(client_order_id="test-stop-avg", command_public_id="test-stop-avg")

    monkeypatch.setattr(engine, "_send_order", _capture_send)
    assert await engine._maybe_stop(last_close=106.0) is True
    assert captured[0][1]["side"] == "buy"


@pytest.mark.asyncio
async def test_execute_desired_units_respects_drawdown_guard() -> None:
    """Verify execution respects drawdown guard and skips disallowed trades.

    Given a TradingEngine with drawdown guard blocking trades,
    When execute_desired_units is called,
    Then no order is sent and position remains unchanged.
    """
    risk = _RiskStub(allow_trade=False)
    engine, socket = _make_engine(risk=risk)
    await engine.execute_desired_units(desired_units=2.0, current_price=50.0)
    assert engine.position_qty == pytest.approx(0.0)
    assert socket.sent == []


@pytest.mark.asyncio
async def test_execute_desired_units_skips_when_rounding_zero() -> None:
    """Verify execution skips when rounded order size is zero.

    Given a TradingEngine with lot size that rounds order to zero,
    When execute_desired_units is called,
    Then no order is sent and position remains unchanged.
    """
    risk = _RiskStub(round_size_override=0.0)
    engine, socket = _make_engine(risk=risk, instrument_specs={"BTC-USD": {"lot_size": 1.0}})
    await engine.execute_desired_units(desired_units=5.0, current_price=10.0)
    assert engine.position_qty == pytest.approx(0.0)
    assert socket.sent == []


@pytest.mark.asyncio
async def test_execute_desired_units_sell_branch_returns_on_zero_quantity() -> None:
    """Verify sell execution returns early when rounded quantity is zero.

    Given a TradingEngine with a small position,
    When selling with rounding that produces zero quantity,
    Then the position is preserved and no order is sent.
    """
    risk = _RiskStub(round_down_override=0.0)
    engine, socket = _make_engine(risk=risk, instrument_specs={"BTC-USD": {"lot_size": 1.0}})
    engine.position_qty = 0.4
    await engine.execute_desired_units(desired_units=0.0, current_price=25.0)
    assert engine.position_qty == pytest.approx(0.4)
    assert socket.sent == []


@pytest.mark.asyncio
async def test_execute_desired_units_sets_entry_price_when_opening_position() -> None:
    """Verify entry price is set when opening a new position.

    Given a TradingEngine with no position,
    When execute_desired_units opens a new position,
    Then the entry price is set to the current price.
    """
    risk = _RiskStub()
    engine, socket = _make_engine(
        risk=risk,
        instrument_specs={"BTC-USD": {"lot_size": 0.1, "tick_size": 0.01}},
    )
    await engine.execute_desired_units(desired_units=0.5, current_price=50.0)
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id is not None
    assert engine.entry_price is None
    assert engine.position_qty == pytest.approx(0.0)
    assert socket.sent, "Engine should publish order on successful entry"


@pytest.mark.asyncio
async def test_execute_desired_units_does_not_update_entry_when_position_still_short() -> None:
    """Verify entry price is unchanged when position remains short.

    Given a TradingEngine with an existing short position,
    When the position is reduced but remains short,
    Then the original entry price is preserved.
    """
    risk = _RiskStub(round_size_override=0.2)
    engine, socket = _make_engine(
        risk=risk,
        instrument_specs={"BTC-USD": {"lot_size": 0.1, "tick_size": 0.01}},
    )
    engine.position_qty = -0.3
    engine.entry_price = 80.0
    engine.portfolio.positions[engine.instrument] = PositionStateModel(
        quantity=-0.3, average_price=75.0
    )
    await engine.execute_desired_units(desired_units=0.2, current_price=40.0)
    assert engine.order_in_flight is True
    assert engine.pending_client_order_id is not None
    assert engine.position_qty == pytest.approx(-0.3)
    assert engine.entry_price == pytest.approx(80.0)
    assert socket.sent, "Engine should publish order even when reducing short exposure"


@pytest.mark.asyncio
async def test_send_order_converts_timestamp_to_datetime() -> None:
    """Verify timestamp is converted and included in order message.

    Given a TradingEngine sending an order,
    When _send_order is called with a Unix timestamp,
    Then the timestamp is converted and included in the order payload.
    """
    engine, socket = _make_engine()
    ts = 1_700_000_000.0
    await engine._send_order(
        side="buy",
        size=1.0,
        price=10.0,
        reason="unit-test",
        signaled_at=ts,
    )
    assert socket.sent
    order = socket.sent[0]
    assert order.signaled_at is not None


@pytest.mark.asyncio
async def test_send_order_writes_trade_command_to_db() -> None:
    """Verify _send_order writes a TradeCommand to DB when repository is configured.

    Given: a TradingEngine with a mocked repository and outbox,
    When: _send_order is called,
    Then: insert_trade_command is called and outbox is notified.
    """
    socket = _SocketStub()
    repo_mock = AsyncMock()
    repo_mock.insert_trade_command = AsyncMock(return_value=(1, "cmd-pub-1"))
    outbox_mock = MagicMock()
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
        repository=repo_mock,
        outbox=outbox_mock,
    )
    dispatch = await engine._send_order(side="buy", size=1.0, price=10.0, reason="unit-test")
    assert dispatch is not None
    assert len(dispatch.client_order_id) == 36
    assert dispatch.command_public_id == "cmd-pub-1"
    repo_mock.insert_trade_command.assert_called_once()
    ungrouped_row = repo_mock.insert_trade_command.call_args.args[0]
    assert ungrouped_row["correlation_id"] == dispatch.client_order_id
    call_row = repo_mock.insert_trade_command.call_args.args[0]
    assert call_row["command_type"] == "submit"
    assert call_row["side"] == "buy"
    assert call_row["status"] == "created"
    outbox_mock.notify.assert_called_once()
    assert not socket.sent


@pytest.mark.asyncio
async def test_send_order_grouped_stamps_group_correlation_id() -> None:
    """A grouped leg command carries the group id as its correlation_id.

    Given: a TradingEngine with a mocked repository,
    When: _send_order is called with ``grouped_correlation_id`` set,
    Then: the inserted TradeCommand's correlation_id is the group id (so the
        outbox arming gate holds the command until the group arms) rather
        than the order's own public id, and the returned command_public_id
        is the durable DB row id.
    """
    socket = _SocketStub()
    repo_mock = AsyncMock()
    repo_mock.insert_trade_command = AsyncMock(return_value=(1, "cmd-pub-g"))
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
        repository=repo_mock,
        outbox=MagicMock(),
    )
    dispatch = await engine._send_order(
        side="buy", size=1.0, price=10.0, reason="unit-test", grouped_correlation_id="grp-9"
    )
    assert dispatch is not None
    call_row = repo_mock.insert_trade_command.call_args.args[0]
    assert call_row["correlation_id"] == "grp-9"
    assert dispatch.command_public_id == "cmd-pub-g"
    assert dispatch.client_order_id != "grp-9"


@pytest.mark.asyncio
async def test_send_order_writes_trade_command_without_outbox() -> None:
    """Verify _send_order writes TradeCommand without outbox notification.

    Given: a TradingEngine with repository set but no outbox,
    When: _send_order is called,
    Then: insert_trade_command is called and no error occurs.
    """
    socket = _SocketStub()
    repo_mock = AsyncMock()
    repo_mock.insert_trade_command = AsyncMock(return_value=(1, "cmd-pub-2"))
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
        repository=repo_mock,
    )
    await engine._send_order(side="sell", size=0.5, price=20.0, reason="test")
    repo_mock.insert_trade_command.assert_called_once()
    assert socket.sent


@pytest.mark.asyncio
async def test_insert_strategy_trade_command_requires_repository() -> None:
    """The trade-command insert helper fails fast without a repository.

    Given: A TradingEngine whose repository has not been initialized,
    When: The strategy insert helper is called directly,
    Then: RuntimeError replaces the prior debug-only assertion.
    """
    engine, _socket = _make_engine()
    submission = TradeCommandSubmission(
        execution_exchange="paper",
        user_public_id=None,
        operator_public_id=None,
        wallet_public_id=None,
        instrument_public_id=None,
        command_type="submit",
        side="buy",
        order_type="market",
        quantity=Decimal("1.0"),
        price=None,
        source_surface="strategy",
        idempotency_key=None,
    )
    empty_insert_row = cast(TradeCommandInsertRow, {})
    with pytest.raises(RuntimeError, match="repository not initialized"):
        await engine._insert_strategy_trade_command(
            submission,
            empty_insert_row,
            ai_review_public_id=None,
            ai_review_dispatch_version=None,
        )


def _engine_with_caps_capture() -> tuple[TradingEngineService, list[Any]]:
    """Build a TradingEngineService that captures the submission passed to caps.

    Returns:
        Tuple of (engine, captured_submissions). Each ``_send_order``
        invocation appends the ``TradeCommandSubmission`` it built to
        the list so tests can assert on the submission's fields without
        relying on the row-builder side effect.
    """
    socket = _SocketStub()
    repo_mock = AsyncMock()
    repo_mock.insert_trade_command = AsyncMock(return_value=(1, "cmd-cap"))
    captured: list[Any] = []

    class _CapsCapture:
        def guard_service_principal(self, submission: Any) -> Any:
            captured.append(submission)
            return _GuardCM(submission)

        def guard_with_ai_review_attribution(
            self,
            submission: Any,
            *,
            ai_review_public_id: str,
            ai_review_dispatch_version: int | None,
        ) -> Any:
            del ai_review_dispatch_version
            captured.append(submission)
            return _GuardCM(
                dataclasses.replace(
                    submission,
                    user_public_id="user-from-review",
                    ai_review_public_id=ai_review_public_id,
                )
            )

    class _GuardCM:
        def __init__(self, submission: Any) -> None:
            self._guard = Guard(
                submission=submission,
                assigned_public_id="guard-pid",
                submitted_notional_usd=None,
            )

        async def __aenter__(self) -> Guard:
            return self._guard

        async def __aexit__(self, *_a: Any) -> None:
            return None

    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
        repository=repo_mock,
        caps_enforcer=cast(Any, _CapsCapture()),
    )
    return engine, captured


@pytest.mark.asyncio
async def test_send_order_non_ai_tolerates_missing_public_id() -> None:
    """Non-AI strategy emits tolerate absent public_id.

    Given: a TradingEngine whose ``instrument_specs`` lacks ``public_id``,
    When: ``_send_order`` is called WITHOUT ``ai_review_public_id``,
    Then: no error raised and the submission carries
        ``instrument_public_id=None`` plus ``quantity=Decimal(str(size))``.
        Behavior byte-identical for non-AI consumers.
    """
    engine, captured = _engine_with_caps_capture()
    engine.instrument_specs = {"BTC-USD": InstrumentSpec(tick_size=0.01, lot_size=0.0001)}
    await engine._send_order(side="sell", size=0.75, price=20.0, reason="test")
    assert len(captured) == 1
    submission = captured[0]
    assert submission.instrument_public_id is None
    assert submission.quantity == Decimal("0.75")
    assert submission.ai_review_public_id is None
    assert submission.ai_review_dispatch_version is None


@pytest.mark.asyncio
async def test_send_order_non_ai_populates_resolved_public_id() -> None:
    """Non-AI submission still benefits from spec lookup.

    Given: ``instrument_specs[symbol]['public_id']`` populated,
    When: ``_send_order`` is called WITHOUT AI attribution,
    Then: submission carries the resolved ``instrument_public_id`` so the
        AI-attribution path can later evaluate quantity / notional caps,
        even though the gate selection still routes through
        ``guard_service_principal``.
    """
    engine, captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-uuid-1", tick_size=0.01, lot_size=0.0001),
    }
    await engine._send_order(side="buy", size=2.0, price=10.0, reason="test")
    submission = captured[0]
    assert submission.instrument_public_id == "inst-uuid-1"
    assert submission.quantity == Decimal("2.0")


@pytest.mark.asyncio
async def test_send_order_ai_attributed_fail_closed_on_missing_public_id() -> None:
    """AI emits FAIL-CLOSED when public_id absent.

    Given: ``instrument_specs`` lacks ``public_id``,
    When: ``_send_order`` is called WITH ``ai_review_public_id``,
    Then: ``InstrumentSpecMissingError`` is raised BEFORE the caps guard
        invocation so the failure is loud + operator-actionable. The
        captured submissions list stays empty.
    """
    engine, captured = _engine_with_caps_capture()
    engine.instrument_specs = {"BTC-USD": InstrumentSpec(tick_size=0.01, lot_size=0.0001)}
    with pytest.raises(InstrumentSpecMissingError):
        await engine._send_order(
            side="buy",
            size=1.0,
            price=10.0,
            reason="test",
            ai_review_public_id="rev-uuid",
            ai_review_dispatch_version=1,
        )
    assert captured == []


@pytest.mark.asyncio
async def test_send_order_ai_attributed_paper_identity_passes_gate() -> None:
    """AI emits clear the gate on a default-sized paper identity.

    Regression for the first live consult-approved paper order
    (2026-07-10): the spec loader now keeps the resolved ``public_id``
    even when the instrument has no sizing spec row (the paper-venue
    reality). Pins the current semantics ahead of the planned
    canonical source-to-paper identity mapping for cap keys.

    Given: ``instrument_specs`` carrying a resolved ``public_id`` with
        default tick/lot sizing (no spec row),
    When: ``_send_order`` is called WITH ``ai_review_public_id``,
    Then: The fail-closed attribution gate passes and the caps guard
        receives the submission with the PAPER-venue instrument
        identity, the AI citation, and the exact quantity.
    """
    engine, captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="paper-inst-uuid", tick_size=0.01, lot_size=0.0001),
    }
    await engine._send_order(
        side="buy",
        size=0.01,
        price=64352.3,
        reason="heartbeat approved",
        ai_review_public_id="rev-uuid",
        ai_review_dispatch_version=0,
    )
    assert len(captured) == 1
    submission = captured[0]
    assert submission.instrument_public_id == "paper-inst-uuid"
    assert submission.ai_review_public_id == "rev-uuid"
    assert submission.quantity == Decimal("0.01")


@pytest.mark.asyncio
async def test_send_order_ai_attributed_fail_closed_without_repository() -> None:
    """AI fail-closed applies on the no-repo path too.

    Given: a TradingEngine with NO repository wired (test/CLI fallback
        path that publishes without writing a TradeCommand row),
    When: ``_send_order`` is called WITH ``ai_review_public_id``,
    Then: ``InstrumentSpecMissingError`` is raised regardless of the
        repository-or-not branch.
    """
    socket = _SocketStub()
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, socket),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
    )
    engine.instrument_specs = {"BTC-USD": InstrumentSpec(tick_size=0.01, lot_size=0.0001)}
    with pytest.raises(InstrumentSpecMissingError):
        await engine._send_order(
            side="buy",
            size=1.0,
            price=10.0,
            reason="test",
            ai_review_public_id="rev-uuid-no-repo",
            ai_review_dispatch_version=1,
        )
    assert socket.sent == []


@pytest.mark.asyncio
async def test_send_order_ai_attributed_routes_through_attribution_guard() -> None:
    """AI emit threads attribution onto the submission.

    Given: ``instrument_specs`` carries ``public_id`` and the engine has a
        caps enforcer that records the guard method invoked,
    When: ``_send_order`` is called WITH AI attribution,
    Then: the submission carries the resolved ``instrument_public_id``,
        the AI tuple ``(ai_review_public_id, ai_review_dispatch_version)``,
        and ``quantity == Decimal(str(size))``. (Chunk 3 wires the
        actual ``guard_with_ai_review_attribution`` selection into
        ``_send_order``; this chunk only proves the submission is
        constructed correctly so the next chunk's guard swap is
        mechanical.)
    """
    engine, captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-uuid-2", tick_size=0.01, lot_size=0.0001),
    }
    await engine._send_order(
        side="buy",
        size=1.5,
        price=10.0,
        reason="test",
        ai_review_public_id="rev-uuid-2",
        ai_review_dispatch_version=3,
    )
    submission = captured[0]
    assert submission.instrument_public_id == "inst-uuid-2"
    assert submission.quantity == Decimal("1.5")
    assert submission.ai_review_public_id == "rev-uuid-2"
    assert submission.ai_review_dispatch_version == 3


@pytest.mark.asyncio
async def test_send_order_paper_durable_row_carries_reference_price() -> None:
    """Paper durable row carries the reference price; caps submission stays priceless.

    Given: a paper TradingEngine (exchange='paper') wired with a
        repository and a caps enforcer that captures the built
        submission,
    When: ``_send_order`` runs on the durable path,
    Then: the inserted TradeCommand row's ``price`` equals the passed
        reference price (the paper simulator fills at ``order.price``)
        while the captured ``TradeCommandSubmission`` keeps ``price=None``
        so the 24h notional caps do not double-count the paper reference.
    """
    engine, captured = _engine_with_caps_capture()
    await engine._send_order(side="buy", size=1.0, price=42.5, reason="test")
    insert_row = cast(AsyncMock, engine._repository).insert_trade_command.call_args.args[0]
    assert insert_row["price"] == 42.5
    assert captured[0].price is None


@pytest.mark.asyncio
async def test_send_order_paper_direct_publishes_reference_price() -> None:
    """Paper direct path publishes the reference price on the OrderRequestData.

    Given: a paper TradingEngine with neither repository nor outbox, so
        ``_send_order`` takes the direct-publish path,
    When: ``_send_order`` runs,
    Then: the published ``OrderRequestData.price`` equals the passed
        reference price so the paper simulator fills at that reference
        instead of the historic 0.0.
    """
    engine, socket = _make_engine()
    await engine._send_order(side="buy", size=1.0, price=33.0, reason="test")
    assert socket.sent
    published = socket.sent[0]
    assert published.price == 33.0


@pytest.mark.asyncio
async def test_send_order_live_strips_reference_price() -> None:
    """A live market command never carries the signal's reference price.

    Given: a live trading engine with venue sizing evidence and a durable backend,
    When: an admitted market order is sent,
    Then: the command row has no price and the engine wakes the outbox.
    """
    socket = _SocketStub()
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=socket,
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    repo = wire_live_order_backend(engine)
    await engine._send_order(
        side="buy", size=1.0, price=55.0, reason="test", policy=live_order_policy()
    )
    assert repo.insert_trade_command.call_args.args[0]["price"] is None
    assert engine._outbox is not None
    engine._outbox.notify.assert_called_once()
    assert not socket.sent


@pytest.mark.asyncio
async def test_sync_fill_to_trade_service() -> None:
    """Live and replay projections book the same base-fee-adjusted quantity.

    Given: A live engine and replay projection consuming the same base-fee BUY,
    When: the engine applies it and the coordinator shadows it to TradeService,
    Then: both positions equal the venue-received quantity.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.repository = MagicMock()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)

    engine, _ = _make_engine(instrument="EUR-PLN", exchange="walutomat")
    fill = ExecutionData(
        type="execution",
        public_id="fill-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        exchange="walutomat",
        instrument="EUR-PLN",
        side="buy",
        size=20.04,
        price=4.3836,
        last_size=20.04,
        last_price=4.3836,
        fee=0.04,
        fee_asset="EUR",
        status="filled",
        client_order_id="cid-1",
        exchange_order_id="ex-1",
        trade_id="t-1",
        executed_at=datetime.now(UTC),
    )
    assert engine.apply_fill(fill) is True
    await coord._sync_fill_to_trade_service(fill, engine, coord._live_fill_event(fill, engine))
    pos = coord.trade_service.get_position(engine._shard_key)
    assert engine.position_qty == pytest.approx(20.0)
    assert engine.portfolio.position_qty("EUR-PLN") == pytest.approx(20.0)
    assert pos.position_qty == pytest.approx(engine.position_qty)


def test_engine_futures_base_fee_keeps_contract_quantity() -> None:
    """The live engine does not deduct a collateral fee from contract count.

    Given: A five-contract ETH perpetual BUY with a 0.001 ETH fee,
    When: the Kraken Futures engine applies the execution,
    Then: both engine and tracker book five contracts.
    """
    engine, _ = _make_engine(instrument="ETH-USD-PERP", exchange="kraken_futures")
    engine.instrument_specs["ETH-USD-PERP"] = {
        "quantity_unit": "contract_count",
        "contract_payoff_model": "linear",
        "contract_size": Decimal("0.001"),
    }
    fill = ExecutionData(
        type="execution",
        public_id="fill-futures-base-fee",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        exchange="kraken_futures",
        instrument="ETH-USD-PERP",
        side="buy",
        size=5.0,
        price=3000.0,
        last_size=5.0,
        last_price=3000.0,
        fee=0.001,
        fee_asset="ETH",
        status="filled",
        client_order_id="cid-futures-base-fee",
        exchange_order_id="ex-futures-base-fee",
        trade_id="trade-futures-base-fee",
        executed_at=datetime.now(UTC),
    )
    assert engine.apply_fill(fill) is True
    assert engine.position_qty == pytest.approx(5.0)
    assert engine.portfolio.position_qty("ETH-USD-PERP") == pytest.approx(5.0)


def test_setup_trade_services_without_sqlalchemy_repo_skips_outbox() -> None:
    """Outbox is skipped when the repository isn't SQL-backed.

    Given:
        A TraderCoordinator wired with a plain ``MagicMock`` repository
        (not a ``SQLAlchemyRepository``) — the test-only path.

    When:
        ``_setup_trade_services`` runs,

    Then:
        ``outbox`` stays ``None`` — there is no SQL engine to feed the
        dispatcher, so the test-only in-process ZMQ fallback inside
        ``TradingEngineService._send_order`` takes over.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.outbox = None
    coord.repository = MagicMock()
    coord.settings = MagicMock()
    coord._setup_trade_services()
    assert coord.outbox is None


def test_setup_trade_services_creates_outbox_for_sql_repo() -> None:
    """Coordinator always wires the outbox dispatcher when a SQL repo is present.

    Given:
        A TraderCoordinator with a ``SQLAlchemyRepository`` (the
        production configuration),

    When:
        ``_setup_trade_services`` runs,

    Then:
        An ``OutboxDispatcher`` is created with the coordinator's
        publish function — the durable-only dispatch path.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.outbox = None
    coord.repository = MagicMock(spec=SQLAlchemyRepository)
    coord.settings = MagicMock()
    coord._ownership = None
    coord._setup_trade_services()
    assert coord.outbox is not None


@pytest.mark.asyncio
async def test_outbox_publish_sends_to_zmq() -> None:
    """Outbox publish converts TradeCommandRow to OrderRequestData and sends.

    Given: a TraderCoordinator with a mocked msg_publisher,
    When: _outbox_publish is called with a command dict,
    Then: msg_publisher.send is called with OrderRequestData.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._ensure_command_engine = AsyncMock()
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-1",
        "client_order_id": "cid-1",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": "create",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-buy",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 1,
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_called_once()
    sent_order = coord.msg_publisher.send.call_args.args[1]
    assert isinstance(sent_order, OrderRequestData)
    assert coord._order_shard_keys == {"cid-1": "kraken.BTC-USD.live"}


@pytest.mark.asyncio
@pytest.mark.parametrize("command_type", ["create", "submit", "replace"])
async def test_recovery_certification_contradiction_emits_no_order(command_type: str) -> None:
    """A certification contradiction refuses the outermost order publish.

    Given: recovery marked the coordinator globally uncertified,
    When: the durable outbox attempts to publish a manual command,
    Then: publication raises loudly before the ZMQ publisher is called.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._recovery_certification_failed = True
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-uncertified",
        "client_order_id": "cid-uncertified",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": command_type,
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "session",
        "sequence_id": 1,
        "exchange_order_id": "exchange-order",
    }
    messages: list[str] = []
    sink_id = logger.add(lambda message: messages.append(str(message)), level="ERROR")
    try:
        with pytest.raises(RuntimeError, match="recovery certification failed"):
            await coord._outbox_publish(cmd)
    finally:
        logger.remove(sink_id)
    coord.msg_publisher.send.assert_not_awaited()
    assert any(
        "recovery certification failed" in message
        and "global order execution remains halted" in message
        for message in messages
    )


@pytest.mark.asyncio
async def test_uncertified_recovery_still_publishes_cancel() -> None:
    """An uncertified position does not block a durable risk-reducing cancel.

    A cancel resolves its venue order id from the durable command record, never
    from the position projections that failed certification, so it cannot be
    misdirected by the contradiction. It only removes resting exposure, and it
    is the repair surface the failure policy requires to stay alive.

    Given: A coordinator whose recovery certification failed,
    When: A durable cancel command reaches outbox publication,
    Then: The cancel is published with its exchange order id intact.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._recovery_certification_failed = True
    cmd: dict[str, Any] = {
        "public_id": "cmd-cancel-uncertified",
        "client_order_id": "cid-cancel-uncertified",
        "command_type": "cancel",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "limit",
        "quantity": 0.5,
        "price": 50000.0,
        "leverage": None,
        "reduce_only": False,
        "session_id": "session",
        "sequence_id": 1,
        "exchange_order_id": "exchange-order",
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_awaited_once()
    sent_message = coord.msg_publisher.send.await_args.args[1]
    assert isinstance(sent_message, OrderCancelData)
    assert sent_message.exchange_order_id == "exchange-order"


@pytest.mark.asyncio
async def test_uncertified_strategy_signal_stops_before_engine_routing() -> None:
    """The strategy fast path rejects uncertified state before engine work.

    Refusing here rather than only at publication keeps the engine from routing,
    sizing or reserving against a position the system cannot prove.

    Given: A coordinator whose recovery certification failed,
    When: A strategy signal arrives at the signal handler,
    Then: Routing context is never built and no order work begins.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord._recovery_certification_failed = True
    coord._build_signal_routing_context = MagicMock(return_value=None)
    signal = SignalData(
        session_id="session",
        sequence_id=1,
        public_id="signal-uncertified",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime(2024, 1, 1, tzinfo=UTC),
        strategy_name="heartbeat_consult_btc_1h",
        instrument="BTC-USD",
        side="buy",
        strength=0.5,
        price=50000.0,
        exchange="kraken",
        reason="test",
    )
    await coord._on_signal(signal)
    coord._build_signal_routing_context.assert_not_called()


@pytest.mark.asyncio
async def test_outbox_publish_submit_registers_order_shard_key() -> None:
    """Outbox publish registers submit CID to shard-key mapping.

    Given: a TraderCoordinator with a mocked msg_publisher and a
        ``command_type='submit'`` TradeCommandRow,
    When: ``_outbox_publish`` successfully sends the order request,
    Then: ``_order_shard_keys`` maps the client order id to the
        persisted shard key so N>=2 venue events can pass the CID
        ownership filter.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._ensure_command_engine = AsyncMock()
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-submit",
        "client_order_id": "cid-submit",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": "submit",
        "shard_key": "kraken.BTC-USD.live.w123456789abc",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 4,
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_called_once()
    assert coord._order_shard_keys == {"cid-submit": "kraken.BTC-USD.live.w123456789abc"}


@pytest.mark.asyncio
async def test_outbox_publish_replace_does_not_register_order_shard_key() -> None:
    """Outbox publish leaves CID mapping unchanged for replace rows.

    Given: a non-cancel command that is not a create/submit manual order,
    When: ``_outbox_publish`` publishes the current compatibility frame,
    Then: ``_order_shard_keys`` is not populated for that client order id.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-replace",
        "client_order_id": "cid-replace",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": "replace",
        "shard_key": "kraken.BTC-USD.live.w123456789abc",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "limit",
        "quantity": 0.5,
        "price": 50000.0,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 5,
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_called_once()
    assert coord._order_shard_keys == {}


@pytest.mark.asyncio
async def test_outbox_publish_cancel_sends_order_cancel_data() -> None:
    """Outbox publish for command_type='cancel' sends OrderCancelData.

    Given: a TraderCoordinator with a mocked msg_publisher and a
        TradeCommandRow whose ``command_type`` is ``cancel``,
    When: ``_outbox_publish`` is invoked,
    Then: the publisher receives an ``OrderCancelData`` frame routed to
        the ``.cancel`` topic, so the executor can forward the cancel to
        the venue adapter.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-cancel",
        "client_order_id": "cid-cancel",
        "command_type": "cancel",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 3,
        "exchange_order_id": "ex-1",
        "wallet_public_id": "wallet-1",
        "operator_public_id": None,
        "user_public_id": None,
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_called_once()
    sent_topic = coord.msg_publisher.send.call_args[0][0]
    sent_msg = coord.msg_publisher.send.call_args[0][1]
    assert sent_topic.endswith(".cancel")
    assert isinstance(sent_msg, OrderCancelData)
    assert sent_msg.client_order_id == "cid-cancel"
    assert sent_msg.exchange_order_id == "ex-1"
    assert sent_msg.command_public_id == "cmd-cancel"
    assert coord._order_shard_keys == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("id_source", ["order", "command", "event"])
async def test_outbox_publish_cancel_rehydrates_missing_exchange_order_id(id_source: str) -> None:
    """Cancel dispatch refreshes an empty venue id from durable target evidence.

    Given: a cancel command and an id on the Order, create command, or ack event,
    When: ``_outbox_publish`` is invoked,
    Then: the resulting ``OrderCancelData`` carries the hydrated venue id.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    mock_repo = MagicMock()
    mock_repo.get_exchange_order_id_for_client_order_id = AsyncMock(
        return_value="ex-late" if id_source == "order" else None
    )
    mock_repo.get_active_create_command_by_client_order_id = AsyncMock(
        return_value={"exchange_order_id": "ex-late"} if id_source == "command" else None
    )
    mock_repo.get_order_lifecycle_events = AsyncMock(
        return_value=(
            [{"event_type": "order_accepted", "exchange_order_id": "ex-late"}]
            if id_source == "event"
            else []
        )
    )
    coord.repository = mock_repo
    cmd: dict[str, Any] = {
        "public_id": "cmd-cancel",
        "client_order_id": "cid-cancel",
        "command_type": "cancel",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 3,
        "exchange_order_id": None,
        "wallet_public_id": "wallet-1",
        "operator_public_id": None,
        "user_public_id": None,
    }
    await coord._outbox_publish(cmd)
    mock_repo.get_exchange_order_id_for_client_order_id.assert_awaited_once()
    sent = coord.msg_publisher.send.call_args[0][1]
    assert sent.exchange_order_id == "ex-late"


@pytest.mark.asyncio
async def test_outbox_publish_cancel_repo_returns_none_holds_created() -> None:
    """Cancel dispatch holds an unresolved target instead of publishing blank.

    Given: a cancel with no venue id in any durable identity source,
    When: ``_outbox_publish`` is invoked,
    Then: it raises the dedicated hold exception and sends no frame.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    mock_repo = MagicMock()
    mock_repo.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=None)
    mock_repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
    mock_repo.get_order_lifecycle_events = AsyncMock(return_value=[])
    coord.repository = mock_repo
    cmd: dict[str, Any] = {
        "public_id": "cmd-cancel",
        "client_order_id": "cid-cancel",
        "command_type": "cancel",
        "shard_key": "paper.BTC-USD.live",
        "exchange": "paper",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "manual",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 3,
        "exchange_order_id": "",
        "wallet_public_id": "wallet-1",
        "operator_public_id": None,
        "user_public_id": None,
    }
    with pytest.raises(CancelTargetUnresolvedError):
        await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_outbox_publish_propagates_leverage_and_reduce_only() -> None:
    """Outbox publish forwards leverage and reduce_only into OrderRequestData.

    Given: a TraderCoordinator with a mocked msg_publisher and a TradeCommandRow
        containing leverage=3 and reduce_only=True (the durable outbox path),
    When: _outbox_publish is called,
    Then: The published OrderRequestData carries the same leverage/reduce_only,
        so the executor (and downstream OrderData WS event + Order DB row)
        observes the request-time margin metadata instead of defaults.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._ensure_command_engine = AsyncMock()
    coord._order_shard_keys = {}
    cmd: dict[str, Any] = {
        "public_id": "cmd-lev",
        "client_order_id": "cid-lev",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": "create",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-sell",
        "side": "sell",
        "order_type": "limit",
        "quantity": 0.5,
        "price": 50000.0,
        "leverage": 3,
        "reduce_only": True,
        "session_id": "s1",
        "sequence_id": 2,
    }
    await coord._outbox_publish(cmd)
    coord.msg_publisher.send.assert_called_once()
    sent_order = coord.msg_publisher.send.call_args[0][1]
    assert sent_order.leverage == 3
    assert sent_order.reduce_only is True


@pytest.mark.asyncio
async def test_stop_stops_outbox() -> None:
    """Coordinator stop calls outbox stop when outbox is set.

    Given: a TraderCoordinator with a mocked outbox and no ZMQ sockets,
    When: stop is called,
    Then: outbox stop is called.
    """
    coord = _constructed_coordinator()
    coord.signal_subscriber = None
    coord.zmq_context = None
    coord.execution_publisher = None
    coord.execution_context = None
    coord.guard_scanner = None
    mock_outbox = MagicMock()
    coord.outbox = mock_outbox
    await coord.stop()
    mock_outbox.stop.assert_called_once()


@pytest.mark.asyncio
async def test_stop_stops_guard_scanner() -> None:
    """Coordinator stop calls the guard scanner stop when one is set.

    Given: a TraderCoordinator with a mocked guard scanner and no outbox,
    When: stop is called,
    Then: the guard scanner stop is called so the scan loop exits.
    """
    coord = _constructed_coordinator()
    coord.signal_subscriber = None
    coord.zmq_context = None
    coord.execution_publisher = None
    coord.execution_context = None
    coord.outbox = None
    mock_scanner = MagicMock()
    coord.guard_scanner = mock_scanner
    await coord.stop()
    mock_scanner.stop.assert_called_once()


@pytest.mark.asyncio
async def test_run_trading_loop_includes_outbox_task() -> None:
    """Trading loop creates an outbox task when outbox is set.

    Given: a TraderCoordinator with a mocked outbox,
    When: the trading loop is started and immediately cancelled,
    Then: outbox run was invoked as a task.
    """
    coord = _constructed_coordinator()
    mock_outbox = MagicMock()
    mock_outbox.run = AsyncMock()
    coord.outbox = mock_outbox
    coord.settings = MagicMock()
    coord.repository = MagicMock()
    mock_sub = AsyncMock()
    mock_sub.recv_multipart = AsyncMock(side_effect=asyncio.CancelledError)
    coord.signal_subscriber = mock_sub
    with pytest.raises(asyncio.CancelledError):
        await coord._run_trading_loop()
    mock_outbox.run.assert_called_once()


@pytest.mark.asyncio
async def test_create_guard_scanner_task_with_sql_repo_and_ownership() -> None:
    """The guard scanner task is created with a SQL repo and shard ownership.

    Given: a coordinator with a SQLAlchemyRepository and shard ownership,
    When: _create_guard_scanner_task is called,
    Then: a running scan task is returned and self.guard_scanner is set.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.guard_scanner = None
    coord.repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    coord._ownership = ShardOwnership(instance_id=0, instance_count=1)
    coord.trade_service = TradeService()
    coord.outbox = None
    task = coord._create_guard_scanner_task()
    assert task is not None
    assert coord.guard_scanner is not None
    coord.guard_scanner.stop()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    await coord.repository.engine.dispose()


@pytest.mark.asyncio
async def test_live_halt_sweeper_task_needs_a_sql_repository() -> None:
    """The trader repeats the halt sweep only where the latch is stored.

    Given: A coordinator with and without a SQL repository.
    When: The live halt sweeper task is created.
    Then: Only the SQL repository gets a running sweeper.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.repository = MagicMock()
    assert coord._create_live_halt_sweeper_task() is None
    coord.repository = MagicMock(spec=SQLAlchemyRepository)
    task = coord._create_live_halt_sweeper_task()
    assert task is not None
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_create_guard_scanner_task_none_without_sql_repo() -> None:
    """No guard scanner task is created without a SQL repository.

    Given: a coordinator whose repository is not SQL-backed,
    When: _create_guard_scanner_task is called,
    Then: it returns None and no scanner is set.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.guard_scanner = None
    coord.repository = MagicMock()
    coord._ownership = ShardOwnership(instance_id=0, instance_count=1)
    assert coord._create_guard_scanner_task() is None
    assert coord.guard_scanner is None


@pytest.mark.asyncio
async def test_create_guard_scanner_task_none_without_ownership() -> None:
    """No guard scanner task is created without shard ownership.

    Given: a coordinator with a SQL repository but no shard ownership,
    When: _create_guard_scanner_task is called,
    Then: it returns None and no scanner is set.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.guard_scanner = None
    coord.repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    coord._ownership = None
    assert coord._create_guard_scanner_task() is None
    assert coord.guard_scanner is None
    await coord.repository.engine.dispose()


@pytest.mark.asyncio
async def test_run_trading_loop_includes_guard_scanner_task() -> None:
    """The trading loop appends a guard scanner task with a SQL repo + ownership.

    Given: a coordinator with a SQLAlchemyRepository and shard ownership,
    When: the trading loop is started and immediately cancelled,
    Then: a guard scanner was created and appended (self.guard_scanner is set).
    """
    coord = _constructed_coordinator()
    coord.outbox = None
    coord.guard_scanner = None
    coord.settings = MagicMock()
    coord.repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    coord._ownership = ShardOwnership(instance_id=0, instance_count=1)
    coord.trade_service = TradeService()
    coord._create_reconciliation_tasks = MagicMock(return_value=[])
    mock_sub = AsyncMock()
    mock_sub.recv_multipart = AsyncMock(side_effect=asyncio.CancelledError)
    coord.signal_subscriber = mock_sub
    with pytest.raises(asyncio.CancelledError):
        await coord._run_trading_loop()
    assert coord.guard_scanner is not None
    await coord.repository.engine.dispose()


@pytest.mark.asyncio
async def test_persist_checkpoint_writes_to_db() -> None:
    """Persist checkpoint writes shard state to SQLAlchemyRepository.

    Given: a TraderCoordinator with SQLAlchemyRepository and a TradeService with state,
    When: _persist_checkpoint is called,
    Then: upsert_checkpoint is called on the repository and the
        forwarded row carries the position_opened_at venue timestamp
        captured by the fill (funding fee model dependency).
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    unrelated_engine = MagicMock()
    unrelated_engine._shard_key = "kraken.ETH-USD.live"
    coord.engines = {"ETH-USD@kraken-live": unrelated_engine}
    coord._wallet_short_to_id = {}
    coord._consumed_venue_event_watermarks = {}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(return_value=1)
    coord.repository = mock_repo

    venue_ts = datetime(2026, 4, 6, 12, 30, 0, tzinfo=UTC)
    coord.trade_service.apply_venue_event(
        {
            "id": 1,
            "public_id": "",
            "timestamp": datetime.now(UTC),
            "session_id": "s1",
            "sequence_id": 1,
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "command_public_id": None,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "exchange_order_id": None,
            "client_order_id": None,
            "venue_client_id": None,
            "side": "buy",
            "status": "filled",
            "fill_price": 50000.0,
            "fill_size": 0.5,
            "cum_fill_size": 0.5,
            "fee": 0.5,
            "fee_asset": "USD",
            "exec_id": "exec-1",
            "trade_id": None,
            "error": None,
            "venue_timestamp": venue_ts,
            "received_at": datetime.now(UTC),
        }
    )
    await coord._persist_checkpoint("kraken.BTC-USD.live")
    mock_repo.upsert_checkpoint.assert_called_once()
    call_row = mock_repo.upsert_checkpoint.call_args.args[0]
    assert call_row["shard_key"] == "kraken.BTC-USD.live"
    assert call_row["projection_calc_version"] == PROJECTION_CALC_VERSION
    assert call_row["position_qty"] == 0.5
    assert call_row["position_opened_at"] == venue_ts


@pytest.mark.asyncio
async def test_persist_checkpoint_writes_none_when_position_flat() -> None:
    """When the projection has no open cycle the upsert sends position_opened_at=None.

    Given: a TraderCoordinator persisting a checkpoint for a flat shard,
    When: _persist_checkpoint is called before any fill applied to the
        shard,
    Then: the upsert payload's position_opened_at is None (default
        empty-shard state).
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    coord.engines = {}
    coord._wallet_short_to_id = {}
    coord._consumed_venue_event_watermarks = {}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(return_value=1)
    coord.repository = mock_repo
    coord.trade_service._get_or_create_shard("kraken.BTC-USD.live")
    await coord._persist_checkpoint("kraken.BTC-USD.live")
    mock_repo.upsert_checkpoint.assert_called_once()
    call_row = mock_repo.upsert_checkpoint.call_args.args[0]
    assert call_row["position_opened_at"] is None
    assert call_row["last_venue_event_id"] == 0


@pytest.mark.asyncio
async def test_persist_checkpoint_carries_operator_from_matching_engine() -> None:
    """``operator_public_id`` persisted from engine.

    Given: A TraderCoordinator with an engine whose ``_shard_key``
        matches the shard being checkpointed and whose
        ``operator_public_id`` is populated,
    When: ``_persist_checkpoint`` is called,
    Then: The upsert row carries the engine's ``operator_public_id``
        so that subsequent ``_recover_from_checkpoints`` can restore
        the engine with the correct operator attribution.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    coord._wallet_short_to_id = {}
    mock_engine = MagicMock()
    mock_engine._shard_key = "kraken.BTC-USD.live"
    mock_engine.operator_public_id = "01975a8b-3c7d-7000-8000-000000000aa1"
    coord.engines = {"BTC-USD@kraken-live": mock_engine}
    coord._consumed_venue_event_watermarks = {}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(return_value=1)
    coord.repository = mock_repo
    coord.trade_service._get_or_create_shard("kraken.BTC-USD.live")
    await coord._persist_checkpoint("kraken.BTC-USD.live")
    mock_repo.upsert_checkpoint.assert_called_once()
    call_row = mock_repo.upsert_checkpoint.call_args.args[0]
    assert call_row["operator_public_id"] == "01975a8b-3c7d-7000-8000-000000000aa1"


@pytest.mark.asyncio
async def test_persist_checkpoint_skips_non_sqlalchemy() -> None:
    """Persist checkpoint is a no-op when repository is not SQLAlchemyRepository.

    Given: a TraderCoordinator with a plain mock repository,
    When: _persist_checkpoint is called,
    Then: no checkpoint write occurs.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.repository = MagicMock()
    await coord._persist_checkpoint("any.shard")


@pytest.mark.asyncio
async def test_persist_checkpoint_handles_db_error() -> None:
    """Persist checkpoint handles DB error without propagating.

    Given: a TraderCoordinator with SQLAlchemyRepository that raises on upsert,
    When: _persist_checkpoint is called,
    Then: no exception propagates.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    coord.engines = {}
    coord._wallet_short_to_id = {}
    coord._consumed_venue_event_watermarks = {}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(side_effect=RuntimeError("DB down"))
    coord.repository = mock_repo
    await coord._persist_checkpoint("any.shard")


def _consumed_fill_for_watermark() -> ExecutionData:
    """Build a minimal consumed fill for checkpoint watermark tests."""
    return ExecutionData(
        public_id="pub-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        trade_id="exec-7",
        exchange_order_id="ex-1",
        client_order_id="c1",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        last_size=0.5,
        last_price=50000.0,
        fee=0.0,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_persist_checkpoint_watermark_from_consumed_fill() -> None:
    """Checkpoint persists the consumed fill's durable id, never the shard DB-max.

    Given: a checkpoint following a consumed fill whose durable venue event id
        resolves to 5,
    When: ``_persist_checkpoint`` is called with that ``consumed_fill``,
    Then: the persisted ``last_venue_event_id`` is 5, the per-shard consumed
        watermark advances to 5, the resolver is called with the fill's keys,
        and a later lower-id resolution does not regress the watermark (max).
    """
    shard = "kraken.BTC-USD.live"
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    coord.engines = {}
    coord._wallet_short_to_id = {}
    coord._consumed_venue_event_watermarks = {}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(return_value=1)
    mock_repo.get_consumed_fill_venue_event_id = AsyncMock(side_effect=[5, 2])
    coord.repository = mock_repo
    coord.trade_service._get_or_create_shard(shard)
    fill = _consumed_fill_for_watermark()
    await coord._persist_checkpoint(shard, consumed_fill=fill)
    mock_repo.get_consumed_fill_venue_event_id.assert_called_with(
        shard_key=shard,
        client_order_id="c1",
        exec_id="exec-7",
        cum_fill_size=0.5,
    )
    call_row = mock_repo.upsert_checkpoint.call_args.args[0]
    assert call_row["last_venue_event_id"] == 5
    assert coord._consumed_venue_event_watermarks[shard] == 5
    await coord._persist_checkpoint(shard, consumed_fill=fill)
    assert coord._consumed_venue_event_watermarks[shard] == 5


@pytest.mark.asyncio
async def test_persist_checkpoint_unresolved_consumed_fill_keeps_watermark() -> None:
    """An unresolvable consumed fill leaves the watermark unadvanced (fail-closed).

    Given: a shard whose consumed watermark is already 3 and a fill whose
        durable id cannot be resolved (resolver returns None),
    When: ``_persist_checkpoint`` is called with that ``consumed_fill``,
    Then: the watermark stays 3 and the persisted ``last_venue_event_id`` is 3
        (recovery will re-apply the fill idempotently).
    """
    shard = "kraken.BTC-USD.live"
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord._tracker = MagicMock()
    coord._tracker.session_id = "s-test"
    coord._tracker.next_sequence = MagicMock(return_value=1)
    coord.engines = {}
    coord._wallet_short_to_id = {}
    coord._consumed_venue_event_watermarks = {shard: 3}
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.upsert_checkpoint = AsyncMock(return_value=1)
    mock_repo.get_consumed_fill_venue_event_id = AsyncMock(return_value=None)
    coord.repository = mock_repo
    coord.trade_service._get_or_create_shard(shard)
    await coord._persist_checkpoint(shard, consumed_fill=_consumed_fill_for_watermark())
    assert coord._consumed_venue_event_watermarks[shard] == 3
    call_row = mock_repo.upsert_checkpoint.call_args.args[0]
    assert call_row["last_venue_event_id"] == 3


@pytest.mark.asyncio
async def test_create_reconciliation_tasks_with_sql_repo() -> None:
    """Coordinator creates per-exchange reconciliation tasks when SQL repo is wired.

    Given:
        A TraderCoordinator with a ``SQLAlchemyRepository`` (the
        production wiring).

    When:
        ``_create_reconciliation_tasks`` runs.

    Then:
        One task per known exchange is returned and can be cancelled
        cleanly.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = mock_repo
    coord.settings = MagicMock()
    coord._ownership = None
    tasks = list(coord._create_reconciliation_tasks())
    assert len(tasks) > 0
    for t in tasks:
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t


@pytest.mark.asyncio
async def test_create_reconciliation_tasks_wires_stale_threshold_from_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coordinator passes configured awaiting_target threshold and msg_publisher to loops.

    Given: A TraderCoordinator with numeric ``awaiting_target_stale_threshold_s`` and
        a mock ``msg_publisher``,
    When: ``_create_reconciliation_tasks`` constructs each exchange ``ReconciliationLoop``,
    Then: Each loop receives the configured threshold and ``msg_publisher``.
    """
    real_cls = trader_module.ReconciliationLoop
    reconciliation_factory = MagicMock(side_effect=real_cls)
    monkeypatch.setattr(trader_module, "ReconciliationLoop", reconciliation_factory)
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.repository = AsyncMock(spec=SQLAlchemyRepository)
    coord.settings = MagicMock()
    coord.settings.awaiting_target_stale_threshold_s = 300.0
    coord._ownership = None
    coord.msg_publisher = AsyncMock()
    tasks = list(coord._create_reconciliation_tasks())
    for t in tasks:
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t
    assert reconciliation_factory.call_count == len(tasks) > 0
    first_kwargs = reconciliation_factory.call_args_list[0].kwargs
    assert first_kwargs["stale_threshold_s"] == 300.0
    assert first_kwargs["msg_publisher"] is coord.msg_publisher


@pytest.mark.asyncio
async def test_run_trading_loop_with_recon_task() -> None:
    """Trading loop includes reconciliation task when a SQL repo is wired.

    Given:
        A TraderCoordinator with a ``SQLAlchemyRepository`` — the
        production wiring that always spawns per-exchange
        reconciliation loops.

    When:
        The trading loop starts and immediately cancels.

    Then:
        No error occurs (reconciliation tasks run alongside signals).
    """
    coord = _constructed_coordinator()
    coord.outbox = None
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = mock_repo
    coord._create_live_halt_sweeper_task = MagicMock(return_value=None)
    coord.settings = MagicMock()
    coord.trade_service = TradeService()
    coord._ownership = None
    mock_sub = AsyncMock()
    mock_sub.recv_multipart = AsyncMock(side_effect=asyncio.CancelledError)
    coord.signal_subscriber = mock_sub
    with pytest.raises(asyncio.CancelledError):
        await coord._run_trading_loop()


def _make_cycle_engine(
    instrument: str = "BTC-USD",
    exchange: str = "kraken",
    wallet_public_id: str = "wallet-1",
    operator_public_id: str = "op-1",
    shard_key: str = "kraken.BTC-USD.live.w0000000000aa",
) -> MagicMock:
    """Minimal engine stub for _sync_position_cycle_on_fill unit tests."""
    engine = MagicMock()
    engine.instrument = instrument
    engine.exchange = exchange
    engine.mode = "live"
    engine.wallet_public_id = wallet_public_id
    engine.operator_public_id = operator_public_id
    engine._shard_key = shard_key
    return engine


def _make_cycle_fill(
    client_order_id: str = "cid-1",
    executed_at: datetime | None = None,
    session_id: str = "s-test",
    sequence_id: int = 1,
) -> ExecutionData:
    """Minimal ExecutionData for _sync_position_cycle_on_fill unit tests."""
    return ExecutionData(
        type="execution",
        public_id="fill-1",
        timestamp=datetime.now(UTC),
        session_id=session_id,
        sequence_id=sequence_id,
        exchange="kraken",
        instrument="BTC-USD",
        side="buy",
        size=1.0,
        price=50000.0,
        last_size=1.0,
        last_price=50000.0,
        fee=0.5,
        fee_asset="USD",
        status="filled",
        client_order_id=client_order_id,
        exchange_order_id="ex-1",
        trade_id="t-1",
        executed_at=executed_at or datetime.now(UTC),
    )


def _make_cycle_coord(
    repository: AsyncMock | None = None,
) -> TraderCoordinator:
    """Minimal TraderCoordinator for _sync_position_cycle_on_fill unit tests."""
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.repository = repository or AsyncMock()
    return coord


@pytest.mark.asyncio
async def test_sync_cycle_degraded_identity_skips_write() -> None:
    """Degraded identity fail-closed: empty wallet_public_id triggers full skip.

    Given: an engine whose wallet_public_id is the empty string,
    When: _sync_position_cycle_on_fill runs after a flat->long fill,
    Then: no repository method is called and the cycle is left unwritten.
    """
    repo = AsyncMock()
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine(wallet_public_id="")
    await coord._sync_position_cycle_on_fill(engine, 0.0, 1.5, _make_cycle_fill())
    repo.get_open_position_cycle.assert_not_called()
    repo.insert_position_cycle.assert_not_called()
    repo.close_position_cycle.assert_not_called()
    repo.flip_position_cycle.assert_not_called()
    repo.update_position_cycle_max_qty.assert_not_called()


@pytest.mark.asyncio
async def test_sync_cycle_transition_none_is_noop() -> None:
    """Same direction equal-magnitude fills are a no-op (None transition).

    Given: an engine with existing position 1.5,
    When: a fill leaves position_qty unchanged at 1.5,
    Then: _detect_cycle_transition returns None and no repo call is made.
    """
    repo = AsyncMock()
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, 1.5, _make_cycle_fill())
    repo.get_open_position_cycle.assert_not_called()
    repo.insert_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_sync_cycle_open_inserts_and_hydrates_cache() -> None:
    """Open transition inserts a new cycle and hydrates the shard cache.

    Given: a flat shard with no existing open cycle in the DB,
    When: a flat->long fill triggers an open transition,
    Then: insert_position_cycle is called and the shard cache mirrors the new row.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(1, "cycle-new"))
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    fill = _make_cycle_fill()
    await coord._sync_position_cycle_on_fill(engine, 0.0, 1.5, fill)
    repo.insert_position_cycle.assert_called_once()
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["direction"] == "long"
    assert inserted["max_qty"] == pytest.approx(1.5)
    assert inserted["status"] == "open"
    assert inserted["instrument_public_id"] == "inst-btc"
    assert inserted["wallet_public_id"] == "wallet-1"
    assert inserted["operator_public_id"] == "op-1"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-new"
    assert shard.active_cycle_max_qty == pytest.approx(1.5)


@pytest.mark.asyncio
async def test_sync_cycle_open_short_direction_and_operator_none() -> None:
    """Open transition for a short flips direction and coerces empty operator to None.

    Given: an engine with empty operator_public_id and no existing cycle,
    When: a flat->short fill triggers an open transition,
    Then: the inserted row carries direction='short' and operator_public_id=None.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(1, "cycle-new"))
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine(operator_public_id="")
    await coord._sync_position_cycle_on_fill(engine, 0.0, -2.0, _make_cycle_fill())
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["direction"] == "short"
    assert inserted["max_qty"] == pytest.approx(2.0)
    assert inserted["operator_public_id"] is None


@pytest.mark.asyncio
async def test_sync_cycle_open_existing_cycle_hydrates_cache_only() -> None:
    """Idempotency on open: existing DB row hydrates the cache instead of double-inserting.

    Given: an open cycle already exists in the DB for the shard,
    When: a flat->long fill triggers an open transition,
    Then: insert_position_cycle is skipped and the shard cache is hydrated from the existing row.
    """
    repo = AsyncMock()
    existing_row = {"public_id": "cycle-existing", "max_qty": 3.0}
    repo.get_open_position_cycle = AsyncMock(return_value=existing_row)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 0.0, 1.5, _make_cycle_fill())
    repo.insert_position_cycle.assert_not_called()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-existing"
    assert shard.active_cycle_max_qty == pytest.approx(3.0)


@pytest.mark.asyncio
async def test_sync_cycle_open_unresolved_instrument_skips() -> None:
    """Open transition skips when the instrument symbol cannot be resolved.

    Given: get_instrument_public_id_by_symbol returns None for the engine's symbol,
    When: a flat->long fill triggers an open transition,
    Then: insert_position_cycle is skipped and the shard cache stays empty.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 0.0, 1.5, _make_cycle_fill())
    repo.insert_position_cycle.assert_not_called()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id is None


@pytest.mark.asyncio
async def test_sync_cycle_close_happy_path_clears_cache() -> None:
    """Close transition with cache hit closes the cycle and clears the shard cache.

    Given: a shard with an active cycle cached in ShardState,
    When: a long->flat fill triggers a close transition,
    Then: close_position_cycle is called and both cache fields reset.
    """
    repo = AsyncMock()
    repo.close_position_cycle = AsyncMock(return_value=2)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.active_cycle_public_id = "cycle-abc"
    shard.active_cycle_max_qty = 2.5
    await coord._sync_position_cycle_on_fill(engine, 1.5, 0.0, _make_cycle_fill())
    repo.close_position_cycle.assert_called_once()
    kwargs = repo.close_position_cycle.call_args.kwargs
    assert kwargs["cycle_public_id"] == "cycle-abc"
    assert shard.active_cycle_public_id is None
    assert shard.active_cycle_max_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_sync_cycle_close_cache_miss_db_fallback_succeeds() -> None:
    """Close transition recovers via DB fallback when the shard cache is empty.

    Given: an empty shard cache and an open cycle row in the DB,
    When: a long->flat fill triggers a close transition,
    Then: get_open_position_cycle returns the row and close_position_cycle uses its public_id.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value={"public_id": "cycle-db", "max_qty": 2.0})
    repo.close_position_cycle = AsyncMock(return_value=2)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, 0.0, _make_cycle_fill())
    repo.close_position_cycle.assert_called_once()
    assert repo.close_position_cycle.call_args.kwargs["cycle_public_id"] == "cycle-db"


@pytest.mark.asyncio
async def test_sync_cycle_close_cache_miss_db_miss_skips() -> None:
    """Close transition fail-soft when neither cache nor DB knows of any open cycle.

    Given: empty shard cache and no open cycle in the DB for this shard,
    When: a long->flat fill triggers a close transition,
    Then: close_position_cycle is not called and the helper logs a warning.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, 0.0, _make_cycle_fill())
    repo.close_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_sync_cycle_flip_happy_path_hydrates_new_cache() -> None:
    """Flip transition with cache hit calls flip_position_cycle and re-hydrates the cache.

    Given: a shard with an active long cycle cached and a resolvable instrument,
    When: a long->short fill triggers a flip transition,
    Then: flip_position_cycle runs and shard cache carries the new short cycle's public_id.
    """
    repo = AsyncMock()
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.flip_position_cycle = AsyncMock(return_value=(2, "cycle-new"))
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.active_cycle_public_id = "cycle-long"
    shard.active_cycle_max_qty = 1.5
    await coord._sync_position_cycle_on_fill(engine, 1.5, -2.0, _make_cycle_fill())
    repo.flip_position_cycle.assert_called_once()
    kwargs = repo.flip_position_cycle.call_args.kwargs
    assert kwargs["close_cycle_public_id"] == "cycle-long"
    assert kwargs["new_open_row"]["direction"] == "short"
    assert kwargs["new_open_row"]["max_qty"] == pytest.approx(2.0)
    assert shard.active_cycle_public_id == "cycle-new"
    assert shard.active_cycle_max_qty == pytest.approx(2.0)


@pytest.mark.asyncio
async def test_sync_cycle_flip_cache_miss_db_fallback_succeeds() -> None:
    """Flip transition with cache miss recovers cycle_id from DB before calling flip.

    Given: empty shard cache and an open cycle row in the DB,
    When: a long->short fill triggers a flip transition,
    Then: the DB fallback cycle_id is passed to flip_position_cycle.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value={"public_id": "cycle-db", "max_qty": 1.0})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.flip_position_cycle = AsyncMock(return_value=(2, "cycle-new"))
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, -2.0, _make_cycle_fill())
    repo.flip_position_cycle.assert_called_once()
    assert repo.flip_position_cycle.call_args.kwargs["close_cycle_public_id"] == "cycle-db"


@pytest.mark.asyncio
async def test_sync_cycle_flip_cache_miss_db_miss_skips() -> None:
    """Flip transition fail-soft when neither cache nor DB has any cycle to close.

    Given: empty shard cache and no open cycle in the DB,
    When: a long->short fill triggers a flip transition,
    Then: flip_position_cycle is not called and the helper logs a warning.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, -2.0, _make_cycle_fill())
    repo.flip_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_sync_cycle_flip_unresolved_instrument_degrades_to_close_only() -> None:
    """Flip with unresolved instrument degrades to close-only and clears the cache.

    The position has objectively flipped in TradeService, so leaving the
    old cycle live in the cache/DB would cause subsequent short-leg
    scale_up/close calls to corrupt the wrong row. Instead we degrade
    to close-only: shut the long cycle cleanly, leave the short leg
    uncovered (no cycle row), and clear the cache.

    Given: a flip transition with cached cycle_id but inst_pid lookup returns None,
    When: _sync_position_cycle_on_fill runs,
    Then: flip_position_cycle is skipped, close_position_cycle closes the old row,
        and the shard cache is cleared so subsequent fail-soft paths handle the
        uncovered short leg.
    """
    repo = AsyncMock()
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
    repo.close_position_cycle = AsyncMock(return_value=2)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.active_cycle_public_id = "cycle-long"
    shard.active_cycle_max_qty = 1.5
    await coord._sync_position_cycle_on_fill(engine, 1.5, -2.0, _make_cycle_fill())
    repo.flip_position_cycle.assert_not_called()
    repo.close_position_cycle.assert_called_once()
    kwargs = repo.close_position_cycle.call_args.kwargs
    assert kwargs["cycle_public_id"] == "cycle-long"
    assert shard.active_cycle_public_id is None
    assert shard.active_cycle_max_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_sync_cycle_flip_db_fallback_unresolved_instrument_closes_fallback_cycle() -> None:
    """Flip degrade-to-close-only also fires when cycle_id comes from DB fallback.

    Covers the same degraded-close-only path but originating from a cache
    miss (e.g. after degraded startup reconciliation). The DB-fallback
    cycle_id is used as the close target. Without this fix, a
    subsequent short-leg fill would DB-fallback to the same long cycle
    and corrupt it.

    Given: empty shard cache + DB has open long cycle + unresolved instrument,
    When: a long->short fill triggers a flip transition,
    Then: close_position_cycle uses the DB-fallback cycle_id and the shard cache stays empty.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(
        return_value={"public_id": "cycle-db-long", "max_qty": 2.0}
    )
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
    repo.close_position_cycle = AsyncMock(return_value=2)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, -2.0, _make_cycle_fill())
    repo.flip_position_cycle.assert_not_called()
    repo.close_position_cycle.assert_called_once()
    assert repo.close_position_cycle.call_args.kwargs["cycle_public_id"] == "cycle-db-long"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id is None
    assert shard.active_cycle_max_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_sync_cycle_scale_up_updates_max() -> None:
    """Scale_up transition bumps max_qty in DB and cache when the new size is a new peak.

    Given: a shard with cached cycle and active_cycle_max_qty=1.5,
    When: a long fill scales position from 1.5 to 3.0,
    Then: update_position_cycle_max_qty is called with new_max_qty=3.0 and the cache reflects it.
    """
    repo = AsyncMock()
    repo.update_position_cycle_max_qty = AsyncMock(return_value=3)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.active_cycle_public_id = "cycle-long"
    shard.active_cycle_max_qty = 1.5
    await coord._sync_position_cycle_on_fill(engine, 1.5, 3.0, _make_cycle_fill())
    repo.update_position_cycle_max_qty.assert_called_once()
    kwargs = repo.update_position_cycle_max_qty.call_args.kwargs
    assert kwargs["cycle_public_id"] == "cycle-long"
    assert kwargs["new_max_qty"] == pytest.approx(3.0)
    assert shard.active_cycle_max_qty == pytest.approx(3.0)


@pytest.mark.asyncio
async def test_sync_cycle_scale_up_below_peak_is_noop() -> None:
    """Scale_up transition is a no-op when the new abs is below the cached peak.

    Given: a shard with cached active_cycle_max_qty=5.0,
    When: a long fill scales position from 1.5 to 3.0 (still below cached peak),
    Then: update_position_cycle_max_qty is not called and cache peak stays at 5.0.
    """
    repo = AsyncMock()
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.active_cycle_public_id = "cycle-long"
    shard.active_cycle_max_qty = 5.0
    await coord._sync_position_cycle_on_fill(engine, 1.5, 3.0, _make_cycle_fill())
    repo.update_position_cycle_max_qty.assert_not_called()
    assert shard.active_cycle_max_qty == pytest.approx(5.0)


@pytest.mark.asyncio
async def test_sync_cycle_scale_up_cache_miss_db_fallback_hydrates_and_may_update() -> None:
    """Scale_up with cache miss recovers cycle from DB then bumps if recovered peak is stale.

    Given: empty shard cache and DB has open cycle with max_qty=1.0,
    When: a long fill scales position from 1.5 to 3.0,
    Then: cache is hydrated from DB row and update_position_cycle_max_qty bumps peak to 3.0.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value={"public_id": "cycle-db", "max_qty": 1.0})
    repo.update_position_cycle_max_qty = AsyncMock(return_value=3)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, 3.0, _make_cycle_fill())
    repo.update_position_cycle_max_qty.assert_called_once()
    assert repo.update_position_cycle_max_qty.call_args.kwargs["cycle_public_id"] == "cycle-db"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-db"
    assert shard.active_cycle_max_qty == pytest.approx(3.0)


@pytest.mark.asyncio
async def test_sync_cycle_scale_up_cache_miss_db_miss_skips() -> None:
    """Scale_up fail-soft when neither cache nor DB has a cycle to bump.

    Given: empty shard cache and no open cycle in DB,
    When: a long fill scales position from 1.5 to 3.0,
    Then: update_position_cycle_max_qty is not called and the helper logs a warning.
    """
    repo = AsyncMock()
    repo.get_open_position_cycle = AsyncMock(return_value=None)
    coord = _make_cycle_coord(repo)
    engine = _make_cycle_engine()
    await coord._sync_position_cycle_on_fill(engine, 1.5, 3.0, _make_cycle_fill())
    repo.update_position_cycle_max_qty.assert_not_called()


def _make_reconcile_coord(
    repository: AsyncMock | None = None,
) -> TraderCoordinator:
    """Minimal TraderCoordinator for _reconcile_position_cycles unit tests.

    Initializes self.engines, self.trade_service, self.repository, and
    self._tracker so the reconciliation helper can run in isolation
    without going through ``_recover_engine_state``.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.repository = repository or AsyncMock()
    coord.engines = {}
    coord._tracker = SequenceTracker()
    return coord


@pytest.mark.asyncio
async def test_reconcile_no_engines_is_noop() -> None:
    """Reconciliation is a no-op when there are no engines to walk.

    Given: a TraderCoordinator with an empty engines dict,
    When: _reconcile_position_cycles runs,
    Then: no repository methods are called.
    """
    repo = AsyncMock()
    coord = _make_reconcile_coord(repo)
    await coord._reconcile_position_cycles()
    repo.get_open_position_cycles_for_shards.assert_not_called()
    repo.insert_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_reconcile_flat_engine_without_stale_row_is_noop() -> None:
    """Reconciliation skips a flat shard with no stale cycle row in the DB.

    Given: an engine with position_qty=0 and no open cycle row for the shard,
    When: _reconcile_position_cycles runs,
    Then: get_open_position_cycles_for_shards is queried (batched) and no
        close or insert is issued.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 0.0
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.get_open_position_cycles_for_shards.assert_called_once()
    repo.close_position_cycle.assert_not_called()
    repo.insert_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_reconcile_flat_engine_with_stale_row_closes_cycle() -> None:
    """Reconciliation closes a stale open cycle when the recovered position is flat.

    Coordinator was down when the position closed; the open cycle row
    never got its SCD2 close. Reconcile must close it so the next
    live fill does not reuse a stale public_id via DB fallback.

    Given: engine recovered flat + a stale open long cycle still in DB,
    When: _reconcile_position_cycles runs,
    Then: close_position_cycle closes the stale cycle and the shard cache stays empty.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.w0000000000aa": {
                "public_id": "cycle-stale",
                "direction": "long",
                "max_qty": 2.0,
            }
        }
    )
    repo.close_position_cycle = AsyncMock(return_value=3)
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 0.0
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.close_position_cycle.assert_called_once()
    assert repo.close_position_cycle.call_args.kwargs["cycle_public_id"] == "cycle-stale"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id is None
    assert shard.active_cycle_max_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_reconcile_degraded_identity_engine_is_skipped() -> None:
    """Reconciliation skips engines with degraded wallet attribution fail-closed.

    Given: an engine whose wallet_public_id is empty (degraded recovery state),
    When: _reconcile_position_cycles runs,
    Then: no repository methods are called for that engine. The batched
        ``get_open_position_cycles_for_shards`` is short-circuited because
        the eligible-shard list is empty (the empty-shard-list guard).
    """
    repo = AsyncMock()
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine(wallet_public_id="")
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.get_open_position_cycles_for_shards.assert_not_called()
    repo.insert_position_cycle.assert_not_called()


@pytest.mark.asyncio
async def test_reconcile_existing_cycle_matching_direction_hydrates_cache() -> None:
    """Reconciliation hydrates cache from a matching-direction DB cycle without writing.

    Given: a non-flat long engine and a matching-direction long cycle in DB whose peak >= current,
    When: _reconcile_position_cycles runs,
    Then: shard cache is hydrated and no insert/update/flip is issued.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.w0000000000aa": {
                "public_id": "cycle-existing",
                "direction": "long",
                "max_qty": 2.5,
            }
        }
    )
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.insert_position_cycle.assert_not_called()
    repo.update_position_cycle_max_qty.assert_not_called()
    repo.flip_position_cycle.assert_not_called()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-existing"
    assert shard.active_cycle_max_qty == pytest.approx(2.5)


@pytest.mark.asyncio
async def test_reconcile_existing_cycle_understated_max_qty_bumps_peak() -> None:
    """Reconciliation bumps DB max_qty when downtime scaled the position beyond last peak.

    The position scaled up during downtime beyond the last checkpointed
    peak. Reconcile must bring the DB peak up to the recovered size
    so the next live fill's scale_up guard is monotonic.

    Given: non-flat long with abs=3.0 and DB cycle max_qty=1.5 (understated),
    When: _reconcile_position_cycles runs,
    Then: update_position_cycle_max_qty is called with new_max_qty=3.0 and cache reflects it.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.w0000000000aa": {
                "public_id": "cycle-old",
                "direction": "long",
                "max_qty": 1.5,
            }
        }
    )
    repo.update_position_cycle_max_qty = AsyncMock(return_value=7)
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 3.0
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.update_position_cycle_max_qty.assert_called_once()
    kwargs = repo.update_position_cycle_max_qty.call_args.kwargs
    assert kwargs["cycle_public_id"] == "cycle-old"
    assert kwargs["new_max_qty"] == pytest.approx(3.0)
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-old"
    assert shard.active_cycle_max_qty == pytest.approx(3.0)


@pytest.mark.asyncio
async def test_reconcile_direction_mismatch_flips_cycle() -> None:
    """Reconciliation atomically flips a stale opposite-direction cycle on restart.

    The position flipped during downtime. Reconcile must close the
    stale long cycle and open a new short cycle in one transaction
    via flip_position_cycle.

    Given: a recovered short engine + a stale long open cycle in DB + resolvable instrument,
    When: _reconcile_position_cycles runs,
    Then: flip_position_cycle is called and the cache mirrors the new short cycle.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.w0000000000aa": {
                "public_id": "cycle-long",
                "direction": "long",
                "max_qty": 2.0,
            }
        }
    )
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.flip_position_cycle = AsyncMock(return_value=(8, "cycle-new-short"))
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = -1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.flip_position_cycle.assert_called_once()
    kwargs = repo.flip_position_cycle.call_args.kwargs
    assert kwargs["close_cycle_public_id"] == "cycle-long"
    new_row = kwargs["new_open_row"]
    assert new_row["direction"] == "short"
    assert new_row["max_qty"] == pytest.approx(1.5)
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-new-short"
    assert shard.active_cycle_max_qty == pytest.approx(1.5)


@pytest.mark.asyncio
async def test_reconcile_direction_mismatch_unresolved_instrument_degrades_to_close_only() -> None:
    """Reconciliation degrades to close-only when flip needs instrument that cannot resolve.

    Mirrors the fill-path degrade-to-close-only behavior: we cannot
    open a new cycle without an instrument_public_id, but the old
    one is objectively dead, so close it so subsequent fails-soft
    paths handle the uncovered leg.

    Given: a recovered short engine + stale long DB cycle + instrument lookup returns None,
    When: _reconcile_position_cycles runs,
    Then: flip_position_cycle is skipped, close_position_cycle closes the stale cycle, cache cleared.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.w0000000000aa": {
                "public_id": "cycle-long",
                "direction": "long",
                "max_qty": 2.0,
            }
        }
    )
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
    repo.close_position_cycle = AsyncMock(return_value=8)
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = -1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.flip_position_cycle.assert_not_called()
    repo.close_position_cycle.assert_called_once()
    assert repo.close_position_cycle.call_args.kwargs["cycle_public_id"] == "cycle-long"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id is None
    assert shard.active_cycle_max_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_reconcile_non_flat_missing_cycle_bootstraps() -> None:
    """Reconciliation bootstraps a synthetic cycle for a non-flat shard with no DB row.

    Given: a non-flat long engine and no open cycle in DB,
    When: _reconcile_position_cycles runs,
    Then: insert_position_cycle creates a new row matching the recovered direction/qty
        and the shard cache is hydrated from the new public_id.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(5, "cycle-bootstrap"))
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.insert_position_cycle.assert_called_once()
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["direction"] == "long"
    assert inserted["max_qty"] == pytest.approx(1.5)
    assert inserted["status"] == "open"
    assert inserted["instrument_public_id"] == "inst-btc"
    assert inserted["wallet_public_id"] == "wallet-1"
    assert inserted["operator_public_id"] == "op-1"
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id == "cycle-bootstrap"
    assert shard.active_cycle_max_qty == pytest.approx(1.5)


@pytest.mark.asyncio
async def test_reconcile_short_position_bootstraps_short_direction() -> None:
    """Reconciliation bootstrap derives direction='short' from a negative recovered position.

    Given: a recovered engine with position_qty=-2.0 and no DB row,
    When: _reconcile_position_cycles bootstraps the cycle,
    Then: the inserted row carries direction='short' and max_qty=2.0.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(5, "cycle-short"))
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = -2.0
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["direction"] == "short"
    assert inserted["max_qty"] == pytest.approx(2.0)


@pytest.mark.asyncio
async def test_reconcile_bootstrap_uses_checkpoint_opened_at_if_available() -> None:
    """Reconciliation bootstrap uses checkpoint-restored position_opened_at when available.

    Given: a non-flat engine and TradeService shard with position_opened_at from a checkpoint,
    When: _reconcile_position_cycles bootstraps a synthetic cycle,
    Then: the inserted row's opened_at carries the checkpoint timestamp.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(5, "cycle-new"))
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    checkpoint_ts = datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC)
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    shard.position.position_opened_at = checkpoint_ts
    await coord._reconcile_position_cycles()
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["opened_at"] == checkpoint_ts


@pytest.mark.asyncio
async def test_reconcile_bootstrap_fallback_opened_at_when_no_checkpoint() -> None:
    """Reconciliation bootstrap falls back to now() when no checkpoint timestamp is available.

    Given: a full-replay shard with TradeService position_opened_at=None,
    When: _reconcile_position_cycles bootstraps a synthetic cycle,
    Then: the inserted row's opened_at lies between the test's before/after timestamps.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(5, "cycle-new"))
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    before = datetime.now(UTC)
    await coord._reconcile_position_cycles()
    after = datetime.now(UTC)
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert before <= inserted["opened_at"] <= after


@pytest.mark.asyncio
async def test_reconcile_unresolved_instrument_skips_bootstrap() -> None:
    """Reconciliation bootstrap is skipped when the instrument cannot be resolved.

    Given: a non-flat engine, no DB cycle, and instrument lookup returning None,
    When: _reconcile_position_cycles runs,
    Then: insert_position_cycle is not called and the shard cache stays empty.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
    coord = _make_reconcile_coord(repo)
    engine = _make_cycle_engine()
    engine.position_qty = 1.5
    coord.engines["BTC-USD@kraken-live"] = engine
    await coord._reconcile_position_cycles()
    repo.insert_position_cycle.assert_not_called()
    shard = coord.trade_service._get_or_create_shard(engine._shard_key)
    assert shard.active_cycle_public_id is None


@pytest.mark.asyncio
async def test_reconcile_mixed_engines_processes_each_independently() -> None:
    """Reconciliation processes each engine in a mixed batch by its own case independently.

    Verifies that flat / degraded / existing-cycle / bootstrap-needed
    engines walk through their respective branches without interfering
    with each other. Degraded identity is skipped before any DB query;
    the other three non-skipped engines all query DB, and only the
    bootstrap one hits insert_position_cycle.

    Given: four engines (flat, degraded-identity, existing-long-cycle, needs-bootstrap),
    When: _reconcile_position_cycles iterates the engines dict in insertion order,
    Then: insert_position_cycle is called exactly once for the bootstrap engine,
        the existing engine's cache is hydrated to the DB row, and degraded/flat are skipped.
    """
    repo = AsyncMock()
    repo.get_open_position_cycles_for_shards = AsyncMock(
        return_value={
            "kraken.BTC-USD.live.wcc": {
                "public_id": "cycle-existing",
                "direction": "long",
                "max_qty": 2.0,
            }
        }
    )
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-btc")
    repo.insert_position_cycle = AsyncMock(return_value=(5, "cycle-new"))
    coord = _make_reconcile_coord(repo)
    engine_flat = _make_cycle_engine(shard_key="kraken.FLAT-USD.live.waa")
    engine_flat.position_qty = 0.0
    coord.engines["flat"] = engine_flat
    engine_degraded = _make_cycle_engine(
        wallet_public_id="", shard_key="kraken.DEGRADED-USD.live.wbb"
    )
    engine_degraded.position_qty = 1.0
    coord.engines["degraded"] = engine_degraded
    engine_existing = _make_cycle_engine(shard_key="kraken.BTC-USD.live.wcc")
    engine_existing.position_qty = 1.5
    coord.engines["existing"] = engine_existing
    engine_bootstrap = _make_cycle_engine(shard_key="kraken.ETH-USD.live.wdd")
    engine_bootstrap.position_qty = 3.0
    coord.engines["bootstrap"] = engine_bootstrap
    await coord._reconcile_position_cycles()
    assert repo.insert_position_cycle.call_count == 1
    inserted = repo.insert_position_cycle.call_args.args[0]
    assert inserted["shard_key"] == "kraken.ETH-USD.live.wdd"
    shard_existing = coord.trade_service._get_or_create_shard("kraken.BTC-USD.live.wcc")
    assert shard_existing.active_cycle_public_id == "cycle-existing"
    shard_bootstrap = coord.trade_service._get_or_create_shard("kraken.ETH-USD.live.wdd")
    assert shard_bootstrap.active_cycle_public_id == "cycle-new"


@pytest.mark.asyncio
async def test_outbox_publish_forwards_true_age_via_signaled_at() -> None:
    """The outbox publish forwards the command's creation time.

    Given: a TradeCommandRow created at a known past instant,
    When: _outbox_publish builds the OrderRequestData,
    Then: signaled_at carries created_at (the honest age anchor for the
        executor's stale gate) while the frame timestamp stays freshly
        stamped (each publish IS a new bus frame).
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    coord._ensure_command_engine = AsyncMock()
    coord._order_shard_keys = {}
    created = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    cmd: dict[str, Any] = {
        "public_id": "cmd-age",
        "client_order_id": "cid-age",
        "created_at": created,
        "command_type": "submit",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-buy",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 1,
    }
    await coord._outbox_publish(cmd)
    sent_order = coord.msg_publisher.send.call_args.args[1]
    assert sent_order.signaled_at == created
    assert sent_order.timestamp != created


@pytest.mark.asyncio
async def test_on_command_expired_releases_engine_intent() -> None:
    """Outbox expiry releases the engine guard through the expired pipeline.

    Given: a coordinator with an engine holding in-flight intent for
        the expired command's client id,
    When: _on_command_expired runs for that command row,
    Then: the synthetic OrderEventData rides _handle_order_event —
        clearing pending intent, shadow-writing the terminal state, and
        projecting the paired-execution leg EXPIRED.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.msg_publisher = AsyncMock()
    engine = MagicMock()
    engine.clear_pending_intent = MagicMock(return_value=True)
    coord.engines = {"BTC-USD@kraken-live": engine}
    coord._order_shard_keys = {}
    coord._rearm_retired_cids = OrderedDict()
    coord._sync_order_event_to_trade_service = MagicMock()
    coord._project_paired_execution_leg_terminal = AsyncMock()
    cmd: dict[str, Any] = {
        "public_id": "cmd-exp",
        "client_order_id": "cid-exp",
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "command_type": "submit",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "engine-buy",
        "side": "buy",
        "order_type": "market",
        "quantity": 0.5,
        "price": None,
        "leverage": None,
        "reduce_only": False,
        "session_id": "s1",
        "sequence_id": 1,
        "wallet_public_id": None,
        "operator_public_id": None,
        "user_public_id": None,
    }
    await coord._on_command_expired(cmd)
    engine.clear_pending_intent.assert_called_once_with("cid-exp")
    assert coord._order_shard_keys == {"cid-exp": "kraken.BTC-USD.live"}
    coord._sync_order_event_to_trade_service.assert_called_once()
    coord._project_paired_execution_leg_terminal.assert_awaited_once()
    leg_call = coord._project_paired_execution_leg_terminal.await_args
    assert leg_call is not None
    assert leg_call.args[0] == "cid-exp"

    coord.msg_publisher.send.assert_awaited_once()
    topic, event = coord.msg_publisher.send.await_args.args
    assert topic == "orders.events.kraken.BTC-USD.expired"
    assert isinstance(event, OrderData)
    assert event.client_order_id == "cid-exp"
    assert event.status == "expired"
    assert event.reason == "expired by outbox dispatch TTL"


def test_setup_trade_services_wires_dispatch_ttl_and_expiry() -> None:
    """The outbox receives the configured TTL and the expiry callback.

    Given:
        A coordinator whose settings carry a positive dispatch TTL,

    When:
        ``_setup_trade_services`` runs,

    Then:
        The dispatcher is armed with that TTL and the coordinator's
        ``_on_command_expired`` release callback; a non-positive TTL
        disables the gate (``None``).
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord.trade_service = TradeService()
    coord.outbox = None
    coord.repository = MagicMock(spec=SQLAlchemyRepository)
    coord.settings = MagicMock()
    coord.settings.trade_command_dispatch_ttl_s = 30.0
    coord.settings.coordinator_outbox_max_scan_rows = 1000
    coord._ownership = None
    coord._setup_trade_services()
    assert coord.outbox is not None
    assert coord.outbox._dispatch_ttl_s == pytest.approx(30.0)
    assert coord.outbox._expire_fn == coord._on_command_expired

    coord.outbox = None
    coord.settings.trade_command_dispatch_ttl_s = 0.0
    coord._setup_trade_services()
    assert coord.outbox is not None
    assert coord.outbox._dispatch_ttl_s is None

    coord.outbox = None
    coord.settings = SimpleNamespace(coordinator_outbox_max_scan_rows=None)
    coord._setup_trade_services()
    assert coord.outbox is not None
    assert coord.outbox._dispatch_ttl_s is None


@pytest.mark.asyncio
async def test_send_order_ai_attributed_stamps_guard_identity_on_row() -> None:
    """The AI-attribution branch persists the guard's resolved identity.

    Given: an AI-attributed strategy emit whose caps guard resolves the
        acting user from the cited review (the yielded Guard carries
        the ATTRIBUTED submission),
    When: ``_send_order`` inserts the durable row,
    Then: the row carries the resolved ``user_public_id`` plus the
        guard's admission notional and both lineage stamps — without
        the user stamp, AI-approved strategy commands would evade the
        rolling-notional and open-order history.
    """
    engine, _captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-uuid-9", tick_size=0.01, lot_size=0.0001),
    }
    await engine._send_order(
        side="buy",
        size=0.5,
        price=100.0,
        reason="heartbeat approved",
        ai_review_public_id="rev-uuid-9",
        ai_review_dispatch_version=1,
        provenance=_StrategyOrderProvenance(signal_public_id="sig-uuid-9"),
    )
    insert_row = cast(AsyncMock, engine._repository).insert_trade_command.call_args.args[0]
    assert insert_row["user_public_id"] == "user-from-review"
    assert insert_row["submitted_notional_usd"] is None
    assert insert_row["signal_public_id"] == "sig-uuid-9"
    assert insert_row["ai_review_public_id"] == "rev-uuid-9"


@pytest.mark.asyncio
async def test_send_order_service_principal_stamps_notional_on_row() -> None:
    """The service-principal branch persists the guard's notional quote.

    Given: a non-AI strategy emit routed through
        ``guard_service_principal`` (best-effort admission quote),
    When: ``_send_order`` inserts the durable row,
    Then: the row carries the guard's ``submitted_notional_usd``, a
        ``signal_public_id`` lineage stamp, and a NULL review citation.
    """
    engine, _captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-uuid-10", tick_size=0.01, lot_size=0.0001),
    }
    await engine._send_order(
        side="sell",
        size=0.25,
        price=90.0,
        reason="engine-sell",
        provenance=_StrategyOrderProvenance(signal_public_id="sig-uuid-10"),
    )
    insert_row = cast(AsyncMock, engine._repository).insert_trade_command.call_args.args[0]
    assert insert_row["submitted_notional_usd"] is None
    assert insert_row["signal_public_id"] == "sig-uuid-10"
    assert insert_row["ai_review_public_id"] is None


def test_strategy_order_provenance_defaults_to_signal_less_live_frame() -> None:
    """The strategy-order provenance container preserves live defaults.

    Given: a strategy order without signal lineage or replay metadata,
    When: its provenance container is constructed with defaults,
    Then: it represents a signal-less live frame with no replay window.
    """
    provenance = _StrategyOrderProvenance()
    assert provenance.signal_public_id is None
    assert provenance.origin == "live"
    assert provenance.replay_window_start is None
    assert provenance.replay_window_end is None


@pytest.mark.asyncio
async def test_send_order_stamps_replay_provenance_on_row() -> None:
    """Replay provenance rides the durable command row.

    Given: a strategy emit whose signal carried origin='replay' with a
        window,
    When: ``_send_order`` inserts the durable row,
    Then: the row carries origin and both window stamps — the outbox
        rebuild republishes them so the executor guard re-fires on
        every replay.
    """
    engine, _captured = _engine_with_caps_capture()
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-uuid-11", tick_size=0.01, lot_size=0.0001),
    }
    window_start = datetime(2026, 7, 1, tzinfo=UTC)
    window_end = datetime(2026, 7, 2, tzinfo=UTC)
    await engine._send_order(
        side="buy",
        size=0.5,
        price=100.0,
        reason="engine-buy",
        provenance=_StrategyOrderProvenance(
            origin="replay",
            replay_window_start=window_start,
            replay_window_end=window_end,
        ),
    )
    insert_row = cast(AsyncMock, engine._repository).insert_trade_command.call_args.args[0]
    assert insert_row["origin"] == "replay"
    assert insert_row["replay_window_start"] == window_start
    assert insert_row["replay_window_end"] == window_end


@pytest.mark.asyncio
async def test_send_order_direct_payload_carries_replay_provenance() -> None:
    """The no-outbox direct publish carries the same provenance.

    Given: an engine with neither repository nor outbox (the direct
        in-process fallback path),
    When: ``_send_order`` publishes with replay provenance,
    Then: the OrderRequestData on the wire carries origin and window —
        the executor guard sees it even without the durable rebuild.
    """
    engine, socket = _make_engine()
    window_start = datetime(2026, 7, 1, tzinfo=UTC)
    await engine._send_order(
        side="buy",
        size=1.0,
        price=33.0,
        reason="test",
        provenance=_StrategyOrderProvenance(
            origin="replay",
            replay_window_start=window_start,
        ),
    )
    published = socket.sent[0]
    assert published.origin == "replay"
    assert published.replay_window_start == window_start
    assert published.replay_window_end is None
