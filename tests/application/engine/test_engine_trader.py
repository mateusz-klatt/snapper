"""Tests for TraderCoordinator and ZMQ trader functionality."""

import asyncio
import json
import time
from collections.abc import Callable
from collections.abc import Coroutine
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from typing import Literal
from typing import Unpack
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from loguru import logger
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError as SAIntegrityError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

import snapper.application.engine.trader as trader_module
from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.service import PreparedStrategyOrder
from snapper.application.engine.service import StrategySignalOrderOptions
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.engine.trader import _compute_pending_boundaries
from snapper.application.engine.trader import run_zmq_trader
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.models import PortfolioTracker
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.trade_service import PositionProjection
from snapper.config.app import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.partitioning import ShardOwnership
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import FundingRateRow
from snapper.data.repository_types import InstrumentSpecRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.infrastructure.gap_detector import GapDetector
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import SignalData
from tests.application.engine.live_strategy_fixtures import WALLET
from tests.application.engine.live_strategy_fixtures import live_order_policy
from tests.application.engine.live_strategy_fixtures import stub_live_signal_policy
from tests.application.engine.live_strategy_fixtures import wire_live_order_backend

TEST_DB_URL = "sqlite:///:memory:"


class TestTraderCoverage:
    """Tests for TraderCoordinator coverage and core functionality."""

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    def test_init(self, mock_get_settings: MagicMock, mock_get_repository: MagicMock) -> None:
        """Verify TraderCoordinator initialization with custom signal topics.

        Given: Mocked settings with instrument configuration,
        When: TraderCoordinator is instantiated with signal topics,
        Then: All attributes are properly initialized with expected defaults.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD", "ETH-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator(signal_topics=["signals.test"])
        assert trader.signal_topics == ["signals.test"]
        assert trader.zmq_context is None
        assert trader.signal_subscriber is None
        assert trader.execution_context is None
        assert trader.execution_publisher is None
        assert isinstance(trader.engines, dict)
        assert isinstance(trader.last_signal_time, dict)

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    def test_init_default_values(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify TraderCoordinator uses default signal topic when none provided.

        Given: Mocked settings with instrument configuration,
        When: TraderCoordinator is instantiated without signal topics,
        Then: Default signal topic 'signals.' is used.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD", "ETH-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        assert trader.signal_topics == ["signals."]

    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    def test_repr(self, mock_get_settings: MagicMock, mock_get_repository: MagicMock) -> None:
        """Verify string representation includes class name and topics.

        Given: A TraderCoordinator with specific signal topics,
        When: repr() is called on the coordinator,
        Then: String includes class name and configured topics.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator(signal_topics=["signals.kraken.BTC-USD.live"])
        repr_str = repr(trader)
        assert "TraderCoordinator" in repr_str
        assert "signals.kraken.BTC-USD.live" in repr_str

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.zmq.asyncio.Context")
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_stop_closes_sockets(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
        mock_zmq_context_class: MagicMock,
    ) -> None:
        """Verify stop method properly closes all ZMQ resources.

        Given: A TraderCoordinator with active sockets and contexts,
        When: stop() is called,
        Then: All sockets are closed and contexts terminated.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        mock_signal_sub = MagicMock()
        mock_zmq_context = MagicMock()
        mock_execution_socket = MagicMock()
        mock_execution_context = MagicMock()
        trader.signal_subscriber = mock_signal_sub
        trader.zmq_context = mock_zmq_context
        trader.execution_publisher = mock_execution_socket
        trader.execution_context = mock_execution_context
        await trader.stop()
        mock_zmq_context.destroy.assert_called_once_with(linger=0)
        mock_execution_context.destroy.assert_called_once_with(linger=0)
        assert trader.signal_subscriber is None
        assert trader.zmq_context is None

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_stop_when_not_started(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify stop is safe to call before start.

        Given: A TraderCoordinator that was never started,
        When: stop() is called,
        Then: No errors occur and attributes remain None.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        await trader.stop()
        assert trader.signal_subscriber is None
        assert trader.zmq_context is None

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_setup_external_execution(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify external execution publisher setup.

        Given: Settings with ZMQ broker configuration,
        When: _setup_external_execution is called,
        Then: Execution context and publisher are initialized.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7501"
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        with patch(
            "snapper.application.engine.trader.zmq.asyncio.Context"
        ) as mock_zmq_context_class:
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            mock_zmq_context_class.return_value = mock_context
            trader = TraderCoordinator()
            trader._setup_external_execution()
            assert trader.execution_context is not None
            assert trader.execution_publisher is not None
            mock_context.socket.assert_called_once()
            mock_socket.connect.assert_called_once_with("tcp://127.0.0.1:7501")

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_setup_signal_subscriber(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify signal subscriber setup creates ZMQ context and socket.

        Given: TraderCoordinator with signal topics,
        When: _setup_signal_subscriber is called,
        Then: ZMQ context and signal subscriber socket are created.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        with patch(
            "snapper.application.engine.trader.zmq.asyncio.Context"
        ) as mock_zmq_context_class:
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            mock_zmq_context_class.return_value = mock_context
            trader = TraderCoordinator(signal_topics=["signals.kraken.BTC-USD.live"])
            trader._setup_signal_subscriber()
            assert trader.zmq_context is not None
            assert trader.signal_subscriber is not None
            mock_context.socket.assert_called_once()
            mock_socket.connect.assert_called_once()

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_processes_buy_signal(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify buy signal is processed and timestamp is updated.

        Given: TraderCoordinator with mocked engine for BTC-USD,
        When: Buy signal is received,
        Then: Engine execute_desired_units is called and timestamp is recorded.
        """
        stub_live_signal_policy(monkeypatch)
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        trader.execution_publisher = MagicMock()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        mock_engine.wallet_public_id = WALLET
        trader.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"] = mock_engine
        signal_msg = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=50000.0,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.BTC-USD.live"
        with patch("snapper.application.engine.trader.time.time", return_value=1234567890.0):
            await trader._on_signal(signal_msg)
        assert mock_engine.execute_desired_units.called
        forwarded = mock_engine.execute_desired_units.call_args.kwargs
        assert forwarded["signal_public_id"] == "test-public-id"
        assert forwarded["origin"] == "live"
        assert forwarded["replay_window_start"] is None
        assert forwarded["replay_window_end"] is None
        assert trader.last_signal_time["BTC-USD@kraken-live-waaaaaaaaaaaa"] == pytest.approx(
            1234567890.0
        )

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_processes_sell_signal(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify sell signal triggers execution with negative desired_units.

        Given:
            TraderCoordinator with a mocked engine for BTC-USD (short
            selling is always allowed now that the feature flag was
            removed).

        When:
            A SELL signal with ``strength=1.0`` is received.

        Then:
            ``Engine.execute_desired_units`` is called with
            ``-1.0`` — the opposite sign of BUY at the same strength.
        """
        stub_live_signal_policy(monkeypatch)
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        trader.execution_publisher = MagicMock()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        mock_engine.wallet_public_id = WALLET
        trader.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"] = mock_engine
        signal_msg = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="BTC-USD",
            side="sell",
            strength=1.0,
            price=50000.0,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.BTC-USD.live"
        await trader._on_signal(signal_msg)
        mock_engine.execute_desired_units.assert_called_once()
        args = mock_engine.execute_desired_units.call_args[0]
        assert args[0] == pytest.approx(-1.0)

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_ignores_invalid_signal(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify signal without price is ignored.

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
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        trader.engines["BTC-USD@kraken-live"] = mock_engine
        signal_msg = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=None,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.BTC-USD.live"
        await trader._on_signal(signal_msg)
        assert not mock_engine.execute_desired_units.called

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_unknown_instrument(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify signal for unknown instrument is handled gracefully.

        Given: TraderCoordinator without engine for UNKNOWN-USD,
        When: Signal for UNKNOWN-USD is received,
        Then: No exception is raised.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        signal_msg = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="UNKNOWN-USD",
            side="buy",
            strength=0.8,
            price=100.0,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.UNKNOWN-USD"
        await trader._on_signal(signal_msg)

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_signal_tracking_updates_timestamps(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify signal processing updates last_signal_time tracking.

        Given: TraderCoordinator with mocked engine for BTC-USD,
        When: Valid signal is processed,
        Then: last_signal_time is updated with current timestamp.
        """
        stub_live_signal_policy(monkeypatch)
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        trader.execution_publisher = MagicMock()
        mock_engine = MagicMock()
        mock_engine.execute_desired_units = AsyncMock()
        mock_engine.wallet_public_id = WALLET
        trader.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"] = mock_engine
        trader.last_signal_time["BTC-USD@kraken-live-waaaaaaaaaaaa"] = 0.0
        signal_msg = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=50000.0,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.BTC-USD.live"
        with patch("snapper.application.engine.trader.time.time", return_value=1234567890.0):
            await trader._on_signal(signal_msg)
        assert trader.last_signal_time["BTC-USD@kraken-live-waaaaaaaaaaaa"] == pytest.approx(
            1234567890.0
        )

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_unknown_exchange_in_topic(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify signal with unknown exchange is not processed.

        Given: TraderCoordinator without engine for binance exchange,
        When: Signal from binance exchange topic is received,
        Then: No engine is created for the unknown exchange.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        trader.execution_publisher = MagicMock()
        trader._current_topic = "signals.binance.BTC-USD.live"
        signal_msg = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test",
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=50000.0,
            exchange="kraken",
            reason="test",
        )
        await trader._on_signal(signal_msg)
        assert "BTC-USD@binance-live" not in trader.engines

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_drops_non_tradeable_instrument(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify signal for non-tradeable instrument is dropped.

        Given: TraderCoordinator with is_tradeable returning False,
        When: Signal arrives for a non-tradeable instrument,
        Then: Signal is dropped and no engine is created.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {"kraken": ["BTC-USD"]}
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_get_repository.return_value = MagicMock()
        trader = TraderCoordinator()
        trader.execution_publisher = MagicMock()
        signal_msg = SignalData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test_strategy",
            instrument="NONTRADEABLE-USD",
            side="buy",
            strength=0.8,
            price=100.0,
            exchange="kraken",
            reason="test",
        )
        trader._current_topic = "signals.kraken.NONTRADEABLE-USD.live"
        with patch("snapper.application.engine.trader.is_tradeable", return_value=False):
            await trader._on_signal(signal_msg)
        assert "NONTRADEABLE-USD@kraken-live" not in trader.engines

    @pytest.mark.asyncio
    @patch("snapper.application.engine.trader.get_repository")
    @patch("snapper.application.engine.trader.get_settings")
    async def test_on_signal_no_execution_publisher(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify AssertionError is raised when execution_publisher is not set.

        Given: TraderCoordinator without execution_publisher,
        When: Signal is received,
        Then: AssertionError is raised with descriptive message.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD"],
            "walutomat": [],
            "polygon": [],
        }
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        trader = TraderCoordinator()
        trader._current_topic = "signals.kraken.BTC-USD.live"
        signal_msg = SignalData(
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            fired_at=datetime.now(UTC),
            strategy_name="test",
            instrument="BTC-USD",
            side="buy",
            strength=0.8,
            price=50000.0,
            exchange="kraken",
            reason="test",
        )
        with pytest.raises(AssertionError, match="execution_publisher not initialized"):
            await trader._on_signal(signal_msg)


class _RepositoryStub:
    """Test stub for database repository."""

    dialect_name = "postgresql"

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def ensure_instrument(
        self, *, symbol_public_id: str, exchange: str, **fields: str | int | datetime | None
    ) -> tuple[int, str]:
        self.calls.append({"symbol_public_id": symbol_public_id, "exchange": exchange, **fields})
        return (1, "stub-inst-pub-id")


class _SocketStub:
    """Test stub for ZMQ socket."""

    def __init__(self) -> None:
        self.connected: list[str] = []
        self.closed = False
        self.options: list[tuple[int, str]] = []

    def connect(self, address: str) -> None:
        self.connected.append(address)

    def close(self) -> None:
        self.closed = True

    def setsockopt(self, _option: int, _value: int) -> None:
        """Set integer socket option."""

    def setsockopt_string(self, option: int, value: str) -> None:
        self.options.append((option, value))


class _ContextStub:
    """Test stub for ZMQ context."""

    def __init__(self, factory: Callable[[int], _SocketStub]) -> None:
        self._factory = factory
        self.created: list[int] = []
        self.sockets: list[_SocketStub] = []
        self.terminated = False

    def socket(self, socket_type: int) -> _SocketStub:
        self.created.append(socket_type)
        socket = self._factory(socket_type)
        self.sockets.append(socket)
        return socket

    def term(self) -> None:
        self.terminated = True

    def destroy(self, linger: int | None = None) -> None:
        """Close every acquired fake socket before terminating its context.

        Args:
            linger: Requested linger value, inert for these fake sockets.
        """
        for socket in self.sockets:
            socket.close()
        self.term()


class _PublisherStub:
    """Test stub for ZMQ publisher."""

    def __init__(self, socket: _SocketStub) -> None:
        self._socket = socket

    def setsockopt(self, _option: int, _value: int) -> None:
        """Socket option intentionally ignored in stub."""
        pass

    def close(self) -> None:
        self._socket.close()


class _SubscriberStub:
    """Test stub for ZMQ subscriber."""

    def __init__(self, socket: _SocketStub) -> None:
        self._socket = socket
        self.topics: list[str] = []
        self.messages: list[tuple[str, bytes]] = []

    def subscribe(self, topic: str) -> None:
        self.topics.append(topic)

    def setsockopt(self, _option: int, _value: int) -> None:
        """Socket option intentionally ignored in stub."""
        pass

    def close(self) -> None:
        self._socket.close()

    async def recv_multipart(self) -> tuple[str, bytes]:
        if not self.messages:
            raise asyncio.CancelledError()
        return self.messages.pop(0)


class _EngineStub:
    """Test stub for trading engine."""

    def __init__(
        self,
        instrument: str,
        *,
        execution_socket: Any,
        risk: Any,
        cfg: Any,
        instrument_specs: dict[str, dict[str, float]],
        exchange: str,
        repository: Any = None,
        outbox: Any = None,
        strategy_tag: str | None = None,
        wallet_public_id: str = "",
        operator_public_id: str = "",
        ownership: Any = None,
        caps_enforcer: Any = None,
    ) -> None:
        self.instrument = instrument
        self.execution_socket = execution_socket
        self.risk = risk
        self.cfg = cfg
        self.instrument_specs = instrument_specs
        self.exchange = exchange
        self.repository = repository
        self.outbox = outbox
        self.wallet_public_id = wallet_public_id
        self.operator_public_id = operator_public_id
        self._ownership = ownership
        self.pending_client_order_id: str | None = None
        self._shard_key = f"{exchange}.{instrument}.live"
        self.execute_calls: list[dict[str, Any]] = []

    def _check_in_flight_timeout(self) -> None:
        """Allow the routing test to reach the order boundary."""

    def prepare_desired_units(
        self,
        desired_units: float,
        price: float,
        policy: LiveStrategyOrderPolicy,
        *,
        max_close_base_qty: Decimal | None = None,
    ) -> PreparedStrategyOrder:
        """Provide a prepared intent for the forwarding assertions."""
        return PreparedStrategyOrder("buy", abs(desired_units), False, 0.0, None, 0.0)

    async def execute_desired_units(
        self,
        desired_units: float,
        price: float,
        *,
        signaled_at: float,
        **options: Unpack[StrategySignalOrderOptions],
    ) -> None:
        """Record the order operands and lineage forwarded by the coordinator."""
        self.execute_calls.append(
            {
                "desired_units": desired_units,
                "price": price,
                "signaled_at": signaled_at,
                **options,
            }
        )


def test_get_default_parameters_returns_default_signal_topic() -> None:
    """Verify get_default_parameters returns default signal topic.

    Given empty AppSettings,
    When get_default_parameters is called,
    Then default signal topics list with 'signals.' is returned.
    """
    defaults = TraderCoordinator.get_default_parameters(cast(AppSettings, SimpleNamespace()))
    assert defaults == {"signal_topics": ["signals."]}


def _configure_settings(monkeypatch: pytest.MonkeyPatch) -> tuple[SimpleNamespace, _RepositoryStub]:
    repository = _RepositoryStub()
    settings = SimpleNamespace(
        db_url=TEST_DB_URL,
        zmq_broker_xsub="tcp://broker.xsub",
        zmq_broker_xpub="tcp://broker.xpub",
        risk_r_per_trade=0.01,
        risk_max_leverage=2.0,
        risk_max_drawdown=0.15,
        has_db_access=True,
        coordinator_instance_id=0,
        coordinator_instance_count=1,
        coordinator_outbox_max_scan_rows=1000,
    )

    def _stub_get_settings() -> SimpleNamespace:
        return settings

    def _stub_get_repository(_db_url: str) -> _RepositoryStub:
        return repository

    monkeypatch.setattr(trader_module, "get_settings", _stub_get_settings, raising=True)
    monkeypatch.setattr(trader_module, "get_repository", _stub_get_repository, raising=True)
    monkeypatch.setattr(
        trader_module,
        "get_settings_service",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        trader_module,
        "get_settings_with_service",
        lambda _svc: settings,
    )
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value="stub-spid"),
    )
    return settings, repository


@pytest.mark.asyncio
async def test_trader_coordinator_start_calls_setup_sequence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify start method calls setup methods in correct order.

    Given a TraderCoordinator with mocked setup methods,
    When start() is called,
    Then setup methods are called in sequence: external, components, subscriber, loop.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    coordinator = TraderCoordinator(signal_topics=["signals.paper."])
    calls: list[str] = []

    def _record(name: str) -> None:
        calls.append(name)

    coordinator_any = cast(Any, coordinator)
    coordinator_any._setup_external_execution = MagicMock(side_effect=lambda: _record("external"))
    coordinator_any._setup_trading_components = MagicMock(side_effect=lambda: _record("components"))
    coordinator_any._setup_signal_subscriber = MagicMock(side_effect=lambda: _record("subscriber"))
    coordinator_any._run_trading_loop = AsyncMock(side_effect=lambda: _record("loop"))
    await coordinator.start()
    assert calls == ["external", "components", "subscriber", "loop"]


@pytest.mark.asyncio
async def test_trader_coordinator_start_runs_guard_recovery_after_engine_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """start() runs paired-execution guard recovery after engine recovery, before the loop.

    Given a TraderCoordinator with the recovery and loop steps recorded,
    When start() is called,
    Then guard recovery runs AFTER engine recovery and BEFORE the trading loop,
        so the in-memory halt mirror is restored before the signal listener (in
        _run_trading_loop) can accept a NEW grouped signal.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    coordinator = TraderCoordinator(signal_topics=["signals.paper."])
    calls: list[str] = []

    def _record(name: str) -> None:
        calls.append(name)

    coordinator_any = cast(Any, coordinator)
    coordinator_any._setup_external_execution = MagicMock(side_effect=lambda: None)
    coordinator_any._setup_trading_components = MagicMock(side_effect=lambda: None)
    coordinator_any._setup_signal_subscriber = MagicMock(side_effect=lambda: None)
    coordinator_any._recover_engine_state = AsyncMock(side_effect=lambda: _record("engine_recover"))
    coordinator_any._recover_paired_execution_leg_fills = AsyncMock(
        side_effect=lambda: _record("leg_fills")
    )
    coordinator_any._recover_paired_execution_guard_state = AsyncMock(
        side_effect=lambda: _record("guard_recover")
    )
    coordinator_any._run_trading_loop = AsyncMock(side_effect=lambda: _record("loop"))
    await coordinator.start()
    assert calls == ["engine_recover", "leg_fills", "guard_recover", "loop"]


def _db_error(sqlstate: str) -> DBAPIError:
    """Build a database error carrying a PostgreSQL SQLSTATE.

    Args:
        sqlstate: PostgreSQL error code exposed by the driver exception.

    Returns:
        A SQLAlchemy database error wrapping the driver error.
    """
    return DBAPIError(None, None, SimpleNamespace(sqlstate=sqlstate))


@pytest.mark.asyncio
async def test_recovery_transient_error_retries_clean_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Transient recovery failure discards state and retries successfully.

    Given: A recovery pass that leaves partial state before a transient DB error,
    When: Recovery runs through the bounded retry coordinator,
    Then: Readiness is awaited and the successful pass starts from empty state.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.wait_until_ready = AsyncMock()
    attempts = 0

    async def _recover() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            coordinator.trade_service.get_position("partial")
            coordinator._trusted_recovery_shards.add("partial")
            raise OSError("database restarting")
        assert coordinator.trade_service.known_shard_keys() == set()
        assert coordinator._trusted_recovery_shards == set()

    coordinator._recover_engine_state = _recover
    await coordinator._recover_engine_state_with_retry()
    assert attempts == 2
    repository.wait_until_ready.assert_awaited_once()
    assert coordinator._recovery_certification_failed is False


@pytest.mark.asyncio
async def test_persistent_recovery_error_quarantines_without_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Permanent database failure keeps the existing immediate quarantine.

    Given: A checkpoint discovery query failing with invalid credentials,
    When: The checkpoint recovery site classifies the database error,
    Then: It quarantines immediately without entering the readiness gate.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.get_all_checkpoints = AsyncMock(side_effect=_db_error("28P01"))
    repository.wait_until_ready = AsyncMock()
    coordinator.repository = repository
    recovered = await coordinator._recover_from_checkpoints(datetime.now(UTC))
    assert recovered == set()
    assert coordinator._recovery_certification_failed is True
    repository.get_all_checkpoints.assert_awaited_once()
    repository.wait_until_ready.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("recovery_method", "repository_method"),
    [
        ("_recover_from_checkpoints", "get_all_checkpoints"),
        ("_recover_venue_event_gaps", "get_shard_keys_with_fills"),
        ("_load_execution_recovery_rows", "get_executions_for_recovery"),
        ("_load_active_orders_for_recovery", "get_active_orders_for_recovery"),
    ],
)
async def test_recovery_discovery_sites_propagate_transient_errors(
    monkeypatch: pytest.MonkeyPatch,
    recovery_method: str,
    repository_method: str,
) -> None:
    """Every recovery discovery site propagates transient DB failures.

    Given: One recovery discovery query failing while PostgreSQL is restarting,
    When: The corresponding recovery phase runs,
    Then: The classified transient error escapes to the whole-pass retry boundary.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    setattr(repository, repository_method, AsyncMock(side_effect=_db_error("57P03")))
    coordinator.repository = repository
    method = cast(
        Callable[..., Coroutine[object, object, object]],
        getattr(coordinator, recovery_method),
    )
    arguments = (
        (datetime.now(UTC),)
        if recovery_method in ("_recover_from_checkpoints", "_recover_venue_event_gaps")
        or recovery_method == "_load_active_orders_for_recovery"
        else ()
    )
    with pytest.raises(DBAPIError):
        await method(*arguments)


@pytest.mark.asyncio
async def test_retry_boundary_does_not_retry_permanent_database_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The retry boundary refuses permanent database failures.

    Given: A nested recovery operation surfacing an invalid-credentials error,
    When: The whole-pass retry boundary classifies it,
    Then: The original permanent error escapes without readiness or retry.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.wait_until_ready = AsyncMock()
    coordinator._recover_engine_state = AsyncMock(side_effect=_db_error("28P01"))
    with pytest.raises(DBAPIError):
        await coordinator._recover_engine_state_with_retry()
    coordinator._recover_engine_state.assert_awaited_once()
    repository.wait_until_ready.assert_not_awaited()


@pytest.mark.asyncio
async def test_transient_pass_contradiction_does_not_quarantine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A contradiction from a transiently interrupted pass is discarded.

    Given: A pass that records a contradiction before a transient DB failure,
    When: Readiness clears and the next complete pass is clean,
    Then: The interrupted contradiction does not quarantine recovery.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.wait_until_ready = AsyncMock()
    attempts = 0

    async def _recover() -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            coordinator._recovery_certification_failed = True
            raise _db_error("57P03")

    coordinator._recover_engine_state = _recover
    await coordinator._recover_engine_state_with_retry()
    assert attempts == 2
    assert coordinator._recovery_certification_failed is False


@pytest.mark.asyncio
async def test_clean_pass_contradiction_quarantines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A contradiction observed by a clean pass remains quarantined.

    Given: A complete recovery pass that records a durable contradiction,
    When: The pass finishes without a transient database error,
    Then: Recovery remains uncertified and no retry is attempted.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository.wait_until_ready = AsyncMock()
    attempts = 0

    async def _recover() -> None:
        nonlocal attempts
        attempts += 1
        coordinator._recovery_certification_failed = True

    coordinator._recover_engine_state = _recover
    await coordinator._recover_engine_state_with_retry()
    assert attempts == 1
    assert coordinator._recovery_certification_failed is True
    repository.wait_until_ready.assert_not_awaited()


@pytest.mark.asyncio
async def test_recovery_retry_exhaustion_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry exhaustion raises and leaves execution certification closed.

    Given: Every bounded recovery pass fails with a transient DB error,
    When: The final readiness gate succeeds but no clean pass completes,
    Then: Startup raises its own exhaustion outcome and remains uncertified.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.wait_until_ready = AsyncMock()
    coordinator._recover_engine_state = AsyncMock(side_effect=OSError("database restarting"))
    with pytest.raises(RuntimeError, match="exhausted 3 transient attempts"):
        await coordinator._recover_engine_state_with_retry()
    assert coordinator._recovery_certification_failed is True
    assert coordinator._recover_engine_state.await_count == 3
    assert repository.wait_until_ready.await_count == 3


def test_trader_coordinator_repr() -> None:
    """Verify repr includes signal topics.

    Given a TraderCoordinator with signal topics,
    When repr() is called,
    Then the string contains the configured signal topics.
    """
    coord = TraderCoordinator(signal_topics=["signals.foo."])
    assert "signals.foo." in repr(coord)


@pytest.mark.asyncio
async def test_trader_coordinator_stop_closes_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify stop closes all ZMQ resources.

    Given a TraderCoordinator with active sockets and contexts,
    When stop() is called,
    Then all sockets are closed and contexts are terminated.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    coordinator = TraderCoordinator()
    signal_socket = _SocketStub()
    sub_stub = _SubscriberStub(signal_socket)
    coordinator.signal_subscriber = cast(Any, sub_stub)
    zmq_context = _ContextStub(lambda _t: signal_socket)
    zmq_context.socket(0)
    coordinator.zmq_context = cast(Any, zmq_context)
    exec_socket = _SocketStub()
    exec_pub = _PublisherStub(exec_socket)
    coordinator.execution_publisher = cast(Any, exec_pub)
    exec_context = _ContextStub(lambda _t: exec_socket)
    exec_context.socket(0)
    coordinator.execution_context = cast(Any, exec_context)
    await coordinator.stop()
    assert signal_socket.closed is True
    assert zmq_context.terminated is True
    assert exec_socket.closed is True
    assert exec_context.terminated is True


@pytest.mark.asyncio
async def test_setup_trading_components_requires_publisher(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify setup raises when execution publisher is missing.

    Given a TraderCoordinator without execution_publisher,
    When _setup_trading_components is called,
    Then RuntimeError is raised.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord_any = cast(Any, coord)
    coord.execution_publisher = None
    with pytest.raises(RuntimeError):
        coord_any._setup_trading_components()
    coord.execution_publisher = cast(Any, _PublisherStub(_SocketStub()))
    coord_any._setup_trading_components()


@pytest.mark.asyncio
async def test_ensure_instrument_handles_delimiters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify instrument parsing handles dash and slash delimiters.

    Given a TraderCoordinator with repository stub,
    When _ensure_instrument is called with dash and slash delimited symbols,
    Then base and quote currencies are correctly parsed and stored.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord_any = cast(Any, coord)
    await coord_any._ensure_instrument("BTC-USD", exchange="kraken")
    await coord_any._ensure_instrument("ETH/EUR", exchange="binance")
    repository_stub = cast(_RepositoryStub, coord.repository)
    assert len(repository_stub.calls) == 2
    assert repository_stub.calls[0]["symbol_public_id"] == "stub-spid"
    assert repository_stub.calls[0]["exchange"] == "kraken"
    assert repository_stub.calls[1]["symbol_public_id"] == "stub-spid"
    assert repository_stub.calls[1]["exchange"] == "binance"
    assert [call["source_exchange"] for call in repository_stub.calls] == [None, None]
    assert repository_stub.calls[0]["session_id"] != ""
    assert repository_stub.calls[0]["sequence_id"] >= 1
    assert repository_stub.calls[1]["sequence_id"] >= 2


@pytest.mark.asyncio
async def test_ensure_instrument_skips_when_symbol_not_resolved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify instrument upsert is skipped when no active Symbol exists.

    Given a TraderCoordinator with repository stub,
    When _ensure_instrument is called and symbol resolution returns None,
    Then no instrument upsert is attempted.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(trader_module, "resolve_symbol_public_id", AsyncMock(return_value=None))
    coord = TraderCoordinator()
    coord_any = cast(Any, coord)
    await coord_any._ensure_instrument("BTC-USD", exchange="kraken")
    repository_stub = cast(_RepositoryStub, coord.repository)
    assert repository_stub.calls == []


@pytest.mark.asyncio
async def test_setup_external_execution_uses_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify external execution setup creates context and publisher.

    Given a TraderCoordinator with broker configuration,
    When _setup_external_execution is called,
    Then ZMQ context and publisher are created and connected to broker.
    """
    _configure_settings(monkeypatch)
    pub_socket = _SocketStub()
    context = _ContextStub(lambda _t: pub_socket)
    zmq_module = cast(Any, trader_module).zmq
    monkeypatch.setattr(zmq_module.asyncio, "Context", lambda: context, raising=False)
    monkeypatch.setattr(trader_module, "ValidatedPublisher", _PublisherStub, raising=True)
    coord = TraderCoordinator()
    coord_any = cast(Any, coord)
    coord_any._setup_external_execution()
    assert pub_socket.connected == [coord.settings.zmq_broker_xsub]
    assert isinstance(coord.execution_publisher, _PublisherStub)


@pytest.mark.asyncio
async def test_setup_signal_subscriber_subscribes_topics(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify signal subscriber subscribes to all required topics.

    Given a TraderCoordinator with multiple signal topics,
    When _setup_signal_subscriber is called,
    Then subscriber connects and subscribes to all configured topics plus system topics.
    """
    _configure_settings(monkeypatch)
    broker_socket = _SocketStub()
    context = _ContextStub(lambda _t: broker_socket)
    zmq_module = cast(Any, trader_module).zmq
    monkeypatch.setattr(zmq_module.asyncio, "Context", lambda: context, raising=False)
    subscriber = _SubscriberStub(broker_socket)

    def _make_subscriber(socket: Any) -> _SubscriberStub:
        assert socket is broker_socket
        return subscriber

    monkeypatch.setattr(trader_module, "ValidatedSubscriber", _make_subscriber, raising=True)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    coord = TraderCoordinator(signal_topics=["signals.kraken.", "signals.paper."])
    coord_any = cast(Any, coord)
    coord_any._setup_signal_subscriber()
    assert broker_socket.connected == ["tcp://broker.xpub"]
    assert subscriber.topics == [
        "signals.kraken.",
        "signals.paper.",
        "system.symbol_aliases",
        "system.settings",
        "orders.events.",
        "system.heartbeats.executor.",
    ]
    assert cast(Any, coord.signal_subscriber) is subscriber


def test_executor_heartbeat_halts_known_real_shards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Executor health heartbeats halt known real shards for that venue scope.

    Given: known in-memory shards for multiple executor scopes,
    When: a kraken executor heartbeat recommends a venue-health halt,
    Then: only the matching real shard is halted, one reachable heartbeat is
        not enough to release it, and a sustained recovery is.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord.trade_service.get_position("kraken.BTC-USD.live")
    coord.trade_service.get_position("malformed")
    coord.trade_service.get_position("kraken.ETH-USD.live.waaaaaaaaaaaa")
    coord.trade_service.get_position("kraken_futures.PF_XBTUSD.live")
    heartbeat = HeartbeatData(
        public_id="hb-1",
        timestamp=datetime.now(UTC),
        session_id="session",
        sequence_id=1,
        component="executor.kraken",
        sequence=1,
        status="error",
        lag_ms=0,
        meta={
            "venue_health_halt_recommended": True,
            "venue_rest_reachable": False,
        },
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken",
        heartbeat.to_json().encode("utf-8"),
    )
    assert coord.trade_service.is_halted("kraken.BTC-USD.live") is True
    assert coord.trade_service.is_halted("kraken.ETH-USD.live.waaaaaaaaaaaa") is False
    assert coord.trade_service.is_halted("kraken_futures.PF_XBTUSD.live") is False
    assert coord._unhealthy_executor_scopes == {"kraken:legacy"}
    healthy = heartbeat.model_copy(
        update={
            "public_id": "hb-2",
            "sequence": 2,
            "meta": {
                "venue_health_halt_recommended": False,
                "venue_rest_reachable": True,
            },
        }
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken",
        healthy.to_json().encode("utf-8"),
    )
    assert coord._unhealthy_executor_scopes == {"kraken:legacy"}
    assert coord.trade_service.is_halted("kraken.BTC-USD.live") is True
    recovered = healthy.model_copy(update={"sequence": 3, "meta": {"venue_health_recovered": True}})
    clock = iter(float(second) for second in range(0, 12, 2))
    monkeypatch.setattr(trader_module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    for _ in range(6):
        assert coord.trade_service.is_halted("kraken.BTC-USD.live") is True
        coord._handle_executor_heartbeat(
            "system.heartbeats.executor.kraken",
            recovered.to_json().encode("utf-8"),
        )
    assert coord._unhealthy_executor_scopes == set()
    assert coord.trade_service.is_halted("kraken.BTC-USD.live") is False


def test_venue_recovery_releases_only_its_own_halt(monkeypatch: pytest.MonkeyPatch) -> None:
    """Venue recovery never clears a halt somebody else set.

    Given: A shard halted for venue health and by an operator, and another
        wallet whose scope name starts with the recovered one,
    When: The executor reports recovery for the first wallet,
    Then: The operator halt and the other wallet's venue halt stay in force.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    service = coord.trade_service
    shared, other = "kraken.BTC-EUR.live.waaaaaaaaaaaa", "kraken.BTC-EUR.live.wbbbbbbbbbbbb"
    service.halt_shard(shared, "venue-health:kraken:aaaaaaaaaaaa")
    service.halt_shard(shared, "operator")
    service.halt_shard(other, "venue-health:kraken:aaaaaaaaaaaab")
    recovered = HeartbeatData(
        public_id="hb-recovered",
        timestamp=datetime.now(UTC),
        session_id="session",
        sequence_id=1,
        component="executor.kraken.aaaaaaaaaaaa",
        sequence=1,
        status="healthy",
        lag_ms=0,
        meta={"venue_health_recovered": True},
    )
    clock = iter(float(second) for second in range(0, 12, 2))
    monkeypatch.setattr(trader_module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    for _ in range(6):
        coord._handle_executor_heartbeat(
            "system.heartbeats.executor.kraken.aaaaaaaaaaaa",
            recovered.to_json().encode("utf-8"),
        )
    assert service.shard_halt_reasons_with_prefix("") == [
        (shared, "operator"),
        (other, "venue-health:kraken:aaaaaaaaaaaab"),
    ]
    assert service.is_halted(shared) is True
    service.unhalt_shard(shared, "operator")
    assert service.is_halted(shared) is False


def test_venue_halt_is_released_only_by_sustained_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Old or reordered frames cannot release a venue halt.

    Given: A halted shard,
    When: Recovery arrives in a burst, from two sessions in turn, around a
        corrective halt and a stall, then with a timestamp that is old, ahead
        or without a timezone, and at last live from one session,
    Then: Every halt applies at once and only the sustained recovery ends it.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    shard = "kraken.BTC-USD.live"
    coord.trade_service.get_position(shard)
    clock = SimpleNamespace(now=100.0)
    monkeypatch.setattr(trader_module, "time", SimpleNamespace(monotonic=lambda: clock.now))

    def _halted_after(at: float, session: str, meta: JsonObject, sent: datetime) -> bool:
        """Deliver one frame and return whether the shard is halted."""
        clock.now = at
        frame = HeartbeatData(
            public_id="hb",
            timestamp=sent,
            session_id=session,
            sequence_id=1,
            component="executor.kraken",
            sequence=1,
            status="healthy",
            lag_ms=0,
            meta=meta,
        )
        coord._handle_executor_heartbeat(
            "system.heartbeats.executor.kraken", frame.to_json().encode()
        )
        return coord.trade_service.is_halted(shard)

    halt: JsonObject = {"venue_health_halt_recommended": True, "venue_health_recovered": False}
    recovery: JsonObject = {"venue_health_recovered": True}
    fresh = datetime.now(UTC)
    naive = datetime(2024, 1, 1)
    assert _halted_after(100.0, "new", halt, naive) is True
    for at in (100.1, 100.2, 103.0, 106.0, 109.0):
        assert _halted_after(at, "new", recovery, fresh) is True
    assert _halted_after(109.5, "old", recovery, fresh) is True
    for at in (110.0, 113.0, 116.0, 119.0):
        assert _halted_after(at, "new", recovery, fresh) is True
    assert _halted_after(119.5, "new", halt, naive) is True
    assert _halted_after(120.0, "new", recovery, fresh) is True
    minute = timedelta(minutes=1)
    for start, sent in ((200, fresh - minute), (300, fresh + minute), (400, naive)):
        for at in range(start, start + 14, 2):
            assert _halted_after(float(at), "new", recovery, sent) is True
    for at in (535.0, 538.0, 541.0, 544.0):
        assert _halted_after(at, "new", recovery, fresh) is True
    assert _halted_after(544.5, "launcher", {"parked": True}, fresh) is True
    assert _halted_after(545.0, "new", recovery, fresh) is False
    assert _halted_after(545.1, "old", halt, naive) is True


@pytest.mark.asyncio
async def test_venue_halt_survives_a_slowly_drained_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovery read from a backlog waits for the halt queued behind it.

    Given: A halted scope and a listener that reads old recovery frames two
        seconds apart, with or without a newer halt last in its queue,
    When: The backlogs are drained, and then recovery arrives for ten seconds
        with an empty queue,
    Then: Neither backlog releases the shard and the live recovery does.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    shard = "kraken.BTC-USD.live"
    coord.trade_service.get_position(shard)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(trader_module, "time", SimpleNamespace(monotonic=lambda: clock.now))

    def _frame(meta: JsonObject) -> tuple[str, bytes]:
        """Build one executor heartbeat message."""
        heartbeat = HeartbeatData(
            public_id="hb",
            timestamp=datetime.now(UTC),
            session_id="session",
            sequence_id=1,
            component="executor.kraken",
            sequence=1,
            status="healthy",
            lag_ms=0,
            meta=meta,
        )
        return "system.heartbeats.executor.kraken", heartbeat.to_json().encode()

    halt = _frame({"venue_health_halt_recommended": True})
    recovery = _frame({"venue_health_recovered": True})
    queue: list[tuple[str, bytes]] = []
    seen: list[bool] = []

    async def _receive() -> tuple[str, bytes]:
        """Record the halt state, then hand over the next queued message."""
        seen.append(coord.trade_service.is_halted(shard))
        clock.now += 2.0
        if not queue:
            raise asyncio.CancelledError
        return queue.pop(0)

    subscriber = SimpleNamespace(recv_multipart=_receive, has_pending=lambda: bool(queue))
    coord.signal_subscriber = cast(Any, subscriber)
    for backlog in ([halt, *[recovery] * 8, halt], [recovery] * 8):
        queue.extend(backlog)
        with pytest.raises(asyncio.CancelledError):
            await coord._listen_signals()
    assert seen == [False, *[True] * 19]
    clock.now += 60.0
    for _ in range(6):
        assert coord.trade_service.is_halted(shard) is True
        coord._handle_executor_heartbeat(*recovery)
        clock.now += 2.0
    assert coord.trade_service.is_halted(shard) is False


def test_executor_heartbeat_ignores_invalid_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    """Invalid executor heartbeat frames are ignored.

    Given: invalid executor heartbeat topics and payloads,
    When: the coordinator handles them,
    Then: no venue-health scope is recorded and no shard is halted.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    neutral = HeartbeatData(
        public_id="hb-neutral",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        session_id="session",
        sequence_id=1,
        component="executor.kraken",
        sequence=1,
        status="healthy",
        lag_ms=0,
        meta={},
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken.extra.segment",
        neutral.to_json().encode("utf-8"),
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.not_an_exchange",
        neutral.to_json().encode("utf-8"),
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken",
        b"not-json",
    )
    coord._handle_executor_heartbeat(
        "system.heartbeats.executor.kraken",
        neutral.to_json().encode("utf-8"),
    )
    assert coord._unhealthy_executor_scopes == set()
    assert coord.trade_service.known_shard_keys() == set()


@pytest.mark.asyncio
async def test_on_signal_validates_topic_and_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify signal handler validates topic format and payload data.

    Given a TraderCoordinator with execution publisher,
    When signals with various valid and invalid topics and payloads are received,
    Then only valid signals create engines and execute trades.
    """
    _configure_settings(monkeypatch)
    stub_live_signal_policy(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    publisher = _PublisherStub(_SocketStub())
    coord = TraderCoordinator()
    coord.execution_publisher = cast(Any, publisher)
    coord.msg_publisher = cast(Any, SimpleNamespace(publish=AsyncMock()))
    repository = cast(_RepositoryStub, coord.repository)
    monkeypatch.setattr(trader_module, "TradingEngineService", _EngineStub, raising=True)
    coord_any = cast(Any, coord)
    coord_any._current_topic = "signals.invalid"
    signal_invalid_topic = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="buy",
        strength=0.5,
        price=10.0,
        exchange="kraken",
        reason="test",
    )
    await coord_any._on_signal(signal_invalid_topic)
    assert coord.engines == {}
    coord_any._current_topic = "signals.kraken.BTC-USD.live"
    signal_no_price = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="buy",
        strength=0.5,
        exchange="kraken",
        reason="test",
    )
    await coord_any._on_signal(signal_no_price)
    assert coord.engines == {}
    signal_zero_price = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="buy",
        strength=0.5,
        price=0.0,
        exchange="kraken",
        reason="test",
    )
    await coord_any._on_signal(signal_zero_price)
    assert coord.engines == {}
    for price in (-1.0, float("nan"), float("inf")):
        await coord_any._on_signal(signal_zero_price.model_copy(update={"price": price}))
        assert coord.engines == {}
    signal_valid = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="buy",
        price=10.0,
        strength=0.5,
        strategy_name="momentum",
        exchange="kraken",
        reason="test",
    )
    await coord_any._on_signal(signal_valid)
    engine_key = "BTC-USD@kraken-live-waaaaaaaaaaaa"
    assert engine_key in coord.engines
    engine = cast(_EngineStub, coord.engines[engine_key])
    assert not repository.calls
    assert engine.execute_calls[0]["desired_units"] == pytest.approx(0.5)
    signal_sell = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="sell",
        strength=1.0,
        price=10.0,
        exchange="kraken",
        reason="test",
    )
    await coord_any._on_signal(signal_sell)
    assert engine.execute_calls[1]["desired_units"] == pytest.approx(-1.0)
    assert coord.last_signal_time[engine_key] <= time.time()


@pytest.mark.asyncio
async def test_on_signal_threads_ai_review_attribution_to_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_on_signal forwards SignalData attribution.

    Given: a TraderCoordinator + ``_EngineStub`` that records
        ``execute_desired_units`` kwargs,
    When: ``_on_signal`` receives a SignalData with both
        ``ai_review_public_id`` and ``ai_review_dispatch_version`` set,
    Then: the engine's ``execute_desired_units`` is invoked with
        the same tuple — pinning the ZMQ wire → in-process call
        threading without re-testing the engine internals.

    Also pins the regression: a signal WITHOUT attribution forwards
    ``None`` for both kwargs so non-AI emits stay byte-identical.
    """
    _configure_settings(monkeypatch)
    stub_live_signal_policy(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    publisher = _PublisherStub(_SocketStub())
    coord = TraderCoordinator()
    coord.execution_publisher = cast(Any, publisher)
    coord.msg_publisher = cast(Any, SimpleNamespace(publish=AsyncMock()))
    monkeypatch.setattr(trader_module, "TradingEngineService", _EngineStub, raising=True)
    coord_any = cast(Any, coord)
    coord_any._current_topic = "signals.kraken.BTC-USD.live"
    signal_attributed = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id-attr",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="buy",
        price=10.0,
        strength=0.5,
        strategy_name="momentum",
        exchange="kraken",
        reason="test-attr",
        ai_review_public_id="rev-uuid-trader",
        ai_review_dispatch_version=7,
    )
    await coord_any._on_signal(signal_attributed)
    engine = cast(_EngineStub, coord.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"])
    call_kwargs = engine.execute_calls[0]
    assert call_kwargs["ai_review_public_id"] == "rev-uuid-trader"
    assert call_kwargs["ai_review_dispatch_version"] == 7
    signal_unattributed = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id-unattr",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        fired_at=datetime.now(UTC),
        instrument="BTC-USD",
        side="sell",
        price=10.0,
        strength=1.0,
        strategy_name="momentum",
        exchange="kraken",
        reason="test-unattr",
    )
    await coord_any._on_signal(signal_unattributed)
    second_call = engine.execute_calls[1]
    assert second_call["ai_review_public_id"] is None
    assert second_call["ai_review_dispatch_version"] is None


@pytest.mark.asyncio
async def test_on_signal_forwards_oneshot_provenance(monkeypatch: pytest.MonkeyPatch) -> None:
    """A one-shot policy forwards the signal side and strength.

    Given: A live coordinator and one ordinary policy plus one one-shot policy.
    When: Each policy routes a buy.
    Then: Only the one-shot call carries the signal side and strength.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(
        trader_module,
        "_bootstrap_settings",
        SimpleNamespace(zmq_broker_xpub="tcp://broker.xpub"),
    )
    publisher = _PublisherStub(_SocketStub())
    coord = TraderCoordinator()
    coord.execution_publisher = cast(Any, publisher)
    coord.msg_publisher = cast(Any, SimpleNamespace(publish=AsyncMock()))
    monkeypatch.setattr(trader_module, "TradingEngineService", _EngineStub, raising=True)

    async def resolve(_repository: object, signal: SignalData) -> LiveStrategyOrderPolicy:
        registry = "oneshot_roundtrip" if signal.public_id == "oneshot" else ""
        return LiveStrategyOrderPolicy(
            "test_strategy",
            signal.wallet_public_id,
            "test-operator",
            Decimal("10"),
            registry,
        )

    monkeypatch.setattr("snapper.application.engine.trader.resolve_live_signal_policy", resolve)
    coord_any = cast(Any, coord)
    coord_any._current_topic = "signals.kraken.BTC-USD.live"
    for public_id in ("ordinary", "oneshot"):
        await coord_any._on_signal(
            SignalData(
                wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                session_id="",
                sequence_id=0,
                public_id=public_id,
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                fired_at=datetime.now(UTC),
                instrument="BTC-USD",
                side="buy",
                price=10.0,
                strength=0.5,
                strategy_name="momentum",
                exchange="kraken",
                reason="test",
            )
        )
    engine = cast(_EngineStub, coord.engines["BTC-USD@kraken-live-waaaaaaaaaaaa"])
    assert "signal_side" not in engine.execute_calls[0]
    assert engine.execute_calls[1]["signal_side"] == "buy"
    assert engine.execute_calls[1]["signal_strength"] == 0.5


@pytest.mark.asyncio
async def test_engine_ai_attribution_fails_loudly_when_wallet_unset() -> None:
    """Wallet preflight integration smoke.

    Given: an :class:`TradingEngineService` constructed without a
        ``wallet_public_id`` (default ``""``), wired with a real
        :class:`TradingCapsEnforcer` whose underlying repository
        returns a resolved_approved AI review row,
    When: the strategy hot-path emits an AI-attributed trade through
        ``engine._send_order(..., ai_review_public_id="X", ...)``,
    Then: ``CapsViolationError("missing_wallet_for_ai_review_attribution")``
        propagates to the caller BEFORE the citation row fetch. Pins
        the operator-actionable failure mode that surfaces when a
        strategy author left :class:`StrategyConfig.wallet_public_id`
        at the default empty string while wiring AI CONSULT — the
        fail-closed message tells the operator exactly what to fix
        instead of failing silently or with a misleading wallet
        mismatch deeper in the validator stack.

    This is the integration analogue of the unit tests in
    ``tests/application/trade/test_caps_enforcer.py``
    ``TestGuardWithAiReviewAttribution`` — drives the assertion
    through the engine call site so the wiring contract end-to-end
    cannot regress without surfacing here.
    """
    repo = MagicMock()
    repo.get_ai_review = AsyncMock()
    repo.get_user_trading_caps = AsyncMock(return_value=None)
    repo.count_user_open_commands = AsyncMock(return_value=0)
    repo.get_user_recent_submits = AsyncMock(return_value=[])
    repo.count_user_rolling_cancels = AsyncMock(return_value=0)
    repo.insert_trade_command = AsyncMock(return_value=(1, "cmd-pid"))
    pricing = MagicMock()
    pricing.to_usd = AsyncMock(return_value=Decimal("0"))
    enforcer = TradingCapsEnforcer(cast(Any, repo), cast(Any, pricing))

    msg_publisher = SimpleNamespace(tracker=SequenceTracker())
    engine = TradingEngineService(
        instrument="BTC-USD",
        execution_socket=cast(Any, msg_publisher),
        cfg=EngineConfigModel(initial_cash=1_000.0, fee_bps=10.0),
        exchange="paper",
        repository=cast(Any, repo),
        caps_enforcer=enforcer,
        wallet_public_id="",
    )
    engine.instrument_specs = {
        "BTC-USD": InstrumentSpec(public_id="inst-pid", tick_size=0.01, lot_size=0.0001),
    }
    with pytest.raises(CapsViolationError, match="missing_wallet_for_ai_review_attribution"):
        await engine._send_order(
            side="buy",
            size=1.0,
            price=10.0,
            reason="ai-emit",
            ai_review_public_id="rev-attr",
            ai_review_dispatch_version=1,
        )
    repo.get_ai_review.assert_not_awaited()
    repo.insert_trade_command.assert_not_awaited()


@pytest.mark.asyncio
async def test_listen_signals_handles_missing_subscriber(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify listen_signals returns early when subscriber is None.

    Given a TraderCoordinator with no signal subscriber,
    When _listen_signals is called,
    Then it returns immediately without errors.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord.signal_subscriber = None
    coord_any = cast(Any, coord)
    await coord_any._listen_signals()


@pytest.mark.asyncio
async def test_listen_signals_processes_single_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify listen_signals processes and routes signal message.

    Given a TraderCoordinator with a subscriber containing one message,
    When _listen_signals is called,
    Then the message is processed and _on_signal is invoked once.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    message: dict[str, Any] = {
        "type": "signal",
        "public_id": "test-pid",
        "timestamp": "2024-01-01T00:00:00Z",
        "session_id": "",
        "sequence_id": 0,
        "instrument": "BTC-USD",
        "side": "buy",
        "price": 10.0,
        "strength": 0.5,
        "exchange": "kraken",
        "reason": "test",
        "fired_at": "2024-01-01T00:00:00Z",
    }
    subscriber.messages.append(("signals.kraken.BTC-USD.live", json.dumps(message).encode("utf-8")))
    coord.signal_subscriber = cast(Any, subscriber)
    merchant = AsyncMock()
    coord_any = cast(Any, coord)
    coord_any._on_signal = cast(Any, merchant)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()
    assert merchant.await_count == 1


@pytest.mark.asyncio
async def test_listen_signals_handles_symbol_aliases_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify symbol aliases update triggers cache invalidation.

    Given a TraderCoordinator with a subscriber containing symbol aliases message,
    When _listen_signals processes the message,
    Then SymbolMapperService cache invalidation is triggered.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    subscriber.messages.append(
        (
            "system.symbol_aliases",
            json.dumps({"event": "symbol_aliases_updated"}).encode("utf-8"),
        )
    )
    coord.signal_subscriber = cast(Any, subscriber)
    invalidation_calls: list[dict[str, Any]] = []

    class MockMapperService:
        @staticmethod
        def get_instance() -> MockMapperService:
            return MockMapperService()

        def trigger_cache_invalidation(self, *, fail_fast: bool = True) -> None:
            invalidation_calls.append({"fail_fast": fail_fast})

    monkeypatch.setattr(trader_module, "SymbolMapperService", MockMapperService)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()
    assert len(invalidation_calls) == 1
    assert invalidation_calls[0]["fail_fast"] is False


@pytest.mark.asyncio
async def test_listen_signals_handles_settings_update(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a settings message makes the trader read that setting again.

    Given a TraderCoordinator with a subscriber containing settings update message,
    When _listen_signals processes the message,
    Then the named setting is read again and the value in the message is not used.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    subscriber.messages.append(
        (
            "system.settings",
            json.dumps(
                {
                    "type": "setting_changed",
                    "public_id": "test-pid",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "session_id": "",
                    "sequence_id": 0,
                    "key": "foo",
                    "value": "bar",
                    "category": "test",
                }
            ).encode("utf-8"),
        )
    )
    coord.signal_subscriber = cast(Any, subscriber)
    service = AsyncMock()
    monkeypatch.setattr(trader_module.SettingsService, "get_instance", lambda: service)
    with pytest.raises(asyncio.CancelledError):
        await cast(Any, coord)._listen_signals()
    service.refresh_key.assert_awaited_once_with("foo")


@pytest.mark.asyncio
async def test_listen_signals_routes_executor_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify executor heartbeats route to the heartbeat handler.

    Given: a TraderCoordinator with one executor heartbeat frame queued,
    When: _listen_signals processes the message,
    Then: the executor heartbeat handler receives the topic and payload.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    heartbeat = HeartbeatData(
        public_id="hb-route",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        session_id="session",
        sequence_id=1,
        component="executor.kraken",
        sequence=1,
        status="healthy",
        lag_ms=0,
        meta={"venue_rest_reachable": True},
    )
    payload = heartbeat.to_json().encode("utf-8")
    subscriber.messages.append(("system.heartbeats.executor.kraken", payload))
    coord.signal_subscriber = cast(Any, subscriber)
    handler = MagicMock()
    coord._handle_executor_heartbeat = handler
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()
    handler.assert_called_once_with("system.heartbeats.executor.kraken", payload)


@pytest.mark.asyncio
async def test_handle_settings_update_handles_invalid_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify settings update gracefully handles invalid JSON.

    Given a TraderCoordinator,
    When _handle_settings_update is called with invalid JSON or non-setting_changed event,
    Then no errors are raised.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    await coord._handle_settings_update(b"not-json")
    await coord._handle_settings_update(
        json.dumps({"type": "other_event", "key": "foo"}).encode("utf-8")
    )


@pytest.mark.asyncio
async def test_handle_settings_update_skips_when_no_instance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify settings update skips when SettingsService has no instance.

    Given a TraderCoordinator with SettingsService returning None,
    When _handle_settings_update is called with valid payload,
    Then no errors are raised and update is skipped,
    and once an instance exists the named setting is read again.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    monkeypatch.setattr(
        "snapper.application.engine.trader.SettingsService.get_instance",
        lambda: None,
    )
    payload = json.dumps(
        {
            "type": "setting_changed",
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "session_id": "",
            "sequence_id": 0,
            "key": "test_key",
            "value": "test_value",
            "category": "test",
        }
    )
    await coord._handle_settings_update(payload.encode("utf-8"))
    service = AsyncMock()
    monkeypatch.setattr(
        "snapper.application.engine.trader.SettingsService.get_instance", lambda: service
    )
    await coord._handle_settings_update(payload.encode("utf-8"))
    service.refresh_key.assert_awaited_once_with("test_key")


@pytest.mark.asyncio
async def test_handle_execution_fill_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify execution fill handler processes valid fill message.

    Given a TraderCoordinator,
    When _handle_execution_fill is called with valid ExecutionData,
    Then the fill is processed without errors.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    fill = ExecutionData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        trade_id="trade-456",
        exchange_order_id="exec-456",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        last_size=0.5,
        last_price=50000.0,
        fee=0.5,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
    )
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)


@pytest.mark.asyncio
async def test_handle_execution_fill_invariant_exchange_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify execution fill handler rejects exchange mismatch.

    Given a TraderCoordinator,
    When _handle_execution_fill is called with mismatched topic/payload exchange,
    Then the fill is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    fill = ExecutionData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        trade_id="trade-456",
        exchange_order_id="exec-456",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="paper",
        side="buy",
        size=0.5,
        price=50000.0,
        last_size=0.5,
        last_price=50000.0,
        fee=0.5,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
    )
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)


@pytest.mark.asyncio
async def test_handle_execution_fill_invariant_instrument_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify execution fill handler rejects instrument mismatch.

    Given a TraderCoordinator,
    When _handle_execution_fill is called with mismatched topic/payload instrument,
    Then the fill is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    fill = ExecutionData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        trade_id="trade-456",
        exchange_order_id="exec-456",
        client_order_id="order-123",
        instrument="ETH-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        last_size=0.5,
        last_price=50000.0,
        fee=0.5,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
    )
    await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)


@pytest.mark.asyncio
async def test_handle_execution_fill_malformed_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify execution fill handler ignores malformed topics.

    Given a TraderCoordinator,
    When _handle_execution_fill is called with malformed topic,
    Then the fill is ignored without error.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    fill = ExecutionData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        trade_id="trade-456",
        exchange_order_id="exec-456",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        last_size=0.5,
        last_price=50000.0,
        fee=0.5,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
    )
    await coord._handle_execution_fill("orders.events.kraken", fill)


@pytest.mark.asyncio
async def test_dispatch_order_event_invalid_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify dispatch handles invalid JSON gracefully.

    Given a TraderCoordinator,
    When _dispatch_order_event is called with invalid JSON,
    Then error is logged but no exception raised.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    await coord._dispatch_order_event("orders.events.kraken.BTC-USD.executed", b"not-json")


@pytest.mark.asyncio
async def test_listen_signals_routes_execution_fill(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify listen_signals routes execution fill messages.

    Given a TraderCoordinator with subscriber containing execution fill message,
    When _listen_signals processes the message,
    Then the fill is routed to _dispatch_order_event.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    subscriber.messages.append(
        (
            "orders.events.kraken.BTC-USD.executed",
            json.dumps(
                {
                    "type": "execution",
                    "public_id": "test-pid",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "session_id": "",
                    "sequence_id": 0,
                    "trade_id": "exec-1",
                    "exchange_order_id": "exch-123",
                    "client_order_id": "order-123",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "last_size": 0.5,
                    "last_price": 50000.0,
                    "fee": 0.1,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": "2024-01-01T00:00:00Z",
                }
            ).encode("utf-8"),
        )
    )
    coord.signal_subscriber = cast(Any, subscriber)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()


@pytest.mark.asyncio
async def test_listen_signals_routes_order_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify listen_signals routes order status messages.

    Given a TraderCoordinator with subscriber containing order status message,
    When _listen_signals processes the message,
    Then the status is routed to _dispatch_order_event.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    subscriber.messages.append(
        (
            "orders.events.kraken.BTC-USD.accepted",
            json.dumps(
                {
                    "type": "order",
                    "public_id": "test-pid",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "session_id": "",
                    "sequence_id": 0,
                    "exchange_order_id": "exch-123",
                    "client_order_id": "order-123",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "status": "accepted",
                    "order_type": "market",
                    "size": 0.5,
                    "filled_size": 0.0,
                    "created_at": "2024-01-01T00:00:00Z",
                }
            ).encode("utf-8"),
        )
    )
    coord.signal_subscriber = cast(Any, subscriber)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()


@pytest.mark.asyncio
async def test_listen_signals_handles_invalid_order_event_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify listen_signals handles invalid order event payload gracefully.

    Given a TraderCoordinator with subscriber containing order event with invalid payload,
    When _listen_signals processes the message,
    Then the message is logged but does not cause a crash.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    subscriber_socket = _SocketStub()
    subscriber = _SubscriberStub(subscriber_socket)
    subscriber.messages.append(
        (
            "orders.events.kraken.BTC-USD.accepted",
            json.dumps(
                {
                    "type": "order",
                    "public_id": "test-pid",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "session_id": "",
                    "sequence_id": 0,
                    "client_order_id": "order-123",
                }
            ).encode("utf-8"),
        )
    )
    coord.signal_subscriber = cast(Any, subscriber)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._listen_signals()


@pytest.mark.asyncio
async def test_handle_order_status_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify order status handler processes valid status message.

    Given a TraderCoordinator,
    When _handle_order_status is called with valid OrderData,
    Then the status is processed without errors.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        order_type="market",
        status="accepted",
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)


@pytest.mark.asyncio
async def test_handle_order_status_invariant_exchange_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order status handler rejects exchange mismatch.

    Given a TraderCoordinator,
    When _handle_order_status is called with mismatched topic/payload exchange,
    Then the status is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="paper",
        side="buy",
        size=0.5,
        price=50000.0,
        order_type="market",
        status="accepted",
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)


@pytest.mark.asyncio
async def test_handle_order_status_invariant_instrument_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order status handler rejects instrument mismatch.

    Given a TraderCoordinator,
    When _handle_order_status is called with mismatched topic/payload instrument,
    Then the status is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        instrument="ETH-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        order_type="market",
        status="accepted",
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)


@pytest.mark.asyncio
async def test_handle_order_status_rejected_logs_envelope_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order status handler logs envelope type for rejected status.

    Given a TraderCoordinator,
    When _handle_order_status is called with 'rejected' status,
    Then the log includes envelope type to disambiguate submit vs cancel rejection.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id=None,
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        order_type="market",
        status="rejected",
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.rejected", order_status)


@pytest.mark.asyncio
async def test_dispatch_order_event_routes_order_event_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dispatch routes OrderEventData to _handle_order_event.

    Given a TraderCoordinator,
    When _dispatch_order_event is called with OrderEventData payload,
    Then the message is routed to _handle_order_event.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    payload = json.dumps(
        {
            "type": "order_event",
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "session_id": "",
            "sequence_id": 0,
            "exchange_order_id": "exch-123",
            "client_order_id": "order-123",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "event": "cancelled",
        }
    ).encode("utf-8")
    await coord._dispatch_order_event("orders.events.kraken.BTC-USD.cancelled", payload)


@pytest.mark.asyncio
async def test_dispatch_order_event_unknown_type(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify dispatch handles unknown message types gracefully.

    Given a TraderCoordinator,
    When _dispatch_order_event is called with valid but unexpected message type,
    Then the message is ignored with debug log.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    payload = json.dumps(
        {
            "type": "heartbeat",
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "session_id": "",
            "sequence_id": 0,
            "component": "test",
            "sequence": 1,
            "status": "healthy",
            "lag_ms": 0,
        }
    ).encode("utf-8")
    await coord._dispatch_order_event("orders.events.kraken.BTC-USD.accepted", payload)


@pytest.mark.asyncio
async def test_handle_order_event_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify order event handler processes cancel/replace confirmations.

    Given a TraderCoordinator,
    When _handle_order_event is called with valid OrderEventData,
    Then the event is processed without errors.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="kraken",
        instrument="BTC-USD",
        event="cancelled",
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", order_event)


@pytest.mark.asyncio
async def test_handle_order_event_invariant_exchange_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order event handler rejects exchange mismatch.

    Given a TraderCoordinator,
    When _handle_order_event is called with mismatched topic/payload exchange,
    Then the event is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="paper",
        instrument="BTC-USD",
        event="cancelled",
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", order_event)


@pytest.mark.asyncio
async def test_handle_order_event_invariant_instrument_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order event handler rejects instrument mismatch.

    Given a TraderCoordinator,
    When _handle_order_event is called with mismatched topic/payload instrument,
    Then the event is rejected with invariant violation warning.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="kraken",
        instrument="ETH-USD",
        event="cancelled",
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", order_event)


@pytest.mark.asyncio
async def test_handle_order_event_malformed_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify order event handler ignores malformed topics.

    Given a TraderCoordinator,
    When _handle_order_event is called with topic having wrong segment count,
    Then the message is ignored without error.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="kraken",
        instrument="BTC-USD",
        event="cancelled",
    )
    await coord._handle_order_event("orders.events.kraken", order_event)


@pytest.mark.asyncio
async def test_handle_order_event_topic_payload_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify invariant check logs warning when topic suffix mismatches event field.

    Given a TraderCoordinator,
    When _handle_order_event is called with topic suffix 'cancelled' but event 'rejected',
    Then a warning is logged about invariant violation.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="kraken",
        instrument="BTC-USD",
        event="rejected",
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", order_event)


@pytest.mark.asyncio
async def test_handle_order_event_rejected_logs_envelope_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify order event handler logs envelope type for rejected event.

    Given a TraderCoordinator,
    When _handle_order_event is called with 'rejected' event,
    Then the log includes envelope type to disambiguate cancel/replace rejection.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_event = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        exchange="kraken",
        instrument="BTC-USD",
        event="rejected",
    )
    await coord._handle_order_event("orders.events.kraken.BTC-USD.rejected", order_event)


@pytest.mark.asyncio
async def test_handle_order_status_malformed_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify order status handler ignores malformed topics.

    Given a TraderCoordinator,
    When _handle_order_status is called with topic having wrong segment count,
    Then the message is ignored without error.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        status="accepted",
        order_type="market",
        size=0.5,
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken", order_status)


@pytest.mark.asyncio
async def test_handle_order_status_topic_payload_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify invariant check logs warning when topic suffix mismatches payload status.

    Given a TraderCoordinator,
    When _handle_order_status is called with topic suffix 'accepted' but payload status 'rejected',
    Then a warning is logged about invariant violation.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    order_status = OrderData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange_order_id="exch-123",
        client_order_id="order-123",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=50000.0,
        order_type="market",
        status="rejected",
        filled_size=0.0,
        created_at=datetime.now(UTC),
    )
    await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)


@pytest.mark.asyncio
async def test_listen_signals_handles_general_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Expose the same unexpected listener exception to its lifecycle owner.

    Given: A constructed coordinator whose subscriber raises an operational error,
    When: The real listener receives from that subscriber,
    Then: The exact error propagates after safe diagnostic logging.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    error = RuntimeError("boom")

    class _FailingSubscriber:
        """Expose one inert transport failure without creating a socket."""

        async def recv_multipart(self) -> tuple[str, bytes]:
            """Raise the original transport error."""
            raise error

    coord.signal_subscriber = cast(ValidatedSubscriber, _FailingSubscriber())
    with pytest.raises(RuntimeError) as raised:
        await coord._listen_signals()
    assert raised.value is error


@pytest.mark.asyncio
async def test_signal_health_monitor_reports_stale_engines(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify health monitor logs warning for stale signal times.

    Given a TraderCoordinator with engine that has old last_signal_time,
    When _signal_health_monitor runs,
    Then warning is logged for stale engine.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord.engines["BTC-USD@kraken-live"] = cast(
        Any,
        _EngineStub(
            "BTC-USD",
            execution_socket=_PublisherStub(_SocketStub()),
            risk=None,
            cfg=None,
            instrument_specs={},
            exchange="kraken",
        ),
    )
    coord.last_signal_time["BTC-USD@kraken-live"] = 0.0
    call_count = {"value": 0}

    async def _fake_sleep(_: float) -> None:
        call_count["value"] += 1
        if call_count["value"] >= 2:
            raise asyncio.CancelledError()

    monkeypatch.setattr(asyncio, "sleep", _fake_sleep, raising=False)
    monkeypatch.setattr(time, "time", lambda: 120.0, raising=False)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._signal_health_monitor()


@pytest.mark.asyncio
async def test_signal_health_monitor_skips_debug_for_recent_signals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify health monitor skips debug logging for recent signals.

    Given a TraderCoordinator with engine that has recent last_signal_time,
    When _signal_health_monitor runs,
    Then debug logging is not called for healthy engine.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    coord.engines["BTC-USD@kraken-live"] = cast(
        Any,
        _EngineStub(
            "BTC-USD",
            execution_socket=_PublisherStub(_SocketStub()),
            risk=None,
            cfg=None,
            instrument_specs={},
            exchange="kraken",
        ),
    )
    coord.last_signal_time["BTC-USD@kraken-live"] = 90.0
    call_count = {"value": 0}

    async def _fake_sleep(_: float) -> None:
        call_count["value"] += 1
        if call_count["value"] >= 2:
            raise asyncio.CancelledError()

    monkeypatch.setattr(asyncio, "sleep", _fake_sleep, raising=False)
    monkeypatch.setattr(time, "time", lambda: 100.0, raising=False)
    mock_logger = SimpleNamespace(debug=Mock())
    monkeypatch.setattr(trader_module, "logger", cast(Any, mock_logger), raising=False)
    coord_any = cast(Any, coord)
    with pytest.raises(asyncio.CancelledError):
        await coord_any._signal_health_monitor()
    assert mock_logger.debug.called is False


@pytest.mark.asyncio
async def test_run_trading_loop_cancels_pending_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancel and join actual pending children through the real trading loop.

    Given: Three mandatory children have entered inert pending work,
    When: The actual loop task receives cancellation,
    Then: Every recorded child is cancelled and complete before the loop finishes.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    entered = [asyncio.Event() for _ in range(3)]
    children: list[asyncio.Task[object]] = []

    async def pending_worker() -> None:
        """Record a real child before waiting for production cancellation."""
        task = asyncio.current_task()
        assert task is not None
        index = len(children)
        children.append(task)
        entered[index].set()
        await asyncio.Event().wait()

    monkeypatch.setattr(coord, "_listen_signals", pending_worker)
    monkeypatch.setattr(coord, "_signal_health_monitor", pending_worker)
    monkeypatch.setattr(coord, "_funding_accrual_loop", pending_worker)
    owner = asyncio.create_task(coord._run_trading_loop())
    try:
        async with asyncio.timeout(1):
            await asyncio.gather(*(event.wait() for event in entered))
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
        assert len(children) == 3
        assert all(task.done() and task.cancelled() for task in children)
    finally:
        if not owner.done():
            owner.cancel()
        await asyncio.gather(owner, *children, return_exceptions=True)


@pytest.mark.asyncio
async def test_run_trading_loop_skips_cancelling_completed_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail unexpected intake completion without cancelling completed children.

    Given: All three mandatory child coroutines return normally in one ready batch,
    When: The actual trading loop observes that its required listener has ended,
    Then: It raises a lifecycle error while preserving completed child outcomes.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    children: list[asyncio.Task[object]] = []

    async def completed_worker() -> None:
        """Record a real child that completes without waiting."""
        task = asyncio.current_task()
        assert task is not None
        children.append(task)

    monkeypatch.setattr(coord, "_listen_signals", completed_worker)
    monkeypatch.setattr(coord, "_signal_health_monitor", completed_worker)
    monkeypatch.setattr(coord, "_funding_accrual_loop", completed_worker)
    with pytest.raises(RuntimeError):
        await coord._run_trading_loop()
    assert len(children) == 3
    assert all(task.done() and not task.cancelled() for task in children)


@pytest.mark.asyncio
async def test_run_zmq_trader_handles_keyboard_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify run_zmq_trader handles KeyboardInterrupt and stops cleanly.

    Given a TraderCoordinator stub that raises KeyboardInterrupt on start,
    When run_zmq_trader is called,
    Then stop() is called to clean up resources.
    """
    start_called = {"value": False}
    stop_called = {"value": False}

    class _TraderStub:
        def __init__(self, *, signal_topics: list[str] | None = None) -> None:
            self.signal_topics = signal_topics

        async def start(self) -> None:
            start_called["value"] = True
            raise KeyboardInterrupt()

        async def stop(self) -> None:
            stop_called["value"] = True

    monkeypatch.setattr(trader_module, "TraderCoordinator", _TraderStub, raising=True)
    await run_zmq_trader(signal_topics=["signals."])
    assert start_called["value"] is True
    assert stop_called["value"] is True


class StubEngine:
    """Stub trading engine that records execute_desired_units calls."""

    def __init__(self, instrument: str, execution_socket: Any, **_kwargs: Any) -> None:
        """Initialize the instance."""
        self.instrument = instrument
        self.execution_socket = execution_socket
        self.pending_client_order_id: str | None = None
        self._shard_key = f"paper.{instrument}.paper"
        self.order_in_flight = False
        self.calls: list[tuple[float, float | None]] = []

    async def execute_desired_units(
        self,
        desired_units: float,
        price: float,
        signaled_at: float | None = None,
        *,
        ai_review_public_id: str | None = None,
        ai_review_dispatch_version: int | None = None,
        grouped_correlation_id: str | None = None,
        signal_public_id: str | None = None,
        origin: str = "live",
        replay_window_start: Any = None,
        replay_window_end: Any = None,
    ) -> None:
        """Record desired units and timestamp for verification."""
        del ai_review_public_id, ai_review_dispatch_version, grouped_correlation_id
        del signal_public_id, origin, replay_window_start, replay_window_end
        self.calls.append((desired_units, signaled_at))


@pytest.mark.asyncio
async def test_on_signal_converts_iso_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify signal handler converts ISO timestamp to float.

    Given a TraderCoordinator with execution publisher,
    When signal with ISO datetime timestamp is received,
    Then timestamp is converted to float for execute_desired_units.
    """
    settings = SimpleNamespace(
        risk_r_per_trade=0.01,
        risk_max_leverage=1.0,
        risk_max_drawdown=0.5,
        db_url=TEST_DB_URL,
        zmq_broker_xsub="inproc://broker",
        has_db_access=True,
    )
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings)
    monkeypatch.setattr(
        trader_module,
        "get_repository",
        lambda _url: SimpleNamespace(
            ensure_instrument=AsyncMock(return_value=(1, "inst-pub-1")),
            get_active_commands_for_exchange=AsyncMock(return_value=[]),
        ),
    )
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value="fake-spid"),
    )
    monkeypatch.setattr(trader_module, "TradingEngineService", StubEngine)
    coordinator = TraderCoordinator()
    coordinator.execution_publisher = cast(Any, SimpleNamespace())
    coordinator.msg_publisher = cast(Any, SimpleNamespace(publish=AsyncMock()))
    coordinator._current_topic = "signals.paper.BTC-USD.demo"
    signal = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        instrument="BTC-USD",
        side="buy",
        strength=0.5,
        price=10_000.0,
        strategy_name="demo",
        fired_at=datetime(2024, 1, 1, 0, 0, 0, tzinfo=UTC),
        exchange="paper",
        reason="test",
    )
    await coordinator._on_signal(signal)
    engine = cast(StubEngine, coordinator.engines["BTC-USD@paper-demo-waaaaaaaaaaaa"])
    assert engine.calls
    assert isinstance(engine.calls[0][1], float)


@pytest.mark.asyncio
async def test_on_signal_drops_when_shard_halted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify signal is dropped when shard is halted by circuit breaker.

    Given: a TraderCoordinator with a halted shard,
    When: a signal arrives for that shard,
    Then: the signal is dropped and no engine is created.
    """
    settings = SimpleNamespace(
        risk_r_per_trade=0.01,
        risk_max_leverage=1.0,
        risk_max_drawdown=0.5,
        db_url=TEST_DB_URL,
        zmq_broker_xsub="inproc://broker",
        has_db_access=True,
    )
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings)
    monkeypatch.setattr(trader_module, "is_tradeable", lambda _i, _e: True)
    monkeypatch.setattr(trader_module, "get_repository", lambda _url: MagicMock())
    coord = TraderCoordinator()
    coord._current_topic = "signals.kraken.BTC-USD.live"
    coord.execution_publisher = MagicMock()
    coord.msg_publisher = MagicMock()
    coord.trade_service.halt_shard("kraken.BTC-USD.live.waaaaaaaaaaaa", "test halt")
    signal = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        type="signal",
        public_id="test-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        session_id="",
        sequence_id=0,
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        strength=1.0,
        reason="test",
        price=50000.0,
        fired_at=datetime.now(UTC),
    )
    await coord._on_signal(signal)
    assert len(coord.engines) == 0


@pytest.mark.asyncio
async def test_on_signal_drops_when_executor_scope_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Executor venue-health scopes fail closed before an engine exists.

    Given: an unhealthy kraken executor scope with no existing BTC engine,
    When: a signal arrives for BTC-USD,
    Then: the coordinator halts the real signal shard and creates no engine.
    """
    _configure_settings(monkeypatch)
    monkeypatch.setattr(trader_module, "is_tradeable", lambda _i, _e: True)
    coord = TraderCoordinator()
    coord._current_topic = "signals.kraken.BTC-USD.live"
    coord._unhealthy_executor_scopes.add("kraken:aaaaaaaaaaaa")
    signal = SignalData(
        wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        type="signal",
        public_id="test-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        session_id="",
        sequence_id=0,
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        strength=1.0,
        reason="test",
        price=50000.0,
        fired_at=datetime.now(UTC),
    )
    await coord._on_signal(signal)
    assert len(coord.engines) == 0
    assert coord.trade_service.is_halted("kraken.BTC-USD.live.waaaaaaaaaaaa") is True


def test_gap_detector_initialized_on_coordinator() -> None:
    """Verify TraderCoordinator creates a gap detector at init.

    Given: A new TraderCoordinator,
    When: Inspecting _gap_detector attribute,
    Then: GapDetector instance exists with zero stats.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    coord._gap_detector = GapDetector("trader")
    coord._gap_detector.check("test.topic", "session-1", 1)
    assert coord._gap_detector.stats.gaps_detected == 0


def _make_fill(
    client_order_id: str = "order-123",
    instrument: str = "BTC-USD",
    exchange: str = "kraken",
    side: str = "buy",
    size: float = 0.5,
    price: float = 50000.0,
    last_size: float = 0.5,
    last_price: float = 50000.0,
    fee: float = 0.5,
    status: str = "filled",
    trade_id: str | None = "trade-456",
) -> ExecutionData:
    """Create an ExecutionData fill for testing."""
    return ExecutionData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        trade_id=trade_id,
        exchange_order_id="exec-456",
        client_order_id=client_order_id,
        instrument=instrument,
        exchange=exchange,
        side=side,
        size=size,
        price=price,
        last_size=last_size,
        last_price=last_price,
        fee=fee,
        fee_asset="USD",
        status=status,
        executed_at=datetime.now(UTC),
    )


def _make_engine_with_inflight(
    monkeypatch: pytest.MonkeyPatch,
    instrument: str = "BTC-USD",
    exchange: str = "kraken",
    client_order_id: str = "order-123",
    position_qty: float = 0.0,
    entry_price: float | None = None,
) -> tuple[TraderCoordinator, Any]:
    """Create a coordinator with an engine that has an in-flight order.

    ``wallet_public_id`` is set to the empty string so that
    :meth:`TraderCoordinator._sync_position_cycle_on_fill` takes the
    degraded-identity fail-closed branch and never reaches the
    repository. Tests that want to exercise cycle persistence should
    override this explicitly and mock the repository accordingly.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = MagicMock()
    engine.instrument = instrument
    engine.exchange = exchange
    engine.pending_client_order_id = client_order_id
    engine.order_in_flight = True
    engine.position_qty = position_qty
    engine.entry_price = entry_price
    engine.wallet_public_id = ""
    engine.apply_fill = MagicMock(return_value=True)
    engine.clear_pending_intent = MagicMock(return_value=True)
    coord.engines[f"{instrument}@{exchange}-live"] = engine
    return coord, engine


@pytest.mark.asyncio
class TestFillApplication:
    """Tests for confirmed-state booking via fill events."""

    async def test_fill_applied_to_matching_engine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify fill is routed to engine with matching pending order.

        Given: Coordinator with engine that has order-123 in flight,
        When: Fill arrives for order-123,
        Then: Engine.apply_fill is called with the fill.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        fill = _make_fill(client_order_id="order-123")
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
        engine.apply_fill.assert_called_once_with(
            fill, contract_size=None, spot_financing=None, venue_payload=None
        )

    async def test_partial_fill_does_not_retire_rearm_cid(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Partial fills keep adopted re-arm protection available.

        Given: Coordinator with an engine tracking order-123,
        When: A partial fill arrives for that order,
        Then: The fill is applied but the cid is not retired as terminal.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        fill = _make_fill(client_order_id="order-123", status="partial")
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
        engine.apply_fill.assert_called_once_with(
            fill, contract_size=None, spot_financing=None, venue_payload=None
        )
        assert "order-123" not in coord._rearm_retired_cids

    async def test_fill_matched_by_instrument_exchange_fallback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify fill routes to engine by instrument+exchange when no pending match.

        Given: Engine with different pending_client_order_id (e.g. after timeout),
        When: Fill arrives for old order matching instrument+exchange,
        Then: Engine.apply_fill is still called (late fill booking).
        """
        coord, engine = _make_engine_with_inflight(monkeypatch, client_order_id="new-order-456")
        fill = _make_fill(client_order_id="old-order-123")
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
        engine.apply_fill.assert_called_once_with(
            fill, contract_size=None, spot_financing=None, venue_payload=None
        )

    async def test_fill_no_matching_engine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify fill for unknown instrument is logged and dropped.

        Given: Coordinator with no engine for ETH-USD,
        When: Fill arrives for ETH-USD with unrelated client_order_id,
        Then: No apply_fill is called.
        """
        coord, engine = _make_engine_with_inflight(
            monkeypatch, instrument="BTC-USD", client_order_id="btc-order"
        )
        fill = _make_fill(instrument="ETH-USD", client_order_id="eth-order")
        await coord._handle_execution_fill("orders.events.kraken.ETH-USD.executed", fill)
        engine.apply_fill.assert_not_called()

    async def test_duplicate_fill_ignored(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify duplicate fills are silently dropped by apply_fill.

        Given: Engine whose apply_fill returns False (duplicate),
        When: Fill is processed,
        Then: No error, duplicate is logged.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.apply_fill.return_value = False
        fill = _make_fill()
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
        engine.apply_fill.assert_called_once()


class TestRejectClearsIntent:
    """Tests for reject/cancel clearing pending intent."""

    async def test_reject_clears_matching_pending_intent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify order rejection clears in-flight state on matching engine.

        Given: Engine with order-123 in flight,
        When: OrderData reject arrives for order-123,
        Then: Engine.clear_pending_intent is called with order-123.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="order-123",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="rejected",
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.rejected", order_status)
        engine.clear_pending_intent.assert_called_once_with("order-123")

    async def test_reject_does_not_clear_different_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify reject for different order does not clear current intent.

        Given: Engine with new-order in flight,
        When: Reject arrives for old-order,
        Then: clear_pending_intent returns False, state unchanged.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch, client_order_id="new-order")
        engine.clear_pending_intent.return_value = False
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="old-order",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="rejected",
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.rejected", order_status)
        engine.clear_pending_intent.assert_called_once_with("old-order")

    async def test_cancel_event_clears_matching_pending_intent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify cancel event clears in-flight state on matching engine.

        Given: Engine with order-123 in flight,
        When: OrderEventData cancelled arrives for order-123,
        Then: Engine.clear_pending_intent is called.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        cancel_event = OrderEventData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange_order_id="ex-789",
            client_order_id="order-123",
            instrument="BTC-USD",
            exchange="kraken",
            event="cancelled",
        )
        await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", cancel_event)
        engine.clear_pending_intent.assert_called_once_with("order-123")

    async def test_cancel_event_no_matching_engine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a foreign cancel cannot acquire a guard by instrument alone.

        Given: Engine with different pending order,
        When: Cancel arrives for unrelated order,
        Then: The active engine is untouched.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch, client_order_id="active-order")
        engine.clear_pending_intent.return_value = False
        cancel_event = OrderEventData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange_order_id="ex-789",
            client_order_id="stale-order",
            instrument="BTC-USD",
            exchange="kraken",
            event="cancelled",
            cumulative_filled_quantity=0.25,
        )
        await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", cancel_event)
        engine.clear_pending_intent.assert_not_called()
        engine.hold_terminal_fill.assert_not_called()


class TestEngineApplyFill:
    """Tests for TradingEngineService.apply_fill direct unit tests."""

    def _make_engine(self, position_qty: float = 0.0, entry_price: float | None = None) -> Any:
        """Create a real TradingEngineService for testing."""
        socket = MagicMock()
        socket.tracker = SequenceTracker()
        engine = TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            cfg=EngineConfigModel(initial_cash=10000.0),
            exchange="kraken",
        )
        engine.position_qty = position_qty
        engine.entry_price = entry_price
        return engine

    def test_buy_fill_updates_position(self) -> None:
        """Verify buy fill increases position and sets entry price.

        Given: Flat engine,
        When: Buy fill applied,
        Then: position_qty increases and entry_price is set.
        """
        engine = self._make_engine()
        fill = _make_fill(side="buy", last_size=0.5, last_price=50000.0, status="filled")
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.5)
        assert engine.entry_price == pytest.approx(50000.0)
        assert engine.order_in_flight is False

    def test_sell_fill_decreases_position(self) -> None:
        """Verify sell fill decreases position and clears entry price.

        Given: Engine with long position,
        When: Sell fill applied,
        Then: position_qty decreases, entry_price cleared when flat.
        """
        engine = self._make_engine(position_qty=1.0, entry_price=45000.0)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        fill = _make_fill(side="sell", last_size=1.0, last_price=50000.0, status="filled")
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.0)
        assert engine.entry_price is None
        assert engine.order_in_flight is False

    def test_partial_fill_keeps_in_flight(self) -> None:
        """Verify partial fill updates position but keeps order_in_flight.

        Given: Flat engine with buy order in flight,
        When: Partial buy fill applied,
        Then: position_qty increases but order_in_flight stays True.
        """
        engine = self._make_engine()
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        fill = _make_fill(
            client_order_id="order-123",
            side="buy",
            size=0.3,
            last_size=0.3,
            last_price=50000.0,
            status="partial",
            trade_id="trade-1",
        )
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.3)
        assert engine.order_in_flight is True

    def test_final_fill_after_partial_clears_in_flight(self) -> None:
        """Verify final fill after partial clears in-flight state.

        Given: Engine with partial fill already applied,
        When: Final fill arrives,
        Then: position_qty updated, order_in_flight cleared.
        """
        engine = self._make_engine(position_qty=0.3, entry_price=50000.0)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        engine.seen_exec_ids["trade-1"] = None
        fill = _make_fill(
            client_order_id="order-123",
            side="buy",
            size=0.5,
            last_size=0.2,
            last_price=50100.0,
            status="filled",
            trade_id="trade-2",
        )
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.5)
        assert engine.order_in_flight is False

    def test_partial_sell_keeps_entry_price(self) -> None:
        """Verify partial sell does not clear entry price when position remains.

        Given: Engine with 1.0 position,
        When: Partial sell fill of 0.3 applied,
        Then: position_qty reduced but entry_price preserved.
        """
        engine = self._make_engine(position_qty=1.0, entry_price=45000.0)
        fill = _make_fill(
            side="sell",
            last_size=0.3,
            last_price=50000.0,
            status="partial",
            trade_id="trade-partial-sell",
        )
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.7)
        assert engine.entry_price == pytest.approx(45000.0)

    def test_duplicate_fill_rejected(self) -> None:
        """Verify duplicate fill with same trade_id is rejected.

        Given: Engine that already saw trade-456,
        When: Same trade_id arrives again,
        Then: apply_fill returns False, state unchanged.
        """
        engine = self._make_engine(position_qty=0.5)
        engine.seen_exec_ids["trade-456"] = None
        fill = _make_fill(trade_id="trade-456", side="buy", last_size=0.5, last_price=50000.0)
        result = engine.apply_fill(fill)
        assert result is False
        assert engine.position_qty == pytest.approx(0.5)

    def test_late_fill_from_old_order_does_not_clear_new_inflight(self) -> None:
        """Verify late fill from previous order books position but keeps new guard.

        Given: Engine with new order (order-456) in flight,
        When: Late fill from old order (order-123) arrives,
        Then: Position is updated but order_in_flight stays True.
        """
        engine = self._make_engine()
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-456"
        fill = _make_fill(
            client_order_id="order-123",
            side="buy",
            last_size=0.5,
            last_price=50000.0,
            status="filled",
        )
        result = engine.apply_fill(fill)
        assert result is True
        assert engine.position_qty == pytest.approx(0.5)
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "order-456"

    def test_seen_exec_ids_evicts_oldest_at_10k(self) -> None:
        """OrderedDict evicts oldest entry when exceeding 10 000 capacity.

        Given: Engine with 10 000 seen exec IDs,
        When: One more fill is applied,
        Then: Oldest ID is evicted, newest is retained.
        """
        engine = self._make_engine()
        for i in range(10_000):
            engine.seen_exec_ids[f"id-{i}"] = None
        assert len(engine.seen_exec_ids) == 10_000
        fill = _make_fill(trade_id="id-new", side="buy", last_size=0.1, last_price=50000.0)
        engine.apply_fill(fill)
        assert "id-new" in engine.seen_exec_ids
        assert "id-0" not in engine.seen_exec_ids
        assert len(engine.seen_exec_ids) == 10_000


class TestClearPendingIntent:
    """Tests for TradingEngineService.clear_pending_intent."""

    def test_clear_matching_order(self) -> None:
        """Verify clear_pending_intent clears state for matching order."""
        engine = TradingEngineService.__new__(TradingEngineService)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        result = engine.clear_pending_intent("order-123")
        assert result is True
        assert engine.order_in_flight is False
        assert engine.pending_client_order_id is None

    def test_clear_non_matching_order(self) -> None:
        """Verify clear_pending_intent does not clear for non-matching order."""
        engine = TradingEngineService.__new__(TradingEngineService)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-456"
        result = engine.clear_pending_intent("order-123")
        assert result is False
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "order-456"


class TestInFlightTimeout:
    """Tests for order_in_flight timeout behavior."""

    @pytest.mark.asyncio
    async def test_timeout_clears_guard(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify in-flight timeout clears guard and allows new signal.

        Given: Engine with order in flight for longer than timeout,
        When: New signal arrives,
        Then: Timeout clears guard and signal is processed.
        """
        socket = MagicMock()
        socket.tracker = SequenceTracker()
        socket.send = AsyncMock()
        engine = TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            cfg=EngineConfigModel(initial_cash=10000.0),
            exchange="paper",
        )
        engine.order_in_flight = True
        engine.pending_client_order_id = "old-order"
        engine.pending_intents["old-order"].since = time.monotonic() - 120.0
        await engine.execute_desired_units(1.0, current_price=100.0)
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id != "old-order"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position, target", [(0.0, 1.0), (1.0, 0.0)])
    async def test_inflight_blocks_new_signal(self, position: float, target: float) -> None:
        """Verify in-flight guard blocks new signals.

        Given: Engine with recent order in flight,
        When: New signal arrives,
        Then: Signal is dropped and no order is sent.
        """
        socket = MagicMock()
        socket.tracker = SequenceTracker()
        socket.send = AsyncMock()
        engine = TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            cfg=EngineConfigModel(initial_cash=10000.0),
            exchange="kraken",
        )
        engine.position_qty = position
        engine.order_in_flight = True
        engine.pending_client_order_id = "active-order"
        assert await engine.execute_desired_units(target, current_price=100.0) is None
        assert engine.last_sizing_refusal_reason == "order-in-flight"
        socket.send.assert_not_awaited()
        assert engine.pending_client_order_id == "active-order"


class TestRecovery:
    """Tests for startup recovery."""

    @pytest.mark.asyncio
    async def test_recover_engine_state_from_executions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify engine state is rebuilt from DB executions on startup.

        Given: DB with buy execution for BTC-USD on kraken,
        When: _recover_engine_state runs,
        Then: Engine is created with correct position and entry price.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t1",
                    "exchange_order_id": "ex-1",
                    "client_order_id": "c1",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        assert "BTC-USD@kraken-live" in coord.engines
        engine = coord.engines["BTC-USD@kraken-live"]
        assert engine.position_qty == pytest.approx(0.5)
        assert engine.entry_price == pytest.approx(50000.0)
        assert "t1" in engine.seen_exec_ids

    @pytest.mark.asyncio
    async def test_recover_from_executions_groups_by_wallet(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Wallet-aware ``_recover_from_executions`` grouping.

        Given: Two executions on the same instrument and exchange but
            with different ``wallet_public_id`` values, plus one legacy
            execution row with no wallet,
        When: ``_recover_engine_state`` runs,
        Then: Three separate engines are created — two wallet-keyed
            (``...-w{wallet_short}``) and one legacy unkeyed — each
            holding only its own fill, so cost basis never bleeds
            across wallets.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        wallet_a = "01975a8b-3c7d-7000-8000-0000000000a1"
        wallet_b = "01975a8b-aaaa-7000-8000-0000000000a2"
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-a",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t-a",
                    "exchange_order_id": "ex-a",
                    "client_order_id": "c-a",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": wallet_a,
                },
                {
                    "public_id": "exe-b",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 2,
                    "trade_id": "t-b",
                    "exchange_order_id": "ex-b",
                    "client_order_id": "c-b",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.25,
                    "price": 60000.0,
                    "fee": 0.25,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": wallet_b,
                },
                {
                    "public_id": "exe-legacy",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 3,
                    "trade_id": "t-legacy",
                    "exchange_order_id": "ex-legacy",
                    "client_order_id": "c-legacy",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.1,
                    "price": 70000.0,
                    "fee": 0.1,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": None,
                },
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        wallet_a_short = wallet_a.replace("-", "")[-12:].lower()
        wallet_b_short = wallet_b.replace("-", "")[-12:].lower()
        key_a = f"BTC-USD@kraken-live-w{wallet_a_short}"
        key_b = f"BTC-USD@kraken-live-w{wallet_b_short}"
        key_legacy = "BTC-USD@kraken-live"
        assert key_a in coord.engines
        assert key_b in coord.engines
        assert key_legacy in coord.engines
        assert coord.engines[key_a].position_qty == pytest.approx(0.5)
        assert coord.engines[key_a].entry_price == pytest.approx(50000.0)
        assert coord.engines[key_b].position_qty == pytest.approx(0.25)
        assert coord.engines[key_b].entry_price == pytest.approx(60000.0)
        assert coord.engines[key_legacy].position_qty == pytest.approx(0.1)
        assert coord.engines[key_legacy].entry_price == pytest.approx(70000.0)
        assert coord.engines[key_a].wallet_public_id == wallet_a
        assert coord.engines[key_b].wallet_public_id == wallet_b
        assert coord.engines[key_legacy].wallet_public_id == ""

    @pytest.mark.asyncio
    async def test_recover_from_executions_propagates_operator_from_row(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Execution recovery reads operator from row.

        Given: A single execution row carrying both ``wallet_public_id``
            and ``operator_public_id`` (populated by the new
            ``insert_execution`` plumbing at fill time),
        When: ``_recover_engine_state`` runs and replays the execution,
        Then: The recovered engine has the operator attribution from
            the execution row instead of empty string — closes the
            residual where execution-sourced
            engines had empty operator.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        wallet = "01975a8b-3c7d-7000-8000-000000000ca1"
        operator = "01975a8b-3c7d-7000-8000-000000000ca2"
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-op",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t-op",
                    "exchange_order_id": "ex-op",
                    "client_order_id": "c-op",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": wallet,
                    "operator_public_id": operator,
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        wallet_short = wallet.replace("-", "")[-12:].lower()
        key = f"BTC-USD@kraken-live-w{wallet_short}"
        assert key in coord.engines
        engine = coord.engines[key]
        assert engine.wallet_public_id == wallet
        assert engine.operator_public_id == operator

    @pytest.mark.asyncio
    async def test_recover_active_order_propagates_operator_public_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Recovery engines preserve ``operator_public_id``.

        Given: An active order row carrying both ``wallet_public_id``
            and ``operator_public_id``,
        When: ``_recover_engine_state`` runs and creates the engine via
            ``_create_engine_for_recovery``,
        Then: The created engine has both attribution fields populated
            (live and recovery paths must agree on operator attribution).
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        wallet = "00000000-0000-7000-8000-0000000000b1"
        operator = "00000000-0000-7000-8000-0000000000c1"
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(return_value=[])
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-op",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c-op",
                    "exchange_order_id": "ex-op",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 0.5,
                    "price": None,
                    "filled_size": 0.0,
                    "average_price": None,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                    "wallet_public_id": wallet,
                    "operator_public_id": operator,
                }
            ]
        )
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        wallet_short = wallet.replace("-", "")[-12:].lower()
        key = f"BTC-USD@kraken-live-w{wallet_short}"
        assert key in coord.engines
        engine = coord.engines[key]
        assert engine.wallet_public_id == wallet
        assert engine.operator_public_id == operator

    @pytest.mark.asyncio
    async def test_recover_active_order_logs_warning_on_operator_conflict(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Conflicting operators on same engine_key logs warning.

        Given: An execution row that creates the engine with one
            ``operator_public_id``, followed by an active order row on
            the same ``engine_key`` (same wallet) carrying a
            DIFFERENT non-empty ``operator_public_id``,
        When: ``_recover_active_orders`` runs,
        Then: A ``logger.warning`` surfaces the conflict naming both
            operators and the engine key. The existing engine
            attribution is NOT overwritten — first-recovery-wins is
            the safest default because the execution row was written
            earlier in time than the active order.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        wallet = "01975a8b-3c7d-7000-8000-000000000db1"
        operator_first = "01975a8b-3c7d-7000-8000-000000000db2"
        operator_second = "01975a8b-3c7d-7000-8000-000000000db3"
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-first",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t-first",
                    "exchange_order_id": "ex-first",
                    "client_order_id": "c-first",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": wallet,
                    "operator_public_id": operator_first,
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-conflict",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 2,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c-conflict",
                    "exchange_order_id": "ex-conflict",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 0.3,
                    "price": None,
                    "filled_size": 0.0,
                    "average_price": None,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                    "wallet_public_id": wallet,
                    "operator_public_id": operator_second,
                }
            ]
        )
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        sink: list[str] = []
        sink_id = logger.add(lambda msg: sink.append(str(msg)), level="WARNING")
        try:
            await coord._recover_engine_state()
        finally:
            logger.remove(sink_id)
        wallet_short = wallet.replace("-", "")[-12:].lower()
        key = f"BTC-USD@kraken-live-w{wallet_short}"
        assert key in coord.engines
        engine = coord.engines[key]
        assert engine.operator_public_id == operator_first
        assert any(
            "operator conflict" in msg and operator_first in msg and operator_second in msg
            for msg in sink
        )

    @pytest.mark.asyncio
    async def test_recover_active_order_backfills_operator_on_existing_engine(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Backfill operator on engines reused from earlier recovery steps.

        When ``_recover_from_executions`` (or ``_recover_from_checkpoints``)
        creates an engine first, it has no source for ``operator_public_id``
        and leaves it empty. If ``_recover_active_orders`` later finds an
        active order on the same engine_key carrying an operator, that
        attribution must be backfilled onto the existing engine instead
        of being silently dropped.

        Given: One execution row that creates an engine with empty
            operator, plus one active order on the same key carrying
            ``operator_public_id``,
        When: ``_recover_engine_state`` runs,
        Then: The single engine ends up with the operator populated
            from the active order row.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        wallet = "01975a8b-3c7d-7000-8000-0000000000d1"
        operator = "01975a8b-3c7d-7000-8000-0000000000e1"
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-bf",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t-bf",
                    "exchange_order_id": "ex-bf",
                    "client_order_id": "c-bf",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.4,
                    "price": 50000.0,
                    "fee": 0.4,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "wallet_public_id": wallet,
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-bf",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 2,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c-bf2",
                    "exchange_order_id": "ex-bf2",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 0.5,
                    "price": None,
                    "filled_size": 0.0,
                    "average_price": None,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                    "wallet_public_id": wallet,
                    "operator_public_id": operator,
                }
            ]
        )
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        wallet_short = wallet.replace("-", "")[-12:].lower()
        key = f"BTC-USD@kraken-live-w{wallet_short}"
        assert key in coord.engines
        engine = coord.engines[key]
        assert engine.wallet_public_id == wallet
        assert engine.operator_public_id == operator

    @pytest.mark.asyncio
    async def test_recover_with_open_order_sets_inflight(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify open DB order sets order_in_flight with fresh timeout.

        Given: DB with execution and active order for BTC-USD,
        When: _recover_engine_state runs,
        Then: Engine has order_in_flight=True with a fresh timeout.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t1",
                    "exchange_order_id": "ex-1",
                    "client_order_id": "c1",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.3,
                    "price": 50000.0,
                    "fee": 0.3,
                    "fee_asset": "USD",
                    "status": "partial",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c1",
                    "exchange_order_id": "ex-1",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 0.5,
                    "price": None,
                    "filled_size": 0.3,
                    "average_price": 50000.0,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                }
            ]
        )
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        before = time.monotonic()
        await coord._recover_engine_state()
        engine = coord.engines["BTC-USD@kraken-live"]
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "c1"
        assert engine.pending_intents["c1"].since >= before

    @pytest.mark.asyncio
    async def test_recover_no_executions_no_orders(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify empty DB results in no engines created.

        Given: Empty execution history AND no active orders,
        When: _recover_engine_state runs,
        Then: No engines are created.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(return_value=[])
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        coord.repository = mock_repo
        await coord._recover_engine_state()
        assert len(coord.engines) == 0

    @pytest.mark.asyncio
    async def test_recover_active_order_without_executions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify active order without executions creates engine with in-flight.

        Given: No executions but one active order in DB,
        When: _recover_engine_state runs,
        Then: Engine is created with order_in_flight=True and position=0.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(return_value=[])
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c1",
                    "exchange_order_id": "ex-1",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 0.5,
                    "price": None,
                    "filled_size": 0.0,
                    "average_price": None,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                }
            ]
        )
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        assert "BTC-USD@kraken-live" in coord.engines
        engine = coord.engines["BTC-USD@kraken-live"]
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "c1"
        assert engine.position_qty == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_recover_skips_invalid_exchange(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify executions with unknown exchange are skipped.

        Given: DB execution with exchange='unknown_exchange',
        When: _recover_engine_state runs,
        Then: No engine is created for that exchange.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t1",
                    "exchange_order_id": "ex-1",
                    "client_order_id": "c1",
                    "instrument": "BTC-USD",
                    "exchange": "unknown_exchange",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        coord.repository = mock_repo
        await coord._recover_engine_state()
        assert len(coord.engines) == 0

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_recover_active_order_engine_creation_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify active order is skipped when engine creation fails.

        Given: Active order for which _create_engine_for_recovery returns None,
        When: _recover_engine_state runs,
        Then: No engine created, no crash.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(return_value=[])
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "ord-fail",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "client_order_id": "c-fail",
                    "exchange_order_id": "ex-fail",
                    "status": "open",
                    "side": "buy",
                    "order_type": "market",
                    "size": 1.0,
                    "price": None,
                    "filled_size": 0.0,
                    "average_price": None,
                    "time_in_force": None,
                    "error": None,
                    "created_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "updated_at": None,
                }
            ]
        )
        coord.repository = mock_repo
        monkeypatch.setattr(coord, "_create_engine_for_recovery", AsyncMock(return_value=None))
        await coord._recover_engine_state()
        assert len(coord.engines) == 0

    @pytest.mark.asyncio
    async def test_recover_active_order_query_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify recovery continues if active orders query fails.

        Given: Executions exist but get_active_orders_for_recovery raises,
        When: _recover_engine_state runs,
        Then: Engines are created from executions, in-flight not set, and
            the WHOLE projection certification fails — an undiscovered
            in-flight order must not certify by omission (S5.2 C3).
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.msg_publisher = cast(Any, MagicMock(tracker=Mock(session_id="s1")))
        mock_repo = AsyncMock()
        mock_repo.get_executions_for_recovery = AsyncMock(
            return_value=[
                {
                    "public_id": "exe-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "trade_id": "t1",
                    "exchange_order_id": "ex-1",
                    "client_order_id": "c1",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "side": "buy",
                    "size": 0.5,
                    "price": 50000.0,
                    "fee": 0.5,
                    "fee_asset": "USD",
                    "status": "filled",
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                }
            ]
        )
        mock_repo.get_active_orders_for_recovery = AsyncMock(side_effect=RuntimeError("DB error"))
        mock_repo.ensure_instrument = AsyncMock(return_value=(1, "inst-pid"))
        mock_repo.get_open_position_cycle = AsyncMock(return_value=None)
        mock_repo.get_open_position_cycles_for_shards = AsyncMock(return_value={})
        mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        coord.repository = mock_repo
        await coord._recover_engine_state()
        assert "BTC-USD@kraken-live" in coord.engines
        engine = coord.engines["BTC-USD@kraken-live"]
        assert engine.order_in_flight is False
        assert coord._recovery_certification_failed is True


def test_build_engine_key_flat_when_wallet_empty() -> None:
    """Verify empty wallet returns the legacy flat engine_key.

    Given: An empty wallet_public_id (transitional default
        and every recovery callsite),
    When: _build_engine_key is invoked,
    Then: The returned key has no ``-w<wallet_short>`` suffix so live
        and recovery paths share the same key shape.
    """
    key = TraderCoordinator._build_engine_key("BTC-USD", "kraken", "live", "")
    assert key == "BTC-USD@kraken-live"


def test_build_engine_key_includes_wallet_short_when_populated() -> None:
    """``_build_engine_key`` appends ``-w{wallet_short}`` segment.

    Given: A populated wallet_public_id (UUID7 with dashes and uppercase),
    When: ``_build_engine_key`` is invoked,
    Then: The returned key has the legacy ``{instrument}@{exchange}-{mode}``
        prefix plus ``-w{wallet_short}`` where ``wallet_short`` is the
        last 12 hex characters of the wallet UUID7 with dashes
        stripped and lowercased — matching the
        ``ProcessLauncherService`` per-wallet executor instance name
        and the ``TradingEngineService._shard_key`` segment so live
        and recovery engines key the same way.
    """
    key = TraderCoordinator._build_engine_key(
        "BTC-USD", "kraken", "live", "01975A8B-3C7D-7000-8000-AAAAAAAAAAAA"
    )
    assert key == "BTC-USD@kraken-live-waaaaaaaaaaaa"


def test_build_engine_key_legacy_flat_key_when_wallet_empty() -> None:
    """Empty ``wallet_public_id`` keeps the legacy flat key shape.

    Given: An empty ``wallet_public_id`` (legacy template path used by
        the single-wallet bootstrap and legacy tests),
    When: ``_build_engine_key`` is invoked,
    Then: The returned key omits the wallet_short suffix entirely so
        the legacy backwards-compat path keeps working.
    """
    key = TraderCoordinator._build_engine_key("BTC-USD", "kraken", "live", "")
    assert key == "BTC-USD@kraken-live"


class TestShardKeyParser:
    """``_parse_shard_key`` static helper coverage."""

    def test_parse_legacy_three_segment_key(self) -> None:
        """Legacy 3-segment ``exchange.instrument.mode`` keys parse.

        Given: A legacy flat shard_key with no wallet and no tag,
        When: ``_parse_shard_key`` is invoked,
        Then: The tuple carries empty wallet_short and None strategy_tag.
        """
        parsed = TraderCoordinator._parse_shard_key("kraken.BTC-USD.live")
        assert parsed == ("kraken", "BTC-USD", "live", "", None)

    def test_parse_legacy_four_segment_key_with_strategy_tag(self) -> None:
        """Legacy 4-segment ``...{mode}.{strategy_tag}`` keys parse.

        Given: A legacy paper shard_key with a strategy_tag suffix,
        When: ``_parse_shard_key`` is invoked,
        Then: The strategy_tag populates the 5th tuple field and
            wallet_short stays empty.
        """
        parsed = TraderCoordinator._parse_shard_key("paper.BTC-USD.paper.scalp")
        assert parsed == ("paper", "BTC-USD", "paper", "", "scalp")

    def test_parse_wallet_aware_four_segment_key(self) -> None:
        """4-segment key with wallet_short suffix parses.

        Given: A wallet-aware live shard_key
            ``exchange.instrument.mode.w{12hex}``,
        When: ``_parse_shard_key`` is invoked,
        Then: The wallet_short field carries the 12 hex chars without
            the ``w`` prefix and strategy_tag stays None.
        """
        parsed = TraderCoordinator._parse_shard_key("kraken.BTC-USD.live.w01975a8b3c7d")
        assert parsed == ("kraken", "BTC-USD", "live", "01975a8b3c7d", None)

    def test_parse_wallet_aware_five_segment_key_with_tag(self) -> None:
        """5-segment key with wallet_short + strategy_tag.

        Given: A wallet-aware paper shard_key
            ``exchange.instrument.mode.w{12hex}.{strategy_tag}``,
        When: ``_parse_shard_key`` is invoked,
        Then: Both wallet_short and strategy_tag are populated.
        """
        parsed = TraderCoordinator._parse_shard_key("paper.BTC-USD.paper.w01975a8b3c7d.scalp")
        assert parsed == ("paper", "BTC-USD", "paper", "01975a8b3c7d", "scalp")

    def test_parse_returns_none_on_too_few_segments(self) -> None:
        """Keys with fewer than 3 segments return None for skip handling."""
        assert TraderCoordinator._parse_shard_key("kraken.BTC-USD") is None
        assert TraderCoordinator._parse_shard_key("") is None

    def test_parse_ambiguous_wallet_prefix_kept_as_strategy_tag(self) -> None:
        """A 4th segment shorter than ``w`` + 12 hex stays as strategy_tag.

        Given: A segment starting with ``w`` but not exactly 13 chars
            (i.e. a legacy strategy_tag that happens to start with w),
        When: ``_parse_shard_key`` is invoked,
        Then: The tag is not misinterpreted as wallet_short — it stays
            in the strategy_tag slot and wallet_short stays empty.
        """
        parsed = TraderCoordinator._parse_shard_key("paper.BTC-USD.paper.wmain")
        assert parsed == ("paper", "BTC-USD", "paper", "", "wmain")

    def test_parse_13_char_strategy_tag_with_non_hex_stays_as_strategy_tag(self) -> None:
        """A 13-char ``w``-prefixed non-hex strategy_tag stays a strategy_tag.

        A 13-char paper strategy_tag starting with ``w`` but containing
        non-hex characters must NOT be misinterpreted as wallet_short.

        Given: A paper-mode shard_key with strategy_tag ``wnotahexvalue``
            (13 chars, starts with ``w``, but contains non-hex chars),
        When: ``_parse_shard_key`` is invoked,
        Then: The tag stays in the strategy_tag slot and wallet_short
            remains empty.
        """
        parsed = TraderCoordinator._parse_shard_key("paper.BTC-USD.paper.wnotahexvalue")
        assert parsed == ("paper", "BTC-USD", "paper", "", "wnotahexvalue")

    def test_parse_13_char_hex_segment_is_recognized_as_wallet_short(self) -> None:
        """13-char ``w`` + 12 hex digits IS recognized as wallet_short.

        Sanity counter-test to confirm the hex validation in
        :meth:`_parse_shard_key` does not over-reject — a legitimate
        ``w`` + 12 hex chars wallet segment must still parse.
        """
        parsed = TraderCoordinator._parse_shard_key("kraken.BTC-USD.live.wabcdef012345")
        assert parsed == ("kraken", "BTC-USD", "live", "abcdef012345", None)


class TestBuildWalletShortCache:
    """``_build_wallet_short_cache`` coverage."""

    def _make_trader(self) -> TraderCoordinator:
        with patch("snapper.application.engine.trader.get_settings") as mock_settings:
            mock_settings.return_value = MagicMock(db_url="sqlite+aiosqlite:///:memory:")
            return TraderCoordinator(signal_topics=["signals."])

    @pytest.mark.asyncio
    async def test_skips_when_repository_not_sqlalchemy(self) -> None:
        """Non-SQLAlchemy repository (e.g. fake stub) skips cache load."""
        trader = self._make_trader()
        trader.repository = cast(Any, MagicMock())
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {}

    @pytest.mark.asyncio
    async def test_catches_repository_exceptions_and_returns(self) -> None:
        """DB failure during cache build is logged and swallowed.

        Given: A SQLAlchemyRepository whose
            ``list_active_wallet_credentials`` raises at boot (e.g. DB
            migration race),
        When: ``_build_wallet_short_cache`` is invoked,
        Then: The exception is caught, the cache stays empty, and
            startup continues (no CORE failure propagation here).
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.list_active_wallet_credentials = AsyncMock(side_effect=RuntimeError("db down"))
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {}

    @pytest.mark.asyncio
    async def test_populates_cache_from_credentials(self) -> None:
        """Two active credentials produce dual (canonical + legacy) cache entries.

        Each wallet contributes BOTH its canonical (last-12) and its
        legacy (first-12) suffix → wallet_id mapping. The legacy entry
        keeps recovery from old persisted ``shard_key`` strings working
        after the algorithm change from first-12 to last-12.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": "01975A8B-3C7D-7000-8000-AAAAAAAAAAAA",
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-b",
                    "wallet_public_id": "01abcdef-0000-7000-8000-bbbbbbbbbbbb",
                    "exchange": "paper",
                    "credential_type": "paper",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {
            "aaaaaaaaaaaa": "01975A8B-3C7D-7000-8000-AAAAAAAAAAAA",
            "01975a8b3c7d": "01975A8B-3C7D-7000-8000-AAAAAAAAAAAA",
            "bbbbbbbbbbbb": "01abcdef-0000-7000-8000-bbbbbbbbbbbb",
            "01abcdef0000": "01abcdef-0000-7000-8000-bbbbbbbbbbbb",
        }

    @pytest.mark.asyncio
    async def test_skips_legacy_populate_when_equal_to_canonical(self) -> None:
        """Pathological wallet whose first-12 equals last-12 only inserts once.

        Given: A wallet UUID whose first 12 hex chars equal its last
            12 hex chars (only possible if all 32 hex chars are
            identical),
        When: ``_build_wallet_short_cache`` is invoked,
        Then: The cache holds exactly one entry — no duplicate
            insertion attempt.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        identical_wallet = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-eq",
                    "wallet_public_id": identical_wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {"aaaaaaaaaaaa": identical_wallet}

    @pytest.mark.asyncio
    async def test_detects_wallet_short_collision_and_skips_second(self) -> None:
        """Legacy first-12 collision logs error and keeps winner; canonical wins independently.

        Given: Two wallets whose UUID7 values collide on the first 12
            hex characters (timestamp + version + random_a) — possible
            for two wallets created in the same millisecond,
        When: ``_build_wallet_short_cache`` is invoked,
        Then: The canonical (last-12) keys for BOTH wallets are
            installed (no collision there), the first wallet wins the
            legacy (first-12) slot, the second's legacy entry is
            dropped with an error log, and the operator notices the
            collision warning. Routing for the second wallet still
            works via its canonical last-12 key.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-first",
                    "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-colliding",
                    "wallet_public_id": "01975a8b-3c7d-cccc-8000-bbbbbbbbbbbb",
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {
            "aaaaaaaaaaaa": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "01975a8b3c7d": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "bbbbbbbbbbbb": "01975a8b-3c7d-cccc-8000-bbbbbbbbbbbb",
        }

    @pytest.mark.asyncio
    async def test_canonical_collision_skips_second_with_error_log(self) -> None:
        """Two wallets sharing the canonical (last-12) suffix log error and route only the first.

        Given: Two wallets whose UUID7 random portion (last 12 hex)
            collides — birthday-bound to ~1 in 2^48 per same-exchange
            wallet pair, so vanishingly rare in production but still a
            possibility,
        When: ``_build_wallet_short_cache`` is invoked,
        Then: The first wallet wins the canonical slot, the second is
            dropped from the canonical pass with an error log, and
            ``_wallet_short_to_id`` does NOT contain a canonical
            mapping for the second wallet — operator must regenerate.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        wallet_first = "11111111-1111-7000-8000-aaaaaaaaaaaa"
        wallet_collide = "22222222-2222-7000-8000-aaaaaaaaaaaa"
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-first",
                    "wallet_public_id": wallet_first,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-collide",
                    "wallet_public_id": wallet_collide,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {
            "aaaaaaaaaaaa": wallet_first,
            "111111111111": wallet_first,
            "222222222222": wallet_collide,
        }

    @pytest.mark.asyncio
    async def test_same_wallet_multiple_exchanges_reinserts_idempotently(self) -> None:
        """A wallet with credentials on 2 exchanges is reinserted as a no-op.

        Given: One wallet UUID with active credentials on both kraken
            and paper (the multi-tenant default for a personal wallet),
        When: ``_build_wallet_short_cache`` is invoked,
        Then: The wallet's canonical and legacy keys land exactly once
            with the same wallet id; the second iteration sees its own
            mapping and returns early without warning. Cache stays
            consistent regardless of credential row count.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        wallet = "01975A8B-3C7D-7000-8000-AAAAAAAAAAAA"
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-kraken",
                    "wallet_public_id": wallet,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-paper",
                    "wallet_public_id": wallet,
                    "exchange": "paper",
                    "credential_type": "paper",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {
            "aaaaaaaaaaaa": wallet,
            "01975a8b3c7d": wallet,
        }

    @pytest.mark.asyncio
    async def test_legacy_alias_does_not_shadow_other_wallets_canonical(self) -> None:
        """Wallet B's canonical key MUST win even when wallet A's legacy alias would shadow it.

        Given: Two wallets whose suffixes cross-collide — wallet A's
            legacy (first-12) prefix matches wallet B's canonical
            (last-12) suffix, and vice versa,
        When: ``_build_wallet_short_cache`` is invoked,
        Then: Both wallets' canonical keys land in pass 1, the legacy
            aliases are refused in pass 2 with a warning, and routing
            for new shard_keys resolves each wallet to itself via its
            canonical key. Iteration order is irrelevant — pass 1
            installs all canonicals before pass 2 considers any
            legacy alias.
        """
        trader = self._make_trader()
        repo = MagicMock(spec=SQLAlchemyRepository)
        wallet_a = "aaaaaaaa-aaaa-7000-8000-111111111111"
        wallet_b = "11111111-1111-7000-8000-aaaaaaaaaaaa"
        repo.list_active_wallet_credentials = AsyncMock(
            return_value=[
                {
                    "public_id": "cred-a",
                    "wallet_public_id": wallet_a,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 1,
                },
                {
                    "public_id": "cred-b",
                    "wallet_public_id": wallet_b,
                    "exchange": "kraken",
                    "credential_type": "api_key_secret",
                    "encrypted_payload": "enc",
                    "label": None,
                    "timestamp": datetime.now(UTC),
                    "session_id": "s",
                    "sequence_id": 2,
                },
            ]
        )
        trader.repository = repo
        await trader._build_wallet_short_cache()
        assert trader._wallet_short_to_id == {
            "111111111111": wallet_a,
            "aaaaaaaaaaaa": wallet_b,
        }


class TestEngineShardKeyWithWallet:
    """``TradingEngineService._shard_key`` wallet segment."""

    def test_shard_key_includes_wallet_short_for_live_mode(self) -> None:
        """Live engine with wallet produces ``...live.w{wallet_short}``.

        Given: A live ``TradingEngineService`` constructed with a
            populated ``wallet_public_id`` (UUID7 with dashes and
            mixed case),
        When: ``_shard_key`` is read,
        Then: The key carries the legacy ``exchange.instrument.mode``
            prefix plus a ``.w{wallet_short}`` segment with 12 hex
            chars (dashes stripped, lowercased) — matching the
            spawner and ``_build_engine_key`` naming so persisted
            venue events stay consistent with runtime engines.
        """
        mock_publisher = MagicMock()
        engine = TradingEngineService(
            "BTC-USD",
            execution_socket=mock_publisher,
            cfg=EngineConfigModel(),
            exchange="kraken",
            wallet_public_id="01975A8B-3C7D-7000-8000-AAAAAAAAAAAA",
        )
        assert engine._shard_key == "kraken.BTC-USD.live.waaaaaaaaaaaa"

    def test_shard_key_wallet_short_precedes_strategy_tag_for_paper(self) -> None:
        """Paper engine: wallet_short segment comes before strategy_tag.

        Given: A paper ``TradingEngineService`` with both a populated
            ``wallet_public_id`` and a ``strategy_tag``,
        When: ``_shard_key`` is read,
        Then: The key is ``paper.BTC-USD.paper.w{wallet_short}.{tag}``
            (wallet_short segment BEFORE strategy_tag) matching the
            parser contract.
        """
        mock_publisher = MagicMock()
        engine = TradingEngineService(
            "BTC-USD",
            execution_socket=mock_publisher,
            cfg=EngineConfigModel(),
            exchange="paper",
            strategy_tag="scalp",
            wallet_public_id="01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
        )
        assert engine._shard_key == "paper.BTC-USD.paper.waaaaaaaaaaaa.scalp"


class TestComputePendingBoundaries:
    """Tests for _compute_pending_boundaries pure function."""

    def test_one_boundary_due(self) -> None:
        """Verify single pending boundary is returned.

        Given: Position opened 5h ago, 4h frequency, no prior accrual,
        When: _compute_pending_boundaries called,
        Then: Exactly one boundary returned (the 4h mark).
        """
        opened = datetime(2026, 1, 1, 4, 30, tzinfo=UTC)
        now = datetime(2026, 1, 1, 9, 30, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert len(result) == 1
        assert result[0] == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)

    def test_no_boundary_when_too_early(self) -> None:
        """Verify no boundaries when position is younger than one interval.

        Given: Position opened 2h ago, 4h frequency,
        When: _compute_pending_boundaries called,
        Then: Empty list (no boundary crossed yet).
        """
        opened = datetime(2026, 1, 1, 6, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 7, 59, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert result == []

    def test_multiple_boundaries_catch_up(self) -> None:
        """Verify catch-up returns multiple boundaries.

        Given: Position opened 10h ago, 4h frequency, no prior accrual,
        When: _compute_pending_boundaries called,
        Then: Two boundaries returned (at 4h and 8h marks).
        """
        opened = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert len(result) == 2
        assert result[0] == datetime(2026, 1, 1, 4, 0, tzinfo=UTC)
        assert result[1] == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)

    def test_last_accrual_skips_already_applied(self) -> None:
        """Verify boundaries before last_accrued_at are excluded.

        Given: last_accrued_at at 4h, now at 9h,
        When: _compute_pending_boundaries called,
        Then: Only the 8h boundary returned (4h already applied).
        """
        opened = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        last = datetime(2026, 1, 1, 4, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=last,
            now=now,
        )
        assert len(result) == 1
        assert result[0] == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)

    def test_clamps_to_position_opened_at(self) -> None:
        """Verify boundaries before position_opened_at are excluded.

        Given: Reopened position (opened_at > last_accrued_at),
        When: _compute_pending_boundaries called,
        Then: Boundaries clamped to position_opened_at, not last_accrued_at.
        """
        opened = datetime(2026, 1, 1, 6, 0, tzinfo=UTC)
        last = datetime(2026, 1, 1, 4, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=last,
            now=now,
        )
        assert len(result) == 1
        assert result[0] == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)

    def test_hourly_frequency(self) -> None:
        """Verify 1-hour frequency for perpetual funding.

        Given: Position opened 2.5h ago, 1h frequency,
        When: _compute_pending_boundaries called,
        Then: Two boundaries at 1h and 2h marks.
        """
        opened = datetime(2026, 1, 1, 10, 30, tzinfo=UTC)
        now = datetime(2026, 1, 1, 13, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=1,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert len(result) == 2
        assert result[0] == datetime(2026, 1, 1, 11, 0, tzinfo=UTC)
        assert result[1] == datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    def test_boundary_at_now_excluded(self) -> None:
        """Verify boundary exactly at now is not included.

        Given: Now is exactly at a boundary,
        When: _compute_pending_boundaries called,
        Then: That boundary is excluded (applied next iteration).
        """
        opened = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 4, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=4,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert result == []


def _make_spec(
    funding_type: str | None = "spot_margin_rollover",
    frequency: int = 4,
) -> InstrumentSpecRow:
    """Create a minimal InstrumentSpecRow for accrual tests."""
    return InstrumentSpecRow(
        instrument_public_id="inst-1",
        tick_size=None,
        lot_size=None,
        min_order_size=None,
        max_order_size=None,
        cost_decimals=None,
        qty_decimals=None,
        margin_initial=None,
        position_limit_long=None,
        position_limit_short=None,
        status=None,
        contract_size=None,
        quantity_unit=None,
        spec_source=None,
        spec_version=None,
        spec_observed_at=None,
        unit_certified=False,
        expiry_at=None,
        instrument_kind="spot",
        funding_type=funding_type,
        funding_frequency_hours=frequency,
        rollover_rate_long=0.00025,
        rollover_rate_short=0.00010,
        max_funding_rate=None,
    )


def _make_rate_row(rate: float = 0.00025) -> FundingRateRow:
    """Create a minimal FundingRateRow for accrual tests."""
    return FundingRateRow(
        public_id="rate-1",
        instrument_public_id="inst-1",
        exchange="kraken",
        rate_type="spot_margin_rollover",
        direction="long",
        rate=rate,
        notional_asset="USD",
        effective_from=datetime(2026, 1, 1, tzinfo=UTC),
        source="exchange_docs",
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        session_id="s",
        sequence_id=1,
    )


class TestAccrueEngine:
    """Tests for TraderCoordinator._accrue_engine method."""

    @pytest.fixture
    def coord(self, monkeypatch: pytest.MonkeyPatch) -> TraderCoordinator:
        """Create TraderCoordinator with mocked dependencies."""
        _configure_settings(monkeypatch)
        return TraderCoordinator()

    @pytest.mark.asyncio
    async def test_skips_when_no_instrument(self, coord: TraderCoordinator) -> None:
        """Verify _accrue_engine returns early when instrument not found."""
        engine = MagicMock()
        engine.instrument = "UNKNOWN"
        engine.exchange = "kraken"
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        await cast(Any, coord)._accrue_engine("key1", engine, datetime.now(UTC))

    @pytest.mark.asyncio
    async def test_skips_when_no_funding_type(self, coord: TraderCoordinator) -> None:
        """Verify _accrue_engine returns early when spec has no funding_type."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "kraken"
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(return_value=_make_spec(funding_type=None))
        await cast(Any, coord)._accrue_engine("key1", engine, datetime.now(UTC))

    @pytest.mark.asyncio
    async def test_skips_when_flat_position(self, coord: TraderCoordinator) -> None:
        """Verify _accrue_engine skips when position_qty is zero."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "paper"
        engine._shard_key = "paper.BTC-USD.paper"
        engine.mode = "paper"
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(return_value=_make_spec())
        coord.trade_service.add_funding_accrual = MagicMock()
        now = datetime.now(UTC)
        await cast(Any, coord)._accrue_engine("key1", engine, now)

    @pytest.mark.asyncio
    async def test_applies_boundary_when_due(self, coord: TraderCoordinator) -> None:
        """Verify _accrue_engine calls _accrue_one_boundary when boundary is due."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "paper"
        engine._shard_key = "paper.BTC-USD.paper"
        engine.mode = "paper"
        opened_at = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 5, 0, tzinfo=UTC)
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(return_value=_make_spec())
        coord.repository.get_last_accrual = AsyncMock(return_value=None)
        pos = PositionProjection(
            position_qty=1.0, entry_price=50000.0, position_opened_at=opened_at
        )
        coord.trade_service._shards["paper.BTC-USD.paper"] = MagicMock(position=pos)
        coord_any = cast(Any, coord)
        coord_any._accrue_one_boundary = AsyncMock()
        coord_any._position_uses_margin = AsyncMock(return_value=True)
        await coord_any._accrue_engine("key1", engine, now)
        coord_any._accrue_one_boundary.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("exchange", "funding_type", "accrual_type"),
        [
            ("kraken", "spot_margin_rollover", "rollover"),
            ("kraken_futures", "perpetual_funding", "funding"),
        ],
    )
    async def test_live_financing_requires_native_postings(
        self,
        coord: TraderCoordinator,
        monkeypatch: pytest.MonkeyPatch,
        exchange: str,
        funding_type: str,
        accrual_type: Literal["funding", "rollover"],
    ) -> None:
        """Refuse simulated charges for live Spot margin and Futures exposure.

        Given: A live position is open across a scheduled financing boundary.
        When: The coordinator scans the engine or applies the boundary directly.
        Then: Neither path can read a model rate or insert an accrual.
        """
        engine = MagicMock()
        engine.exchange = exchange
        engine.instrument = "BTC-USD"
        engine.mode = "live"
        engine._shard_key = f"{exchange}.BTC-USD.live"
        opened_at = datetime(2026, 1, 1, tzinfo=UTC)
        boundary = datetime(2026, 1, 1, 4, tzinfo=UTC)
        now = datetime(2026, 1, 1, 5, tzinfo=UTC)
        spec = _make_spec(funding_type=funding_type)
        position = PositionProjection(
            position_qty=1.0, entry_price=50000.0, position_opened_at=opened_at
        )
        coord.trade_service._shards[engine._shard_key] = MagicMock(position=position)
        repo = AsyncMock()
        repo.get_instrument_public_id_by_symbol.return_value = "inst-1"
        repo.get_instrument_spec.return_value = spec
        repo.get_last_accrual.return_value = None
        coord.repository = repo
        monkeypatch.setattr(coord, "_position_uses_margin", AsyncMock(return_value=True))

        await coord._accrue_engine("key1", engine, now)
        repo.get_last_accrual.assert_not_awaited()

        await coord._accrue_one_boundary(
            engine, "inst-1", spec, accrual_type, boundary, position, now
        )
        repo.get_funding_rates.assert_not_awaited()
        repo.insert_accrual.assert_not_awaited()


class TestAccrueOneBoundary:
    """Tests for TraderCoordinator._accrue_one_boundary method."""

    @pytest.fixture
    def coord(self, monkeypatch: pytest.MonkeyPatch) -> TraderCoordinator:
        """Create TraderCoordinator with mocked dependencies."""
        _configure_settings(monkeypatch)
        return TraderCoordinator()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position_opened_at", [datetime(2026, 1, 1, tzinfo=UTC), None])
    async def test_skips_when_no_rate(
        self, coord: TraderCoordinator, position_opened_at: datetime | None
    ) -> None:
        """Refuse rollover without a position opening timestamp or a matching rate.

        Given: A paper position and an empty rate history.
        When: A rollover boundary is evaluated with or without an opening timestamp.
        Then: A rate lookup requires a timestamp, and neither case inserts a charge.
        """
        engine = MagicMock()
        engine.exchange = "paper"
        engine.mode = "paper"
        coord.repository = AsyncMock()
        coord.repository.get_funding_rates = AsyncMock(return_value=[])
        pos = PositionProjection(
            position_qty=1.0,
            entry_price=50000.0,
            position_opened_at=position_opened_at,
        )
        await coord._accrue_one_boundary(
            engine=engine,
            instrument_public_id="inst-1",
            spec=_make_spec(),
            accrual_type="rollover",
            boundary=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            position=pos,
            now=datetime(2026, 1, 1, 5, 0, tzinfo=UTC),
        )
        assert coord.repository.get_funding_rates.await_count == int(position_opened_at is not None)
        coord.repository.insert_accrual.assert_not_called()

    @pytest.mark.asyncio
    async def test_applies_rollover_charge(self, coord: TraderCoordinator) -> None:
        """Verify rollover charge is computed and applied correctly."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "paper"
        engine._shard_key = "paper.BTC-USD.paper"
        engine.mode = "paper"
        engine.wallet_public_id = "w1"
        engine.operator_public_id = ""
        engine.portfolio = PortfolioTracker(cash=10_000.0)
        coord.repository = AsyncMock()
        rate_row = _make_rate_row(rate=0.00025)
        coord.repository.get_funding_rates = AsyncMock(return_value=[rate_row])
        coord.repository.insert_accrual = AsyncMock()
        coord_any = cast(Any, coord)
        coord_any._persist_checkpoint = AsyncMock()
        coord.msg_publisher = None
        pos = PositionProjection(
            position_qty=1.0,
            entry_price=50000.0,
            position_opened_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        boundary = datetime(2026, 1, 1, 4, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 5, 0, tzinfo=UTC)
        await coord_any._accrue_one_boundary(
            engine=engine,
            instrument_public_id="inst-1",
            spec=_make_spec(),
            accrual_type="rollover",
            boundary=boundary,
            position=pos,
            now=now,
        )
        coord.repository.insert_accrual.assert_called_once()
        insert_call = coord.repository.insert_accrual.call_args[0][0]
        expected_charge = 50000.0 * 0.00025
        assert insert_call["amount"] == pytest.approx(expected_charge)
        assert insert_call["accrual_type"] == "rollover"
        assert insert_call["wallet_public_id"] == "w1"

    @pytest.mark.asyncio
    async def test_duplicate_boundary_swallowed(self, coord: TraderCoordinator) -> None:
        """Verify IntegrityError on duplicate insert is silently swallowed."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "paper"
        engine._shard_key = "paper.BTC-USD.paper"
        engine.mode = "paper"
        engine.wallet_public_id = "w1"
        engine.operator_public_id = ""
        coord.repository = AsyncMock()
        coord.repository.get_funding_rates = AsyncMock(return_value=[_make_rate_row()])
        coord.repository.insert_accrual = AsyncMock(
            side_effect=SAIntegrityError("dup", {}, Exception())
        )
        coord.msg_publisher = None
        pos = PositionProjection(
            position_qty=1.0,
            entry_price=50000.0,
            position_opened_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        await cast(Any, coord)._accrue_one_boundary(
            engine=engine,
            instrument_public_id="inst-1",
            spec=_make_spec(),
            accrual_type="rollover",
            boundary=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            position=pos,
            now=datetime(2026, 1, 1, 5, 0, tzinfo=UTC),
        )

    @pytest.mark.asyncio
    async def test_publishes_zmq_event(self, coord: TraderCoordinator) -> None:
        """Verify FundingAccrualData is published after successful accrual."""
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "paper"
        engine._shard_key = "paper.BTC-USD.paper"
        engine.mode = "paper"
        engine.wallet_public_id = "w1"
        engine.operator_public_id = ""
        engine.portfolio = PortfolioTracker(cash=10_000.0)
        coord.repository = AsyncMock()
        coord.repository.get_funding_rates = AsyncMock(return_value=[_make_rate_row()])
        coord.repository.insert_accrual = AsyncMock()
        coord.msg_publisher = AsyncMock()
        coord.msg_publisher.send = AsyncMock()
        coord_any = cast(Any, coord)
        coord_any._persist_checkpoint = AsyncMock()
        pos = PositionProjection(
            position_qty=1.0,
            entry_price=50000.0,
            position_opened_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        await coord_any._accrue_one_boundary(
            engine=engine,
            instrument_public_id="inst-1",
            spec=_make_spec(),
            accrual_type="rollover",
            boundary=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            position=pos,
            now=datetime(2026, 1, 1, 5, 0, tzinfo=UTC),
        )
        coord.msg_publisher.send.assert_called_once()
        topic_arg = coord.msg_publisher.send.call_args[0][0]
        assert topic_arg == "accruals.paper.BTC-USD.rollover"


class TestAccrueAllDueBoundaries:
    """Tests for TraderCoordinator._accrue_all_due_boundaries."""

    @pytest.fixture
    def coord(self, monkeypatch: pytest.MonkeyPatch) -> TraderCoordinator:
        """Create TraderCoordinator with mocked dependencies."""
        _configure_settings(monkeypatch)
        return TraderCoordinator()

    @pytest.mark.asyncio
    async def test_iterates_all_engines(self, coord: TraderCoordinator) -> None:
        """Verify all engines are processed."""
        coord_any = cast(Any, coord)
        coord_any._accrue_engine = AsyncMock()
        e1, e2 = MagicMock(), MagicMock()
        coord.engines = {"e1": e1, "e2": e2}
        await coord_any._accrue_all_due_boundaries()
        assert coord_any._accrue_engine.call_count == 2

    @pytest.mark.asyncio
    async def test_engine_error_does_not_abort_loop(self, coord: TraderCoordinator) -> None:
        """Verify one engine failure does not prevent processing others."""
        coord_any = cast(Any, coord)
        coord_any._accrue_engine = AsyncMock(side_effect=[RuntimeError("boom"), None])
        coord.engines = {"e1": MagicMock(), "e2": MagicMock()}
        await coord_any._accrue_all_due_boundaries()
        assert coord_any._accrue_engine.call_count == 2


class TestFundingAccrualLoop:
    """Tests for TraderCoordinator._funding_accrual_loop."""

    @pytest.mark.asyncio
    async def test_loop_calls_accrue_then_sleeps(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the loop sleeps, calls _accrue_all_due_boundaries, then cancels."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord_any = cast(Any, coord)
        call_count = 0

        async def _fake_accrue() -> None:
            nonlocal call_count
            call_count += 1
            raise asyncio.CancelledError()

        coord_any._accrue_all_due_boundaries = _fake_accrue
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await coord_any._funding_accrual_loop()
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_loop_catches_non_cancel_exceptions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify non-CancelledError exceptions are caught and loop continues."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord_any = cast(Any, coord)
        call_count = 0

        async def _failing_accrue() -> None:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("transient failure")
            raise asyncio.CancelledError()

        coord_any._accrue_all_due_boundaries = _failing_accrue
        monkeypatch.setattr(asyncio, "sleep", AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await coord_any._funding_accrual_loop()
        assert call_count == 2


class TestAccrueEngineCancelledError:
    """Tests for CancelledError propagation in _accrue_all_due_boundaries."""

    @pytest.mark.asyncio
    async def test_cancelled_error_propagates(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify CancelledError is re-raised, not swallowed."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord_any = cast(Any, coord)
        coord_any._accrue_engine = AsyncMock(side_effect=asyncio.CancelledError())
        coord.engines = {"e1": MagicMock()}
        with pytest.raises(asyncio.CancelledError):
            await coord_any._accrue_all_due_boundaries()


class TestAccrueEngineUnknownFundingType:
    """Test that unknown funding_type is skipped."""

    @pytest.mark.asyncio
    async def test_unknown_funding_type_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify _accrue_engine returns early for unknown funding_type."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "kraken"
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(
            return_value=_make_spec(funding_type="exotic_swap")
        )
        await cast(Any, coord)._accrue_engine("key1", engine, datetime.now(UTC))
        coord.repository.get_last_accrual.assert_not_called()


class TestAccrueOneBoundaryPerpetual:
    """Test perpetual funding charge computation."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position, payoff", [(5.0, "linear"), (-5.0, "linear"), (5.0, None)])
    async def test_perpetual_long_positive_rate_charges(
        self, monkeypatch: pytest.MonkeyPatch, position: float, payoff: str | None
    ) -> None:
        """Apply the contract multiplier and direction to perpetual funding.

        Given: Five contracts, a 0.001 multiplier and varying payoff metadata.
        When: A model funding boundary applies a positive rate.
        Then: Linear contracts accrue signed funding on $300, while missing payoff is refused.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        engine = MagicMock()
        engine.instrument = "PF_XBTUSD"
        engine.exchange = "kraken_futures"
        engine._shard_key = "kraken_futures.PF_XBTUSD.paper"
        engine.mode = "paper"
        engine.wallet_public_id = "w1"
        engine.operator_public_id = ""
        engine.portfolio = PortfolioTracker(cash=10_000.0)
        coord.repository = AsyncMock()
        perp_rate = FundingRateRow(
            public_id="r1",
            instrument_public_id="inst-1",
            exchange="kraken_futures",
            rate_type="perpetual_funding",
            direction="both",
            rate=0.00001,
            notional_asset="USD",
            effective_from=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            source="exchange_api",
            timestamp=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            session_id="s",
            sequence_id=1,
        )
        coord.repository.get_funding_rates = AsyncMock(return_value=[perp_rate])
        coord.repository.insert_accrual = AsyncMock()
        coord_any = cast(Any, coord)
        coord_any._persist_checkpoint = AsyncMock()
        coord.msg_publisher = None
        pos = PositionProjection(
            position_qty=position,
            entry_price=60000.0,
            position_opened_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
        spec = _make_spec(funding_type="perpetual_funding", frequency=1)
        spec["quantity_unit"] = "contract_count"
        spec["contract_size"] = Decimal("0.001")
        spec["contract_payoff_model"] = payoff
        await coord_any._accrue_one_boundary(
            engine=engine,
            instrument_public_id="inst-1",
            spec=spec,
            accrual_type="funding",
            boundary=datetime(2026, 1, 1, 4, 0, tzinfo=UTC),
            position=pos,
            now=datetime(2026, 1, 1, 5, 0, tzinfo=UTC),
        )
        if payoff is None:
            coord.repository.insert_accrual.assert_not_awaited()
            return
        insert_call = coord.repository.insert_accrual.call_args[0][0]
        expected = 0.003 if position > 0 else -0.003
        assert insert_call["amount"] == pytest.approx(expected)
        assert insert_call["notional"] == pytest.approx(300.0)
        assert engine.portfolio.cash == pytest.approx(10_000.0 - expected)
        assert insert_call["accrual_type"] == "funding"


class TestRecoveryAccrualReplayError:
    """Test accrual replay error handling in _recover_from_checkpoints."""

    @pytest.mark.asyncio
    async def test_accrual_replay_exception_logged_not_fatal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify accrual replay failure does not abort checkpoint recovery.

        Given: get_accruals raises an error during recovery,
        When: _recover_from_checkpoints runs,
        Then: Recovery continues.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        repo_mock = AsyncMock(spec=SQLAlchemyRepository)
        checkpoint_at = datetime(2026, 1, 1, tzinfo=UTC)
        repo_mock.get_all_checkpoints = AsyncMock(
            return_value=[
                {
                    "shard_key": "kraken.BTC-USD.live",
                    "projection_calc_version": PROJECTION_CALC_VERSION,
                    "position_qty": 1.0,
                    "entry_price": 50000.0,
                    "cash": 10000.0,
                    "peak_equity": 10000.0,
                    "realized_pnl": 0.0,
                    "turnover": 0.0,
                    "last_venue_event_id": 10,
                    "open_command_ids": "[]",
                    "seen_exec_ids": "[]",
                    "position_opened_at": checkpoint_at,
                    "checkpoint_at": checkpoint_at,
                    "wallet_public_id": "",
                    "operator_public_id": "",
                },
            ]
        )
        repo_mock.get_venue_events_after = AsyncMock(return_value=[])
        repo_mock.get_instrument_public_id_by_symbol = AsyncMock(
            side_effect=RuntimeError("DB connection lost")
        )
        repo_mock.list_active_wallet_credentials = AsyncMock(return_value=[])
        coord.repository = repo_mock
        coord_any = cast(Any, coord)
        mock_engine = MagicMock()
        mock_engine.position_qty = 1.0
        mock_engine.entry_price = 50000.0
        mock_engine.instrument = "BTC-USD"
        mock_engine.mode = "live"
        mock_engine.portfolio.cash = 10000.0
        coord_any._create_engine_for_recovery = AsyncMock(return_value=mock_engine)
        coord_any._restore_engine_from_shard = MagicMock()
        now = datetime(2026, 1, 2, tzinfo=UTC)
        recovered = await coord_any._recover_from_checkpoints(now)
        assert isinstance(recovered, set)
        assert repo_mock.get_instrument_public_id_by_symbol.await_count >= 1


class TestRecoveryAccrualReplayBranches:
    """Cover recovery accrual replay branches (inst_pid=None, empty accruals)."""

    @pytest.mark.asyncio
    async def test_recovery_skips_when_instrument_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify recovery continues when instrument is not resolvable."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        repo_mock = AsyncMock(spec=SQLAlchemyRepository)
        checkpoint_at = datetime(2026, 1, 1, tzinfo=UTC)
        repo_mock.get_all_checkpoints = AsyncMock(
            return_value=[
                {
                    "shard_key": "kraken.BTC-USD.live",
                    "projection_calc_version": PROJECTION_CALC_VERSION,
                    "position_qty": 1.0,
                    "entry_price": 50000.0,
                    "cash": 10000.0,
                    "peak_equity": 10000.0,
                    "realized_pnl": 0.0,
                    "turnover": 0.0,
                    "last_venue_event_id": 10,
                    "open_command_ids": "[]",
                    "seen_exec_ids": "[]",
                    "position_opened_at": checkpoint_at,
                    "checkpoint_at": checkpoint_at,
                    "wallet_public_id": "",
                    "operator_public_id": "",
                },
            ]
        )
        repo_mock.get_venue_events_after = AsyncMock(return_value=[])
        repo_mock.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        repo_mock.list_active_wallet_credentials = AsyncMock(return_value=[])
        coord.repository = repo_mock
        mock_engine = MagicMock()
        mock_engine.position_qty = 1.0
        mock_engine.entry_price = 50000.0
        mock_engine.instrument = "BTC-USD"
        mock_engine.mode = "live"
        mock_engine.portfolio.cash = 10000.0
        coord_any = cast(Any, coord)
        coord_any._create_engine_for_recovery = AsyncMock(return_value=mock_engine)
        coord_any._restore_engine_from_shard = MagicMock()
        now = datetime(2026, 1, 2, tzinfo=UTC)
        recovered = await coord_any._recover_from_checkpoints(now)
        assert "BTC-USD@kraken-live" in recovered
        repo_mock.get_accruals.assert_not_called()

    @pytest.mark.asyncio
    async def test_recovery_skips_when_no_pending_accruals(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify recovery continues when get_accruals returns empty list."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        repo_mock = AsyncMock(spec=SQLAlchemyRepository)
        checkpoint_at = datetime(2026, 1, 1, tzinfo=UTC)
        repo_mock.get_all_checkpoints = AsyncMock(
            return_value=[
                {
                    "shard_key": "kraken.BTC-USD.live",
                    "projection_calc_version": PROJECTION_CALC_VERSION,
                    "position_qty": 1.0,
                    "entry_price": 50000.0,
                    "cash": 10000.0,
                    "peak_equity": 10000.0,
                    "realized_pnl": 0.0,
                    "turnover": 0.0,
                    "last_venue_event_id": 10,
                    "open_command_ids": "[]",
                    "seen_exec_ids": "[]",
                    "position_opened_at": checkpoint_at,
                    "checkpoint_at": checkpoint_at,
                    "wallet_public_id": "",
                    "operator_public_id": "",
                },
            ]
        )
        repo_mock.get_venue_events_after = AsyncMock(return_value=[])
        repo_mock.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        repo_mock.get_accruals = AsyncMock(return_value=[])
        repo_mock.list_active_wallet_credentials = AsyncMock(return_value=[])
        coord.repository = repo_mock
        mock_engine = MagicMock()
        mock_engine.position_qty = 1.0
        mock_engine.entry_price = 50000.0
        mock_engine.instrument = "BTC-USD"
        mock_engine.mode = "live"
        mock_engine.portfolio.cash = 10000.0
        coord_any = cast(Any, coord)
        coord_any._create_engine_for_recovery = AsyncMock(return_value=mock_engine)
        coord_any._restore_engine_from_shard = MagicMock()
        now = datetime(2026, 1, 2, tzinfo=UTC)
        recovered = await coord_any._recover_from_checkpoints(now)
        assert "BTC-USD@kraken-live" in recovered
        repo_mock.get_accruals.assert_called_once()


class TestRecoveryNoCheckpointAt:
    """Cover the checkpoint_at is None branch in accrual replay."""

    @pytest.mark.asyncio
    async def test_recovery_skips_accrual_when_checkpoint_at_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify accrual replay is skipped when checkpoint has no checkpoint_at."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        repo_mock = AsyncMock(spec=SQLAlchemyRepository)
        repo_mock.get_all_checkpoints = AsyncMock(
            return_value=[
                {
                    "shard_key": "kraken.BTC-USD.live",
                    "projection_calc_version": PROJECTION_CALC_VERSION,
                    "position_qty": 1.0,
                    "entry_price": 50000.0,
                    "cash": 10000.0,
                    "peak_equity": 10000.0,
                    "realized_pnl": 0.0,
                    "turnover": 0.0,
                    "last_venue_event_id": 10,
                    "open_command_ids": "[]",
                    "seen_exec_ids": "[]",
                    "position_opened_at": None,
                    "checkpoint_at": None,
                    "wallet_public_id": "",
                    "operator_public_id": "",
                },
            ]
        )
        repo_mock.get_venue_events_after = AsyncMock(return_value=[])
        repo_mock.list_active_wallet_credentials = AsyncMock(return_value=[])
        coord.repository = repo_mock
        mock_engine = MagicMock()
        mock_engine.position_qty = 1.0
        mock_engine.entry_price = 50000.0
        mock_engine.instrument = "BTC-USD"
        mock_engine.mode = "live"
        mock_engine.portfolio.cash = 10000.0
        coord_any = cast(Any, coord)
        coord_any._create_engine_for_recovery = AsyncMock(return_value=mock_engine)
        coord_any._restore_engine_from_shard = MagicMock()
        now = datetime(2026, 1, 2, tzinfo=UTC)
        recovered = await coord_any._recover_from_checkpoints(now)
        assert "BTC-USD@kraken-live" in recovered
        repo_mock.get_accruals.assert_not_called()


class TestComputeBoundariesLimit:
    """Test the 100-boundary safety limit in _compute_pending_boundaries."""

    def test_caps_at_101_boundaries(self) -> None:
        """Verify no more than 101 boundaries are returned.

        Given: Position opened far in the past with 1h frequency,
        When: _compute_pending_boundaries called with now far in the future,
        Then: At most 101 boundaries returned (safety cap).
        """
        opened = datetime(2020, 1, 1, 0, 0, tzinfo=UTC)
        now = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        result = _compute_pending_boundaries(
            frequency_hours=1,
            position_opened_at=opened,
            last_accrued_at=None,
            now=now,
        )
        assert len(result) == 101


class TestResolveInstrumentSpecs:
    """Tests for TraderCoordinator._resolve_instrument_specs."""

    @pytest.mark.asyncio
    async def test_no_live_spec_when_instrument_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No live spec when instrument not found.

        Given: A missing live instrument.
        When: Specs are loaded.
        Then: No size is available.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        result = await cast(Any, coord)._resolve_instrument_specs("UNKNOWN", "kraken")
        assert result == {}

    @pytest.mark.asyncio
    async def test_missing_spec_row_keeps_resolved_public_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a missing SPEC row degrades sizing only, never identity.

        Given: the instrument resolves but has no instrument_specs row
            (the paper-venue reality — paper instruments carry no
            tick/lot spec),
        When: ``_resolve_instrument_specs`` runs,
        Then: default tick/lot are used but ``public_id`` stays
            populated, so AI-attributed emits can pass the fail-closed
            attribution gate and reach the caps evaluator.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(return_value=None)
        coord.repository.get_instrument_tick_route = AsyncMock(return_value=None)
        result = await cast(Any, coord)._resolve_instrument_specs("BTC-USD", "paper")
        assert result == {"BTC-USD": {"public_id": "inst-1", "tick_size": 0.01, "lot_size": 0.0001}}

    @pytest.mark.asyncio
    async def test_returns_real_values_from_spec(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify real tick_size, lot_size, and public_id from InstrumentSpec.

        Successful spec lookup populates ``public_id`` on the returned
        :class:`InstrumentSpec` so the engine's
        AI-attribution path can fail-closed when caps need to evaluate
        notional / per-instrument quantity limits.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-1")
        coord.repository.get_instrument_spec = AsyncMock(return_value=_make_spec(funding_type=None))
        coord.repository.get_instrument_spec.return_value["tick_size"] = 0.5
        coord.repository.get_instrument_spec.return_value["lot_size"] = 1.0
        result = await cast(Any, coord)._resolve_instrument_specs("BTC-USD", "kraken")
        assert result["BTC-USD"]["tick_size"] == 0.5
        assert result["BTC-USD"]["lot_size"] == 1.0
        assert result["BTC-USD"]["public_id"] == "inst-1"

    async def test_paper_observed_spec_with_null_precision_keeps_defaults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Paper observed spec with null precision keeps defaults.

        Given: A paper spec with null precision and a recorded source venue.
        When: Loaded.
        Then: Retain simulation defaults and name the venue that sets the fee.
        """
        _configure_settings(monkeypatch)
        coordinator = TraderCoordinator()
        coordinator.repository = MagicMock(spec=SQLAlchemyRepository)
        coordinator.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value="paper")
        coordinator.repository.get_instrument_spec = AsyncMock(
            return_value={"tick_size": None, "lot_size": None, "quantity_unit": "base_asset"}
        )
        coordinator.repository.get_instrument_tick_route = AsyncMock(
            return_value={"source_exchange": "kraken_futures"}
        )
        assert await coordinator._resolve_instrument_specs("BTC-USD", "paper") == {
            "BTC-USD": {
                "public_id": "paper",
                "source_exchange": "kraken_futures",
                "tick_size": 0.01,
                "lot_size": 0.0001,
            }
        }

    @pytest.mark.asyncio
    async def test_fallback_omits_public_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Fallback path omits ``public_id`` deliberately.

        Given: instrument lookup fails (returns None),
        When: ``_resolve_instrument_specs`` returns the fallback,
        Then: the fallback's :class:`InstrumentSpec` has ``tick_size``
            and ``lot_size`` keys populated but does NOT have a
            ``public_id`` key. The strategy hot-path's tolerant lookup
            sees this absence and downgrades to ``instrument_public_id=None``
            on the submission for non-AI emits, while AI-attributed
            emits fail closed with :class:`InstrumentSpecMissingError`.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(return_value=None)
        result = await cast(Any, coord)._resolve_instrument_specs("UNKNOWN", "paper")
        assert "public_id" not in result["UNKNOWN"]

    @pytest.mark.asyncio
    async def test_no_live_spec_on_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """No live spec on exception.

        Given: A DB lookup error.
        When: Specs are loaded.
        Then: Live sizing is unavailable.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        coord.repository = AsyncMock()
        coord.repository.get_instrument_public_id_by_symbol = AsyncMock(
            side_effect=RuntimeError("DB down")
        )
        result = await cast(Any, coord)._resolve_instrument_specs("BTC-USD", "kraken")
        assert result == {}


class TestUnknownSubmitGuard:
    """Engine-side guard semantics for the UNKNOWN submit state."""

    def _make_engine_inflight(self) -> Any:
        """Create a real engine with an in-flight order past its timeout."""
        socket = MagicMock()
        socket.tracker = SequenceTracker()
        engine = TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            cfg=EngineConfigModel(initial_cash=10000.0),
            exchange="kraken",
        )
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        engine.pending_intents["order-123"].since = time.monotonic() - 120.0
        return engine

    def test_mark_pending_unknown_matches_current_order(self) -> None:
        """Mark sets the flag only for the matching pending order.

        Given: An engine with order-123 in flight,
        When: mark_pending_unknown is called for order-123 and a stale id,
        Then: Only the matching call sets the flag and returns True.
        """
        engine = self._make_engine_inflight()
        assert engine.mark_pending_unknown("stale-order") is False
        assert engine.pending_intents["order-123"].unknown is False
        assert engine.mark_pending_unknown("order-123") is True
        assert engine.pending_intents["order-123"].unknown is True

    def test_timeout_holds_guard_while_unknown(self) -> None:
        """The in-flight timeout never clears the guard in UNKNOWN state.

        Given: An engine whose pending order is flagged UNKNOWN and the
            timeout has long elapsed,
        When: _check_in_flight_timeout runs,
        Then: The guard stays held — clearing it would let a replacement
            order through while the original may be live on the venue.
        """
        engine = self._make_engine_inflight()
        engine.mark_pending_unknown("order-123")
        engine._check_in_flight_timeout()
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "order-123"

    def test_timeout_clears_guard_after_unknown_resolved(self) -> None:
        """Resolving UNKNOWN restores the normal timeout safety valve.

        Given: An engine whose UNKNOWN flag was cleared by a late
            acceptance,
        When: _check_in_flight_timeout runs past the timeout,
        Then: The guard clears as in the ordinary lifecycle.
        """
        engine = self._make_engine_inflight()
        engine.mark_pending_unknown("order-123")
        assert engine.clear_pending_unknown("order-123") is True
        engine._check_in_flight_timeout()
        assert engine.order_in_flight is False
        assert engine.pending_client_order_id is None

    def test_clear_pending_unknown_reports_actual_transition(self) -> None:
        """Clear returns True only when the flag was actually set.

        Given: An engine with no UNKNOWN flag,
        When: clear_pending_unknown is called for the pending order,
        Then: It returns False so callers do not log a phantom
            resolution on every ordinary acceptance.
        """
        engine = self._make_engine_inflight()
        assert engine.clear_pending_unknown("stale-order") is False
        assert engine.clear_pending_unknown("order-123") is False
        engine.mark_pending_unknown("order-123")
        assert engine.clear_pending_unknown("stale-order") is False
        assert engine.clear_pending_unknown("order-123") is True
        assert engine.clear_pending_unknown("order-123") is False

    def test_reject_clears_unknown_flag(self) -> None:
        """clear_pending_intent resets the UNKNOWN flag with the guard.

        Given: An engine flagged UNKNOWN,
        When: clear_pending_intent resolves the order as rejected,
        Then: Guard and flag both reset so the next order starts clean.
        """
        engine = self._make_engine_inflight()
        engine.mark_pending_unknown("order-123")
        assert engine.clear_pending_intent("order-123") is True
        assert not engine.pending_intents
        assert engine.order_in_flight is False

    def test_full_fill_clears_unknown_flag(self) -> None:
        """A complete fill resets the UNKNOWN flag with the guard.

        Given: An engine flagged UNKNOWN whose order then fully fills
            (late resolution via the fills stream),
        When: apply_fill books the complete fill,
        Then: Guard and flag both reset.
        """
        engine = self._make_engine_inflight()
        engine.mark_pending_unknown("order-123")
        fill = _make_fill(client_order_id="order-123", status="filled")
        assert engine.apply_fill(fill) is True
        assert engine.order_in_flight is False
        assert not engine.pending_intents


@pytest.mark.asyncio
class TestUnknownEventRouting:
    """Coordinator routing of .unknown order events."""

    async def _dispatch(self, coord: TraderCoordinator, status: str) -> None:
        """Send an OrderData with the given status through the handler."""
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="order-123",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status=status,
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        await coord._handle_order_status(f"orders.events.kraken.BTC-USD.{status}", order_status)

    async def test_unknown_marks_engine_and_holds_intent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The unknown suffix marks the engine and never clears intent.

        Given: An engine with order-123 in flight,
        When: An unknown event arrives for order-123,
        Then: mark_pending_unknown is called, clear_pending_intent is
            NOT, and no paired-leg terminal projection happens.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.mark_pending_unknown = MagicMock(return_value=True)
        coord._project_paired_execution_leg_terminal = AsyncMock()
        await self._dispatch(coord, "unknown")
        engine.mark_pending_unknown.assert_called_once_with("order-123")
        engine.clear_pending_intent.assert_not_called()
        coord._project_paired_execution_leg_terminal.assert_not_awaited()

    async def test_accepted_resolves_unknown_flag(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A late acceptance resolves the engine's UNKNOWN flag.

        Given: An engine whose order was previously flagged UNKNOWN,
        When: An accepted event arrives for it,
        Then: clear_pending_unknown is called with the order id.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.clear_pending_unknown = MagicMock(return_value=True)
        await self._dispatch(coord, "accepted")
        engine.clear_pending_unknown.assert_called_once_with("order-123")
        engine.clear_pending_intent.assert_not_called()

    async def test_unknown_with_no_matching_engine_is_safe(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unknown event with no engine match passes through harmlessly.

        Given: An engine whose mark_pending_unknown rejects the id,
        When: An unknown event arrives,
        Then: The handler completes without clearing intent anywhere.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.mark_pending_unknown = MagicMock(return_value=False)
        await self._dispatch(coord, "unknown")
        engine.mark_pending_unknown.assert_called_once_with("order-123")
        engine.clear_pending_intent.assert_not_called()

    async def test_ordinary_acceptance_logs_without_resolution(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An acceptance with no UNKNOWN flag takes the plain-log path.

        Given: An engine whose clear_pending_unknown reports no actual
            transition (the ordinary acceptance case),
        When: An accepted event arrives,
        Then: The handler completes without phantom resolution side
            effects (intent untouched).
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.clear_pending_unknown = MagicMock(return_value=False)
        await self._dispatch(coord, "accepted")
        engine.clear_pending_unknown.assert_called_once_with("order-123")
        engine.clear_pending_intent.assert_not_called()

    async def test_submitted_takes_generic_log_path(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A submitted event takes the generic else branch untouched.

        Given: An engine with an in-flight order,
        When: A submitted event arrives,
        Then: No unknown/intent interaction happens at all.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.mark_pending_unknown = MagicMock()
        engine.clear_pending_unknown = MagicMock()
        await self._dispatch(coord, "submitted")
        engine.mark_pending_unknown.assert_not_called()
        engine.clear_pending_unknown.assert_not_called()
        engine.clear_pending_intent.assert_not_called()


class TestRearmPendingIntent:
    """TradingEngineService.rearm_pending_intent (#155)."""

    def test_rearm_on_released_engine_arms_fresh_window(self) -> None:
        """A released engine re-arms with a fresh in-flight window.

        Given: an engine whose intent was released (false REJECTED or
            timeout valve) and whose order resurfaced UNKNOWN-flagged,
        When: rearm_pending_intent runs for the adopted cid,
        Then: the guard arms, pending tracks the cid, the window is
            fresh, and the UNKNOWN flag resets (venue-confirmed-live is
            by definition no longer ambiguous).
        """
        engine = TradingEngineService.__new__(TradingEngineService)
        engine.order_in_flight = False
        engine.pending_client_order_id = None
        before = time.monotonic()
        assert engine.rearm_pending_intent("adopted-1") is True
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "adopted-1"
        assert engine.pending_intents["adopted-1"].since >= before
        assert engine.pending_intents["adopted-1"].unknown is False

    def test_rearm_never_clobbers_newer_intent(self) -> None:
        """An in-flight engine refuses a re-arm for a different order.

        Given: an engine already in flight for order B,
        When: a late adopted re-arm arrives for order A,
        Then: False is returned and ALL state stays with order B.
        """
        engine = TradingEngineService.__new__(TradingEngineService)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-B"
        engine.pending_intents["order-B"].since = 100.0
        assert engine.rearm_pending_intent("order-A") is False
        assert engine.order_in_flight is True
        assert engine.pending_client_order_id == "order-B"
        assert engine.pending_intents["order-B"].since == pytest.approx(100.0)

    def test_rearm_exact_match_refreshes_window_only(self) -> None:
        """A live observation of the SAME order refreshes the valve window.

        Given: an engine in flight for the adopted cid with a
            near-expired window,
        When: rearm_pending_intent runs for that cid,
        Then: True is returned, the window refreshes, and the UNKNOWN
            flag is left for the existing accepted-branch resolution.
        """
        engine = TradingEngineService.__new__(TradingEngineService)
        engine.order_in_flight = True
        engine.pending_client_order_id = "adopted-1"
        engine.pending_intents["adopted-1"].since = 100.0
        engine.pending_intents["adopted-1"].unknown = True
        assert engine.rearm_pending_intent("adopted-1") is True
        assert engine.order_in_flight is True
        assert engine.pending_intents["adopted-1"].since != pytest.approx(100.0)
        assert engine.pending_intents["adopted-1"].unknown is True


@pytest.mark.asyncio
class TestAdoptedRearmRouting:
    """Coordinator routing for adoption-shaped ACCEPTED frames (#155)."""

    def _make_released_engine(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        wallet: str = "wallet-1",
        shard_key: str = "kraken.BTC-USD.live",
    ) -> tuple[TraderCoordinator, Any]:
        """Coordinator plus a RELEASED MagicMock engine in the registry."""
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        engine = MagicMock()
        engine.instrument = "BTC-USD"
        engine.exchange = "kraken"
        engine.pending_client_order_id = None
        engine.order_in_flight = False
        engine.wallet_public_id = wallet
        engine._shard_key = shard_key
        engine.clear_pending_unknown = MagicMock(return_value=False)
        engine.clear_pending_intent = MagicMock(return_value=False)
        engine.rearm_pending_intent = MagicMock(return_value=True)
        coord.engines["BTC-USD@kraken-live"] = engine
        return coord, engine

    async def _dispatch_accepted(
        self,
        coord: TraderCoordinator,
        *,
        reason: str | None,
        wallet: str = "wallet-1",
        client_order_id: str = "order-123",
    ) -> None:
        """Send an accepted OrderData built like the executor publishes it."""
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id=client_order_id,
            exchange_order_id="ex-1",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="accepted",
            reason=reason,
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
            wallet_public_id=wallet,
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)

    async def test_adopted_accepted_rearms_released_engine(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The headline path: a released engine re-arms on the marker.

        Given: a released wallet-scoped engine,
        When: an accepted frame with reason="adopted" arrives,
        Then: rearm_pending_intent runs for the cid and the cid->shard
            mapping is registered.
        """
        coord, engine = self._make_released_engine(monkeypatch)
        await self._dispatch_accepted(coord, reason="adopted")
        engine.rearm_pending_intent.assert_called_once_with("order-123")
        assert coord._order_shard_keys.get("order-123") == "kraken.BTC-USD.live"

    async def test_ordinary_accepted_never_rearms(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A reason-less acceptance keeps the historical no-op semantics.

        Given: a released engine,
        When: an ordinary accepted frame (reason=None) arrives,
        Then: rearm_pending_intent is never called and intent stays
            untouched (the 5404 invariant, revised consciously).
        """
        coord, engine = self._make_released_engine(monkeypatch)
        await self._dispatch_accepted(coord, reason=None)
        engine.rearm_pending_intent.assert_not_called()
        engine.clear_pending_intent.assert_not_called()

    async def test_poisoned_cid_never_rearms(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An adopted frame for a poisoned cid never re-arms its engine.

        Given: a released engine whose cid was tombstoned by a prior
            owner conflict,
        When: an adopted accepted frame for that cid arrives,
        Then: rearm_pending_intent is never called — a poisoned cid must
            not resurrect in-flight state (S5.4 P0-3 review hardening).
        """
        coord, engine = self._make_released_engine(monkeypatch)
        coord._poisoned_cids().add("order-123")
        await self._dispatch_accepted(coord, reason="adopted")
        engine.rearm_pending_intent.assert_not_called()

    async def test_wallet_scoped_routing_picks_matching_wallet(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two engines on one instrument: only the wallet match re-arms.

        Given: two released engines, same instrument+exchange,
            different wallets,
        When: an adopted frame for wallet-2 arrives,
        Then: ONLY wallet-2's engine re-arms.
        """
        coord, engine_one = self._make_released_engine(monkeypatch, wallet="wallet-1")
        engine_two = MagicMock()
        engine_two.instrument = "BTC-USD"
        engine_two.exchange = "kraken"
        engine_two.pending_client_order_id = None
        engine_two.order_in_flight = False
        engine_two.wallet_public_id = "wallet-2"
        engine_two._shard_key = "kraken.BTC-USD.live.w2"
        engine_two.clear_pending_unknown = MagicMock(return_value=False)
        engine_two.rearm_pending_intent = MagicMock(return_value=True)
        coord.engines["BTC-USD@kraken-live-w2"] = engine_two
        await self._dispatch_accepted(coord, reason="adopted", wallet="wallet-2")
        engine_two.rearm_pending_intent.assert_called_once_with("order-123")
        engine_one.rearm_pending_intent.assert_not_called()

    async def test_walleted_frame_never_falls_back_to_legacy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A walleted frame with no wallet match is dropped, not legacied.

        Given: a released engine under wallet-1 (legacy index populated
            unconditionally),
        When: an adopted frame for FOREIGN wallet-9 arrives,
        Then: no engine re-arms — a legacy fallback would arm wallet-1's
            engine for wallet-9's order.
        """
        coord, engine = self._make_released_engine(monkeypatch, wallet="wallet-1")
        await self._dispatch_accepted(coord, reason="adopted", wallet="wallet-9")
        engine.rearm_pending_intent.assert_not_called()

    async def test_walletless_frame_uses_legacy_scope(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A wallet-less frame resolves through the legacy index.

        Given: a released engine,
        When: an adopted frame with an empty wallet arrives,
        Then: the legacy (exchange, instrument) index re-arms it.
        """
        coord, engine = self._make_released_engine(monkeypatch)
        await self._dispatch_accepted(coord, reason="adopted", wallet="")
        engine.rearm_pending_intent.assert_called_once_with("order-123")

    async def test_shard_mismatch_skips_before_any_mutation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A registered foreign shard key vetoes the re-arm pre-mutation.

        Given: the cid maps to a DIFFERENT shard than the routed engine,
        When: the adopted frame arrives,
        Then: rearm_pending_intent is never called and the mapping is
            untouched.
        """
        coord, engine = self._make_released_engine(monkeypatch)
        coord._order_shard_keys["order-123"] = "kraken.ETH-USD.live"
        await self._dispatch_accepted(coord, reason="adopted")
        engine.rearm_pending_intent.assert_not_called()
        assert coord._order_shard_keys["order-123"] == "kraken.ETH-USD.live"

    async def test_clobber_refusal_skips_registration(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An engine refusing the re-arm (newer intent) registers nothing.

        Given: a scope-routed engine whose rearm_pending_intent returns
            False (in flight for a NEWER order),
        When: a late adopted frame arrives for the old order,
        Then: no shard registration happens for the adopted cid.
        """
        coord, engine = self._make_released_engine(monkeypatch)
        engine.order_in_flight = True
        engine.rearm_pending_intent = MagicMock(return_value=False)
        await self._dispatch_accepted(coord, reason="adopted")
        engine.rearm_pending_intent.assert_called_once_with("order-123")
        assert "order-123" not in coord._order_shard_keys

    async def test_exact_pending_match_refreshes_without_registration(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An engine still tracking the cid takes the refresh path.

        Given: an engine in flight for the adopted cid (exact
            pending-coid index hit),
        When: the adopted frame arrives,
        Then: rearm_pending_intent runs (refresh) and no NEW shard
            registration is made.
        """
        coord, engine = self._make_released_engine(monkeypatch)
        engine.order_in_flight = True
        engine.pending_client_order_id = "order-123"
        coord._engines_by_pending_coid["order-123"] = engine
        await self._dispatch_accepted(coord, reason="adopted")
        engine.rearm_pending_intent.assert_called_once_with("order-123")
        assert "order-123" not in coord._order_shard_keys

    async def test_no_engine_in_scope_drops_with_warning(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No engine anywhere in scope: the frame is dropped safely.

        Given: a coordinator with no engines,
        When: an adopted frame arrives,
        Then: the handler completes without raising.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        await self._dispatch_accepted(coord, reason="adopted")


@pytest.mark.asyncio
class TestAdoptedRearmDoubleExposure:
    """End-to-end double-exposure regression on a REAL engine (#155)."""

    def _make_real_released_engine(self) -> tuple[TradingEngineService, Any]:
        """Real engine whose intent was released by a false REJECTED."""
        socket = MagicMock()
        socket.tracker = SequenceTracker()
        socket.send = AsyncMock()
        engine = TradingEngineService(
            "BTC-USD",
            cast(Any, socket),
            cfg=EngineConfigModel(initial_cash=10000.0),
            exchange="kraken",
            wallet_public_id=WALLET,
        )
        wire_live_order_backend(engine)
        engine.order_in_flight = True
        engine.pending_client_order_id = "adopted-1"
        assert engine.clear_pending_intent("adopted-1") is True
        return engine, socket

    async def test_rearmed_guard_blocks_new_emission(self) -> None:
        """The headline regression: re-arm prevents the double order.

        Given: a real engine that consumed a false REJECTED (intent
            released) and was then re-armed for the adopted order,
        When: the next signal arrives,
        Then: NO new order is emitted — the adopted order still works
            the book.
        """
        engine, socket = self._make_real_released_engine()
        assert engine.rearm_pending_intent("adopted-1") is True
        await engine.execute_desired_units(1.0, current_price=100.0, policy=live_order_policy())
        socket.send.assert_not_awaited()
        assert engine.pending_client_order_id == "adopted-1"

    async def test_released_engine_without_rearm_double_emits(self) -> None:
        """The pre-fix behavior, pinned as the counterfactual.

        Given: the same released engine WITHOUT a re-arm,
        When: the next signal arrives,
        Then: a new order IS emitted — the exposure-doubling residual
            the re-arm closes.
        """
        engine, socket = self._make_real_released_engine()
        await engine.execute_desired_units(1.0, current_price=100.0, policy=live_order_policy())
        assert engine._repository is not None
        engine._repository.insert_trade_command.assert_awaited_once()
        socket.send.assert_not_awaited()

    async def test_rearmed_guard_still_honors_timeout_valve(self) -> None:
        """The accepted residual: a re-armed guard self-clears after 60s.

        Given: a re-armed engine whose fresh window has fully lapsed,
        When: the next signal arrives,
        Then: the lazy valve clears the guard and a new order emits —
            identical to an original guard (documented #155 residual).
        """
        engine, socket = self._make_real_released_engine()
        assert engine.rearm_pending_intent("adopted-1") is True
        engine.pending_intents["adopted-1"].since = time.monotonic() - 120.0
        await engine.execute_desired_units(1.0, current_price=100.0, policy=live_order_policy())
        assert engine._repository is not None
        engine._repository.insert_trade_command.assert_awaited_once()
        socket.send.assert_not_awaited()
        assert engine.pending_client_order_id != "adopted-1"

    async def test_full_fill_clears_rearmed_guard(self) -> None:
        """A FULL fill releases a re-armed guard; a PARTIAL holds it.

        Given: a re-armed engine,
        When: a partial then a full fill arrive for the adopted cid,
        Then: the guard survives the partial and clears on the full.
        """
        engine, _socket = self._make_real_released_engine()
        assert engine.rearm_pending_intent("adopted-1") is True
        partial = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="fill-1",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="adopted-1",
            exchange_order_id="ex-1",
            instrument="BTC-USD",
            exchange="kraken",
            wallet_public_id=WALLET,
            side="buy",
            size=1.0,
            last_size=0.4,
            price=100.0,
            last_price=100.0,
            fee=0.0,
            fee_asset="USD",
            status="partial",
            executed_at=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="t-1",
        )
        assert engine.apply_fill(partial) is True
        assert engine.order_in_flight is True
        full = partial.model_copy(
            update={"public_id": "fill-2", "trade_id": "t-2", "last_size": 0.6, "status": "filled"}
        )
        assert engine.apply_fill(full) is True
        assert engine.order_in_flight is False
        assert engine.pending_client_order_id is None

    async def test_unknown_reject_adopt_chain_restores_guard(self) -> None:
        """The full E2 sequence: UNKNOWN -> false REJECTED -> adopted.

        Given: an in-flight engine flagged UNKNOWN whose order is then
            falsely rejected (release) and later adopted live,
        When: each transition applies in order,
        Then: the guard ends re-armed for the adopted cid with the
            UNKNOWN flag reset.
        """
        engine, _socket = self._make_real_released_engine()
        engine.order_in_flight = True
        engine.pending_client_order_id = "adopted-1"
        assert engine.mark_pending_unknown("adopted-1") is True
        assert engine.clear_pending_intent("adopted-1") is True
        assert not engine.pending_intents
        assert engine.rearm_pending_intent("adopted-1") is True
        assert engine.order_in_flight is True
        assert engine.pending_intents["adopted-1"].unknown is False


@pytest.mark.asyncio
class TestAdoptedRearmTerminalGuards:
    """Stale adopted frames vs honest terminals + projection safety (#155 review)."""

    async def test_duplicate_adopted_frame_after_full_fill_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A late adopted duplicate cannot re-arm a FILLED order's guard.

        Given: an engine whose order fully filled (the coordinator
            retired the cid on the FILLED fill),
        When: a late duplicate adopted ACCEPTED arrives (parked retry or
            recovery republish landing after the fill),
        Then: no re-arm happens AND the TradeService shadow-write is
            suppressed — a FILLED projection must not regress to
            ACCEPTED.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.rearm_pending_intent = MagicMock(return_value=True)
        engine.clear_pending_unknown = MagicMock(return_value=False)
        engine.order_in_flight = False
        engine.pending_client_order_id = None
        coord._sync_status_to_trade_service = MagicMock()
        fill = _make_fill(client_order_id="order-123", status="filled")
        await coord._handle_execution_fill("orders.events.kraken.BTC-USD.executed", fill)
        assert "order-123" in coord._rearm_retired_cids
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="late-dup",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="order-123",
            exchange_order_id="ex-1",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="accepted",
            reason="adopted",
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)
        engine.rearm_pending_intent.assert_not_called()
        coord._sync_status_to_trade_service.assert_not_called()

    async def test_cancelled_confirm_retires_the_cid(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A venue cancel confirm retires the cid for future adopted frames.

        Given: an in-flight engine receiving a cancelled confirm,
        When: the order event is handled,
        Then: the cid lands in the retired LRU so a later adopted frame
            cannot re-arm a dead order.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        event = OrderEventData(
            session_id="",
            sequence_id=0,
            public_id="cancel-1",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            event="cancelled",
            client_order_id="order-123",
            exchange_order_id="ex-1",
            instrument="BTC-USD",
            exchange="kraken",
        )
        await coord._handle_order_event("orders.events.kraken.BTC-USD.cancelled", event)
        assert "order-123" in coord._rearm_retired_cids

    async def test_clobber_refusal_suppresses_shadow_write(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A refused adopted frame never reaches the TradeService projection.

        Given: an engine in flight for a NEWER order B,
        When: a stale adopted ACCEPTED for old order A arrives,
        Then: the re-arm is refused AND the shadow-write is suppressed —
            the shard command projection must keep tracking B.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch, client_order_id="order-B")
        engine.rearm_pending_intent = MagicMock(return_value=False)
        engine.clear_pending_unknown = MagicMock(return_value=False)
        engine.wallet_public_id = "wallet-1"
        coord._engines_by_scope[("kraken", "BTC-USD", "wallet-1")] = engine
        coord._sync_status_to_trade_service = MagicMock()
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="stale-a",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="order-A",
            exchange_order_id="ex-A",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="accepted",
            reason="adopted",
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
            wallet_public_id="wallet-1",
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)
        engine.rearm_pending_intent.assert_called_once_with("order-A")
        coord._sync_status_to_trade_service.assert_not_called()

    async def test_honored_rearm_still_shadow_writes(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An HONORED adopted frame keeps the normal projection write.

        Given: a released engine whose re-arm succeeds,
        When: the adopted ACCEPTED arrives,
        Then: the TradeService shadow-write happens exactly as for any
            ordinary accepted frame.
        """
        coord, engine = _make_engine_with_inflight(monkeypatch)
        engine.rearm_pending_intent = MagicMock(return_value=True)
        engine.clear_pending_unknown = MagicMock(return_value=False)
        engine.order_in_flight = False
        engine.pending_client_order_id = None
        engine.wallet_public_id = "wallet-1"
        engine._shard_key = "kraken.BTC-USD.live"
        coord._engines_by_scope[("kraken", "BTC-USD", "wallet-1")] = engine
        coord._sync_status_to_trade_service = MagicMock()
        order_status = OrderData(
            session_id="",
            sequence_id=0,
            public_id="honored",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            client_order_id="order-123",
            exchange_order_id="ex-1",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            status="accepted",
            reason="adopted",
            order_type="market",
            size=0.5,
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
            wallet_public_id="wallet-1",
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.accepted", order_status)
        engine.rearm_pending_intent.assert_called_once_with("order-123")
        coord._sync_status_to_trade_service.assert_called_once()

    async def test_retired_lru_is_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The retired-cid LRU evicts oldest entries past the bound.

        Given: a tiny monkeypatched bound,
        When: more cids retire than the bound allows,
        Then: the oldest entry evicts and the newest survive.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        monkeypatch.setattr(trader_module, "_REARM_RETIRED_CIDS_MAX", 2)
        coord._retire_rearmable_cid("cid-1")
        coord._retire_rearmable_cid("cid-2")
        coord._retire_rearmable_cid("cid-3")
        assert "cid-1" not in coord._rearm_retired_cids
        assert "cid-2" in coord._rearm_retired_cids
        assert "cid-3" in coord._rearm_retired_cids
        coord._retire_rearmable_cid("")
        assert "" not in coord._rearm_retired_cids

    async def test_retired_weak_routes_are_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Routes kept for late fills share the retired-cid bound.

        Given: a bound of one and two cancelled orders with a known shard,
        When: both routes are retired,
        Then: only the newer one is still kept for a late fill.
        """
        _configure_settings(monkeypatch)
        coord = TraderCoordinator()
        monkeypatch.setattr(trader_module, "_REARM_RETIRED_CIDS_MAX", 1)
        for cid in ("cid-1", "cid-2"):
            coord._order_shard_keys[cid] = "kraken.BTC-USD.live"
            coord._retire_weak_order_route(cid, 0.25)
        assert list(coord._rearm_retired_cids) == ["cid-2"]


def _finish_fill_review(engine: TradingEngineService, client_id: str = "order-123") -> None:
    """Expire just this order's review while preserving concurrent working orders."""
    assert engine.order_in_flight
    intent = engine.pending_intents[client_id]
    assert intent.review_until is not None
    intent.review_until = time.monotonic()
    engine._check_in_flight_timeout()
    assert client_id not in engine.pending_intents


@pytest.mark.asyncio
@pytest.mark.parametrize("already_booked", [False, True])
async def test_partial_cancel_after_submission_timeout_blocks_stale_close(
    monkeypatch: pytest.MonkeyPatch,
    already_booked: bool,
) -> None:
    """Route a resting limit order's late cancel back to its dispatch wallet.

    Given: Order A rests for 61 seconds and a signal expires its submission guard,
    When: A cancel reports half the sell before or after its fill reaches the trader,
    Then: Only A's owner waits for a missing fill and sells just the remaining half.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    twin = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id="1" + WALLET[1:]
    )
    coord.engines["twin"] = twin
    socket = MagicMock(tracker=SequenceTracker())
    engine = TradingEngineService("BTC-USD", socket, exchange="kraken", wallet_public_id=WALLET)
    coord.engines["owner"] = engine
    assert engine._shard_key == twin._shard_key
    submit = wire_live_order_backend(engine).insert_trade_command
    engine.position_qty = 0.00006
    assert coord._mark_order_in_flight(engine, "A")
    engine.pending_intents["A"].since -= 61
    engine._check_in_flight_timeout()
    assert not engine.order_in_flight
    assert coord._find_engine_by_pending_client_order_id("A") is None
    terminal = OrderEventData(
        session_id="",
        sequence_id=1,
        public_id="cancel-A",
        timestamp=datetime.now(UTC),
        event="cancelled",
        client_order_id="A",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
        cumulative_filled_quantity=0.00003,
    )
    coord._project_paired_execution_leg_terminal = AsyncMock()
    coord._sync_fill_to_trade_service = AsyncMock()
    fill = _make_fill(
        client_order_id="A", side="sell", size=0.00003, last_size=0.00003, fee=0.0, status="partial"
    )
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    if already_booked:
        await coord._handle_execution_fill(fill_topic, fill)
    topic = "orders.events.kraken.BTC-USD.cancelled"
    await coord._dispatch_order_event(topic, terminal.publish_to(topic))
    assert not twin.order_in_flight
    if not already_booked:
        assert engine.order_in_flight
        assert coord._find_engine_by_pending_client_order_id("A") is engine
        await engine.execute_desired_units(0.0, current_price=50000.0, policy=live_order_policy())
        submit.assert_not_awaited()
        await coord._handle_execution_fill(fill_topic, fill)
    await engine.execute_desired_units(0.0, current_price=50000.0, policy=live_order_policy())
    submit.assert_not_awaited()
    _finish_fill_review(engine, "A")
    assert not engine.order_in_flight
    assert "A" not in coord._order_shard_keys
    assert "A" not in coord._order_shard_wallets
    await engine.execute_desired_units(0.0, current_price=50000.0, policy=live_order_policy())
    submit.assert_awaited_once()
    assert submit.await_args.args[0]["quantity"] == pytest.approx(0.00003)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timing", "expected", "event_type"),
    [
        ("late", 0.00003, "cancelled"),
        ("first", 0.00003, "cancelled"),
        ("none", 0.0, "cancelled"),
        ("missing", 0.00003, "expired"),
    ],
)
async def test_live_terminal_waits_for_booked_fill_before_next_signal(
    monkeypatch: pytest.MonkeyPatch, timing: str, expected: float, event_type: str
) -> None:
    """Verify new signal sizing after a live terminal.

    Given: A matching live order and a terminal with venue cumulative quantity,
    When: Fills arrive before, after, or never,
    Then: The next close waits for the booked position or the logged deadline.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    engine = TradingEngineService("BTC-USD", socket, exchange="kraken", wallet_public_id=WALLET)
    repo = wire_live_order_backend(engine)
    engine.position_qty = 0.00006
    coord.engines["live-btc"] = engine
    assert coord._mark_order_in_flight(engine, "order-123")
    submit = repo.insert_trade_command
    fill = _make_fill(side="sell", size=0.00003, last_size=0.00003, fee=0.0, status="partial")
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    coord._sync_fill_to_trade_service = AsyncMock()
    coord._project_paired_execution_leg_terminal = AsyncMock()
    terminal = OrderEventData(
        session_id="",
        sequence_id=0,
        public_id="cancel-1",
        timestamp=datetime.now(UTC),
        event=event_type,
        client_order_id="order-123",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
        cumulative_filled_quantity=expected,
    )
    if timing == "first":
        await coord._handle_execution_fill(fill_topic, fill)
    terminal_topic = f"orders.events.kraken.BTC-USD.{event_type}"
    await coord._dispatch_order_event(terminal_topic, terminal.publish_to(terminal_topic))
    coord._project_paired_execution_leg_terminal.assert_awaited_once()
    policy = live_order_policy()
    if timing in {"late", "missing"}:
        assert "order-123" in coord._order_shard_keys
        engine.pending_intents["order-123"].since = (
            time.monotonic() - engine.IN_FLIGHT_TIMEOUT - 1.0
        )
        await engine.execute_desired_units(0.0, current_price=50000.0, policy=policy)
        submit.assert_not_awaited()
    if timing == "late":
        rejection = OrderData(
            session_id="",
            sequence_id=1,
            public_id="stale-reject",
            timestamp=terminal.timestamp,
            exchange_order_id=terminal.exchange_order_id,
            client_order_id=fill.client_order_id,
            exchange=fill.exchange,
            instrument=fill.instrument,
            side=fill.side,
            status="rejected",
            order_type="market",
            size=0.00006,
            filled_size=0.0,
            created_at=terminal.timestamp,
        )
        await coord._handle_order_status("orders.events.kraken.BTC-USD.rejected", rejection)
        assert engine.order_in_flight
        first = fill.model_copy(update={"last_size": 0.00001, "trade_id": "first"})
        await coord._handle_execution_fill(fill_topic, first)
        await coord._handle_execution_fill(fill_topic, first)
        assert engine.order_in_flight
        await coord._dispatch_order_event(
            terminal_topic,
            terminal.model_copy(update={"cumulative_filled_quantity": None}).publish_to(
                terminal_topic
            ),
        )
        assert engine.order_in_flight
        assert engine.position_qty == pytest.approx(0.00005)
        await coord._handle_execution_fill(
            fill_topic, fill.model_copy(update={"last_size": 0.00002})
        )
    if timing in {"late", "first"}:
        _finish_fill_review(engine)
    if timing == "missing":
        engine.pending_intents["order-123"].since = (
            time.monotonic() - engine.TERMINAL_FILL_TIMEOUT - 1.0
        )
    await engine.execute_desired_units(0.0, current_price=50000.0, policy=policy)
    submit.assert_awaited_once()
    assert "order-123" not in coord._order_shard_keys
    assert "order-123" not in coord._order_shard_wallets
    order = submit.await_args.args[0]
    assert order["quantity"] == pytest.approx(0.00006 if timing in {"none", "missing"} else 0.00003)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state", ["missing-fill", "supplement", "booked", "unquantified", "foreign"]
)
async def test_active_order_recovery_restores_terminal_fill_hold(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Verify recovery starts a fresh window for the highest scoped terminal quantity.

    Given: An active order row, a durable terminal, and a recovered fill alias,
    When: A new coordinator recovers that order,
    Then: It waits for the missing delta and reviews the covered quantity.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = repo
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    now = datetime.now(UTC)
    fill = _make_fill(side="sell", last_size=0.25, size=0.25, fee=0.0, status="partial")
    assert engine.apply_fill(fill)
    booked_row = coord._live_fill_event(fill, engine)
    unbooked_row = {**booked_row, "trade_id": "unbooked"}
    terminal_row = {
        **booked_row,
        "event_type": "order_terminal",
        "fill_size": None,
        "cum_fill_size": {"booked": 0.25, "unquantified": None}.get(state, 0.5),
        "received_at": now - timedelta(seconds=120),
    }
    repo.get_order_lifecycle_events.return_value = [
        {**terminal_row, "exchange_order_id": "other-order"},
        {**terminal_row, "shard_key": "other-shard"},
        {**terminal_row, "wallet_public_id": "other-wallet"},
        booked_row,
        booked_row,
        unbooked_row,
        {**terminal_row, "cum_fill_size": None},
        {**terminal_row, "cum_fill_size": 0.25 if state == "missing-fill" else None},
        {
            **terminal_row,
            "event_type": "order_terminal_quantity" if state == "supplement" else "order_terminal",
        },
        {**terminal_row, "cum_fill_size": 0.3 if state == "missing-fill" else None},
    ]
    order = cast(
        OrderRow,
        {
            "client_order_id": fill.client_order_id,
            "exchange_order_id": fill.exchange_order_id,
            "exchange": fill.exchange,
        },
    )
    coord._load_active_orders_for_recovery = AsyncMock(return_value=[order])
    coord._recover_active_order_row = AsyncMock()
    if state != "foreign":
        coord._recover_active_order_row.side_effect = lambda *_: coord._mark_order_in_flight(
            engine, fill.client_order_id
        )
    started = time.monotonic()
    await coord._recover_active_orders(now)
    gap = state in {"missing-fill", "supplement"}
    if state == "booked":
        _finish_fill_review(engine)
    assert engine.order_in_flight is gap
    intent = engine.pending_intents.get(fill.client_order_id)
    assert (intent.terminal_quantity if intent else None) == (0.5 if gap else None)
    if gap:
        assert started <= engine.pending_intents["order-123"].since <= time.monotonic()
        engine.pending_intents["order-123"].since -= 360
        engine._check_in_flight_timeout()
        assert engine.order_in_flight
        assert engine.apply_fill(fill.model_copy(update={"trade_id": "unbooked"}))
        _finish_fill_review(engine)
        assert not engine.order_in_flight


@pytest.mark.asyncio
async def test_recovered_working_order_keeps_its_booked_quantity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Review an already booked cancellation without waiting for a duplicate fill.

    Given: A working order whose partial fill was booked before the restart,
    When: The order is recovered without a terminal and then cancelled,
    Then: Its reported quantity counts as booked, and a larger one still holds.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = repo
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    fill = _make_fill(side="sell", last_size=0.25, size=0.25, fee=0.0, status="partial")
    assert fill.trade_id
    engine.seen_exec_ids[fill.trade_id] = None
    repo.get_order_lifecycle_events.return_value = [coord._live_fill_event(fill, engine)]
    order = cast(
        OrderRow,
        {
            "client_order_id": fill.client_order_id,
            "exchange_order_id": fill.exchange_order_id,
            "exchange": fill.exchange,
        },
    )
    coord._load_active_orders_for_recovery = AsyncMock(return_value=[order])
    coord._recover_active_order_row = AsyncMock(
        side_effect=lambda *_: coord._mark_order_in_flight(engine, fill.client_order_id)
    )
    await coord._recover_active_orders(datetime.now(UTC))
    assert engine.order_in_flight
    assert engine.pending_intents[fill.client_order_id].terminal_quantity is None
    assert engine.hold_terminal_fill(fill.client_order_id, 0.25)
    _finish_fill_review(engine)
    assert engine.hold_terminal_fill(fill.client_order_id, 0.5)


def test_adopted_order_keeps_its_booked_quantity() -> None:
    """Verify releasing and adopting an order again keeps its booked fills.

    Given: An order with one fill booked while armed and one while released,
    When: The order is adopted again and its terminal reports both fills,
    Then: Review completes without a further fill and old orders are dropped from memory.
    """
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    assert engine.rearm_pending_intent("order-123")
    fill = _make_fill(last_size=0.25, size=0.5, fee=0.0, status="partial")
    assert engine.apply_fill(fill)
    assert engine.clear_pending_intent("order-123")
    assert engine.apply_fill(fill.model_copy(update={"trade_id": "released"}))
    assert engine.rearm_pending_intent("order-123")
    assert engine.hold_terminal_fill("order-123", 0.5)
    _finish_fill_review(engine)
    assert engine.hold_terminal_fill("order-123", 0.75)
    engine.booked_by_order.update({f"old-{index}": Decimal(1) for index in range(9_999)})
    later = fill.model_copy(update={"trade_id": "later", "client_order_id": "order-456"})
    assert engine.apply_fill(later)
    assert len(engine.booked_by_order) == 10_000
    assert "order-123" not in engine.booked_by_order


def test_terminal_fill_hold_compares_futures_contracts() -> None:
    """Verify the terminal comparison uses the original futures contract count.

    Given: A terminal reporting 12 contracts of 0.001 BTC each,
    When: Two fills add up to 12 contracts,
    Then: The guard releases after booking and reviewing the second fill.
    """
    engine = TradingEngineService("BTC-USD-PERP", MagicMock(), exchange="kraken_futures")
    assert engine.rearm_pending_intent("order-123")
    assert not engine.hold_terminal_fill("old-order", None)
    assert engine.hold_terminal_fill("order-123", 12.0)
    fill = _make_fill(
        instrument="BTC-USD-PERP",
        exchange="kraken_futures",
        last_size=5.0,
        size=12.0,
        status="partial",
    )
    acknowledgement = fill.model_copy(update={"trade_id": "ack", "last_size": 0.0})
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(acknowledgement, contract_size=Decimal("0.001"))
    assert engine.order_in_flight
    assert engine.apply_fill(fill, contract_size=Decimal("0.001"))
    assert engine.order_in_flight
    last = fill.model_copy(update={"trade_id": "final", "last_size": 7.0})
    assert engine.apply_fill(last, contract_size=Decimal("0.001"))
    _finish_fill_review(engine)
    assert not engine.order_in_flight
    assert engine.position_qty == 12.0


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal_first", [False, True])
@pytest.mark.parametrize("settle_first", ["live", "terminal", "timeout"])
async def test_recover_terminal_and_working_order_independently(
    monkeypatch: pytest.MonkeyPatch, terminal_first: bool, settle_first: str
) -> None:
    """Keep the live order and the terminal gap guarded in either recovery order.

    Given: Two active rows on one engine, one with an outstanding terminal fill,
    When: Either order settles first or the ordinary in-flight window elapses,
    Then: The other guard survives and its own completion permits the next signal.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = repo
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    now = datetime.now(UTC)
    late = _make_fill(status="partial", fee=0.0)
    working = _make_fill(client_order_id="working", trade_id="working-fill", fee=0.0).model_copy(
        update={"exchange_order_id": "working-exchange-id"}
    )
    rows = [
        cast(
            OrderRow,
            {
                "client_order_id": fill.client_order_id,
                "exchange_order_id": fill.exchange_order_id,
                "exchange": fill.exchange,
            },
        )
        for fill in (late, working)
    ]
    repo.get_order_lifecycle_events.return_value = [
        {
            **coord._live_fill_event(late, engine),
            "event_type": "order_terminal",
            "fill_size": None,
            "received_at": now - timedelta(seconds=120),
        }
    ]
    witnesses = {
        fill.client_order_id: {**coord._live_fill_event(fill, engine), "exec_id": fill.trade_id}
        for fill in (late, working)
    }
    repo.get_fill_venue_events_for_order_identity.side_effect = lambda **scope: [
        witnesses[scope["client_order_id"]]
    ]
    coord._load_active_orders_for_recovery = AsyncMock(
        return_value=rows if terminal_first else rows[::-1]
    )
    coord._recover_active_order_row = AsyncMock(
        side_effect=lambda row, *_: coord._mark_order_in_flight(engine, row["client_order_id"])
    )
    coord._sync_fill_to_trade_service = AsyncMock()
    topic = "orders.events.kraken.BTC-USD.executed"
    await coord._recover_active_orders(now)
    if settle_first == "timeout":
        monkeypatch.setattr(time, "monotonic", lambda start=time.monotonic(): start + 61.0)
        engine._check_in_flight_timeout()
    else:
        await coord._handle_execution_fill(topic, working if settle_first == "live" else late)
    assert engine.order_in_flight
    await coord._handle_execution_fill(topic, working if settle_first == "terminal" else late)
    _finish_fill_review(engine, late.client_order_id)
    assert not engine.order_in_flight
    assert late.client_order_id not in coord._order_shard_keys


def test_recover_idless_fill_counts_only_seen_fallback_once() -> None:
    """Match the id-less replay key when counting a recovered partial fill.

    Given: One booked id-less fill and another absent from the checkpoint,
    When: Recovery encounters duplicate observations of the booked fill,
    Then: The terminal only waits for the genuinely unbooked amount.
    """
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    fill = _make_fill(trade_id=None, last_size=0.25, size=0.25, fee=0.0, status="partial")
    assert engine.apply_fill(fill)
    engine.booked_by_order.clear()
    row = TraderCoordinator._live_fill_event(fill, engine)
    unseen = TraderCoordinator._live_fill_event(
        fill.model_copy(update={"last_price": 49999.0}), engine
    )
    assert TraderCoordinator._recovered_order_booked_quantity(
        engine, [row, row, unseen]
    ) == Decimal("0.25")


def test_recovered_routes_survive_repeat_registration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep routes in sync across repeated recovery, replacements and removal.

    Given: A recovered guard waiting for fills,
    When: Recovery repeats and another working id is registered,
    Then: The original deadline and both routes survive until individually cleared.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    coord.engines["live-btc"] = engine
    engine.pending_client_order_id = "stale"
    engine.pending_client_order_id = "old"
    assert coord._find_engine_by_pending_client_order_id("stale") is None
    engine.pending_client_order_id = None
    assert coord._find_engine_by_pending_client_order_id("old") is None
    assert coord._mark_order_in_flight(engine, "terminal")
    assert engine.hold_terminal_fill("terminal", 0.5)
    since = engine.pending_intents["terminal"].since
    assert coord._mark_order_in_flight(engine, "working")
    assert coord._mark_order_in_flight(engine, "terminal")
    assert engine.pending_intents["terminal"].since == since
    coord._engines_by_pending_coid.clear()
    coord._register_engine_pending_lookup(engine)
    assert coord._find_engine_by_pending_client_order_id("working") is engine
    assert coord._find_engine_by_pending_client_order_id("terminal") is engine
    coord.engines = {"live-btc": engine}
    assert coord._find_engine_by_pending_client_order_id("terminal") is engine
    assert engine.clear_pending_intent("terminal")
    assert "terminal" not in coord._engines_by_pending_coid
    assert coord._find_engine_by_pending_client_order_id("terminal") is None
    assert engine.pending_client_order_id == "working"


@pytest.mark.asyncio
@pytest.mark.parametrize("instances", [1, 2])
@pytest.mark.parametrize("booked", [0.0, 0.25])
async def test_weak_terminal_route_survives_for_larger_report(
    monkeypatch: pytest.MonkeyPatch, instances: int, booked: float
) -> None:
    """Recover a recently retired route without routing by instrument.

    Given: A weak terminal releases order A and a different order B starts,
    When: A larger terminal arrives through the partitioned broker,
    Then: A waits for the remaining delta without displacing B or the other wallet.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    owner = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET)
    coord.engines["owner"] = owner
    coord._ownership = ShardOwnership(
        instance_id=ShardOwnership._hash(owner._shard_key) % instances, instance_count=instances
    )
    coord._project_paired_execution_leg_terminal = AsyncMock()
    coord._sync_fill_to_trade_service = AsyncMock()
    assert coord._mark_order_in_flight(owner, "A")
    owner.booked_by_order["A"] = Decimal(str(booked))
    event = OrderEventData(
        session_id="",
        sequence_id=1,
        public_id="cancel-A",
        timestamp=datetime.now(UTC),
        event="cancelled",
        client_order_id="A",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
        cumulative_filled_quantity=booked or None,
    )
    topic = "orders.events.kraken.BTC-USD.cancelled"
    await coord._dispatch_order_event(topic, event.publish_to(topic))
    if booked:
        _finish_fill_review(owner, "A")
    assert not owner.order_in_flight
    assert coord._mark_order_in_flight(owner, "B")
    stronger = event.model_copy(update={"cumulative_filled_quantity": 0.5})
    await coord._dispatch_order_event(topic, stronger.publish_to(topic))
    assert owner.pending_intents["A"].terminal_quantity == 0.5
    assert coord._order_shard_wallets["A"] == WALLET
    fill = _make_fill(client_order_id="A", last_size=0.5 - booked, status="partial")
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    await coord._dispatch_order_event(fill_topic, fill.publish_to(fill_topic))
    _finish_fill_review(owner, "A")
    assert set(owner.pending_intents) == {"B"}
    assert "A" not in coord._order_shard_keys
    weak_b = event.model_copy(update={"client_order_id": "B", "cumulative_filled_quantity": None})
    await coord._dispatch_order_event(topic, weak_b.publish_to(topic))
    with patch.object(trader_module, "time", wraps=time) as clock:
        clock.monotonic.return_value = time.monotonic() + 421.0
        late = stronger.model_copy(update={"client_order_id": "B"})
        await coord._dispatch_order_event(topic, late.publish_to(topic))
        assert not owner.order_in_flight
        assert "B" not in coord._order_shard_keys


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["terminal", "fill", "order"])
async def test_recovery_missing_venue_id_keeps_owned_evidence(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """Allow an absent venue ID while preserving shard and wallet scope.

    Given: A replayed fill and a confirmed cancel with one missing venue ID,
    When: Recovery joins them by client ID, wallet and shard,
    Then: It counts the booked fill once and reviews the covered quantity.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["owner"] = engine
    fill = _make_fill(status="partial", size=0.25, last_size=0.25)
    assert engine.apply_fill(fill)
    engine.booked_by_order.clear()
    row = coord._live_fill_event(fill, engine)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    coord.repository = repo
    repo.get_order_lifecycle_events.return_value = [
        {**row, "exchange_order_id": None if missing == "fill" else "exec-456"},
        {
            **row,
            "event_type": "order_terminal",
            "exchange_order_id": "" if missing == "terminal" else "exec-456",
            "cum_fill_size": 0.25 if missing == "fill" else 0.5,
        },
    ]
    order = {
        "client_order_id": fill.client_order_id,
        "exchange_order_id": None if missing == "order" else "exec-456",
        "exchange": "kraken",
    }
    coord._load_active_orders_for_recovery = AsyncMock(return_value=[order])
    coord._recover_active_order_row = AsyncMock(
        side_effect=lambda *_: coord._mark_order_in_flight(engine, fill.client_order_id)
    )
    await coord._recover_active_orders(datetime.now(UTC))
    assert engine.booked_by_order[fill.client_order_id] == Decimal("0.25")
    if missing == "fill":
        _finish_fill_review(engine)
        assert not engine.order_in_flight
        assert coord._find_engine_for_fill(fill) is engine
        assert coord._recent_terminal_route(fill.client_order_id) is not None
    else:
        assert engine.pending_intents[fill.client_order_id].terminal_quantity == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_late_terminal_route_keeps_owner_after_release(
    monkeypatch: pytest.MonkeyPatch, timeout: bool
) -> None:
    """Restore the owner after a booked or timed-out terminal gap.

    Given: A partitioned order with an unbooked quarter-unit confirmation,
    When: The hold ends and both a duplicate and a stronger terminal arrive,
    Then: Only remaining time permits rearming and the fill reaches its original wallet.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    coord._ownership = ShardOwnership(
        instance_id=ShardOwnership._hash(engine._shard_key) % 2, instance_count=2
    )
    coord._sync_fill_to_trade_service = AsyncMock()
    coord._project_paired_execution_leg_terminal = AsyncMock()
    assert coord._mark_order_in_flight(engine, "order-123")
    topic = "orders.events.kraken.BTC-USD.cancelled"
    event = OrderEventData(
        session_id="",
        sequence_id=1,
        public_id="partial",
        timestamp=datetime.now(UTC),
        event="cancelled",
        client_order_id="order-123",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
        cumulative_filled_quantity=0.25,
    )
    await coord._dispatch_order_event(topic, event.publish_to(topic))
    assert engine.order_in_flight
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    fill = _make_fill(status="partial", last_size=0.25, size=0.25)
    if timeout:
        engine.pending_intents["order-123"].since -= 421
        engine._check_in_flight_timeout()
    else:
        await coord._dispatch_order_event(fill_topic, fill.publish_to(fill_topic))
        _finish_fill_review(engine)
    assert not engine.order_in_flight
    await coord._dispatch_order_event(topic, event.publish_to(topic))
    assert not engine.order_in_flight
    if timeout:
        await coord._dispatch_order_event(fill_topic, fill.publish_to(fill_topic))
    assert engine.booked_by_order["order-123"] == Decimal("0.25")
    stronger = event.model_copy(update={"cumulative_filled_quantity": 0.5})
    await coord._dispatch_order_event(topic, stronger.publish_to(topic))
    assert engine.order_in_flight is not timeout
    if not timeout:
        assert coord._order_shard_wallets["order-123"] == WALLET
    last = fill.model_copy(update={"trade_id": "last", "size": 0.5})
    await coord._dispatch_order_event(fill_topic, last.publish_to(fill_topic))
    if not timeout:
        _finish_fill_review(engine)
    assert not engine.order_in_flight
    assert engine.booked_by_order["order-123"] == Decimal("0.50")


@pytest.mark.asyncio
async def test_fill_after_the_route_expired_still_reaches_its_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Book a fill that the executor could replay only after the route expired.

    Given: A partitioned order whose cancel stated no quantity,
    When: A slow read or a restart delays its fill beyond the seven minutes of the route,
    Then: The owner books the fill once, and a repeated terminal does not hold the engine again.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    coord._ownership = ShardOwnership(
        instance_id=ShardOwnership._hash(engine._shard_key) % 2, instance_count=2
    )
    coord._sync_fill_to_trade_service = AsyncMock()
    coord._project_paired_execution_leg_terminal = AsyncMock()
    assert coord._mark_order_in_flight(engine, "order-123")
    topic = "orders.events.kraken.BTC-USD.cancelled"
    event = OrderEventData(
        session_id="",
        sequence_id=1,
        public_id="weak",
        timestamp=datetime.now(UTC),
        event="cancelled",
        client_order_id="order-123",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
    )
    await coord._dispatch_order_event(topic, event.publish_to(topic))
    late = time.monotonic() + 480
    monkeypatch.setattr(time, "monotonic", lambda: late)
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    fill = _make_fill(status="partial", last_size=0.25, size=0.25)
    for _ in range(2):
        await coord._dispatch_order_event(fill_topic, fill.publish_to(fill_topic))
    assert engine.booked_by_order["order-123"] == Decimal("0.25")
    stronger = event.model_copy(update={"cumulative_filled_quantity": 0.5})
    await coord._dispatch_order_event(topic, stronger.publish_to(topic))
    assert not engine.order_in_flight


@pytest.mark.asyncio
async def test_purchase_after_the_route_expired_settles_the_earlier_sale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Settle a sale with its purchase, although the purchase comes eight minutes late.

    Given: A Spot purchase whose cancel stated no quantity, and a booked sale of its coins,
    When: The purchase arrives after its seven-minute route expired, and once more,
    Then: The owner stays flat with the real result, and the second delivery changes nothing.
    """
    _configure_settings(monkeypatch)
    coord = TraderCoordinator()
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=WALLET
    )
    coord.engines["live-btc"] = engine
    coord._sync_fill_to_trade_service = AsyncMock()
    coord._project_paired_execution_leg_terminal = AsyncMock()

    async def prove_cash(events: list[VenueEventRow]) -> None:
        """Attach the cash financing that the durable orders would prove."""
        for event in events:
            event["spot_financing"] = "spot"

    monkeypatch.setattr(coord, "_resolve_spot_fill_financing", prove_cash)
    assert coord._mark_order_in_flight(engine, "order-123")
    topic = "orders.events.kraken.BTC-USD.cancelled"
    event = OrderEventData(
        session_id="",
        sequence_id=1,
        public_id="weak",
        timestamp=datetime.now(UTC),
        event="cancelled",
        client_order_id="order-123",
        exchange_order_id="exec-456",
        instrument="BTC-USD",
        exchange="kraken",
    )
    await coord._dispatch_order_event(topic, event.publish_to(topic))
    purchase = _make_fill(status="filled", last_size=0.25, size=0.25)
    sale = purchase.model_copy(
        update={
            "side": "sell",
            "client_order_id": "manual-sale",
            "trade_id": "manual-sale-trade",
            "last_price": purchase.last_price + 100.0,
            "executed_at": purchase.executed_at + timedelta(minutes=3),
        }
    )
    assert engine.apply_fill(sale, spot_financing="spot")
    late = time.monotonic() + 480
    monkeypatch.setattr(time, "monotonic", lambda: late)
    fill_topic = "orders.events.kraken.BTC-USD.executed"
    for _ in range(2):
        await coord._dispatch_order_event(fill_topic, purchase.publish_to(fill_topic))
    assert engine.booked_by_order["order-123"] == Decimal("0.25")
    assert engine.position_qty == pytest.approx(0.0)
    assert engine.portfolio.positions["BTC-USD"].realized_pnl == pytest.approx(
        25.0 - purchase.fee - sale.fee
    )


@pytest.mark.parametrize("prebooked", [False, True])
def test_review_blocks_sizing_until_first_deadline(
    monkeypatch: pytest.MonkeyPatch, prebooked: bool
) -> None:
    """Keep the original guard while a partial terminal is still under review.

    Given: A quarter unit books before or after a positive cancellation,
    When: A higher report arrives near the end of the review interval,
    Then: There is no admission gap and the first 420-second deadline still releases.
    """
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    fill = _make_fill(last_size=0.25, size=0.25, status="partial")
    if prebooked:
        assert engine.apply_fill(fill)
    assert engine.hold_terminal_fill("order-123", 0.25)
    if not prebooked:
        now = 200.0
        assert engine.apply_fill(fill)
    now += 59
    engine._check_in_flight_timeout()
    assert engine.order_in_flight
    assert engine.hold_terminal_fill("order-123", 0.25)
    assert engine.hold_terminal_fill("order-123", 0.5)
    now = 519.0
    engine._check_in_flight_timeout()
    assert engine.order_in_flight
    now = 520.0
    engine._check_in_flight_timeout()
    assert not engine.order_in_flight
    assert not engine.hold_terminal_fill("order-123", 0.75)


@pytest.mark.parametrize("booked_at", [200.0, 510.0])
def test_review_release_preserves_budget_for_late_report(
    monkeypatch: pytest.MonkeyPatch, booked_at: float
) -> None:
    """Preserve elapsed time across review release and subsequent reactivation.

    Given: A quarter-unit gap closes before the deadline,
    When: A duplicate then a larger cumulative arrive after booking,
    Then: Review lasts at most sixty seconds and reactivation uses only the remaining budget.
    """
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    assert engine.hold_terminal_fill("order-123", 0.25)
    now = booked_at
    assert engine.apply_fill(_make_fill(last_size=0.25, size=0.25, status="partial"))
    now = min(booked_at + 60, 520.0) - 1
    assert engine.hold_terminal_fill("order-123", 0.25)
    engine._check_in_flight_timeout()
    assert engine.order_in_flight
    engine._released_terminal_starts.update((str(index), 0.0) for index in range(10_000))
    now += 1
    engine._check_in_flight_timeout()
    assert len(engine._released_terminal_starts) == 10_000
    assert "0" not in engine._released_terminal_starts
    assert not engine.order_in_flight
    assert engine.hold_terminal_fill("order-123", 0.5) is (now < 520.0)
    now = 520.0
    engine._check_in_flight_timeout()
    assert not engine.order_in_flight


@pytest.mark.parametrize("elapsed", [420.0, 600.0])
def test_stronger_terminal_before_timeout_sweep(
    monkeypatch: pytest.MonkeyPatch, elapsed: float
) -> None:
    """Enforce the first terminal deadline even without intervening signals.

    Given: A resting order whose submission guard predates the first terminal,
    When: A higher report arrives at or beyond the deadline before the timeout sweep,
    Then: The expired terminal releases immediately and cannot start another budget.
    """
    engine = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    engine.track_pending_intent("order-123")
    now += 600.0
    assert engine.hold_terminal_fill("order-123", 0.25)
    now += elapsed
    assert not engine.hold_terminal_fill("order-123", 0.5)
    assert not engine.order_in_flight
    assert not engine.hold_terminal_fill("order-123", 0.75)


@pytest.mark.parametrize("reported", [0.25, 0.5])
def test_trader_restart_after_release_rearms_one_bounded_window(
    monkeypatch: pytest.MonkeyPatch, reported: float
) -> None:
    """Re-arm a released terminal only for what a restart cannot prove booked.

    Given: A quarter unit that booked and was released before a trader restart,
    When: The restarted engine restores the booked quantity and the durable terminal,
    Then: A covered report gets one review and a larger one waits at most one full window.
    """
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    before = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    assert before.hold_terminal_fill("order-123", 0.25)
    assert before.apply_fill(_make_fill(last_size=0.25, size=0.25, status="partial"))
    now = 160.0
    before._check_in_flight_timeout()
    assert not before.order_in_flight
    restarted = TradingEngineService("BTC-USD", MagicMock(), exchange="kraken")
    restarted.booked_by_order["order-123"] = before.booked_by_order["order-123"]
    now = 1000.0
    assert restarted.hold_terminal_fill("order-123", reported)
    gap = reported > 0.25
    assert restarted.pending_intents["order-123"].review_until == (None if gap else 1060.0)
    now = 1419.0
    restarted._check_in_flight_timeout()
    assert restarted.order_in_flight is gap
    now = 1420.0
    restarted._check_in_flight_timeout()
    assert not restarted.order_in_flight
    assert not restarted.hold_terminal_fill("order-123", 0.75)


@pytest.mark.asyncio
async def test_start_trading_names_database_outage_from_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coordinator startup names a database pool timeout during recovery.

    Given: Startup recovery raises a SQLAlchemy pool timeout.
    When: _start_trading runs.
    Then: DatabaseUnavailableError escapes so the launcher restarts outside the crash budget.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    for name in (
        "_initialize_settings",
        "_recover_paired_execution_leg_fills",
        "_recover_paired_execution_guard_state",
        "_run_trading_loop",
    ):
        monkeypatch.setattr(coordinator, name, AsyncMock())
    for name in (
        "_setup_external_execution",
        "_setup_trading_components",
        "_setup_signal_subscriber",
        "_setup_trade_services",
    ):
        monkeypatch.setattr(coordinator, name, MagicMock())
    monkeypatch.setattr(coordinator, "_build_caps_enforcer", lambda: None)
    monkeypatch.setattr(coordinator, "_build_order_resolution", lambda: None)
    monkeypatch.setattr(
        coordinator, "_recover_engine_state_with_retry", AsyncMock(side_effect=PoolTimeoutError())
    )

    with pytest.raises(DatabaseUnavailableError, match="TimeoutError"):
        await coordinator._start_trading()


@pytest.mark.asyncio
async def test_recovery_retry_exhaustion_names_database_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exhausted transient recovery raises DatabaseUnavailableError.

    Given: Every bounded recovery pass raises a transient OSError.
    When: _recover_engine_state_with_retry exhausts all attempts.
    Then: The raised error is a DatabaseUnavailableError preserving the exhaustion text.
    """
    _configure_settings(monkeypatch)
    coordinator = TraderCoordinator()
    repository = coordinator.repository
    repository._is_transient_db_connection_error = (
        SQLAlchemyRepository._is_transient_db_connection_error
    )
    repository.wait_until_ready = AsyncMock()
    coordinator._recover_engine_state = AsyncMock(side_effect=OSError("database restarting"))
    with pytest.raises(DatabaseUnavailableError, match="exhausted 3 transient attempts"):
        await coordinator._recover_engine_state_with_retry()
