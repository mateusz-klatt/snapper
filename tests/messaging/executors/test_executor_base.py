"""Tests for ExchangeExecutorService base class."""

import asyncio
import contextlib
import json
import math
import time as time_module
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from types import TracebackType
from typing import Any
from typing import Literal
from typing import TypedDict
from typing import cast
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch
from unittest.mock import patch as mock_patch
from uuid import NAMESPACE_URL
from uuid import uuid5

import ccxt
import pytest
import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy.exc import SQLAlchemyError

import snapper.application.process_manager.launcher as launcher_module
import snapper.messaging.executors.base as base_module
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.notify.rules.order_unknown import OrderUnknownRule
from snapper.application.oneshot_roundtrip.evidence import _order_verdict
from snapper.application.oneshot_roundtrip.records import OneshotCredentialRotationError
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.fill_aliases import resolve_live_fill_event
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.application.trade.trade_service import TradeService
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.types import ORDER_STATUS_REASON_VENUE_LOOKUP
from snapper.core.types import FillStatusEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderEventType
from snapper.core.types import OrderExchange
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.order_resolution_dispatch import DispatchAlreadyDeliveredError
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import OrderIdentityScope
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import RecordVenueEventParams
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations import kraken_futures as futures_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.kraken_futures import KrakenFuturesOrderFills
from snapper.infrastructure.exchanges.implementations.paper import PaperExchangeClient
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.executors.walutomat import WalutomatOrderExecutor
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import OrderReplaceData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.topics.builders import order_commands_prefix
from tests.helpers.candle_repair import seed_instrument
from tests.helpers.live_admission import sell_limit_mark

TEST_DB_URL = "sqlite:///:memory:"
_INTENT_WALLET = "00000000-0000-4000-8000-000000000241"


def zmq_socket_stub(
    track_calls: list[tuple[int, int]] | None = None, **kwargs: Any
) -> SimpleNamespace:
    """Create a stub ZMQ socket for testing."""

    def _setsockopt(opt: int, val: int) -> None:
        if track_calls is not None:
            track_calls.append((opt, val))

    return SimpleNamespace(setsockopt=_setsockopt, **kwargs)


class DummyExecutor(ExchangeExecutorService[Any]):
    """Test stub for ExchangeExecutorService."""

    def __init__(self, client: Any) -> None:
        """Initialize the instance."""
        super().__init__()
        self._client = client
        self.settings = cast(
            Any,
            SimpleNamespace(
                db_url=TEST_DB_URL,
                zmq_broker_xpub="xpub",
                zmq_broker_xsub="xsub",
                master_password=None,
            ),
        )

    def _create_exchange_client(self) -> Any:
        return self._client

    def _get_exchange_name(self) -> Literal["paper"]:
        return "paper"


def test_runtime_dependency_guards_raise_when_uninitialized() -> None:
    """Missing executor runtime dependencies raise explicit RuntimeErrors.

    Given: An executor that has not completed startup wiring,
    When: Runtime dependencies are required directly,
    Then: Each guard raises a named RuntimeError instead of relying on assert.
    """
    executor = DummyExecutor(SimpleNamespace())
    with pytest.raises(RuntimeError, match="ZMQ context"):
        executor._require_context()
    with pytest.raises(RuntimeError, match="Exchange client not initialized"):
        executor._require_exchange_client()
    with pytest.raises(RuntimeError, match="Repository not initialized"):
        executor._require_repository()
    with pytest.raises(RuntimeError, match="Repository not initialized"):
        executor._require_sqlalchemy_repository()


def test_require_sqlalchemy_repository_rejects_plain_repository() -> None:
    """SQL-specific paths reject non-SQL repositories explicitly.

    Given: An executor with a repository that is not SQLAlchemy-backed,
    When: A SQLAlchemy-only helper is required,
    Then: A TypeError replaces the prior debug-only type assertion.
    """
    executor = DummyExecutor(SimpleNamespace())
    executor.repository = cast(Repository, SimpleNamespace())
    with pytest.raises(TypeError, match="SQLAlchemyRepository required"):
        executor._require_sqlalchemy_repository()


def test_require_sqlalchemy_repository_returns_sql_repository() -> None:
    """SQL-specific paths return the initialized SQLAlchemy repository.

    Given: An executor with a SQLAlchemy-backed repository,
    When: The typed repository guard is called,
    Then: It returns the configured repository instance unchanged.
    """
    executor = DummyExecutor(SimpleNamespace())
    repository = MagicMock(spec=SQLAlchemyRepository)
    executor.repository = repository
    assert executor._require_sqlalchemy_repository() is repository


@pytest.mark.asyncio
async def test_start_with_websocket_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test executor start with websocket-enabled client.

    Given: An executor with a websocket-supporting exchange client,
    When: start() is called,
    Then: The executor runs with order, execution, and heartbeat handlers.
    """

    class WebsocketClient:
        supports_websocket_executions = True

        def set_tracker(self, tracker: Any) -> None:
            """No-op tracker injection for tests."""

        async def __aenter__(self) -> WebsocketClient:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

    client = WebsocketClient()
    executor = DummyExecutor(client)
    cast(Any, executor)._order_handler = lambda: asyncio.sleep(0)
    cast(Any, executor)._execution_handler = lambda: asyncio.sleep(0)
    cast(Any, executor)._heartbeat_loop = lambda: asyncio.sleep(0)
    monkeypatch.setattr(base_module, "get_repository", lambda _url: SimpleNamespace())
    monkeypatch.setattr(
        base_module,
        "get_settings_service",
        AsyncMock(return_value=MagicMock(get_setting=MagicMock(return_value=False))),
    )
    monkeypatch.setattr(base_module, "get_settings_with_service", lambda _svc: executor.settings)

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None,
                close=lambda: None,
                term=lambda: None,
                setsockopt=lambda *_: None,
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

    monkeypatch.setattr("snapper.messaging.executors.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        base_module,
        "ValidatedSubscriber",
        lambda sock: SimpleNamespace(close=sock.close, subscribe=lambda *_: None),
    )
    monkeypatch.setattr(
        base_module,
        "ValidatedPublisher",
        lambda sock: SimpleNamespace(close=sock.close),
    )
    monkeypatch.setattr(asyncio, "gather", AsyncMock(return_value=None))
    await executor.start()


@pytest.mark.asyncio
async def test_start_without_websocket_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test executor start without websocket support.

    Given: An executor with a non-websocket exchange client,
    When: start() is called,
    Then: The executor runs order and heartbeat handlers without execution handler.
    """

    class NoWebsocketClient:
        supports_websocket_executions = False

        def set_tracker(self, tracker: Any) -> None:
            """No-op tracker injection for tests."""

        async def __aenter__(self) -> NoWebsocketClient:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

    client = NoWebsocketClient()
    executor = DummyExecutor(client)
    cast(Any, executor)._order_handler = lambda: asyncio.sleep(0)
    cast(Any, executor)._heartbeat_loop = lambda: asyncio.sleep(0)
    monkeypatch.setattr(base_module, "get_repository", lambda _url: SimpleNamespace())
    monkeypatch.setattr(
        base_module,
        "get_settings_service",
        AsyncMock(return_value=MagicMock(get_setting=MagicMock(return_value=False))),
    )
    monkeypatch.setattr(base_module, "get_settings_with_service", lambda _svc: executor.settings)

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None,
                close=lambda: None,
                term=lambda: None,
                setsockopt=lambda *_: None,
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

    monkeypatch.setattr("snapper.messaging.executors.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        base_module,
        "ValidatedSubscriber",
        lambda sock: SimpleNamespace(close=sock.close, subscribe=lambda *_: None),
    )
    monkeypatch.setattr(
        base_module,
        "ValidatedPublisher",
        lambda sock: SimpleNamespace(close=sock.close),
    )
    monkeypatch.setattr(asyncio, "gather", AsyncMock(return_value=None))
    await executor.start()


class MergedDummyClient(SimpleNamespace):
    """Test stub for exchange client with order methods."""

    async def create_order(self, request: Any) -> SimpleNamespace:
        """Create a test order."""
        return SimpleNamespace(id="ex123", db_order_id=None, db_order_public_id=None)

    async def subscribe_executions(self) -> AsyncIterator[Any]:
        """Subscribe to execution updates."""
        if False:
            yield None


class MergedDummyExecutor(ExchangeExecutorService[Any]):
    """Test stub for merged exchange executor."""

    def _create_exchange_client(self) -> MergedDummyClient:
        return MergedDummyClient()

    def _get_exchange_name(self) -> str:
        return "kraken"


def _enable_live_trading[ClientT: ExchangeClientBase](
    executor: ExchangeExecutorService[ClientT], *, check_notional: bool = False
) -> None:
    """Wire the live-trading interlock to report ``enabled``.

    The interlock reads ``live_trading_mode`` fresh per non-paper submit
    and fails closed to ``halted`` when no settings service is wired, so
    submit-path tests that must reach the venue call point the settings
    service at an ``enabled`` fresh read.
    """
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    executor._require_live_halt_clear = AsyncMock()
    if not check_notional:
        executor._require_final_live_notional = AsyncMock()
        executor._place_wallet_checked_order = AsyncMock(side_effect=_place_with_test_client)


async def _place_with_test_client(
    client: ExchangeClientBase, request: ExchangeOrderRequest
) -> ExchangeOrderSnapshot:
    """Pass placement tests through their venue doubles after mocking risk admission."""
    return await client.create_order(request)


class _IntentMaterial(TypedDict, total=False):
    """Explicit request material authored before an executor test frame."""

    strategy_id: str
    exchange: str
    instrument: str
    mode: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    stop_price: float | None
    leverage: int
    origin: str


def _durable_command(
    client_order_id: str = "c1", *, material: _IntentMaterial | None = None
) -> TradeCommandRow:
    """Author fixed durable intent independently of an incoming request frame.

    Args:
        client_order_id: Fixed client identity chosen by the test author.
        material: Explicit request properties that differ from the fixture defaults.

    Returns:
        A complete typed command with an independent logical identity and scope.
    """
    authored = material or _IntentMaterial()
    now = datetime.now(UTC)
    exchange = authored.get("exchange", "kraken")
    instrument = authored.get("instrument", "BTC-USD")
    mode = authored.get("mode", "live")
    return {
        "public_id": str(uuid5(NAMESPACE_URL, f"snapper-test-intent:{client_order_id}")),
        "timestamp": now,
        "session_id": "fixture-session",
        "sequence_id": 1,
        "command_type": "create",
        "shard_key": f"{exchange}.{instrument}.{mode}",
        "exchange": exchange,
        "instrument": instrument,
        "mode": mode,
        "strategy_id": authored.get("strategy_id", "s1"),
        "client_order_id": client_order_id,
        "venue_client_id": client_order_id,
        "idempotency_key": None,
        "side": authored.get("side", "buy"),
        "order_type": authored.get("order_type", "limit"),
        "quantity": authored.get("quantity", 1.0),
        "price": authored.get("price", 1.0),
        "stop_price": authored.get("stop_price"),
        "leverage": None,
        "reduce_only": False,
        "post_only": False,
        "status": "dispatched",
        "attempt_count": 1,
        "last_error": None,
        "created_at": now,
        "dispatched_at": now,
        "acked_at": None,
        "terminal_at": None,
        "exchange_order_id": None,
        "supersedes_command_id": None,
        "correlation_id": "fixture-correlation",
        "wallet_public_id": _INTENT_WALLET,
        "operator_public_id": None,
        "user_public_id": None,
        "source_surface": "strategy",
        "origin": authored.get("origin", "live"),
    }


def _given_durable_intent[ClientT: ExchangeClientBase](
    executor: ExchangeExecutorService[ClientT],
    command: TradeCommandRow,
    repository: MagicMock | None = None,
    *,
    check_notional: bool = False,
) -> None:
    """Configure keyed lineage and historical proof for previously authored intent.

    Args:
        executor: Actual executor whose scope must agree with the fixed intent.
        command: Complete previously authored command, never a processing frame.
        repository: Optional existing contract double with separately configured evidence.
        check_notional: Exercise the real risk policy when the test supplies its evidence.
    """
    original = command.copy()
    if repository is None:
        repository = MagicMock(spec=Repository)

    async def _lookup(cid: str, exchange: str) -> TradeCommandRow | None:
        """Resolve the fixed client and actual venue identity.

        Args:
            cid: Requested client order identity.
            exchange: Actual executor venue.

        Returns:
            A fresh fixed row for the authored identity, otherwise None.
        """
        if cid != original["client_order_id"] or exchange != original["exchange"]:
            return None
        return original.copy()

    async def _proof(public_id: str) -> TradeCommandRow:
        """Resolve only the logical identity of the previously authored command.

        Args:
            public_id: Logical command identity whose history proof is required.

        Returns:
            A copy of the fixed matching durable intent.

        Raises:
            TradeCommandMaterialUnavailableError: If the logical identity is unknown.
        """
        if public_id != original["public_id"]:
            raise TradeCommandMaterialUnavailableError(public_id, "fixture_intent_missing")
        return original.copy()

    repository.get_active_create_command_by_client_order_id = AsyncMock(side_effect=_lookup)
    repository.require_consistent_trade_command_material = AsyncMock(side_effect=_proof)
    executor.repository = cast(Repository, repository)
    executor.wallet_public_id = _INTENT_WALLET
    executor._require_dispatch_guard = AsyncMock()
    executor._require_live_halt_clear = AsyncMock()
    if not check_notional:
        executor._require_final_live_notional = AsyncMock()
        executor._place_wallet_checked_order = AsyncMock(side_effect=_place_with_test_client)


def settled_statuses(executor: Any) -> list[OrderEventType]:
    """Return the published statuses without the early ``unknown`` of a running lookup."""
    return [
        call.args[1]
        for call in executor._publish_order_status.await_args_list
        if call.kwargs.get("reason") != ORDER_STATUS_REASON_VENUE_LOOKUP
    ]


def make_order(**overrides: Any) -> OrderRequestData:
    """Create an OrderRequestData with optional overrides."""
    return OrderRequestData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        type="order_request",
        exchange=overrides.get("exchange", "paper"),
        instrument=overrides.get("instrument", "BTC-USD"),
        side=overrides.get("side", "buy"),
        order_type=overrides.get("order_type", "limit"),
        price=overrides.get("price", 1.0),
        quantity=overrides.get("quantity", 1.0),
        strategy_id=overrides.get("strategy_id", "s1"),
        client_order_id=overrides.get("client_order_id", "c1"),
        mode=overrides.get("mode", "paper"),
        signaled_at=overrides.get("signaled_at", datetime.now(tz=UTC)),
        leverage=overrides.get("leverage"),
        reduce_only=overrides.get("reduce_only", False),
        wallet_public_id=overrides.get("wallet_public_id", ""),
    )


@pytest.mark.asyncio
async def test_process_order_rejects_non_tradeable(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order rejection when instrument is not tradeable.

    Given: An executor where is_tradeable returns False,
    When: _process_order is called,
    Then: Order is rejected before reaching _execute_live_order and stale dedup state is cleared.
    """
    ex: Any = MergedDummyExecutor()
    ex.publisher = SimpleNamespace(send_multipart=AsyncMock())
    ex.running = True
    ex._publish_order_status = AsyncMock()
    ex._execute_live_order = AsyncMock()
    monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: False)
    _given_durable_intent(ex, _durable_command("c1", material={"instrument": "NONTRADEABLE-USD"}))
    order = make_order(
        instrument="NONTRADEABLE-USD",
        wallet_public_id=_INTENT_WALLET,
        exchange="kraken",
        mode="live",
    )
    ex._unrecorded_order_terminal_dropped_cids.add(order.client_order_id)
    await ex._process_order(order)
    assert order.client_order_id not in ex.pending_orders
    assert order.client_order_id not in ex._unrecorded_order_terminal_dropped_cids
    ex._execute_live_order.assert_not_awaited()
    ex._publish_order_status.assert_awaited_once()
    rejected_call = ex._publish_order_status.call_args
    assert rejected_call[0][1] == "rejected"
    cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("published", [True, False])
async def test_non_tradeable_rejection_records_durable_evidence(
    monkeypatch: pytest.MonkeyPatch, published: bool
) -> None:
    """A not-tradeable rejection leaves durable evidence once it is published.

    Given: A live order on an instrument that is not tradeable,
    When: The REJECTED status is published or fails to publish,
    Then: An order_rejected venue event is recorded only after a successful
        publish, so the order-resolution guard can prove the order terminal.
    """
    ex = MergedDummyExecutor()
    record = AsyncMock()
    execute = AsyncMock()
    monkeypatch.setattr(ex, "_publish_order_status", AsyncMock(return_value=published))
    monkeypatch.setattr(ex, "_record_venue_event", record)
    monkeypatch.setattr(ex, "_execute_live_order", execute)
    monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: False)
    _given_durable_intent(ex, _durable_command("c1", material={"instrument": "NONTRADEABLE-USD"}))
    order = make_order(
        instrument="NONTRADEABLE-USD",
        wallet_public_id=_INTENT_WALLET,
        exchange="kraken",
        mode="live",
    )
    await ex._process_order(order)
    execute.assert_not_awaited()
    if published:
        record.assert_awaited_once()
        assert record.await_args is not None
        event = record.await_args.args[0]
        assert (event["event_type"], event["client_order_id"]) == ("order_rejected", "c1")
        assert event["error"] == "instrument NONTRADEABLE-USD not tradeable"
    else:
        record.assert_not_awaited()


@pytest.mark.asyncio
async def test_process_order_rejects_on_execute_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order rejection when execution fails.

    Given: A running executor with mocked execute that raises error,
    When: _process_order is called,
    Then: Order status 'rejected' is published without a fill, and tracking is cleared.
    """
    ex: Any = MergedDummyExecutor()
    ex.publisher = SimpleNamespace(send_multipart=AsyncMock())
    ex.running = True
    ex._publish_execution = AsyncMock()
    ex._publish_order_status = AsyncMock()
    ex._execute_live_order = AsyncMock(side_effect=RuntimeError("fail"))
    monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
    _given_durable_intent(ex, _durable_command("c1"))
    _enable_live_trading(ex)
    order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
    ex._unrecorded_order_terminal_dropped_cids.add(order.client_order_id)
    await ex._process_order(order)
    ex._publish_execution.assert_not_awaited()
    ex._publish_order_status.assert_awaited()
    assert order.client_order_id not in ex.pending_orders
    assert order.client_order_id not in ex._unrecorded_order_terminal_dropped_cids
    cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


@pytest.mark.asyncio
async def test_execute_live_order_tracks_pending(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that live order execution tracks pending orders.

    Given: An executor with exchange client that returns order ID,
    When: _execute_live_order is called,
    Then: The order is added to pending_orders dict.
    """
    ex: Any = MergedDummyExecutor()
    ex.exchange_client = MergedDummyClient()
    _given_durable_intent(ex, _durable_command("c1"))
    order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    order_id = await ex._execute_live_order(order)
    assert order_id == "ex123"
    pending = ex.pending_orders[order.client_order_id]
    assert pending.exchange_order_id == "ex123"
    cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exchange", "material", "quote_fee"),
    [
        ("kraken", {"side": "sell", "strategy_id": "engine-sell", "order_type": "market"}, True),
        ("kraken", {"side": "sell", "strategy_id": "engine-sell", "order_type": "limit"}, True),
        ("kraken", {"side": "sell", "strategy_id": "engine-sell", "leverage": 3}, True),
        ("kraken", {"side": "buy", "strategy_id": "engine-buy", "order_type": "market"}, False),
        ("kraken", {"side": "sell", "strategy_id": "manual", "order_type": "market"}, True),
        ("kraken", {"side": "sell", "strategy_id": "take_profit", "order_type": "limit"}, True),
        ("kraken", {"side": "sell", "strategy_id": "manual", "leverage": 3}, True),
        ("kraken", {"side": "buy", "strategy_id": "manual", "order_type": "market"}, False),
        ("walutomat", {"side": "sell", "strategy_id": "engine-sell"}, False),
    ],
)
async def test_every_spot_sell_on_kraken_asks_for_quote_fees(
    exchange: str, material: _IntentMaterial, quote_fee: bool
) -> None:
    """Verify which orders change the fee currency.

    Given: An order by the engine, the owner or a plan on one venue,
    When: It is submitted,
    Then: Every spot sell on Kraken prefers quote fees, with or without leverage, and
        it is not mistaken for a one-shot order.
    """
    ex: Any = MergedDummyExecutor()
    ex._get_exchange_name = lambda: exchange
    ex.exchange_client = MergedDummyClient()
    ex.exchange_client.create_order = AsyncMock(
        return_value=SimpleNamespace(id="ex123", db_order_id=None, db_order_public_id=None)
    )
    ex._require_consistent_command_material = AsyncMock()
    ex._require_dispatch_guard = AsyncMock()
    _enable_live_trading(ex)
    order = make_order(wallet_public_id=_INTENT_WALLET, exchange=exchange, mode="live", **material)
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    await ex._execute_live_order(order)
    sent = ex.exchange_client.create_order.await_args.args[0]
    assert sent.prefer_quote_fee is quote_fee
    assert sent.preserve_limit_price is False
    assert ex.pending_orders[order.client_order_id].oneshot is False


@pytest.mark.asyncio
@pytest.mark.parametrize(("leverage", "reduce_only"), [(None, False), (3, False), (2, True)])
async def test_kraken_engine_sell_wire_flags(leverage: int | None, reduce_only: bool) -> None:
    """Check the venue parameters after both spot submission paths.

    Given: A cash sell, a sell that opens a short, or one that closes a leveraged long,
    When: The executor submits via CCXT or Kraken's native fallback,
    Then: Every sell carries fciq, and leverage and reduce-only reach both routes.
    """
    order = make_order(
        exchange="kraken",
        side="sell",
        strategy_id="engine-sell",
        mode="live",
        leverage=leverage,
        reduce_only=reduce_only,
    )
    executor = MergedDummyExecutor()
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    executor.exchange_client = client
    executor._require_consistent_command_material = AsyncMock()
    executor._require_dispatch_guard = AsyncMock()
    _enable_live_trading(executor)
    with (
        patch.object(kraken_module, "native_to_ccxt", return_value="BTC/USD") as symbol,
        patch.object(client, "_submit_ccxt_order", return_value={"id": "ccxt"}) as ccxt_call,
        patch.object(client, "_native_submit_symbol", return_value="XBTUSD"),
        patch.object(client, "_get_trade_client"),
        patch.object(client, "_submit_native_order", return_value={"txid": ["native"]}) as native,
        patch.object(client, "_log_order_to_db", return_value=None),
    ):
        assert await executor._execute_live_order(order) == "ccxt"
        symbol.side_effect = ValueError("Unknown native symbol")
        assert await executor._execute_live_order(order) == "native"
    assert ccxt_call.await_args is not None
    assert native.await_args is not None
    ccxt_params = ccxt_call.await_args.args[3]
    native_params = native.await_args.args[2]
    assert ccxt_params["oflags"] == native_params["oflags"] == "fciq"
    assert ccxt_params.get("leverage") == leverage
    assert native_params.get("leverage") == (str(leverage) if leverage else None)
    assert ccxt_params.get("reduceOnly", False) is reduce_only
    assert native_params.get("reduce_only") == ("true" if reduce_only else None)


@pytest.mark.asyncio
async def test_kraken_futures_engine_sell_wire_flags() -> None:
    """Keep the Kraken spot fee preference out of Futures.

    Given: An engine sell routed to Kraken Futures,
    When: The derivative admission block is stubbed to inspect the SDK submission,
    Then: Both the request preference and the spot wire flag are absent.
    """
    order = make_order(
        exchange="kraken_futures", side="sell", strategy_id="engine-sell", mode="live"
    )
    executor = KrakenFuturesOrderExecutor()
    client = KrakenFuturesExchangeClient(api_key="key", api_secret="secret")
    executor.exchange_client = client
    executor._require_consistent_command_material = AsyncMock()
    executor._require_dispatch_guard = AsyncMock()
    _enable_live_trading(executor)
    response = {"sendStatus": {"order_id": "futures", "status": "placed"}}
    with (
        patch.object(base_module, "product_execution_refusal", return_value=None),
        patch.object(futures_module, "native_to_kraken_futures_ws", return_value="PF_XBTUSD"),
        patch.object(client, "_dispatch_futures_create", return_value=response) as submit,
        patch.object(client, "_log_order_to_db", return_value=None),
    ):
        assert await executor._execute_live_order(order) == "futures"
    assert submit.await_args is not None
    request, params = submit.await_args.args
    assert request.prefer_quote_fee is False
    assert "oflags" not in params


@pytest.mark.asyncio
async def test_replayed_kraken_engine_sell_keeps_quote_fee_preference(tmp_path: Path) -> None:
    """Submit a stored ordinary sell after rebuilding its request from SQL.

    Given: A persisted Kraken engine sell without a one-shot journal,
    When: The executor submits the reconstructed request,
    Then: The wire request prefers quote fees and both one-shot flags are false.
    """
    executor = MergedDummyExecutor(wallet_public_id=_INTENT_WALLET)
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'replay.db'}")
    executor.repository = repository
    client = MagicMock(spec=KrakenExchangeClient)
    created = cast(AsyncMock, client.create_order)
    created.return_value = SimpleNamespace(
        id="ex-replay", db_order_id=None, db_order_public_id=None
    )
    executor.exchange_client = client
    _enable_live_trading(executor)
    now = datetime.now(UTC)
    try:
        await repository.create_all()
        await repository.insert_trade_command(
            TradeCommandInsertRow(
                command_type="create",
                shard_key="kraken.BTC-EUR.live",
                exchange="kraken",
                instrument="BTC-EUR",
                mode="live",
                strategy_id="engine-sell",
                client_order_id="stored-sell",
                venue_client_id="stored-sell",
                side="sell",
                order_type="limit",
                quantity=1.0,
                price=100.0,
                status="dispatched",
                created_at=now,
                timestamp=now,
                session_id="fixture-session",
                sequence_id=1,
                correlation_id="fixture-correlation",
                wallet_public_id=_INTENT_WALLET,
                source_surface="strategy",
                origin="live",
            )
        )
        command = await repository.get_active_create_command_by_client_order_id(
            "stored-sell", "kraken"
        )
        assert command is not None
        order = order_request_from_command(command)
        pending = base_module.PendingOrderState(request=order)
        executor.pending_orders[order.client_order_id] = pending
        assert await executor._execute_live_order(order) == "ex-replay"
    finally:
        await repository.engine.dispose()

    created.assert_awaited_once()
    assert created.await_args is not None
    sent = cast(ExchangeOrderRequest, created.await_args.args[0])
    assert sent.prefer_quote_fee is True
    assert sent.preserve_limit_price is False
    assert pending.oneshot is False


@pytest.mark.asyncio
async def test_process_execution_unknown_order_logs_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that unknown order execution logs warning.

    Given: An executor with no pending orders,
    When: _process_execution receives unknown order ID,
    Then: The execution is ignored and pending_orders remains empty.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.publisher = SimpleNamespace(send_multipart=AsyncMock())
    execution = SimpleNamespace(
        order_id="unknown",
        exec_type="trade",
        order_status=None,
        cum_qty=1.0,
        average_price=1.0,
        fee_usd_equiv=0.0,
    )
    await ex._process_execution(execution)
    assert not ex.pending_orders


@pytest.mark.asyncio
async def test_publish_order_status_skips_when_not_running() -> None:
    """Test that order status is not published when not running.

    Given: An executor that is not running,
    When: _publish_order_status is called,
    Then: No message is sent via publisher.
    """
    ex: Any = MergedDummyExecutor()
    ex.msg_publisher = AsyncMock()
    ex.running = False
    await ex._publish_order_status(make_order(), "submitted")
    ex.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_when_not_running() -> None:
    """Test stop is no-op when executor not running.

    Given: An executor that is not running,
    When: stop() is called,
    Then: Running state remains False.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = False
    await ex.stop()
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_disconnects_exchange_client_after_zmq_teardown() -> None:
    """Fallback disconnect runs LAST, after ZMQ teardown.

    Given: A running executor with ZMQ sockets and an exchange client,
    When: stop() is called,
    Then: Sockets close and the context is destroyed BEFORE the client
    disconnects — consumers unwind before their transport is torn —
    and the disconnect is awaited exactly once.
    """
    order: list[str] = []
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = zmq_socket_stub(close=lambda: order.append("sub"))
    ex.publisher = zmq_socket_stub(close=lambda: order.append("pub"))
    ex.context = SimpleNamespace(destroy=lambda linger: order.append(f"destroy:{linger}"))

    async def _disconnect() -> None:
        order.append("disconnect")

    ex.exchange_client = SimpleNamespace(disconnect=_disconnect)
    await ex.stop()
    assert order == ["sub", "pub", "destroy:0", "disconnect"]
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_skips_disconnect_while_client_context_active() -> None:
    """No fallback disconnect while start()'s context manager owns the client.

    Given: A running executor whose ``async with exchange_client`` block
    is active (``_client_context_active`` True),
    When: stop() is called directly,
    Then: The client is NOT disconnected here — tearing the REST pool
    and ccxt session under a mid-call order handler could turn a live
    submit into a spurious venue error; ``__aexit__`` owns the
    disconnect once the tasks unwind.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = zmq_socket_stub(close=lambda: None)
    ex.publisher = zmq_socket_stub(close=lambda: None)
    ex.context = SimpleNamespace(destroy=lambda linger: None)
    ex._client_context_active = True
    disconnects: list[bool] = []

    async def _disconnect() -> None:
        disconnects.append(True)

    ex.exchange_client = SimpleNamespace(disconnect=_disconnect)
    await ex.stop()
    assert disconnects == []
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_fallback_disconnect_runs_when_not_running() -> None:
    """The fallback disconnect covers crash paths outside the context manager.

    Given: A non-running executor that still holds a client object
    (a crash between client creation and context entry leaves exactly
    this state, and ``__aexit__`` never runs there),
    When: stop() is called,
    Then: The client is disconnected anyway — otherwise its ccxt
    session, WS client, and bounded REST pool leak on every launcher
    fresh-instance restart.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = False
    disconnects: list[bool] = []

    async def _disconnect() -> None:
        disconnects.append(True)

    ex.exchange_client = SimpleNamespace(disconnect=_disconnect)
    await ex.stop()
    assert disconnects == [True]
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_swallows_exchange_client_disconnect_failure() -> None:
    """A failing disconnect cannot break stop().

    Given: A running executor whose client disconnect raises,
    When: stop() is called,
    Then: stop() completes, ZMQ teardown already happened, and the
    failure is only logged.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = zmq_socket_stub(close=lambda: None)
    ex.publisher = zmq_socket_stub(close=lambda: None)
    ex.context = SimpleNamespace(destroy=lambda linger: None)

    async def _disconnect() -> None:
        raise RuntimeError("disconnect failed")

    ex.exchange_client = SimpleNamespace(disconnect=_disconnect)
    await ex.stop()
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_with_none_subscriber(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test stop handles None subscriber gracefully.

    Given: A running executor with subscriber set to None,
    When: stop() is called,
    Then: Executor stops without error.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = None
    ex.publisher = zmq_socket_stub(close=lambda: None)
    ex.context = SimpleNamespace(destroy=lambda linger: None)
    await ex.stop()
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_with_none_publisher(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test stop handles None publisher gracefully.

    Given: A running executor with publisher set to None,
    When: stop() is called,
    Then: Executor stops without error.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = zmq_socket_stub(close=lambda: None)
    ex.publisher = None
    ex.context = SimpleNamespace(destroy=lambda linger: None)
    await ex.stop()
    assert not ex.running


@pytest.mark.asyncio
async def test_stop_with_none_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test stop handles None context gracefully.

    Given: A running executor with context set to None,
    When: stop() is called,
    Then: Executor stops without error.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.subscriber = zmq_socket_stub(close=lambda: None)
    ex.publisher = zmq_socket_stub(close=lambda: None)
    ex.context = None
    await ex.stop()
    assert not ex.running


@pytest.mark.asyncio
async def test_handle_symbol_alias_update_invalid_json() -> None:
    """Test symbol alias update handles invalid JSON.

    Given: An executor instance,
    When: _handle_symbol_alias_update receives invalid JSON,
    Then: The method handles the error gracefully.
    """
    ex: Any = MergedDummyExecutor()
    ex._handle_symbol_alias_update("{bad json")


@pytest.mark.asyncio
async def test_order_handler_unexpected_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler ignores unexpected topics.

    Given: A running executor with subscriber returning unexpected topic,
    When: _order_handler processes messages,
    Then: The unexpected topic is ignored.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class OneShotSubscriber:
        def __init__(self) -> None:
            self.close = lambda: None

        def has_pending(self) -> bool:
            """Report that no other frame has arrived."""
            return False

        async def recv_multipart(self) -> tuple[str, bytes]:
            ex.running = False
            return ("unexpected.topic", b"{}")

    ex.subscriber = OneShotSubscriber()
    task = asyncio.create_task(ex._order_handler())
    await task


@pytest.mark.asyncio
async def test_order_handler_malformed_topic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test order handler ignores malformed command topics.

    Given: A running executor with subscriber returning malformed topic (less than 5 segments),
    When: _order_handler processes messages,
    Then: The topic is ignored with warning logged.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class OneShotSubscriber:
        """Subscriber returning malformed topic."""

        def __init__(self) -> None:
            self.close = lambda: None

        def has_pending(self) -> bool:
            """Report that no other frame has arrived."""
            return False

        async def recv_multipart(self) -> tuple[str, bytes]:
            ex.running = False
            return ("orders.commands.kraken.BTC-USD", b"{}")

    ex.subscriber = OneShotSubscriber()
    task = asyncio.create_task(ex._order_handler())
    await task


@pytest.mark.asyncio
async def test_order_handler_ignores_unknown_command_topic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test order handler ignores unknown command topics.

    Given: A running executor with subscriber returning orders.commands.kraken.BTC-USD.unknown,
    When: _order_handler processes messages,
    Then: The topic is ignored (logged at debug level).
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class OneShotSubscriber:
        """Subscriber returning unknown command topic."""

        def __init__(self) -> None:
            self.close = lambda: None

        def has_pending(self) -> bool:
            """Report that no other frame has arrived."""
            return False

        async def recv_multipart(self) -> tuple[str, bytes]:
            ex.running = False
            return ("orders.commands.kraken.BTC-USD.unknown", b"{}")

    ex.subscriber = OneShotSubscriber()
    task = asyncio.create_task(ex._order_handler())
    await task


@pytest.mark.asyncio
async def test_order_handler_settings_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler processes settings messages.

    Given: A running executor with subscriber returning settings topic,
    When: _order_handler receives system.settings message,
    Then: Settings update handler is called.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class OneShotSubscriber:
        def __init__(self) -> None:
            self.close = lambda: None

        def has_pending(self) -> bool:
            """Report that no other frame has arrived."""
            return False

        async def recv_multipart(self) -> tuple[str, bytes]:
            ex.running = False
            return (
                "system.settings",
                b'{"type":"setting_changed","session_id":"","sequence_id":0,"key":"foo","value":"bar"}',
            )

    ex.subscriber = OneShotSubscriber()
    handle_mock = AsyncMock()
    ex._handle_settings_update = handle_mock
    task = asyncio.create_task(ex._order_handler())
    await task
    handle_mock.assert_called_once()


@pytest.mark.asyncio
async def test_order_handler_wrong_exchange(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler skips orders for different exchange.

    Given: A running executor configured for one exchange,
    When: Order for different exchange is received,
    Then: The order is not processed.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = cast(Any, make_order())
    order.exchange = "other"

    async def recv_multipart() -> tuple[str, bytes]:
        ex.running = False
        return ("orders.commands.kraken.BTC-USD.submit", b"{}")

    ex.subscriber = SimpleNamespace(
        recv_multipart=AsyncMock(side_effect=recv_multipart),
        has_pending=lambda: False,
        close=lambda: None,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.base.parse_message",
        lambda _payload: order,
    )
    ex._process_order = AsyncMock()
    await ex._order_handler()
    ex._process_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_order_handler_non_order_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler ignores non-order messages.

    Given: A running executor with subscriber,
    When: Non-order message type is received,
    Then: The message is ignored.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    async def recv_multipart() -> tuple[str, bytes]:
        ex.running = False
        return ("orders.commands.kraken.BTC-USD.submit", b"{}")

    ex.subscriber = SimpleNamespace(
        recv_multipart=AsyncMock(side_effect=recv_multipart),
        has_pending=lambda: False,
        close=lambda: None,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.base.parse_message",
        lambda _payload: SimpleNamespace(type="other", session_id="", sequence_id=0),
    )
    await ex._order_handler()


@pytest.mark.asyncio
async def test_order_handler_logs_error_and_continues(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler logs errors and continues.

    Given: A running executor with subscriber that raises error,
    When: _order_handler encounters an exception,
    Then: Error is logged and handler stops.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    async def recv_multipart() -> tuple[str, bytes]:
        raise ValueError("boom")

    ex.subscriber = SimpleNamespace(
        recv_multipart=AsyncMock(side_effect=recv_multipart),
        has_pending=lambda: False,
        close=lambda: None,
    )

    class DummyLogger:
        def error(self, *_args: Any, **_kwargs: Any) -> None:
            ex.running = False

    monkeypatch.setattr("snapper.messaging.executors.base.logger", DummyLogger())
    await ex._order_handler()


@pytest.mark.asyncio
async def test_order_handler_error_when_not_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test order handler treats a poison recv as consumed, then stops.

    Given: An executor whose first recv raises ValueError (a poison
        frame, already consumed by ZMQ) and flips running off,
    When: The handler hits the poison branch and re-checks running,
    Then: It exits without re-recv — poison frames never escape to the
        supervisor (transport errors do).
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    call_count = 0

    async def recv_multipart() -> tuple[str, bytes]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            ex.running = False
            raise ValueError("exception after shutdown")
        return ("", b"")

    ex.subscriber = SimpleNamespace(
        recv_multipart=AsyncMock(side_effect=recv_multipart),
        has_pending=lambda: False,
    )
    logged_errors: list[str] = []

    class DummyLogger:
        def error(self, msg: str, *_args: Any, **_kwargs: Any) -> None:
            logged_errors.append(msg)

    monkeypatch.setattr("snapper.messaging.executors.base.logger", DummyLogger())
    await ex._order_handler()
    assert len(logged_errors) == 1
    assert "Poison order frame dropped" in logged_errors[0]
    assert call_count == 1


@pytest.mark.asyncio
async def test_execution_handler_exchange_client_none() -> None:
    """Test execution handler returns when client is None.

    Given: A running executor with no exchange client,
    When: _execution_handler is called,
    Then: Handler returns immediately.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.exchange_client = None
    await ex._execution_handler()


@pytest.mark.asyncio
async def test_execution_handler_not_implemented() -> None:
    """Test execution handler propagates NotImplementedError.

    Given: A running executor with client that raises NotImplementedError,
    When: subscribe_executions raises NotImplementedError,
    Then: The error propagates so the supervisor can exit permanently.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class Client:
        supports_websocket_executions = True

        def subscribe_executions(self) -> AsyncIterator[Any]:
            async def _gen() -> AsyncIterator[Any]:
                raise NotImplementedError
                yield None

            return _gen()

    ex.exchange_client = Client()
    with pytest.raises(NotImplementedError):
        await ex._execution_handler()


@pytest.mark.asyncio
async def test_execution_handler_runtime_error_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test execution handler propagates runtime errors.

    Given: A running executor with client that raises RuntimeError,
    When: subscribe_executions raises RuntimeError,
    Then: The error propagates so the supervisor can log and respawn.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True

    class Client:
        supports_websocket_executions = True

        def subscribe_executions(self) -> AsyncIterator[Any]:
            async def _gen() -> AsyncIterator[Any]:
                for _ in []:
                    yield
                raise RuntimeError("ws fail")

            return _gen()

    ex.exchange_client = Client()
    with pytest.raises(RuntimeError, match="ws fail"):
        await ex._execution_handler()


@pytest.mark.asyncio
async def test_process_execution_terminal_status_frame_removes_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test a terminal-status frame publishes and removes the pending order.

    Given: An executor with a pending order and client_by_exchange mapping,
    When: A quantity-less frame carrying a TERMINAL venue status is received,
    Then: The terminal frame is published and the order is removed. A
        non-terminal quantity-less acknowledgement instead takes the
        lifecycle-ack path (see the resting-ack tests) and is NOT removed.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = make_order()
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    ex.client_by_exchange["ex1"] = order.client_order_id
    ex._publish_execution = AsyncMock()
    execution = SimpleNamespace(
        order_id="ex1",
        exec_type="trade",
        exec_id=None,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        cum_qty=None,
        average_price=None,
        fee_usd_equiv=None,
        fees=None,
        last_qty=None,
        last_price=None,
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        side=SimpleNamespace(value="buy"),
        trade_id=None,
    )
    await ex._process_execution(execution)
    assert order.client_order_id not in ex.pending_orders
    ex._publish_execution.assert_awaited()


@pytest.mark.asyncio
async def test_process_execution_none_exchange_order_id() -> None:
    """Test execution with None exchange_order_id drops with warning.

    Given: An executor with pending orders,
    When: Execution update with order_id=None is processed,
    Then: No fill is published (cannot correlate without exchange_order_id).
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = make_order()
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    published_fills: list[Any] = []

    async def track_publish_execution(topic: str, fill: Any) -> None:
        published_fills.append(fill)

    ex._publish_execution = track_publish_execution
    execution = SimpleNamespace(
        order_id=None,
        exec_type="filled",
        exec_id="trade-123",
        order_status=None,
        cum_qty=1.0,
        average_price=50000.0,
        fee_usd_equiv=0.5,
    )
    await ex._process_execution(execution)
    assert len(published_fills) == 0


@pytest.mark.asyncio
async def test_process_execution_orphaned_client_by_exchange() -> None:
    """Test execution with orphaned client_by_exchange mapping drops with warning.

    Given: An executor with client_by_exchange mapping but no matching pending order,
    When: Execution update is processed,
    Then: No fill is published (cannot correlate without pending order).
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.client_by_exchange["ex1"] = "orphaned_client_id"
    published_fills: list[Any] = []

    async def track_publish_execution(topic: str, fill: Any) -> None:
        published_fills.append(fill)

    ex._publish_execution = track_publish_execution
    execution = SimpleNamespace(
        order_id="ex1",
        exec_type="filled",
        exec_id="trade-123",
        order_status=None,
        cum_qty=1.0,
        average_price=50000.0,
        fee_usd_equiv=0.5,
    )
    await ex._process_execution(execution)
    assert len(published_fills) == 0


@pytest.mark.asyncio
async def test_process_execution_duplicate_fill_idempotent() -> None:
    """Test duplicate filled execution is idempotent (no crash, no double publish).

    Given: An executor that already processed and removed an order,
    When: Duplicate filled execution arrives for the same exchange_order_id,
    Then: No crash, no fill published (maps already empty).
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    published_fills: list[Any] = []

    async def track_publish_execution(topic: str, fill: Any) -> None:
        published_fills.append(fill)

    ex._publish_execution = track_publish_execution
    execution = SimpleNamespace(
        order_id="already_filled_ex1",
        exec_type="filled",
        exec_id="trade-dup",
        order_status=None,
        cum_qty=1.0,
        average_price=50000.0,
        fee_usd_equiv=0.5,
    )
    await ex._process_execution(execution)
    assert len(published_fills) == 0
    assert "already_filled_ex1" not in ex.client_by_exchange


@pytest.mark.asyncio
async def test_process_execution_orphan_buffering_and_replay() -> None:
    """Test orphan execution buffering and replay on ACK.

    Given: An execution arrives before ACK (mapping not yet established),
    When: ACK arrives and mapping is created,
    Then: Buffered orphan is replayed and processed.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = make_order()
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    published_fills: list[Any] = []

    async def track_publish_execution(topic: str, fill: Any) -> None:
        published_fills.append(fill)

    ex._publish_execution = track_publish_execution
    execution = SimpleNamespace(
        order_id="fast_exchange_id",
        exec_type="filled",
        exec_id="trade-fast",
        order_status=None,
        cum_qty=1.0,
        average_price=50000.0,
        fee_usd_equiv=0.5,
    )
    await ex._process_execution(execution)
    assert len(published_fills) == 0
    assert "fast_exchange_id" in ex.orphaned_executions
    ex.client_by_exchange["fast_exchange_id"] = order.client_order_id
    ex._try_process_orphaned("fast_exchange_id", order.client_order_id)
    await asyncio.sleep(0.01)
    assert "fast_exchange_id" not in ex.orphaned_executions


@pytest.mark.asyncio
async def test_orphan_ttl_expiry_increments_drop_count() -> None:
    """Test orphan executions expire and increment drop counter.

    Given: An orphaned execution buffered past TTL,
    When: _cleanup_expired_orphans is called,
    Then: Orphan is removed and drop counter incremented.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.orphan_ttl_seconds = 0.1
    ex.orphaned_executions["old_ex"] = [
        (SimpleNamespace(order_id="old_ex"), time_module.monotonic())
    ]
    initial_count = ex.orphan_drop_count
    with mock_patch("time.monotonic", return_value=time_module.monotonic() + 1.0):
        ex._cleanup_expired_orphans()
    assert "old_ex" not in ex.orphaned_executions
    assert ex.orphan_drop_count == initial_count + 1


@pytest.mark.asyncio
async def test_orphan_second_frame_is_appended_without_relogging() -> None:
    """A second frame for a buffered order joins its list and is not re-logged.

    Given: An orphan execution already buffered for an order,
    When: Another execution with the same order_id arrives before the ack,
    Then: Both frames are kept in arrival order and the buffering is logged once.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.orphan_ttl_seconds = 5.0
    first = SimpleNamespace(order_id="dup_ex", exec_id="trade-first")
    ex.orphaned_executions["dup_ex"] = [(first, time_module.monotonic())]
    new_execution = SimpleNamespace(
        order_id="dup_ex",
        exec_type="trade",
        order_status=None,
        cum_qty=2.0,
        average_price=100.0,
        fee_usd_equiv=0.0,
        exec_id="trade-dup",
    )
    with patch.object(base_module.logger, "info") as info:
        await ex._process_execution(new_execution)
    frames = ex.orphaned_executions["dup_ex"]
    assert [frame.exec_id for frame, _ in frames] == ["trade-first", "trade-dup"]
    assert not any("Buffered orphan execution" in str(item) for item in info.call_args_list)


def _orphan_trade(
    exchange_order_id: str, exec_id: str, *, cum_qty: float | None, last_qty: float, price: float
) -> ExecutionUpdate:
    """Build one trade frame for the orphan-buffer tests.

    Args:
        exchange_order_id: Venue order id the frame belongs to.
        exec_id: Venue execution id.
        cum_qty: Cumulative filled quantity, or None for a last-quantity-only venue.
        last_qty: Quantity of this trade.
        price: Price of this trade.

    Returns:
        The execution frame.
    """
    return ExecutionUpdate(
        order_id=exchange_order_id,
        exec_type="trade",
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        exec_id=exec_id,
        cum_qty=cum_qty,
        last_qty=last_qty,
        last_price=price,
        average_price=price,
    )


def _orphan_executor(client_order_id: str) -> tuple[Any, list[Any]]:
    """Build an executor tracking one order and recording what it publishes.

    Args:
        client_order_id: Client order id of the tracked order.

    Returns:
        The executor and the list its published fills land in.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = make_order(client_order_id=client_order_id)
    ex.pending_orders[client_order_id] = base_module.PendingOrderState(request=order)
    published: list[Any] = []

    async def record_publish(topic: str, fill: Any) -> bool:
        """Record one published fill and report the publish as delivered.

        Args:
            topic: Bus topic of the fill.
            fill: The published fill.

        Returns:
            True, so the executor commits the fill's cumulative.
        """
        published.append(fill)
        return True

    ex._publish_execution = record_publish
    return ex, published


@pytest.mark.asyncio
@pytest.mark.parametrize("cumulative", [True, False])
async def test_orphan_frames_before_ack_are_all_booked_in_arrival_order(cumulative: bool) -> None:
    """Every trade that arrives before the ack is booked, at its own price.

    Given: Two trades of one order arrive before its ack, with or without cumulative quantity,
    When: The ack maps the order and the buffered frames are drained,
    Then: Two fills are published in arrival order, each at its own trade's size and price.

    Args:
        cumulative: Whether the venue's frames carry a cumulative quantity.
    """
    ex, published = _orphan_executor("walk-1")
    first = _orphan_trade(
        "ex-walk", "t1", cum_qty=0.2 if cumulative else None, last_qty=0.2, price=100.0
    )
    second = _orphan_trade(
        "ex-walk", "t2", cum_qty=0.5 if cumulative else None, last_qty=0.3, price=101.0
    )
    await ex._process_execution(first)
    await ex._process_execution(second)
    assert [frame.exec_id for frame, _ in ex.orphaned_executions["ex-walk"]] == ["t1", "t2"]
    ex.client_by_exchange["ex-walk"] = "walk-1"
    ex._try_process_orphaned("ex-walk", "walk-1")
    await asyncio.gather(*list(ex._background_tasks))
    assert "ex-walk" not in ex.orphaned_executions
    assert [fill.last_size for fill in published] == [pytest.approx(0.2), pytest.approx(0.3)]
    assert [fill.last_price for fill in published] == [pytest.approx(100.0), pytest.approx(101.0)]
    assert ex.pending_orders["walk-1"].last_seen_cum_qty == pytest.approx(0.5)


@pytest.mark.asyncio
async def test_orphan_inline_flush_books_every_frame_in_order() -> None:
    """The inline flush books the whole buffered list before returning.

    Given: Two trades buffered for an order that is now mapped,
    When: The terminal-verified path awaits the inline flush,
    Then: Both fills are published in order before the flush returns.
    """
    ex, published = _orphan_executor("inline-1")
    ex.client_by_exchange["ex-inline"] = "inline-1"
    now = time_module.monotonic()
    ex.orphaned_executions["ex-inline"] = [
        (_orphan_trade("ex-inline", "i1", cum_qty=0.5, last_qty=0.5, price=200.0), now),
        (_orphan_trade("ex-inline", "i2", cum_qty=0.8, last_qty=0.3, price=201.0), now),
    ]
    await ex._flush_orphaned_inline("ex-inline")
    assert "ex-inline" not in ex.orphaned_executions
    assert [fill.last_price for fill in published] == [pytest.approx(200.0), pytest.approx(201.0)]


@pytest.mark.asyncio
async def test_orphan_drain_holds_the_fill_lock_against_a_live_frame() -> None:
    """A live frame that arrives during a drain waits for every buffered frame.

    Given: A drain of two buffered frames is paused inside the first one,
    When: A live frame for the same order arrives meanwhile,
    Then: The live frame is handled only after both buffered frames.
    """
    ex, _published = _orphan_executor("race-1")
    ex.client_by_exchange["ex-race"] = "race-1"
    release = asyncio.Event()
    handled: list[str | None] = []

    async def record_correlated(
        execution: ExecutionUpdate,
        exchange_order_id: str,
        client_order_id: str,
        original_order: OrderRequestData,
        exchange_name: str,
    ) -> None:
        """Record the frame and hold the first buffered one until released.

        Args:
            execution: The frame being handled.
            exchange_order_id: Venue order id.
            client_order_id: Client order id.
            original_order: The tracked order request.
            exchange_name: Exchange name.
        """
        handled.append(execution.exec_id)
        if execution.exec_id == "r1":
            await release.wait()

    ex._apply_correlated_execution = record_correlated
    now = time_module.monotonic()
    orphans = [
        (_orphan_trade("ex-race", "r1", cum_qty=0.1, last_qty=0.1, price=10.0), now),
        (_orphan_trade("ex-race", "r2", cum_qty=0.2, last_qty=0.1, price=11.0), now),
    ]
    drain = asyncio.create_task(ex._drain_orphans("ex-race", orphans))
    await asyncio.sleep(0)
    live = asyncio.create_task(
        ex._process_execution(_orphan_trade("ex-race", "r3", cum_qty=0.3, last_qty=0.1, price=12.0))
    )
    await asyncio.sleep(0)
    assert handled == ["r1"]
    release.set()
    await asyncio.gather(drain, live)
    assert handled == ["r1", "r2", "r3"]


@pytest.mark.asyncio
async def test_orphan_drain_for_an_untracked_order_takes_the_normal_path() -> None:
    """A drain whose order is no longer tracked sends each frame down the live path.

    Given: Buffered frames for one id mapped to a client no longer pending, and one never mapped,
    When: Each list is drained,
    Then: Nothing is published, the mapped-but-gone frame is dropped and the unmapped one re-buffers.
    """
    ex, published = _orphan_executor("kept-1")
    ex.client_by_exchange["ex-gone"] = "gone-1"
    now = time_module.monotonic()
    gone = _orphan_trade("ex-gone", "g1", cum_qty=0.1, last_qty=0.1, price=5.0)
    await ex._drain_orphans("ex-gone", [(gone, now)])
    unmapped = _orphan_trade("ex-none", "n1", cum_qty=0.1, last_qty=0.1, price=5.0)
    await ex._drain_orphans("ex-none", [(unmapped, now)])
    assert published == []
    assert "ex-gone" not in ex.orphaned_executions
    assert [frame.exec_id for frame, _ in ex.orphaned_executions["ex-none"]] == ["n1"]


@pytest.mark.asyncio
async def test_buffered_frame_that_no_longer_belongs_to_the_held_order_is_not_booked() -> None:
    """A frame is booked under a held lock only while it still belongs to that order.

    Given: A drain holding one order's entry, and frames that now resolve elsewhere or nowhere,
    When: Each frame is applied,
    Then: Neither is handled, the re-mapped frame is warned about by exec id,
        and the unmapped frame goes back to the orphan buffer.
    """
    ex, _published = _orphan_executor("held-1")
    held = ex.pending_orders["held-1"]
    ex.pending_orders["other-1"] = base_module.PendingOrderState(
        request=make_order(client_order_id="other-1")
    )
    ex.client_by_exchange["ex-other"] = "other-1"
    handled: list[str | None] = []

    async def record_correlated(execution: ExecutionUpdate, *_args: str | OrderRequestData) -> None:
        """Record a handled frame.

        Args:
            execution: The frame being handled.
            _args: The remaining correlation arguments.
        """
        handled.append(execution.exec_id)

    ex._apply_correlated_execution = record_correlated
    other = _orphan_trade("ex-other", "o1", cum_qty=0.1, last_qty=0.1, price=1.0)
    unmapped = _orphan_trade("ex-ended", "e1", cum_qty=0.1, last_qty=0.1, price=1.0)
    with patch.object(base_module.logger, "warning") as warning:
        await ex._apply_buffered_execution(other, held, "kraken")
        await ex._apply_buffered_execution(unmapped, held, "kraken")
    assert handled == []
    assert warning.call_count == 1
    assert "o1" in str(warning.call_args) and "other-1" in str(warning.call_args)
    assert [frame.exec_id for frame, _ in ex.orphaned_executions["ex-ended"]] == ["e1"]


@pytest.mark.asyncio
async def test_buffered_frame_failure_is_logged_and_does_not_stop_the_drain() -> None:
    """One failing buffered frame is logged and the next frame is still handled.

    Given: A drain of two frames where handling the first raises,
    When: The drain runs,
    Then: The error is logged once and the second frame is handled.
    """
    ex, _published = _orphan_executor("fail-1")
    ex.client_by_exchange["ex-fail"] = "fail-1"
    handled: list[str | None] = []

    async def fail_first(execution: ExecutionUpdate, *_args: str | OrderRequestData) -> None:
        """Raise for the first frame and record the others.

        Args:
            execution: The frame being handled.
            _args: The remaining correlation arguments.

        Raises:
            RuntimeError: For the first frame.
        """
        if execution.exec_id == "f1":
            raise RuntimeError("synthetic buffered failure")
        handled.append(execution.exec_id)

    ex._apply_correlated_execution = fail_first
    now = time_module.monotonic()
    orphans = [
        (_orphan_trade("ex-fail", "f1", cum_qty=0.1, last_qty=0.1, price=1.0), now),
        (_orphan_trade("ex-fail", "f2", cum_qty=0.2, last_qty=0.1, price=1.0), now),
    ]
    with patch.object(base_module.logger, "error") as error:
        await ex._drain_orphans("ex-fail", orphans)
    assert handled == ["f2"]
    assert error.call_count == 1
    assert "synthetic buffered failure" in str(error.call_args)


def test_orphan_ttl_drops_each_expired_frame_and_keeps_fresh_ones() -> None:
    """Each buffered frame expires on its own arrival time.

    Given: An order with one frame past the TTL and one fresh frame,
    When: Expired orphans are cleaned up,
    Then: Only the old frame is dropped, and the drop counter counts that one frame.
    """
    ex: Any = MergedDummyExecutor()
    ex.orphan_ttl_seconds = 5.0
    now = time_module.monotonic()
    old = SimpleNamespace(order_id="mixed", exec_id="old")
    fresh = SimpleNamespace(order_id="mixed", exec_id="fresh")
    ex.orphaned_executions["mixed"] = [(old, now - 10.0), (fresh, now)]
    ex._cleanup_expired_orphans()
    assert [frame.exec_id for frame, _ in ex.orphaned_executions["mixed"]] == ["fresh"]
    assert ex.orphan_drop_count == 1


@pytest.mark.asyncio
async def test_orphan_buffer_cap_drops_the_oldest_frame_and_warns() -> None:
    """One order's list is capped; past the cap the oldest frame is dropped.

    Given: A cap of two frames per order,
    When: Three frames for the same unmapped order arrive,
    Then: The two newest are kept, one drop is counted and a warning is logged.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.orphan_max_frames_per_order = 2
    with patch.object(base_module.logger, "warning") as warning:
        for exec_id in ("c1", "c2", "c3"):
            await ex._process_execution(
                _orphan_trade("ex-cap", exec_id, cum_qty=None, last_qty=0.1, price=1.0)
            )
    assert [frame.exec_id for frame, _ in ex.orphaned_executions["ex-cap"]] == ["c2", "c3"]
    assert ex.orphan_drop_count == 1
    assert warning.call_count == 1
    assert "dropped the oldest" in str(warning.call_args)


@pytest.mark.asyncio
async def test_process_execution_exception_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test execution processing keeps order on publish error.

    Given: An executor with pending order, mapping, and failing _publish_execution,
    When: Execution update is processed,
    Then: Order remains in pending_orders after exception.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    order = make_order()
    ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
    ex.client_by_exchange["ex1"] = order.client_order_id
    ex._publish_execution = AsyncMock(side_effect=RuntimeError("fail"))
    execution = SimpleNamespace(
        order_id="ex1",
        exec_type="trade",
        order_status=None,
        cum_qty=1.0,
        average_price=1.0,
        fee_usd_equiv=0.0,
    )
    await ex._process_execution(execution)
    assert order.client_order_id in ex.pending_orders


@pytest.mark.asyncio
async def test_publish_heartbeat_skips_when_not_running() -> None:
    """Test heartbeat is not published when not running.

    Given: An executor that is not running,
    When: _publish_heartbeat is called,
    Then: No message is sent.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = False
    ex.msg_publisher = SimpleNamespace(send=AsyncMock())
    msg = SimpleNamespace(to_json=lambda: "{}", component="c")
    await ex._publish_heartbeat("heartbeat.test", cast(Any, msg))
    ex.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_heartbeat_loop_fault_escapes_to_supervisor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A heartbeat-loop fault propagates instead of hot-spinning.

    Given: A running executor whose _publish_heartbeat raises (the real
        method self-swallows send errors; a raise here models a genuine
        loop fault such as broken settings access),
    When: The heartbeat loop hits it,
    Then: The error escapes — the supervisor respawns with backoff; the
        old per-iteration catch hot-spun forever while heartbeating
        HEALTHY.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex.settings = SimpleNamespace(
        zmq_heartbeat_interval_ms=0,
        zmq_broker_xsub="xsub",
        zmq_broker_xpub="xpub",
    )
    ex._publish_heartbeat = AsyncMock(side_effect=RuntimeError("send fail"))
    heartbeat_loop = ex._heartbeat_loop()

    with pytest.raises(RuntimeError, match="send fail"):
        await asyncio.wait_for(heartbeat_loop, timeout=1.0)


def test_stop_closes_resources() -> None:
    """Test stop properly closes all resources.

    Given: A running executor with subscriber, publisher, and context,
    When: stop() is called,
    Then: All resources are closed and LINGER is set to 0.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    closed = {"sub": False, "pub": False, "ctx": False}
    sub_setsockopt: list[tuple[int, int]] = []
    pub_setsockopt: list[tuple[int, int]] = []
    ex.subscriber = zmq_socket_stub(
        track_calls=sub_setsockopt, close=lambda: closed.__setitem__("sub", True)
    )
    ex.publisher = zmq_socket_stub(
        track_calls=pub_setsockopt, close=lambda: closed.__setitem__("pub", True)
    )

    class Ctx:
        def destroy(self, linger: int) -> None:
            closed["ctx"] = linger == 0

    ex.context = Ctx()
    asyncio.run(ex.stop())
    assert closed["sub"]
    assert closed["pub"]
    assert closed["ctx"]
    assert sub_setsockopt == [(zmq.LINGER, 0)]
    assert pub_setsockopt == [(zmq.LINGER, 0)]


class TestExecutorNonWebSocketMode:
    """Tests for executor without websocket support."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_without_websocket_support(self, mock_get_settings: MagicMock) -> None:
        """Verify executor starts without websocket support.

        Given: An executor with non-websocket client,
        When: start is called,
        Then: Executor runs with order handler only.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = MagicMock()
        mock_exchange_client.supports_websocket_executions = False
        mock_exchange_client.__aenter__ = AsyncMock(return_value=mock_exchange_client)
        mock_exchange_client.__aexit__ = AsyncMock(return_value=None)
        mock_exchange_client.get_orders = AsyncMock(return_value=[])
        mock_repository = SimpleNamespace(
            get_active_orders_for_recovery=AsyncMock(return_value=[]),
        )
        raw_socket = zmq_socket_stub(connect=MagicMock(), close=MagicMock())
        context = SimpleNamespace(socket=MagicMock(return_value=raw_socket))
        start_called = asyncio.Event()

        async def mock_order_handler() -> None:
            start_called.set()
            await asyncio.sleep(0.5)

        with (
            patch.object(service, "_order_handler", side_effect=mock_order_handler),
            patch.object(service, "_heartbeat_loop", new=AsyncMock()),
            patch.object(service, "_create_exchange_client", return_value=mock_exchange_client),
            patch.object(base_module, "get_repository", return_value=mock_repository),
            patch.object(
                base_module, "get_settings_service", new=AsyncMock(return_value=MagicMock())
            ),
            patch.object(base_module, "get_settings_with_service", return_value=mock_settings),
            patch.object(base_module.zmq.asyncio, "Context", return_value=context),
            patch.object(
                base_module,
                "ValidatedSubscriber",
                lambda socket: SimpleNamespace(close=socket.close, subscribe=lambda *_: None),
            ),
            patch.object(
                base_module,
                "ValidatedPublisher",
                lambda socket: SimpleNamespace(close=socket.close),
            ),
        ):
            task = asyncio.create_task(service_any.start())
            try:
                await asyncio.wait_for(start_called.wait(), timeout=2.0)
                assert service_any.running is True
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task


class TestOrderHandlerEdgeCases:
    """Tests for order handler edge cases."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_wrong_exchange(self, mock_get_settings: MagicMock) -> None:
        """Verify order handler ignores wrong exchange.

        Given: An order for different exchange,
        When: Order handler processes it,
        Then: Order is skipped.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv_multipart() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "orders.commands.binance.BTC-USD.submit",
                    (
                        b'{"type":"order_request","session_id":"","sequence_id":0,'
                        b'"strategy_id":"test","exchange":"binance",'
                        b'"instrument":"BTC-USD","mode":"paper","side":"buy","order_type":"market",'
                        b'"quantity":0.1,"client_order_id":"test123"}'
                    ),
                )
            service_any.running = False
            await asyncio.sleep(0.1)
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv_multipart

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        assert recv_count >= 1

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_non_order_message(self, mock_get_settings: MagicMock) -> None:
        """Verify order handler handles non-order messages.

        Given: A non-order message type,
        When: Order handler processes it,
        Then: Message is skipped without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv_multipart() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "orders.commands.kraken.BTC-USD.submit",
                    b'{"type":"heartbeat","session_id":"","sequence_id":0,"timestamp":"2024-01-01T00:00:00Z"}',
                )
            service_any.running = False
            await asyncio.sleep(0.1)
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv_multipart

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        assert recv_count >= 1

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_unexpected_topic(self, mock_get_settings: MagicMock) -> None:
        """Verify order handler ignores unexpected topics.

        Given: Subscriber receiving messages with unknown topic,
        When: Order handler processes the message,
        Then: Handler continues without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv_multipart() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "unknown.topic",
                    b'{"type":"order_request","session_id":"","sequence_id":0}',
                )
            service_any.running = False
            await asyncio.sleep(0.1)
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv_multipart

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        assert recv_count >= 1


class TestExecutionHandler:
    """Tests for execution handler functionality."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_not_implemented(self, mock_get_settings: MagicMock) -> None:
        """Verify execution handler handles NotImplementedError.

        Given: Exchange client with unimplemented subscribe_executions,
        When: Execution handler runs,
        Then: NotImplementedError propagates to the supervisor.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_exchange_client = AsyncMock()

        async def raise_not_implemented() -> Any:
            for _ in []:
                yield
            raise NotImplementedError("subscribe_executions not supported")

        mock_exchange_client.subscribe_executions = raise_not_implemented
        service_any.exchange_client = mock_exchange_client
        with pytest.raises(NotImplementedError):
            await service_any._execution_handler()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_error(self, mock_get_settings: MagicMock) -> None:
        """Verify execution handler handles connection errors.

        Given: Exchange client that raises error,
        When: Execution handler runs,
        Then: The error propagates so the supervisor can respawn.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_exchange_client = AsyncMock()

        async def raise_error() -> Any:
            for _ in []:
                yield
            raise RuntimeError("Connection lost")

        mock_exchange_client.subscribe_executions = raise_error
        service_any.exchange_client = mock_exchange_client
        with pytest.raises(RuntimeError, match="Connection lost"):
            await service_any._execution_handler()


class TestExecuteLiveOrderErrors:
    """Tests for live order execution errors."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    def _create_order(self, **overrides: Any) -> OrderRequestData:
        base: dict[str, Any] = {
            "strategy_id": "test_strategy",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.1,
            "client_order_id": "test_order_123",
        }
        base.update(overrides)
        return OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            **base,
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_exception_propagates(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify live order execution propagates API exceptions.

        Given: Exchange client that raises an exception,
        When: _execute_live_order is called,
        Then: The exception propagates (a blanket swallow here would
            coerce ambiguous failures into the definitive-reject
            path; classification happens in _process_order).
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = AsyncMock()
        mock_exchange_client.create_order = AsyncMock(side_effect=Exception("API error"))
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(wallet_public_id=_INTENT_WALLET)
        with pytest.raises(Exception, match="API error"):
            await service_any._execute_live_order(order)
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_no_order_id(self, mock_get_settings: MagicMock) -> None:
        """Verify live order execution treats a null order id as ambiguous.

        Given: Exchange client that returns None,
        When: _execute_live_order is called,
        Then: Placement remains unproven and the venue-answered ambiguity surfaces.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = AsyncMock()
        mock_exchange_client.create_order = AsyncMock(return_value=None)
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(wallet_public_id=_INTENT_WALLET)
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await service_any._execute_live_order(order)
        assert exc_info.value.venue_answered is False
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()


class TestProcessOrder:
    """Tests for order processing functionality."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    def _create_order(self, **overrides: Any) -> OrderRequestData:
        base: dict[str, Any] = {
            "strategy_id": "test_strategy",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.1,
            "client_order_id": "test_order_123",
        }
        base.update(overrides)
        return OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            **base,
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_exception_publishes_rejection(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify order processing publishes rejection on exception.

        Given: Order with failing execute_live_order call,
        When: Order is processed,
        Then: Order status 'rejected' is published (no fill for syntactic rejection).
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        _enable_live_trading(service_any)
        published_statuses: list[tuple[Any, str]] = []

        async def track_publish_execution(topic: str, fill: Any) -> None:
            """Intentionally empty async stub for testing."""
            pass

        async def track_publish_order_status(
            order: Any, status: str, *, reason: str | None = None
        ) -> None:
            published_statuses.append((order, status))

        service_any._publish_execution = track_publish_execution
        service_any._publish_order_status = track_publish_order_status
        service_any._execute_live_order = AsyncMock(side_effect=Exception("Order execution failed"))
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(wallet_public_id=_INTENT_WALLET)
        await service_any._process_order(order)
        assert any(status == "rejected" for _, status in published_statuses)
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()


class TestProcessExecution:
    """Tests for execution processing functionality."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_unknown_order(self, mock_get_settings: MagicMock) -> None:
        """Verify execution processing handles unknown order.

        Given: Execution for order not in pending orders,
        When: _process_execution is called,
        Then: Handles gracefully without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.pending_orders = {}
        execution = ExecutionUpdate(
            order_id="unknown_order_123",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.FILLED,
            timestamp=datetime.now(UTC),
        )
        await service_any._process_execution(execution)

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_cancelled_cleans_maps_no_fill(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify cancelled execution cleans maps but publishes no fill.

        Given: Pending order with cancellation execution update,
        When: Execution is processed,
        Then: No fill is published but maps are cleaned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test",
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="order_123",
        )
        service_any.pending_orders = {
            order.client_order_id: base_module.PendingOrderState(request=order)
        }
        service_any.client_by_exchange = {"exchange_order_456": order.client_order_id}
        published_fills: list[Any] = []

        async def track_publish_execution(topic: str, fill: Any) -> None:
            published_fills.append(fill)

        service_any._publish_execution = track_publish_execution
        execution = ExecutionUpdate(
            order_id="exchange_order_456",
            exec_type="canceled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
        )
        await service_any._process_execution(execution)
        with patch.object(base_module, "time", wraps=time_module) as clock:
            clock.monotonic.return_value = time_module.monotonic() + 61.0
            await service._reconcile_tracked_orders("kraken", {})
        assert len(published_fills) == 0
        assert order.client_order_id not in service_any.pending_orders
        assert "exchange_order_456" not in service_any.client_by_exchange

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_expired_cleans_maps_no_fill(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify expired execution cleans maps but publishes no fill.

        Given: Pending order with expired execution update,
        When: Execution is processed,
        Then: No fill is published but maps are cleaned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test",
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=0.1,
            price=50000.0,
            client_order_id="order_expired_123",
        )
        service_any.pending_orders = {
            order.client_order_id: base_module.PendingOrderState(request=order)
        }
        service_any.client_by_exchange = {"exchange_order_789": order.client_order_id}
        published_fills: list[Any] = []

        async def track_publish_execution(topic: str, fill: Any) -> None:
            published_fills.append(fill)

        service_any._publish_execution = track_publish_execution
        execution = ExecutionUpdate(
            order_id="exchange_order_789",
            exec_type="expired",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
        )
        await service_any._process_execution(execution)
        with patch.object(base_module, "time", wraps=time_module) as clock:
            clock.monotonic.return_value = time_module.monotonic() + 61.0
            await service._reconcile_tracked_orders("kraken", {})
        assert len(published_fills) == 0
        assert order.client_order_id not in service_any.pending_orders
        assert "exchange_order_789" not in service_any.client_by_exchange

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_partial(self, mock_get_settings: MagicMock) -> None:
        """Verify partial execution is processed correctly.

        Given: Pending order with partial fill execution update,
        When: Execution is processed,
        Then: Partial fill is published and order remains pending.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test",
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=1.0,
            price=50000.0,
            client_order_id="order_123",
        )
        service_any.pending_orders = {
            order.client_order_id: base_module.PendingOrderState(request=order)
        }
        service_any.client_by_exchange = {"exchange_order_456": order.client_order_id}
        published_fills: list[Any] = []

        async def track_publish_execution(topic: str, fill: Any) -> None:
            published_fills.append(fill)

        service_any._publish_execution = track_publish_execution
        execution = ExecutionUpdate(
            order_id="exchange_order_456",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            average_price=50100.0,
        )
        await service_any._process_execution(execution)
        assert len(published_fills) == 1
        assert published_fills[0].status == "partial"
        assert order.client_order_id in service_any.pending_orders


class TestHeartbeat:
    """Tests for heartbeat functionality."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_heartbeat_no_publisher(self, mock_get_settings: MagicMock) -> None:
        """Verify heartbeat publishing handles missing publisher.

        Given: Service with no publisher configured,
        When: Heartbeat is published,
        Then: No error is raised.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.msg_publisher = None
        service_any.running = True
        hb = HeartbeatData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            component="test",
            sequence=1,
            status="healthy",
            lag_ms=0,
        )
        await service_any._publish_heartbeat("heartbeat.test", hb)

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_heartbeat_error_handling(self, mock_get_settings: MagicMock) -> None:
        """Verify heartbeat publishing handles send errors.

        Given: Publisher that raises exception on send,
        When: Heartbeat is published,
        Then: Error is caught and handled gracefully.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_msg_publisher = MagicMock()
        mock_msg_publisher.send = AsyncMock(side_effect=Exception("Send failed"))
        service_any.msg_publisher = mock_msg_publisher
        hb = HeartbeatData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            component="test",
            sequence=1,
            status="healthy",
            lag_ms=0,
        )
        await service_any._publish_heartbeat("heartbeat.test", hb)


class TestSymbolAliasUpdate:
    """Tests for symbol alias update handling."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_symbol_alias_update_error(self, mock_get_settings: MagicMock) -> None:
        """Verify symbol alias update handles invalid JSON.

        Given: Invalid JSON payload,
        When: Symbol alias update is handled,
        Then: Error is caught gracefully.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._handle_symbol_alias_update("not valid json {{{")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_symbol_alias_update_success(self, mock_get_settings: MagicMock) -> None:
        """Verify symbol alias update triggers cache invalidation.

        Given: Valid symbol alias update payload,
        When: Update is handled,
        Then: Cache invalidation is triggered on mapper service.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        payload = json.dumps(
            {
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "event": "symbol_aliases_updated",
                "action": "clear_cache",
            }
        )
        with patch(
            "snapper.messaging.executors.base.SymbolMapperService.get_instance"
        ) as mock_mapper:
            mock_instance = MagicMock()
            mock_mapper.return_value = mock_instance
            service_any._handle_symbol_alias_update(payload)
            mock_instance.trigger_cache_invalidation.assert_called_once_with(fail_fast=False)


class TestSettingsUpdate:
    """Tests for settings update handling."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_settings_update_error(self, mock_get_settings: MagicMock) -> None:
        """Verify settings update handles invalid JSON.

        Given: Invalid JSON payload,
        When: Settings update is handled,
        Then: Error is caught gracefully.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        await service_any._handle_settings_update("not valid json {{{")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_settings_update_success(self, mock_get_settings: MagicMock) -> None:
        """Verify a settings message makes the executor read that setting again.

        Given: Valid settings update payload,
        When: Update is handled,
        Then: The named setting is read again and the value in the message is not used.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        envelope = SettingChangedData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            key="test_key",
            value="test_value",
            category="test",
        )
        payload = envelope.to_json()
        with patch("snapper.messaging.executors.base.SettingsService.get_instance") as mock_service:
            mock_service.return_value = AsyncMock()
            await service_any._handle_settings_update(payload)
            mock_service.return_value.refresh_key.assert_awaited_once_with("test_key")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_settings_update_no_instance(self, mock_get_settings: MagicMock) -> None:
        """Verify settings update handles missing service instance.

        Given: Settings service returning None for get_instance,
        When: Update is handled,
        Then: No error is raised.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        envelope = SettingChangedData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            key="test_key",
            value="test_value",
            category="test",
        )
        payload = envelope.to_json()
        with patch("snapper.messaging.executors.base.SettingsService.get_instance") as mock_service:
            mock_service.return_value = None
            await service_any._handle_settings_update(payload)


class TestPublishOrderStatus:
    """Tests for order status publishing."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_order_status_no_publisher(self, mock_get_settings: MagicMock) -> None:
        """Verify order status publishing handles missing publisher.

        Given: Service with no publisher configured,
        When: Order status is published,
        Then: No error is raised.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.msg_publisher = None
        service_any.running = True
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test",
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="order_123",
        )
        await service_any._publish_order_status(order, "submitted")


class TestExecutionHandlerEdgeCases:
    """Tests for execution handler edge cases."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_websocket_unsupported(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify execution handler handles unsupported websocket.

        Given: Exchange client without websocket execution support,
        When: Execution handler runs,
        Then: Handler returns without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_client = MagicMock()
        mock_client.supports_websocket_executions = False
        service_any.exchange_client = mock_client
        await service_any._execution_handler()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_not_implemented(self, mock_get_settings: MagicMock) -> None:
        """Verify execution handler catches NotImplementedError.

        Given: Exchange client with NotImplementedError in subscribe_executions,
        When: Execution handler runs,
        Then: NotImplementedError propagates to the supervisor.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_client = MagicMock()
        mock_client.supports_websocket_executions = True

        async def raising_generator() -> Any:
            for _ in []:
                yield
            raise NotImplementedError("subscribe_executions not supported")

        mock_client.subscribe_executions = raising_generator
        service_any.exchange_client = mock_client
        with pytest.raises(NotImplementedError):
            await service_any._execution_handler()


class MockExchangeClientNoAenter:
    """Test stub for exchange client without context manager."""

    supports_websocket_executions = False

    async def get_balance(self) -> dict[str, float]:
        """Get balance stub.

        Returns:
            Test balance dictionary.
        """
        return {"USD": 10000.0}

    async def create_order(self, request: Any) -> str:
        """Create order stub.

        Args:
            request: Order request.

        Returns:
            Test order ID.
        """
        return "order_123"


class MockExchangeClientWithAenter:
    """Test stub for exchange client with context manager."""

    supports_websocket_executions = True

    def __init__(self) -> None:
        """Initialize client stub."""
        self._entered = False

    def set_tracker(self, tracker: Any) -> None:
        """No-op tracker injection for tests."""

    async def __aenter__(self) -> MockExchangeClientWithAenter:
        """Enter async context manager.

        Returns:
            Self reference.
        """
        self._entered = True
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit async context manager.

        Args:
            exc_type: Exception type if raised.
            exc_val: Exception value if raised.
            exc_tb: Exception traceback if raised.
        """
        self._entered = False

    async def get_balance(self) -> dict[str, float]:
        """Get balance stub.

        Returns:
            Test balance dictionary.
        """
        return {"USD": 10000.0}

    async def create_order(self, request: Any) -> str:
        """Create order stub.

        Args:
            request: Order request.

        Returns:
            Test order ID.
        """
        return "order_123"

    async def subscribe_executions(self) -> Any:
        """Subscribe to executions stub.

        Yields:
            Nothing (stub generator).
        """
        if False:
            yield


class ConcreteTestExecutor(ExchangeExecutorService[ExchangeClientBase]):
    """Test implementation of ExchangeExecutorService."""

    def __init__(self, exchange_client: Any) -> None:
        """Initialize test executor.

        Args:
            exchange_client: Mock exchange client to use.
        """
        super().__init__()
        self._mock_client = exchange_client

    def _create_exchange_client(self) -> ExchangeClientBase:
        """Create exchange client.

        Returns:
            The mock client provided during initialization.
        """
        return cast(ExchangeClientBase, self._mock_client)

    def _get_exchange_name(self) -> Literal["kraken", "walutomat", "paper"]:
        """Get exchange name.

        Returns:
            Exchange name string.
        """
        return "kraken"


class TestStartWithAsyncContextManager:
    """Tests for start with async context manager."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_with_aenter_client_cancelled(self, mock_get_settings: MagicMock) -> None:
        """Verify start handles CancelledError with context manager.

        Given: Exchange client with async context manager,
        When: Order handler raises CancelledError,
        Then: Context manager is properly exited.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MockExchangeClientWithAenter()
        service = ConcreteTestExecutor(mock_client)
        call_count = 0

        async def mock_order_handler() -> None:
            nonlocal call_count
            call_count += 1
            raise asyncio.CancelledError()

        with (
            patch.object(service, "_order_handler", side_effect=mock_order_handler),
            patch.object(service, "_heartbeat_loop", new=AsyncMock()),
            patch.object(service, "_supervise_execution_stream", new=AsyncMock()),
            patch.object(service, "_supervise_loop", new=_passthrough_supervise_loop()),
            patch(
                "snapper.messaging.executors.base.get_repository",
                return_value=MagicMock(),
            ),
            patch(
                "snapper.messaging.executors.base.get_settings_service",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch(
                "snapper.messaging.executors.base.get_settings_with_service",
                return_value=mock_settings,
            ),
            patch("zmq.asyncio.Context"),
            pytest.raises(asyncio.CancelledError),
        ):
            await service.start()
        assert call_count == 1
        assert mock_client._entered is False

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_registers_account_observer_for_capable_client(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify start supervises the account observer for a capable client.

        Given: An exchange client that is an ExchangeClientBase and advertises
            a non-UNSUPPORTED balance capability,
        When: start() spawns its supervised loops,
        Then: the account_observer loop is registered alongside the others via
            _supervise_loop with the account-observer handler.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MagicMock(spec=ExchangeClientBase)
        mock_client.supports_websocket_executions = False
        mock_client.balance_capability = CapabilityStatus.SUPPORTED
        mock_client.position_capability = CapabilityStatus.UNSUPPORTED
        mock_client.set_tracker = MagicMock()
        mock_client.get_orders = AsyncMock(return_value=[])
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)
        service = ConcreteTestExecutor(mock_client)
        supervise_mock = AsyncMock(return_value=None)

        with (
            patch.object(service, "_supervise_loop", new=supervise_mock),
            patch(
                "snapper.messaging.executors.base.get_repository",
                return_value=MagicMock(),
            ),
            patch(
                "snapper.messaging.executors.base.get_settings_service",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch(
                "snapper.messaging.executors.base.get_settings_with_service",
                return_value=mock_settings,
            ),
            patch("zmq.asyncio.Context"),
        ):
            await service.start()

        supervise_mock.assert_any_call("account_observer", service._account_observer_handler)


class TestOrderHandlerWrongExchange:
    """Tests for order handler with wrong exchange."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_wrong_exchange_logs_warning(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify order handler warns on wrong exchange.

        Given: Order destined for different exchange,
        When: Order handler processes it,
        Then: Order is ignored with warning.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MockExchangeClientNoAenter()
        service = ConcreteTestExecutor(mock_client)
        service_any = cast(Any, service)
        service_any.running = True
        recv_count = 0

        async def mock_recv_multipart() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "orders.commands.kraken.BTC-USD.submit",
                    (
                        b'{"type":"order_request","session_id":"","sequence_id":0,'
                        b'"strategy_id":"test","exchange":"binance",'
                        b'"instrument":"BTC-USD","mode":"paper","side":"buy","order_type":"market",'
                        b'"quantity":0.1,"client_order_id":"test123"}'
                    ),
                )
            service_any.running = False
            await asyncio.sleep(0.01)
            return ("", b"")

        mock_subscriber = AsyncMock()
        mock_subscriber.recv_multipart = mock_recv_multipart
        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        assert recv_count >= 1


class TestExecutionHandlerNotImplementedError:
    """Tests for execution handler NotImplementedError."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_catches_not_implemented(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify execution handler catches NotImplementedError.

        Given: Exchange not supporting execution streaming,
        When: Execution handler runs,
        Then: NotImplementedError propagates to the supervisor.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MockExchangeClientNoAenter()
        service = ConcreteTestExecutor(mock_client)
        service_any = cast(Any, service)
        service_any.running = True

        async def subscribe_raises_not_implemented() -> Any:
            for _ in []:
                yield
            raise NotImplementedError("Exchange doesn't support execution streaming")

        mock_exchange = MagicMock()
        mock_exchange.supports_websocket_executions = True
        mock_exchange.subscribe_executions = subscribe_raises_not_implemented
        service_any.exchange_client = mock_exchange
        with pytest.raises(NotImplementedError):
            await service_any._execution_handler()


class TestExecutionHandlerGeneralException:
    """Tests for execution handler general exceptions."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_logs_error_when_running(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify execution handler logs error when running.

        Given: Service running with failing execution subscription,
        When: RuntimeError is raised,
        Then: The error propagates so the supervisor can log and respawn.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MockExchangeClientNoAenter()
        service = ConcreteTestExecutor(mock_client)
        service_any = cast(Any, service)
        service_any.running = True

        async def subscribe_raises_runtime_error() -> Any:
            for _ in []:
                yield
            raise RuntimeError("Connection lost")

        mock_exchange = MagicMock()
        mock_exchange.supports_websocket_executions = True
        mock_exchange.subscribe_executions = subscribe_raises_runtime_error
        service_any.exchange_client = mock_exchange
        with pytest.raises(RuntimeError, match="Connection lost"):
            await service_any._execution_handler()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_silent_when_not_running(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Verify execution handler silent when not running.

        Given: Service not running,
        When: RuntimeError is raised,
        Then: The error still propagates — the supervisor owns the
            running check and exits without respawn.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_client = MockExchangeClientNoAenter()
        service = ConcreteTestExecutor(mock_client)
        service_any = cast(Any, service)
        service_any.running = False

        async def subscribe_raises_runtime_error() -> Any:
            for _ in []:
                yield
            raise RuntimeError("Connection lost")

        mock_exchange = MagicMock()
        mock_exchange.supports_websocket_executions = True
        mock_exchange.subscribe_executions = subscribe_raises_runtime_error
        service_any.exchange_client = mock_exchange
        with pytest.raises(RuntimeError, match="Connection lost"):
            await service_any._execution_handler()


class DummyExecutorSimple(ExchangeExecutorService[Any]):
    """Simple test stub for exchange executor."""

    def __init__(self) -> None:
        """Initialize simple executor stub."""
        super().__init__()

    def _create_exchange_client(self) -> Any:
        """Create simple exchange client.

        Returns:
            SimpleNamespace stub.
        """
        return SimpleNamespace()

    def _get_exchange_name(self) -> Literal["paper"]:
        """Get exchange name.

        Returns:
            Paper exchange name.
        """
        return "paper"


class SocketStub:
    """Test stub for ZMQ socket."""

    def __init__(self) -> None:
        """Initialize socket stub."""
        self.closed = False

    def close(self) -> None:
        """Close the socket."""
        self.closed = True


class ContextStub:
    """Test stub for ZMQ context."""

    def __init__(self) -> None:
        """Initialize context stub."""
        self.terminated = False

    def destroy(self, linger: int) -> None:
        """Destroy the context, recording termination only for a zero linger.

        Args:
            linger: Linger applied to sockets still open on the context.
        """
        self.terminated = linger == 0


class SubscriberStub:
    """Test stub for ZMQ subscriber."""

    def __init__(self, topic: str, payload: bytes) -> None:
        """Initialize subscriber stub.

        Args:
            topic: Topic to return.
            payload: Payload to return.
        """
        self._topic = topic
        self._payload = payload
        self.calls = 0

    def has_pending(self) -> bool:
        """Report that no other frame has arrived."""
        return False

    async def recv_multipart(self) -> tuple[str, bytes]:
        """Receive multipart message stub.

        Returns:
            Topic and payload tuple.
        """
        self.calls += 1
        return self._topic, self._payload


@pytest.mark.asyncio
async def test_stop_returns_when_not_running() -> None:
    """Test stop returns immediately when not running.

    Given: An executor that is not running,
    When: stop() is called,
    Then: Running state remains False.
    """
    executor = DummyExecutorSimple()
    await executor.stop()
    assert executor.running is False


@pytest.mark.asyncio
async def test_stop_closes_resources_simple() -> None:
    """Test stop closes all resources properly.

    Given: A running executor with sockets and context,
    When: stop() is called,
    Then: All sockets are closed and context is terminated.
    """
    executor = DummyExecutorSimple()
    executor.running = True
    sub_socket = SocketStub()
    pub_socket = SocketStub()
    ctx = ContextStub()
    executor.subscriber = cast(Any, zmq_socket_stub(close=sub_socket.close))
    executor.publisher = cast(Any, zmq_socket_stub(close=pub_socket.close))
    executor.context = cast(Any, ctx)
    await executor.stop()
    assert sub_socket.closed is True
    assert pub_socket.closed is True
    assert ctx.terminated is True
    assert executor.running is False


@pytest.mark.asyncio
async def test_order_handler_processes_order_and_stops(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test order handler processes orders correctly.

    Given: A running executor with subscriber containing order message,
    When: _order_handler processes the message,
    Then: Order is passed to _process_order.
    """
    executor = DummyExecutorSimple()
    executor.running = True
    order = OrderRequestData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        strategy_id="s1",
        exchange="paper",
        instrument="BTC-USD",
        mode="paper",
        side="buy",
        quantity=1.0,
        client_order_id="c1",
        order_type="market",
    )
    payload = order.to_json().encode("utf-8")
    subscriber = SubscriberStub(
        f"orders.commands.{executor._get_exchange_name()}.BTC-USD.submit",
        payload,
    )
    executor.subscriber = cast(Any, subscriber)
    processed: list[OrderRequestData] = []

    async def fake_process(order_msg: OrderRequestData) -> None:
        processed.append(order_msg)
        executor.running = False

    monkeypatch.setattr(executor, "_process_order", fake_process)
    monkeypatch.setattr("snapper.messaging.executors.base.parse_message", lambda data: order)
    await asyncio.wait_for(executor._order_handler(), timeout=0.1)
    assert processed == [order]
    assert subscriber.calls == 1


@pytest.mark.asyncio
async def test_order_handler_transport_error_escapes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transport-level recv failure propagates to the supervisor.

    Given: A running executor whose subscriber raises a non-poison error,
    When: recv_multipart raises,
    Then: The error escapes _order_handler — the supervisor owns the
        respawn (and rebuilds the SUB socket first); swallowing it here
        used to hot-spin on a dead socket forever.
    """
    executor = DummyExecutorSimple()
    executor.running = True

    class FailingSubscriber:
        def has_pending(self) -> bool:
            """Report that no other frame has arrived."""
            return False

        async def recv_multipart(self) -> tuple[str, bytes]:
            raise RuntimeError("boom")

    executor.subscriber = cast(Any, FailingSubscriber())
    order_handler = executor._order_handler()

    with pytest.raises(RuntimeError, match="boom"):
        await asyncio.wait_for(order_handler, timeout=0.1)


@pytest.mark.asyncio
async def test_execution_handler_skips_when_ws_unsupported(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test execution handler skips when websocket unsupported.

    Given: An executor with client not supporting websocket executions,
    When: _execution_handler is called,
    Then: Warning is logged.
    """
    executor = DummyExecutorSimple()
    executor.exchange_client = SimpleNamespace(supports_websocket_executions=False)
    warnings: list[str] = []
    monkeypatch.setattr(
        "snapper.messaging.executors.base.logger.warning", lambda message: warnings.append(message)
    )
    await executor._execution_handler()
    assert warnings


@pytest.mark.asyncio
async def test_execution_handler_breaks_when_not_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test execution handler breaks loop when not running.

    Given: An executor that is not running,
    When: Execution messages are yielded,
    Then: Messages are not processed.
    """
    executor = DummyExecutorSimple()
    executor.running = False

    async def generator() -> Any:
        yield "msg"

    class Client:
        supports_websocket_executions = True

        def __init__(self) -> None:
            self.calls = 0

        async def subscribe_executions(self) -> Any:
            async for item in generator():
                self.calls += 1
                yield item

    client = Client()
    executor.exchange_client = client
    called: list[str] = []

    async def fail_if_called(message: Any) -> None:
        called.append("processed")

    monkeypatch.setattr(executor, "_process_execution", fail_if_called)
    await executor._execution_handler()
    assert client.calls == 1
    assert called == []


@pytest.mark.asyncio
async def test_execution_handler_processes_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test execution handler processes messages.

    Given: A running executor with websocket client,
    When: Execution message is yielded,
    Then: Message is passed to _process_execution.
    """
    executor = DummyExecutorSimple()
    executor.running = True

    class Client:
        supports_websocket_executions = True

        def __init__(self) -> None:
            self.calls = 0

        async def subscribe_executions(self) -> Any:
            self.calls += 1
            yield "msg"

    client = Client()
    executor.exchange_client = client
    processed: list[Any] = []

    async def record_execution(message: Any) -> None:
        processed.append(message)
        executor.running = False

    monkeypatch.setattr(executor, "_process_execution", record_execution)
    await executor._execution_handler()
    assert processed == ["msg"]
    assert client.calls == 1


@pytest.mark.asyncio
async def test_execution_handler_runs_stream_under_private_egress_identity() -> None:
    """Spec — execution stream runs under private egress identity.

    Given: A running Kraken-like executor with websocket executions enabled,
    When: ``_execution_handler`` enters the execution subscription,
    Then: the subscription observes executor-owned private order WS identity.
    """

    class Client:
        supports_websocket_executions = True

        def __init__(self) -> None:
            """Initialize observed identity storage."""
            self.observed_exchange: str | None = None
            self.observed_traffic_class: str | None = None
            self.observed_owner: str | None = None
            self.observed_operation: str | None = None

        async def subscribe_executions(self) -> AsyncIterator[str]:
            """Observe the current egress identity and yield one update.

            Yields:
                One execution update marker.
            """
            identity = current_egress_identity()
            if identity is not None:
                self.observed_exchange = identity.exchange
                self.observed_traffic_class = identity.traffic_class
                self.observed_owner = identity.owner
                self.observed_operation = identity.operation
            yield "msg"

    executor = MergedDummyExecutor()
    executor.running = True
    client = Client()
    executor.exchange_client = cast(Any, client)

    async def stop_after_message(message: Any) -> None:
        """Stop the handler after the first execution update.

        Args:
            message: Execution update marker.
        """
        executor.running = False

    executor._process_execution = stop_after_message

    await executor._execution_handler()

    assert client.observed_exchange == "kraken"
    assert client.observed_traffic_class == "private"
    assert client.observed_owner == "executor"
    assert client.observed_operation == "order_ws"
    assert current_egress_identity() is None


@pytest.mark.asyncio
async def test_executor_start_enters_client_under_private_egress_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — executor startup connects the exchange client as private traffic.

    Given: an executor client whose context entry records egress identity,
    When: ``start`` enters the exchange client lifecycle,
    Then: the connect path observes executor-owned private identity and the
        context is reset after startup fails.
    """

    class Client:
        supports_websocket_executions = False

        def __init__(self) -> None:
            """Initialize observed identity storage."""
            self.observed_exchange: str | None = None
            self.observed_traffic_class: str | None = None
            self.observed_owner: str | None = None
            self.observed_operation: str | None = None

        def set_tracker(self, _tracker: Any) -> None:
            """Accept the sequence tracker assigned during startup."""

        async def __aenter__(self) -> Client:
            """Record the active egress identity during client connect.

            Returns:
                This client.

            Raises:
                RuntimeError: Always raised to stop startup before tasks spawn.
            """
            identity = current_egress_identity()
            if identity is not None:
                self.observed_exchange = identity.exchange
                self.observed_traffic_class = identity.traffic_class
                self.observed_owner = identity.owner
                self.observed_operation = identity.operation
            raise RuntimeError("stop after connect")

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            """Close the client context."""

    client = Client()
    executor = DummyExecutor(client)
    monkeypatch.setattr(executor, "_initialize_settings", AsyncMock(return_value=None))
    monkeypatch.setattr(executor, "_resolve_credentials", AsyncMock(return_value=None))
    monkeypatch.setattr(executor, "_setup_zmq_sockets", MagicMock())
    monkeypatch.setattr(executor, "stop", AsyncMock(return_value=None))

    with pytest.raises(RuntimeError, match="stop after connect"):
        await executor.start()

    assert client.observed_exchange == "paper"
    assert client.observed_traffic_class == "private"
    assert client.observed_owner == "executor"
    assert client.observed_operation == "client_lifecycle"
    assert current_egress_identity() is None


@pytest.mark.asyncio
async def test_execution_handler_logs_error_when_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test execution handler propagates errors while running.

    Given: A running executor with client raising error,
    When: subscribe_executions raises ValueError,
    Then: The error propagates so the supervisor can log and respawn.
    """
    executor = DummyExecutorSimple()
    executor.running = True

    class Client:
        supports_websocket_executions = True

        def subscribe_executions(self) -> Any:
            class FailingGen:
                def __aiter__(self) -> Any:
                    return self

                async def __anext__(self) -> Any:
                    raise ValueError("ws error")

            return FailingGen()

    executor.exchange_client = Client()
    with pytest.raises(ValueError, match="ws error"):
        await executor._execution_handler()


class TestExecutorCoverage:
    """Tests for executor coverage scenarios."""

    def _create_mock_settings(self) -> MagicMock:
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    def _create_order(self, **overrides: Any) -> OrderRequestData:
        base_payload: dict[str, Any] = {
            "strategy_id": "test_strategy",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "paper",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.1,
            "client_order_id": "test_order_123",
        }
        base_payload.update(overrides)
        return OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            **base_payload,
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_success_paper(self, mock_get_settings: MagicMock) -> None:
        """Verify live order execution success in paper mode.

        Given: Valid order request in paper mode,
        When: Order is executed,
        Then: Exchange order ID is returned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = PaperOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = AsyncMock()
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                    "exchange": "paper",
                    "mode": "paper",
                },
            ),
        )
        order = self._create_order(mode="paper", wallet_public_id=_INTENT_WALLET, exchange="paper")
        exchange_order = ExchangeOrderSnapshot(
            id="exchange_123",
            client_order_id="test_order_123",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=0.1,
            price=None,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.0,
            remaining=0.1,
            timestamp=datetime.now(UTC).timestamp(),
        )
        mock_exchange_client.create_order = AsyncMock(return_value=exchange_order)
        result = await service_any._execute_live_order(order)
        mock_exchange_client.create_order.assert_awaited_once()
        assert result == "exchange_123"
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_kraken_executor_holds_paper_mode_before_sdk(
        self, mock_get_settings: MagicMock
    ) -> None:
        """Caller-supplied Paper mode cannot authorize a real Kraken CREATE.

        Given: Fixed Kraken live intent and a queued frame claiming Paper mode,
        When: The actual Kraken CREATE boundary is called,
        Then: Dedicated scope refusal precedes any SDK CREATE.
        """
        mock_get_settings.return_value = self._create_mock_settings()
        service = KrakenOrderExecutor()
        client = MagicMock(spec=ExchangeClientBase)
        client.create_order = AsyncMock()
        service.exchange_client = cast(KrakenExchangeClient, client)
        _given_durable_intent(
            service,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(mode="paper", wallet_public_id=_INTENT_WALLET)
        with pytest.raises(TradeCommandMaterialUnavailableError) as refused:
            await service._execute_live_order(order)
        assert refused.value.reason == "execution_scope_mismatch"
        client.create_order.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_execution(self, mock_get_settings: MagicMock) -> None:
        """Verify fill message is published successfully.

        Given: Service running with publisher configured,
        When: Fill message is published,
        Then: Publisher sends multipart message.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_publisher = AsyncMock()
        service_any.msg_publisher = mock_publisher
        service_any.running = True
        fill_msg = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="trade-1",
            exchange_order_id="exchange_123",
            client_order_id="test_order_123",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.1,
            price=50000.0,
            last_size=0.1,
            last_price=50000.0,
            fee=5.0,
            fee_asset="USD",
            status="filled",
            executed_at=datetime.now(UTC),
        )
        await service_any._publish_execution("orders.events.kraken.BTC-USD.executed", fill_msg)
        mock_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_execution_not_running(self, mock_get_settings: MagicMock) -> None:
        """Verify fill publishing skipped when not running.

        Given: Service not running,
        When: Fill message is published,
        Then: No message is sent.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = False
        fill_msg = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="trade-1",
            exchange_order_id="test_order_123",
            client_order_id="test_order_123",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.1,
            price=50000.0,
            last_size=0.1,
            last_price=50000.0,
            fee=0.0,
            fee_asset="USD",
            status="filled",
            executed_at=datetime.now(UTC),
        )
        await service_any._publish_execution("orders.events.kraken.BTC-USD.executed", fill_msg)

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_get_status(self, mock_get_settings: MagicMock) -> None:
        """Verify get_status returns correct state.

        Given: Initialized executor service,
        When: get_status is called,
        Then: Status dict contains running and broker info.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        status = service.get_status()
        assert "running" in status
        assert status["running"] is False
        assert "broker_xpub" in status

    @pytest.mark.asyncio
    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    async def test_start_initializes_sockets(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
    ) -> None:
        """Verify start initializes ZMQ sockets.

        Given: Valid configuration settings,
        When: Service is started,
        Then: SUB and PUB sockets are created.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_settings_service = MagicMock()
        mock_settings_with_db = self._create_mock_settings()
        mock_exchange_client = MagicMock()
        mock_exchange_client.__aenter__ = AsyncMock(return_value=mock_exchange_client)
        mock_exchange_client.__aexit__ = AsyncMock(return_value=None)
        with (
            patch.object(service, "_order_handler", new=AsyncMock(return_value=None)),
            patch.object(service, "_supervise_execution_stream", new=AsyncMock(return_value=None)),
            patch.object(service, "_supervise_loop", new=AsyncMock(return_value=None)),
            patch.object(service, "_heartbeat_loop", new=AsyncMock(return_value=None)),
            patch.object(service, "_reconciliation_handler", new=AsyncMock(return_value=None)),
            patch.object(service, "_create_exchange_client", return_value=mock_exchange_client),
            patch(
                "snapper.application.services.settings.get_settings_service",
                new=AsyncMock(return_value=mock_settings_service),
            ),
            patch(
                "snapper.config.settings.get_settings_with_service",
                return_value=mock_settings_with_db,
            ),
        ):
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            with (
                patch(
                    "snapper.messaging.executors.base.zmq.asyncio.Context",
                    return_value=mock_context,
                ),
                patch(
                    "snapper.application.services.settings.zmq.asyncio.Context",
                    return_value=mock_context,
                ),
            ):
                await service.start()
        assert mock_context.socket.call_count >= 2
        socket_calls = [call[0][0] for call in mock_context.socket.call_args_list]
        assert zmq.SUB in socket_calls
        assert zmq.PUB in socket_calls

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_stop_cleans_up(self, mock_get_settings: MagicMock) -> None:
        """Verify stop cleans up resources.

        Given: Running service with sockets and context,
        When: stop() is called,
        Then: Sockets closed and context terminated.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_context = MagicMock()
        service.context = mock_context
        mock_subscriber = MagicMock()
        service.subscriber = mock_subscriber
        mock_publisher = MagicMock()
        service.publisher = mock_publisher
        service.running = True
        await service.stop()
        assert service.running is False
        mock_subscriber.close.assert_called_once()
        mock_publisher.close.assert_called_once()
        mock_context.destroy.assert_called_once_with(linger=0)
        mock_context.term.assert_not_called()
        assert service.context is None
        assert service.subscriber is None
        assert service.publisher is None

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_order_status(self, mock_get_settings: MagicMock) -> None:
        """Verify order status is published.

        Given: Running service with publisher,
        When: Order status is published,
        Then: Publisher sends multipart message.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = AsyncMock()
        order = self._create_order()
        await service_any._publish_order_status(order, "submitted")
        service_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_success(self, mock_get_settings: MagicMock) -> None:
        """Verify live order execution success.

        Given: Valid order request in live mode,
        When: Order is executed,
        Then: Order added to pending and ID returned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = AsyncMock()
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(mode="live", wallet_public_id=_INTENT_WALLET)
        mock_order_result = MagicMock()
        mock_order_result.id = "abc123"
        mock_order_result.db_order_id = 42
        mock_order_result.db_order_public_id = "pub-42"
        mock_exchange_client.create_order = AsyncMock(return_value=mock_order_result)
        service_any.pending_orders[order.client_order_id] = base_module.PendingOrderState(
            request=order
        )
        result = await service_any._execute_live_order(order)
        assert result == "abc123"
        pending = service_any.pending_orders[order.client_order_id]
        assert pending.exchange_order_id == "abc123"
        assert pending.db_order_id == 42
        assert pending.order_public_id == "pub-42"
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_error(self, mock_get_settings: MagicMock) -> None:
        """Verify live order execution propagates errors.

        Given: Exchange client that raises exception,
        When: Order is executed,
        Then: The exception propagates to the caller (classification
            happens in _process_order).
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = MagicMock()
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(mode="live", wallet_public_id=_INTENT_WALLET)
        mock_exchange_client.create_order = AsyncMock(side_effect=RuntimeError("boom"))
        with pytest.raises(RuntimeError, match="boom"):
            await service_any._execute_live_order(order)
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_live_success(self, mock_get_settings: MagicMock) -> None:
        """Verify live order processing success.

        Given: Valid live order request,
        When: Order is processed,
        Then: Submitted and accepted statuses published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        _enable_live_trading(service_any)
        service_any._publish_order_status = AsyncMock()
        service_any._publish_execution = AsyncMock()
        service_any._execute_live_order = AsyncMock(return_value="abc123")
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._create_order(mode="live", wallet_public_id=_INTENT_WALLET)
        await service_any._process_order(order)
        service_any._publish_order_status.assert_any_await(order, "submitted")
        service_any._publish_order_status.assert_any_await(order, "accepted", "abc123", reason=None)
        assert service_any._publish_order_status.await_count == 2
        service_any._publish_execution.assert_not_awaited()
        service_any._execute_live_order.assert_awaited_once_with(order)
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_paper_rejection(self, mock_get_settings: MagicMock) -> None:
        """Verify paper order rejection.

        Given: Paper order with failing execution,
        When: Order is processed,
        Then: Submitted and rejected statuses published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = PaperOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        _enable_live_trading(service_any)
        service_any._publish_order_status = AsyncMock()
        service_any._publish_execution = AsyncMock()
        service_any._execute_live_order = AsyncMock(
            side_effect=RuntimeError("paper simulation rejected order")
        )
        _given_durable_intent(
            service_any,
            _durable_command(
                "test_order_123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                    "exchange": "paper",
                    "mode": "paper",
                },
            ),
        )
        order = self._create_order(wallet_public_id=_INTENT_WALLET, mode="paper", exchange="paper")
        await service_any._process_order(order)
        service_any._publish_order_status.assert_any_await(order, "submitted")
        service_any._publish_order_status.assert_any_await(order, "rejected", reason=None)
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_not_implemented(self, mock_get_settings: MagicMock) -> None:
        """Verify execution handler handles NotImplementedError.

        Given: Exchange client with unimplemented method,
        When: Execution handler runs,
        Then: NotImplementedError propagates to the supervisor.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_exchange_client = MagicMock()
        service_any.exchange_client = mock_exchange_client

        async def execution_stream() -> AsyncIterator[Any]:
            if False:
                yield None
            raise NotImplementedError()

        mock_exchange_client.subscribe_executions = execution_stream
        with pytest.raises(NotImplementedError):
            await service_any._execution_handler()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_updates_pending(self, mock_get_settings: MagicMock) -> None:
        """Verify execution processing updates pending orders.

        Given: Pending order with filled execution and client_by_exchange mapping,
        When: Execution is processed,
        Then: Fill published and order removed from pending.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any._publish_execution = AsyncMock()
        order = self._create_order(mode="live")
        service_any.pending_orders[order.client_order_id] = base_module.PendingOrderState(
            request=order
        )
        service_any.client_by_exchange = {"ex123": order.client_order_id}
        execution = ExecutionUpdate(
            order_id="ex123",
            exec_type="filled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.FILLED,
            timestamp=datetime.now(UTC),
            cum_qty=0.1,
            cum_cost=10.0,
            average_price=100.0,
            fee_usd_equiv=0.5,
        )
        await service_any._process_execution(execution)
        service_any._publish_execution.assert_awaited_once()
        assert order.client_order_id not in service_any.pending_orders

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_heartbeat_loop_publishes(self, mock_get_settings: MagicMock) -> None:
        """Verify heartbeat loop publishes heartbeats.

        Given: Running service with configured heartbeat,
        When: Heartbeat loop runs,
        Then: Heartbeat is published with correct topic.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        publish_heartbeat_mock = AsyncMock()

        async def publish_side_effect(topic: str, message: HeartbeatData) -> None:
            assert message.component == "executor.kraken"
            service_any.running = False

        publish_heartbeat_mock.side_effect = publish_side_effect
        service_any._publish_heartbeat = publish_heartbeat_mock
        with patch(
            "asyncio.sleep",
            new_callable=AsyncMock,
        ) as mock_sleep:
            mock_sleep.return_value = None
            await service_any._heartbeat_loop()
        publish_heartbeat_mock.assert_awaited_once()
        assert service_any.heartbeat_seq == 1

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_heartbeat_when_running(self, mock_get_settings: MagicMock) -> None:
        """Verify heartbeat published when service running.

        Given: Running service with publisher,
        When: Heartbeat is published,
        Then: Publisher sends multipart message.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = AsyncMock()
        hb = HeartbeatData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            component="executor.kraken",
            sequence=1,
            status="healthy",
            lag_ms=0,
        )
        await service_any._publish_heartbeat("heartbeat.executor.kraken", hb)
        service_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    @patch("snapper.infrastructure.symbols.mapper.SymbolMapperService.get_instance")
    async def test_handle_symbol_alias_update(
        self,
        mock_get_instance: MagicMock,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify symbol alias update triggers cache invalidation.

        Given: Symbol alias update payload,
        When: Update is handled,
        Then: Cache invalidation is triggered.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        mock_db_mapper = MagicMock()
        mock_get_instance.return_value = mock_db_mapper
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        payload = json.dumps(
            {
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "event": "symbol_aliases_updated",
                "action": "clear_cache",
            }
        )
        service_any._handle_symbol_alias_update(payload)
        mock_db_mapper.trigger_cache_invalidation.assert_called_once_with(fail_fast=False)

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_without_websocket_executions_support(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify start handles client without websocket support.

        Given: Exchange client without websocket execution support,
        When: Service starts,
        Then: Service starts without execution handler.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_settings_service = MagicMock()

        class MockExchangeClient:
            supports_websocket_executions = False

            def set_tracker(self, tracker: Any) -> None:
                """No-op tracker injection for tests."""

            async def __aenter__(self) -> MockExchangeClient:
                return self

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc: BaseException | None,
                tb: TracebackType | None,
            ) -> None:
                """No cleanup required on context exit."""
                pass

        mock_exchange_client = MockExchangeClient()
        with (
            patch("snapper.data.repository.get_repository", return_value=MagicMock()),
            patch.object(service, "_create_exchange_client", return_value=mock_exchange_client),
            patch.object(service, "_order_handler", new=AsyncMock(return_value=None)) as order_mock,
            patch.object(
                service, "_heartbeat_loop", new=AsyncMock(return_value=None)
            ) as heartbeat_mock,
            patch.object(
                service, "_supervise_execution_stream", new=AsyncMock(return_value=None)
            ) as execution_mock,
            patch.object(service, "_supervise_loop", new=_passthrough_supervise_loop()),
            patch.object(
                service, "_reconciliation_handler", new=AsyncMock(return_value=None)
            ) as recon_mock,
            patch(
                "snapper.application.services.settings.get_settings_service",
                new=AsyncMock(return_value=mock_settings_service),
            ),
            patch(
                "snapper.config.settings.get_settings_with_service",
                return_value=mock_settings,
            ),
        ):
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            with patch(
                "snapper.messaging.executors.base.zmq.asyncio.Context",
                return_value=mock_context,
            ):
                await service.start()
        assert service.running is True
        order_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()
        execution_mock.assert_not_awaited()
        recon_mock.assert_awaited_once()
        await service.stop()
        assert service.running is False

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_when_already_running(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify start returns early when already running.

        Given: Service already running,
        When: start() is called,
        Then: No new client is created.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service.running = True
        with (
            patch.object(service, "_create_exchange_client") as create_mock,
            patch(
                "snapper.data.repository.get_repository",
                side_effect=AssertionError("should not fetch repository"),
            ),
        ):
            await service.start()
        create_mock.assert_not_called()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_skips_mismatched_exchange(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler skips orders for other exchanges.

        Given: Order for different exchange (walutomat vs kraken),
        When: Order handler processes message,
        Then: Order is not processed.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.subscriber = AsyncMock()

        async def fake_recv() -> tuple[str, bytes]:
            service_any.running = False
            return ("orders.commands.kraken.BTC-USD.submit", b"{}")

        service_any.subscriber.recv_multipart = AsyncMock(side_effect=fake_recv)

        service_any.subscriber.has_pending = MagicMock(return_value=False)
        wrong_order = self._create_order(exchange="walutomat")
        process_mock: AsyncMock = AsyncMock()
        service_any._process_order = process_mock
        with patch(
            "snapper.messaging.executors.base.parse_message",
            return_value=wrong_order,
        ):
            await service_any._order_handler()
        process_mock.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_handles_symbol_alias_update(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler handles symbol alias updates.

        Given: Symbol alias update message,
        When: Order handler receives message,
        Then: Symbol alias update handler is called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.subscriber = AsyncMock()
        service_any._handle_symbol_alias_update = MagicMock()
        payload_bytes = json.dumps(
            {"event": "symbol_aliases_updated", "action": "clear_cache"}
        ).encode("utf-8")

        async def fake_recv() -> tuple[str, bytes]:
            service_any.running = False
            return ("system.symbol_aliases", payload_bytes)

        service_any.subscriber.recv_multipart = AsyncMock(side_effect=fake_recv)

        service_any.subscriber.has_pending = MagicMock(return_value=False)
        await service_any._order_handler()
        service_any._handle_symbol_alias_update.assert_called_once_with(
            payload_bytes.decode("utf-8")
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_unexpected_topic(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler ignores unexpected topics.

        Given: Message with unrecognized topic,
        When: Order handler processes message,
        Then: No handlers are called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.subscriber = AsyncMock()
        service_any._process_order = AsyncMock()
        service_any._handle_symbol_alias_update = MagicMock()

        async def fake_recv() -> tuple[str, bytes]:
            service_any.running = False
            return ("orders.kraken.invalid", b"{}")

        service_any.subscriber.recv_multipart = AsyncMock(side_effect=fake_recv)

        service_any.subscriber.has_pending = MagicMock(return_value=False)
        with patch(
            "snapper.messaging.executors.base.parse_message",
            side_effect=AssertionError("parse_message should not be called"),
        ):
            await service_any._order_handler()
        service_any._process_order.assert_not_awaited()
        service_any._handle_symbol_alias_update.assert_not_called()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_waits_without_socket(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler waits when no socket available.

        Given: Service without subscriber socket,
        When: Order handler runs,
        Then: Handler sleeps and retries.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.subscriber = None

        async def sleep_side_effect(delay: float) -> None:
            assert delay == pytest.approx(0.1)
            service_any.running = False

        with patch(
            "snapper.messaging.executors.base.asyncio.sleep",
            new=AsyncMock(side_effect=sleep_side_effect),
        ) as sleep_mock:
            await service_any._order_handler()
        sleep_mock.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_order_status_handles_error(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order status publishing handles send error.

        Given: Publisher that raises exception,
        When: Order status is published,
        Then: Error is handled gracefully.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = AsyncMock()
        service_any.msg_publisher.send.side_effect = RuntimeError("send failed")
        order = self._create_order()
        await service_any._publish_order_status(order, "submitted")
        service_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_execution_handles_error(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify fill publishing handles send error.

        Given: Publisher that raises exception,
        When: Fill is published,
        Then: Error is handled gracefully.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = AsyncMock()
        service_any.msg_publisher.send.side_effect = RuntimeError("fill failed")
        fill_msg = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="trade-1",
            exchange_order_id="one",
            client_order_id="one",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.0,
            price=0.0,
            last_size=0.0,
            last_price=0.0,
            fee=0.0,
            fee_asset="USD",
            status="filled",
            executed_at=datetime.now(UTC),
        )
        await service_any._publish_execution("orders.events.kraken.BTC-USD.executed", fill_msg)
        service_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_logs_exception(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify execution handler propagates iterator exceptions.

        Given: Exchange client that raises ValueError,
        When: Execution handler runs,
        Then: The exception propagates so the supervisor can respawn.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True

        class FailingIterator:
            def __aiter__(self) -> FailingIterator:
                return self

            async def __anext__(self) -> ExecutionUpdate:
                raise ValueError("boom")

        class FailingClient:
            supports_websocket_executions = True

            def subscribe_executions(self) -> FailingIterator:
                return FailingIterator()

        service_any.exchange_client = FailingClient()
        with pytest.raises(ValueError, match="boom"):
            await service_any._execution_handler()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_unknown_order(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify execution processing handles unknown orders.

        Given: Execution for non-existent order,
        When: Execution is processed,
        Then: No fill is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="missing",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.1,
            cum_cost=10.0,
        )
        await service_any._process_execution(execution)
        service_any._publish_execution.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_symbol_alias_update_ignores_unexpected(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify symbol alias update ignores unexpected events.

        Given: Payload with unexpected event type,
        When: Update is handled,
        Then: Mapper is not called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        with patch(
            "snapper.infrastructure.symbols.mapper.SymbolMapperService.get_instance",
            side_effect=AssertionError("should not fetch mapper"),
        ):
            service_any._handle_symbol_alias_update(json.dumps({"event": "other"}))


class TestExecutor:
    """Tests for executor basic functionality."""

    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    def test_initialization(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify executor initializes with default state.

        Given: Valid settings configuration,
        When: Executor is created,
        Then: All attributes initialized to defaults.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        service = KrakenOrderExecutor()
        assert service.running is False
        assert service.heartbeat_seq == 0
        assert service.context is None
        assert service.subscriber is None
        assert service.publisher is None

    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    def test_get_status_initial(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify get_status returns initial state.

        Given: Newly created executor,
        When: get_status is called,
        Then: Status shows not running with broker info.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        service = KrakenOrderExecutor()
        status = service.get_status()
        assert status["running"] is False
        assert status["broker_xsub"] == "tcp://127.0.0.1:7500"
        assert status["broker_xpub"] == "tcp://127.0.0.1:7501"
        assert status["heartbeat_seq"] == 0

    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    def test_get_status_running(
        self, mock_get_settings: MagicMock, mock_get_repository: MagicMock
    ) -> None:
        """Verify get_status returns running state.

        Given: Running executor with heartbeats sent,
        When: get_status is called,
        Then: Status shows running with current heartbeat seq.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = TEST_DB_URL
        mock_get_settings.return_value = mock_settings
        mock_repository = MagicMock()
        mock_get_repository.return_value = mock_repository
        service = KrakenOrderExecutor()
        service.running = True
        service.heartbeat_seq = 42
        status = service.get_status()
        assert status["running"] is True
        assert status["heartbeat_seq"] == 42


class TestExecutorWebSocketExecutions:
    """Tests for executor websocket executions."""

    def _create_mock_settings(self, with_credentials: bool = True) -> MagicMock:
        """Provide mocked AppSettings without per-exchange credential properties.

        Credentials live in wallet_credentials and are
        loaded by ``CredentialResolver`` at executor startup. Tests that
        need a credential-less executor path use ``with_credentials=False``
        to document intent; the field is otherwise unused because
        ``_create_exchange_client`` reads from ``self._credentials``
        directly, not from AppSettings.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.db_url = TEST_DB_URL
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    async def test_start_subscribes_to_executions(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
    ) -> None:
        """Verify start subscribes to executions with websocket client.

        Given: Exchange client with websocket execution support,
        When: Service starts,
        Then: Client context manager is entered.
        """
        mock_settings = self._create_mock_settings(with_credentials=True)
        mock_get_settings.return_value = mock_settings
        mock_exchange_client = MagicMock()
        mock_exchange_client.__aenter__ = AsyncMock(return_value=mock_exchange_client)
        mock_exchange_client.__aexit__ = AsyncMock(return_value=None)
        service = KrakenOrderExecutor()
        mock_settings_service = MagicMock()
        mock_settings_with_db = self._create_mock_settings(with_credentials=True)
        with (
            patch("snapper.messaging.executors.base.zmq.asyncio.Context") as mock_context_class,
            patch.object(service, "_order_handler", new_callable=AsyncMock),
            patch.object(service, "_supervise_execution_stream", new_callable=AsyncMock),
            patch.object(service, "_supervise_loop", new_callable=AsyncMock),
            patch.object(service, "_heartbeat_loop", new_callable=AsyncMock),
            patch.object(service, "_create_exchange_client", return_value=mock_exchange_client),
            patch(
                "snapper.application.services.settings.get_settings_service",
                new=AsyncMock(return_value=mock_settings_service),
            ),
            patch(
                "snapper.config.settings.get_settings_with_service",
                return_value=mock_settings_with_db,
            ),
        ):
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            mock_context_class.return_value = mock_context
            with patch(
                "snapper.application.services.settings.zmq.asyncio.Context",
                return_value=mock_context,
            ):
                start_task = asyncio.create_task(service.start())
                for _ in range(50):
                    await asyncio.sleep(0.1)
                    if mock_exchange_client.__aenter__.called:
                        break
                start_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await start_task
            mock_exchange_client.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    @patch("snapper.data.repository.get_repository")
    @patch("snapper.config.settings.get_settings")
    async def test_start_without_credentials_works(
        self,
        mock_get_settings: MagicMock,
        mock_get_repository: MagicMock,
    ) -> None:
        """Verify start works without API credentials.

        Given: Configuration without API credentials,
        When: Service starts,
        Then: Service starts successfully.
        """
        mock_settings = self._create_mock_settings(with_credentials=False)
        mock_get_settings.return_value = mock_settings
        mock_exchange_client = MagicMock()
        mock_exchange_client.__aenter__ = AsyncMock(return_value=mock_exchange_client)
        mock_exchange_client.__aexit__ = AsyncMock(return_value=None)
        service = KrakenOrderExecutor()
        mock_settings_service = MagicMock()
        mock_settings_with_db = self._create_mock_settings(with_credentials=False)
        with (
            patch("snapper.messaging.executors.base.zmq.asyncio.Context") as mock_context_class,
            patch.object(service, "_order_handler", new_callable=AsyncMock),
            patch.object(service, "_supervise_execution_stream", new_callable=AsyncMock),
            patch.object(service, "_supervise_loop", new_callable=AsyncMock),
            patch.object(service, "_heartbeat_loop", new_callable=AsyncMock),
            patch.object(service, "_create_exchange_client", return_value=mock_exchange_client),
            patch(
                "snapper.application.services.settings.get_settings_service",
                new=AsyncMock(return_value=mock_settings_service),
            ),
            patch(
                "snapper.config.settings.get_settings_with_service",
                return_value=mock_settings_with_db,
            ),
        ):
            mock_context = MagicMock()
            mock_socket = MagicMock()
            mock_context.socket.return_value = mock_socket
            mock_context_class.return_value = mock_context
            with patch(
                "snapper.application.services.settings.zmq.asyncio.Context",
                return_value=mock_context,
            ):
                start_task = asyncio.create_task(service.start())
                await asyncio.sleep(0.1)
                start_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await start_task

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_returns_order_id_not_fill(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify execute_live_order returns order ID.

        Given: Valid order request,
        When: Order is executed on exchange,
        Then: Order ID string returned and order added to pending.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_exchange_client = MagicMock()
        service_any = cast(Any, service)
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service,
            _durable_command(
                "test-order-123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="test-order-123",
            exchange="kraken",
            wallet_public_id=_INTENT_WALLET,
        )
        mock_order_result = type(
            "ExchangeOrderSnapshot",
            (),
            {"id": "KRAKEN-ORDER-ABC123", "db_order_id": None, "db_order_public_id": None},
        )()
        mock_exchange_client.create_order = AsyncMock(return_value=mock_order_result)
        service.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        result = await service._execute_live_order(order)
        assert isinstance(result, str)
        assert result == "KRAKEN-ORDER-ABC123"
        pending = service.pending_orders[order.client_order_id]
        assert pending.exchange_order_id == "KRAKEN-ORDER-ABC123"
        cast(
            MagicMock, service.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_limit_order(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify limit order execution returns order ID.

        Given: Valid limit order request,
        When: Order is executed,
        Then: Order ID returned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_exchange_client = MagicMock()
        service_any = cast(Any, service)
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service,
            _durable_command(
                "test-limit-123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "limit",
                    "quantity": 0.5,
                    "price": 44000.0,
                },
            ),
        )
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=0.5,
            price=44000.0,
            client_order_id="test-limit-123",
            exchange="kraken",
            wallet_public_id=_INTENT_WALLET,
        )
        mock_order_result = type(
            "ExchangeOrderSnapshot",
            (),
            {"id": "KRAKEN-LIMIT-XYZ", "db_order_id": None, "db_order_public_id": None},
        )()
        mock_exchange_client.create_order = AsyncMock(return_value=mock_order_result)
        service_any.pending_orders[order.client_order_id] = base_module.PendingOrderState(
            request=order
        )
        result = await service._execute_live_order(order)
        assert result == "KRAKEN-LIMIT-XYZ"
        cast(
            MagicMock, service.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_handles_error(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify live order execution propagates venue exceptions.

        Given: Exchange client that raises exception,
        When: Order is executed,
        Then: The exception propagates and no pending entry appears
            (classification happens in _process_order).
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        mock_exchange_client = MagicMock()
        service_any = cast(Any, service)
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service,
            _durable_command(
                "test-error-123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="test-error-123",
            exchange="kraken",
            wallet_public_id=_INTENT_WALLET,
        )
        mock_exchange_client.create_order = AsyncMock(side_effect=Exception("Insufficient balance"))
        with pytest.raises(Exception, match="Insufficient balance"):
            await service._execute_live_order(order)
        assert "test-error-123" not in service.pending_orders
        cast(
            MagicMock, service.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_creates_fill_from_websocket(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify websocket execution creates fill envelope.

        Given: Pending order with filled execution from websocket,
        When: Execution is processed,
        Then: Fill envelope created with correct details.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="test-order-123",
            exchange="kraken",
        )
        service.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        service.client_by_exchange = {"KRAKEN-ORDER-ABC123": order.client_order_id}
        execution = ExecutionUpdate(
            order_id="KRAKEN-ORDER-ABC123",
            exec_type="filled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.FILLED,
            timestamp=datetime.now(UTC),
            cum_qty=0.1,
            cum_cost=4512.35,
            average_price=45123.50,
            fee_usd_equiv=4.51,
        )
        with patch.object(service, "_publish_execution", new_callable=AsyncMock) as mock_publish:
            await service._process_execution(execution)
            mock_publish.assert_called_once()
            fill: ExecutionData = mock_publish.call_args[0][1]
            assert isinstance(fill, ExecutionData)
            assert fill.client_order_id == "test-order-123"
            assert fill.exchange_order_id == "KRAKEN-ORDER-ABC123"
            assert fill.instrument == "BTC-USD"
            assert fill.size == pytest.approx(0.1)
            assert fill.price == pytest.approx(45123.50)
            assert fill.last_size == pytest.approx(0.1)
            assert fill.last_price == pytest.approx(45123.50)
            assert fill.fee == pytest.approx(4.51)
            assert fill.fee_asset == "USD"
            assert fill.status == "filled"
            assert order.client_order_id not in service.pending_orders

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_partial_fill(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify partial fill execution creates partial status.

        Given: Pending order with partial fill execution and client_by_exchange mapping,
        When: Execution is processed,
        Then: Partial fill published and order remains pending.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=1.0,
            price=45000.0,
            client_order_id="test-partial-123",
            exchange="kraken",
        )
        service.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        service.client_by_exchange = {"KRAKEN-PARTIAL-XYZ": order.client_order_id}
        execution = ExecutionUpdate(
            order_id="KRAKEN-PARTIAL-XYZ",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.PARTIALLY_FILLED,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            cum_cost=22500.0,
            average_price=45000.0,
            fee_usd_equiv=22.50,
        )
        with patch.object(service, "_publish_execution", new_callable=AsyncMock) as mock_publish:
            await service._process_execution(execution)
            fill: ExecutionData = mock_publish.call_args[0][1]
            assert fill.size == pytest.approx(0.5)
            assert fill.last_size == pytest.approx(0.5)
            assert fill.last_price == pytest.approx(45000.0)
            assert fill.status == "partial"
            assert order.client_order_id in service.pending_orders
            assert service.pending_orders[order.client_order_id].last_seen_cum_qty == pytest.approx(
                0.5
            )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_cancelled_order_cleans_maps(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify cancelled order cleans maps but publishes no fill.

        Given: Pending order with cancellation execution,
        When: Execution is processed,
        Then: No fill is published but maps are cleaned.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=1.0,
            price=44000.0,
            client_order_id="test-cancel-123",
            exchange="kraken",
        )
        service.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        service.client_by_exchange = {"KRAKEN-CANCEL-ABC": order.client_order_id}
        execution = ExecutionUpdate(
            order_id="KRAKEN-CANCEL-ABC",
            exec_type="canceled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
            cum_qty=0.0,
            cum_cost=0.0,
            average_price=0.0,
        )
        with patch.object(service, "_publish_execution", new_callable=AsyncMock) as mock_publish:
            await service._process_execution(execution)
            with patch.object(base_module, "time", wraps=time_module) as clock:
                clock.monotonic.return_value = time_module.monotonic() + 61.0
                await service._reconcile_tracked_orders("kraken", {})
            mock_publish.assert_not_called()
            assert order.client_order_id not in service.pending_orders
            assert "KRAKEN-CANCEL-ABC" not in service.client_by_exchange

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_execution_unknown_order(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify unknown order execution is ignored.

        Given: Execution for order not in pending orders,
        When: Execution is processed,
        Then: No fill is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        execution = ExecutionUpdate(
            order_id="UNKNOWN-ORDER-123",
            exec_type="filled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.FILLED,
            timestamp=datetime.now(UTC),
            cum_qty=0.1,
            cum_cost=4500.0,
            average_price=45000.0,
        )
        with patch.object(service, "_publish_execution", new_callable=AsyncMock) as mock_publish:
            await service._process_execution(execution)
            mock_publish.assert_not_called()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_live_mode_waits_for_websocket(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify live mode order waits for websocket execution.

        Given: Live order request,
        When: Order is processed,
        Then: Only submitted status published, no fill.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service.running = True
        _enable_live_trading(service)
        service.publisher = AsyncMock()
        _given_durable_intent(
            service,
            _durable_command(
                "test-live-123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="test-live-123",
            exchange="kraken",
            wallet_public_id=_INTENT_WALLET,
        )
        with (
            patch.object(
                service,
                "_execute_live_order",
                new_callable=AsyncMock,
                return_value="KRAKEN-ORDER-XYZ",
            ) as mock_execute_live,
            patch.object(
                service, "_publish_order_status", new_callable=AsyncMock
            ) as mock_publish_status,
            patch.object(
                service, "_publish_execution", new_callable=AsyncMock
            ) as mock_publish_execution,
        ):
            await service._process_order(order)
            mock_execute_live.assert_called_once_with(order)
            assert mock_publish_status.call_args_list[0] == call(order, "submitted")
            mock_publish_execution.assert_not_called()
        cast(
            MagicMock, service.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_live_mode_rejected(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify live mode order rejection publishes rejected fill.

        Given: Live order that fails execution,
        When: Order is processed,
        Then: Rejected fill published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service.running = True
        _enable_live_trading(service)
        service.publisher = AsyncMock()
        _given_durable_intent(
            service,
            _durable_command(
                "test-rejected-123",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "market",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test_strategy",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="market",
            quantity=0.1,
            client_order_id="test-rejected-123",
            exchange="kraken",
            wallet_public_id=_INTENT_WALLET,
        )
        with (
            patch.object(
                service,
                "_execute_live_order",
                new_callable=AsyncMock,
                side_effect=RuntimeError("definitive pre-send refusal"),
            ),
            patch.object(
                service, "_publish_order_status", new_callable=AsyncMock
            ) as mock_publish_status,
            patch.object(
                service, "_publish_execution", new_callable=AsyncMock
            ) as mock_publish_execution,
        ):
            await service._process_order(order)
            mock_publish_execution.assert_not_called()
            assert mock_publish_status.call_args_list[1] == call(order, "rejected", reason=None)
        cast(
            MagicMock, service.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execution_handler_handles_unsupported_client(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify NotImplementedError reaches the caller of the handler.

        Given: Client that raises NotImplementedError,
        When: Execution handler runs,
        Then: The error propagates — the supervisor turns it into a
            permanent exit for venues that cannot stream executions.
        """
        mock_settings = self._create_mock_settings(with_credentials=False)
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_exchange_client = MagicMock()
        service_any.exchange_client = mock_exchange_client

        async def mock_subscribe_executions() -> AsyncIterator[Any]:
            for _ in []:
                yield
            raise NotImplementedError("Client does not support execution streaming")

        mock_exchange_client.subscribe_executions = mock_subscribe_executions
        with pytest.raises(NotImplementedError):
            await service_any._execution_handler()


class TestCancelReplaceHandlers:
    """Tests for cancel and replace command handlers."""

    def _create_mock_settings(self) -> MagicMock:
        """Create mock settings for tests."""
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        return mock_settings

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_cancel_command_processes_valid_cancel(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify cancel command handler processes valid cancel requests.

        Given: A valid OrderCancelData for correct exchange,
        When: Cancel command handler processes it,
        Then: _process_cancel is called with the envelope.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_cancel = AsyncMock()
        payload = (
            '{"type":"order_cancel","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"kraken","instrument":"BTC-USD",'
            '"exchange_order_id":"KRAKEN-123","client_order_id":"client_456"}'
        )
        await service_any._handle_cancel_command(payload, "kraken", "BTC-USD")
        service_any._process_cancel.assert_awaited_once()
        cancel_msg = service_any._process_cancel.call_args[0][0]
        assert cancel_msg.exchange == "kraken"
        assert cancel_msg.exchange_order_id == "KRAKEN-123"

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_cancel_command_rejects_wrong_exchange(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify cancel command handler rejects wrong exchange.

        Given: An OrderCancelData for different exchange,
        When: Cancel command handler processes it,
        Then: _process_cancel is not called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_cancel = AsyncMock()
        payload = (
            '{"type":"order_cancel","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"paper","instrument":"BTC-USD",'
            '"exchange_order_id":"PAPER-123","client_order_id":"client_456"}'
        )
        await service_any._handle_cancel_command(payload, "kraken", "BTC-USD")
        service_any._process_cancel.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.messaging.executors.base.parse_message")
    @patch("snapper.config.settings.get_settings")
    async def test_handle_cancel_command_rejects_wrong_message_type(
        self,
        mock_get_settings: MagicMock,
        mock_parse_message: MagicMock,
    ) -> None:
        """Verify cancel command handler rejects wrong message type.

        Given: A non-cancel message on cancel topic,
        When: Cancel command handler processes it,
        Then: _process_cancel is not called and warning is logged.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_cancel = AsyncMock()
        mock_msg = MagicMock()
        mock_msg.type = "heartbeat"
        mock_parse_message.return_value = mock_msg
        await service_any._handle_cancel_command("{}", "kraken", "BTC-USD")
        service_any._process_cancel.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_replace_command_processes_valid_replace(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify replace command handler processes valid replace requests.

        Given: A valid OrderReplaceData for correct exchange,
        When: Replace command handler processes it,
        Then: _process_replace is called with the envelope.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_replace = AsyncMock()
        payload = (
            '{"type":"order_replace","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"kraken","instrument":"BTC-USD",'
            '"exchange_order_id":"KRAKEN-123","client_order_id":"client_456",'
            '"new_quantity":0.5,"new_price":48000.0}'
        )
        await service_any._handle_replace_command(payload, "kraken", "BTC-USD")
        service_any._process_replace.assert_awaited_once()
        replace_msg = service_any._process_replace.call_args[0][0]
        assert replace_msg.new_quantity == pytest.approx(0.5)
        assert replace_msg.new_price == pytest.approx(48000.0)

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_replace_command_rejects_wrong_exchange(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify replace command handler rejects wrong exchange.

        Given: An OrderReplaceData for different exchange,
        When: Replace command handler processes it,
        Then: _process_replace is not called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_replace = AsyncMock()
        payload = (
            '{"type":"order_replace","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"walutomat","instrument":"EUR-PLN",'
            '"exchange_order_id":"WALUTOMAT-123","client_order_id":"client_456","new_price":200000.0}'
        )
        await service_any._handle_replace_command(payload, "kraken", "EUR-PLN")
        service_any._process_replace.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.messaging.executors.base.parse_message")
    @patch("snapper.config.settings.get_settings")
    async def test_handle_replace_command_rejects_wrong_message_type(
        self,
        mock_get_settings: MagicMock,
        mock_parse_message: MagicMock,
    ) -> None:
        """Verify replace command handler rejects wrong message type.

        Given: A non-replace message on replace topic,
        When: Replace command handler processes it,
        Then: _process_replace is not called and warning is logged.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_replace = AsyncMock()
        mock_msg = MagicMock()
        mock_msg.type = "heartbeat"
        mock_parse_message.return_value = mock_msg
        await service_any._handle_replace_command("{}", "kraken", "BTC-USD")
        service_any._process_replace.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.messaging.executors.base.parse_message")
    @patch("snapper.config.settings.get_settings")
    async def test_handle_submit_command_handles_invalid_payload(
        self,
        mock_get_settings: MagicMock,
        mock_parse_message: MagicMock,
    ) -> None:
        """Verify submit command handler handles invalid payload gracefully.

        Given: An invalid payload that causes MessageParseError,
        When: Submit command handler processes it,
        Then: Warning is logged and no processing occurs.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_order = AsyncMock()
        mock_parse_message.side_effect = MessageParseError("Invalid JSON")
        await service_any._handle_submit_command("invalid-json", "kraken", "BTC-USD")
        service_any._process_order.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.messaging.executors.base.parse_message")
    @patch("snapper.config.settings.get_settings")
    async def test_handle_cancel_command_handles_invalid_payload(
        self,
        mock_get_settings: MagicMock,
        mock_parse_message: MagicMock,
    ) -> None:
        """Verify cancel command handler handles invalid payload gracefully.

        Given: An invalid payload that causes MessageParseError,
        When: Cancel command handler processes it,
        Then: Warning is logged and no processing occurs.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_cancel = AsyncMock()
        mock_parse_message.side_effect = MessageParseError("Invalid JSON")
        await service_any._handle_cancel_command("invalid-json", "kraken", "BTC-USD")
        service_any._process_cancel.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.messaging.executors.base.parse_message")
    @patch("snapper.config.settings.get_settings")
    async def test_handle_replace_command_handles_invalid_payload(
        self,
        mock_get_settings: MagicMock,
        mock_parse_message: MagicMock,
    ) -> None:
        """Verify replace command handler handles invalid payload gracefully.

        Given: An invalid payload that causes MessageParseError,
        When: Replace command handler processes it,
        Then: Warning is logged and no processing occurs.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_replace = AsyncMock()
        mock_parse_message.side_effect = MessageParseError("Invalid JSON")
        await service_any._handle_replace_command("invalid-json", "kraken", "BTC-USD")
        service_any._process_replace.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_submit_command_rejects_wrong_instrument(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify submit command handler rejects instrument mismatch.

        Given: An OrderRequestData with different instrument than topic,
        When: Submit command handler processes it,
        Then: _process_order is not called due to invariant violation.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_order = AsyncMock()
        payload = (
            '{"type":"order_request","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"strategy_id":"test","exchange":"kraken",'
            '"instrument":"ETH-USD","mode":"paper","side":"buy","order_type":"market",'
            '"quantity":1.0,"client_order_id":"test-123"}'
        )
        await service_any._handle_submit_command(payload, "kraken", "BTC-USD")
        service_any._process_order.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_cancel_command_rejects_wrong_instrument(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify cancel command handler rejects instrument mismatch.

        Given: An OrderCancelData with different instrument than topic,
        When: Cancel command handler processes it,
        Then: _process_cancel is not called due to invariant violation.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_cancel = AsyncMock()
        payload = (
            '{"type":"order_cancel","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"kraken","instrument":"ETH-USD",'
            '"exchange_order_id":"KRAKEN-123","client_order_id":"client_456"}'
        )
        await service_any._handle_cancel_command(payload, "kraken", "BTC-USD")
        service_any._process_cancel.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_handle_replace_command_rejects_wrong_instrument(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify replace command handler rejects instrument mismatch.

        Given: An OrderReplaceData with different instrument than topic,
        When: Replace command handler processes it,
        Then: _process_replace is not called due to invariant violation.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._process_replace = AsyncMock()
        payload = (
            '{"type":"order_replace","session_id":"","sequence_id":0,'
            '"public_id":"test-pid","timestamp":"2024-01-01T00:00:00Z",'
            '"exchange":"kraken","instrument":"ETH-USD",'
            '"exchange_order_id":"KRAKEN-123","client_order_id":"client_456","new_price":48000.0}'
        )
        await service_any._handle_replace_command(payload, "kraken", "BTC-USD")
        service_any._process_replace.assert_not_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_cancel_success(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _process_cancel handles successful cancellation.

        Given: A cancel request for existing order,
        When: Exchange client cancels successfully,
        Then: Cancelled event is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._publish_cancel_event = AsyncMock()
        mock_client = AsyncMock()
        mock_result = MagicMock()
        mock_result.status = ExchangeOrderStatusEnum.CANCELED
        mock_result.filled = 0.0
        mock_result.amount = 0.0
        mock_client.cancel_order = AsyncMock(return_value=mock_result)
        service_any.exchange_client = mock_client
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._process_cancel(cancel_envelope)
        service_any._publish_cancel_event.assert_awaited_with(
            cancel_envelope, "cancelled", cumulative_filled_quantity=None, holder=None
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_cancel_success_cleans_maps(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _process_cancel cleans up maps on successful cancellation.

        Given: A cancel request for order in pending_orders with client_by_exchange mapping,
        When: Exchange client cancels successfully,
        Then: Both maps are cleaned up.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._publish_cancel_event = AsyncMock()
        order = OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            strategy_id="test",
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            side="buy",
            order_type="limit",
            quantity=1.0,
            price=50000.0,
            client_order_id="client_456",
        )
        service_any.pending_orders = {
            order.client_order_id: base_module.PendingOrderState(request=order)
        }
        service_any.client_by_exchange = {"KRAKEN-123": order.client_order_id}
        mock_client = AsyncMock()
        mock_result = MagicMock()
        mock_result.status = ExchangeOrderStatusEnum.CANCELED
        mock_result.filled = 0.0
        mock_result.amount = 1.0
        mock_result.remaining = 1.0
        mock_client.cancel_order = AsyncMock(return_value=mock_result)
        service_any.exchange_client = mock_client
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._process_cancel(cancel_envelope)
        assert order.client_order_id not in service_any.pending_orders
        assert "KRAKEN-123" not in service_any.client_by_exchange
        service_any._publish_cancel_event.assert_awaited_with(
            cancel_envelope, "cancelled", cumulative_filled_quantity=None, holder=ANY
        )

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_cancel_failure(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _process_cancel handles failed cancellation.

        Given: A cancel request,
        When: Exchange client fails to cancel,
        Then: Rejected event is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._publish_cancel_event = AsyncMock()
        mock_client = AsyncMock()
        mock_result = MagicMock()
        mock_result.status = ExchangeOrderStatusEnum.OPEN
        mock_client.cancel_order = AsyncMock(return_value=mock_result)
        service_any.exchange_client = mock_client
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._process_cancel(cancel_envelope)
        service_any._publish_cancel_event.assert_awaited_with(cancel_envelope, "rejected")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_cancel_exception(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _process_cancel handles exceptions.

        Given: A cancel request,
        When: Exchange client raises exception,
        Then: Rejected event is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._publish_cancel_event = AsyncMock()
        mock_client = AsyncMock()
        mock_client.cancel_order = AsyncMock(side_effect=Exception("Network error"))
        service_any.exchange_client = mock_client
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._process_cancel(cancel_envelope)
        service_any._publish_cancel_event.assert_awaited_with(cancel_envelope, "rejected")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["cancelled", "open", "unavailable"])
    async def test_ambiguous_cancel_uses_readback(
        self, monkeypatch: pytest.MonkeyPatch, status: str
    ) -> None:
        """Resolve a cancel only from venue read-back evidence.

        Given: A cancellation with an ambiguous outcome.
        When: Read-back confirms cancellation, reports open, or fails.
        Then: The executor emits confirmed cancellation or keeps the outcome unknown.
        """
        service = DummyExecutor(MagicMock())
        read_status = (
            ExchangeOrderStatusEnum.CANCELED
            if status == "cancelled"
            else ExchangeOrderStatusEnum.OPEN
        )
        read_back = AsyncMock(
            return_value=SimpleNamespace(status=read_status, amount=0.0, filled=0.0)
        )
        if status == "unavailable":
            read_back.side_effect = ConnectionError("read-back offline")
        mutation = AsyncMock(side_effect=AmbiguousOrderCancelError("redirect"))
        service.exchange_client = MagicMock(cancel_order=mutation, get_order=read_back)
        publish = AsyncMock()
        finalize = AsyncMock()
        monkeypatch.setattr(service, "_publish_cancel_event", publish)
        monkeypatch.setattr(service, "_finalize_successful_cancel", finalize)
        cancel = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="cancel-id",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="EUR-PLN",
            exchange_order_id="order-1",
            client_order_id="client-1",
        )
        await service._process_cancel(cancel)
        mutation.assert_awaited_once_with("order-1", "EUR-PLN")
        read_back.assert_awaited_once_with("order-1", "EUR-PLN")
        expected = OrderEventEnum.CANCELLED if status == "cancelled" else OrderEventEnum.UNKNOWN
        if status == "cancelled":
            publish.assert_awaited_once_with(
                cancel, expected, cumulative_filled_quantity=None, holder=None
            )
        elif status == "open":
            publish.assert_awaited_once_with(
                cancel, expected, reason="redirect; read-back status: open"
            )
        else:
            publish.assert_awaited_once_with(
                cancel, expected, reason="redirect; read-back failed: read-back offline"
            )
        assert finalize.await_count == int(status == "cancelled")

    @pytest.mark.asyncio
    async def test_ambiguous_cancel_empty_error_message_uses_default_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An empty AmbiguousOrderCancelError message still produces a descriptive reason."""
        service = DummyExecutor(MagicMock())
        read_back = AsyncMock(return_value=SimpleNamespace(status=ExchangeOrderStatusEnum.OPEN))
        mutation = AsyncMock(side_effect=AmbiguousOrderCancelError(""))
        service.exchange_client = MagicMock(cancel_order=mutation, get_order=read_back)
        publish = AsyncMock()
        monkeypatch.setattr(service, "_publish_cancel_event", publish)
        cancel = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="cancel-empty-err",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="EUR-PLN",
            exchange_order_id="order-empty",
            client_order_id="client-empty",
        )
        await service._process_cancel(cancel)
        publish.assert_awaited_once_with(
            cancel,
            OrderEventEnum.UNKNOWN,
            reason="ambiguous cancel outcome; read-back status: open",
        )

    @pytest.mark.asyncio
    async def test_ambiguous_cancel_published_event_triggers_order_unknown_alert(self) -> None:
        """End-to-end: executor cancel UNKNOWN emits OrderEventData that fires order_unknown."""
        service = DummyExecutor(MagicMock())
        service.running = True
        mock_publisher = AsyncMock()
        service.msg_publisher = mock_publisher
        service.exchange_client = MagicMock(
            cancel_order=AsyncMock(side_effect=AmbiguousOrderCancelError("302 redirect")),
            get_order=AsyncMock(side_effect=ConnectionError("read-back offline")),
        )
        cancel = OrderCancelData(
            session_id="s1",
            sequence_id=1,
            public_id="cancel-e2e",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="EUR-PLN",
            exchange_order_id="ex-e2e-1",
            client_order_id="coid-e2e-1",
            wallet_public_id="wallet-e2e",
            operator_public_id="op-e2e",
            user_public_id="user-e2e",
        )

        await service._process_cancel(cancel)

        mock_publisher.send.assert_awaited_once()
        topic, event_data = mock_publisher.send.call_args.args
        assert topic == "orders.events.paper.EUR-PLN.unknown"
        assert isinstance(event_data, OrderEventData)
        assert event_data.event == OrderEventEnum.UNKNOWN
        assert event_data.reason == "302 redirect; read-back failed: read-back offline"
        assert event_data.wallet_public_id == "wallet-e2e"
        assert event_data.operator_public_id == "op-e2e"
        assert event_data.user_public_id == "user-e2e"

        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        rows = await OrderUnknownRule().evaluate(
            topic,
            event_data.to_json().encode("utf-8"),
            repo,
            datetime.now(UTC),
        )
        assert len(rows) == 1
        assert rows[0]["alert_type"] == "order_unknown"
        assert rows[0]["user_public_id"] == "user-e2e"
        assert rows[0]["operator_public_id"] == "op-e2e"
        assert rows[0]["wallet_public_id"] == "wallet-e2e"
        assert "302 redirect; read-back failed: read-back offline" in rows[0]["body"]

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_replace_publishes_rejected(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _process_replace publishes rejected event.

        Given: A replace request,
        When: Replace is not implemented,
        Then: Rejected event is published.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any._publish_replace_event = AsyncMock()
        replace_envelope = OrderReplaceData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
            new_price=49000.0,
        )
        await service_any._process_replace(replace_envelope)
        service_any._publish_replace_event.assert_awaited_with(replace_envelope, "rejected")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_cancel_event_success(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_cancel_event publishes to correct topic.

        Given: A cancel envelope and status,
        When: Publishing cancel event,
        Then: Message is published to orders.events.*.*.{status}.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_publisher = AsyncMock()
        service_any.msg_publisher = mock_publisher
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._publish_cancel_event(cancel_envelope, "cancelled")
        mock_publisher.send.assert_awaited_once()
        published_data = mock_publisher.send.call_args[0][1]
        assert published_data.event == "cancelled"
        assert published_data.instrument == "BTC-USD"
        assert published_data.exchange == "kraken"
        assert published_data.reason is None
        assert published_data.wallet_public_id == ""
        assert published_data.operator_public_id is None
        assert published_data.user_public_id is None

    @pytest.mark.asyncio
    async def test_publish_cancel_event_attribution_fallbacks(self) -> None:
        """Verify cancel attribution prefers command scope and falls back to pending order."""
        service = DummyExecutor(MagicMock())
        service.running = True
        mock_publisher = AsyncMock()
        service.msg_publisher = mock_publisher
        pending_request = OrderRequestData(
            session_id="s1",
            sequence_id=1,
            public_id="req-1",
            timestamp=datetime.now(UTC),
            strategy_id="strat-1",
            client_order_id="coid-tracked",
            instrument="BTC-USD",
            exchange="paper",
            mode="paper",
            side="buy",
            order_type="limit",
            quantity=1.0,
            price=100.0,
            wallet_public_id="wallet-pending",
            operator_public_id="op-pending",
            user_public_id="user-pending",
        )
        service.pending_orders["coid-tracked"] = base_module.PendingOrderState(
            request=pending_request
        )
        service.client_by_exchange["ex-mapped"] = "coid-tracked"
        service.client_by_exchange["ex-dangling"] = "coid-missing"

        personal_cancel = OrderCancelData(
            session_id="s1",
            sequence_id=2,
            public_id="c-personal",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="BTC-USD",
            exchange_order_id="ex-mapped",
            client_order_id="coid-tracked",
            wallet_public_id="",
            operator_public_id=None,
            user_public_id="user-personal",
        )
        await service._publish_cancel_event(
            personal_cancel, OrderEventEnum.UNKNOWN, reason="ambiguous"
        )
        personal_event = mock_publisher.send.call_args.args[1]
        assert personal_event.wallet_public_id == "wallet-pending"
        assert personal_event.operator_public_id is None
        assert personal_event.user_public_id == "user-personal"
        assert personal_event.reason == "ambiguous"

        unscoped_via_exchange = OrderCancelData(
            session_id="s1",
            sequence_id=3,
            public_id="c-ex",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="BTC-USD",
            exchange_order_id="ex-mapped",
            client_order_id="coid-different",
        )
        await service._publish_cancel_event(unscoped_via_exchange, OrderEventEnum.UNKNOWN)
        inherited_event = mock_publisher.send.call_args.args[1]
        assert inherited_event.wallet_public_id == "wallet-pending"
        assert inherited_event.operator_public_id == "op-pending"
        assert inherited_event.user_public_id == "user-pending"

        dangling_cancel = OrderCancelData(
            session_id="s1",
            sequence_id=4,
            public_id="c-dangling",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="BTC-USD",
            exchange_order_id="ex-dangling",
            client_order_id="coid-missing",
        )
        await service._publish_cancel_event(dangling_cancel, OrderEventEnum.UNKNOWN)
        dangling_event = mock_publisher.send.call_args.args[1]
        assert dangling_event.wallet_public_id == ""
        assert dangling_event.operator_public_id is None
        assert dangling_event.user_public_id is None

        operator_only_cancel = OrderCancelData(
            session_id="s1",
            sequence_id=5,
            public_id="c-op",
            timestamp=datetime.now(UTC),
            exchange="paper",
            instrument="BTC-USD",
            exchange_order_id="ex-mapped",
            client_order_id="coid-tracked",
            wallet_public_id="wallet-op",
            operator_public_id="op-explicit",
            user_public_id=None,
        )
        await service._publish_cancel_event(operator_only_cancel, OrderEventEnum.UNKNOWN)
        op_event = mock_publisher.send.call_args.args[1]
        assert op_event.wallet_public_id == "wallet-op"
        assert op_event.operator_public_id == "op-explicit"
        assert op_event.user_public_id is None

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_cancel_event_no_publisher(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_cancel_event handles missing publisher.

        Given: No publisher available,
        When: Publishing cancel event,
        Then: Returns without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = None
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._publish_cancel_event(cancel_envelope, "cancelled")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_cancel_event_handles_exception(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_cancel_event handles publish exception.

        Given: Publisher that raises exception,
        When: Publishing cancel event,
        Then: Error is logged without crash.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_publisher = AsyncMock()
        mock_publisher.send = AsyncMock(side_effect=Exception("Network error"))
        service_any.msg_publisher = mock_publisher
        cancel_envelope = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._publish_cancel_event(cancel_envelope, "cancelled")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_replace_event_success(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_replace_event publishes to correct topic.

        Given: A replace envelope and status,
        When: Publishing replace event,
        Then: Message is published to orders.events.*.*.{status}.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_publisher = AsyncMock()
        service_any.msg_publisher = mock_publisher
        replace_envelope = OrderReplaceData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
            new_quantity=0.5,
            new_price=48000.0,
        )
        await service_any._publish_replace_event(replace_envelope, "rejected")
        mock_publisher.send.assert_awaited_once()
        published_data = mock_publisher.send.call_args[0][1]
        assert published_data.event == "rejected"
        assert published_data.instrument == "BTC-USD"
        assert published_data.exchange == "kraken"

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_replace_event_no_publisher(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_replace_event handles missing publisher.

        Given: No publisher available,
        When: Publishing replace event,
        Then: Returns without error.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any.msg_publisher = None
        replace_envelope = OrderReplaceData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._publish_replace_event(replace_envelope, "rejected")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_replace_event_handles_exception(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _publish_replace_event handles publish exception.

        Given: Publisher that raises exception,
        When: Publishing replace event,
        Then: Error is logged without crash.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        mock_publisher = AsyncMock()
        mock_publisher.send = AsyncMock(side_effect=Exception("Network error"))
        service_any.msg_publisher = mock_publisher
        replace_envelope = OrderReplaceData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="KRAKEN-123",
            client_order_id="client_456",
        )
        await service_any._publish_replace_event(replace_envelope, "rejected")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_dispatches_cancel_command(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler dispatches cancel commands.

        Given: A message on orders.commands.*.*.cancel topic,
        When: Order handler processes it,
        Then: _handle_cancel_command is called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any._handle_cancel_command = AsyncMock()
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "orders.commands.kraken.BTC-USD.cancel",
                    (
                        b'{"type":"order_cancel","exchange":"kraken","instrument":"BTC-USD",'
                        b'"exchange_order_id":"K123","client_order_id":"c456"}'
                    ),
                )
            service_any.running = False
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        service_any._handle_cancel_command.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_dispatches_replace_command(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler dispatches replace commands.

        Given: A message on orders.commands.*.*.replace topic,
        When: Order handler processes it,
        Then: _handle_replace_command is called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any._handle_replace_command = AsyncMock()
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return (
                    "orders.commands.kraken.BTC-USD.replace",
                    (
                        b'{"type":"order_replace","exchange":"kraken","instrument":"BTC-USD",'
                        b'"exchange_order_id":"K123","client_order_id":"c456","new_price":50000.0}'
                    ),
                )
            service_any.running = False
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        service_any._handle_replace_command.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_order_handler_ignores_unknown_command(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify order handler ignores unknown commands.

        Given: A message on orders.commands.*.*.unknown topic,
        When: Order handler processes it,
        Then: No handler is called.
        """
        mock_settings = self._create_mock_settings()
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        service_any._handle_submit_command = AsyncMock()
        service_any._handle_cancel_command = AsyncMock()
        service_any._handle_replace_command = AsyncMock()
        mock_subscriber = AsyncMock()
        recv_count = 0

        async def mock_recv() -> tuple[str, bytes]:
            nonlocal recv_count
            recv_count += 1
            if recv_count == 1:
                return ("orders.commands.kraken.BTC-USD.unknown", b"{}")
            service_any.running = False
            return ("", b"")

        mock_subscriber.recv_multipart = mock_recv

        mock_subscriber.has_pending = MagicMock(return_value=False)
        service_any.subscriber = mock_subscriber
        await service_any._order_handler()
        service_any._handle_submit_command.assert_not_awaited()
        service_any._handle_cancel_command.assert_not_awaited()
        service_any._handle_replace_command.assert_not_awaited()


class TestDeltaFillSemantics:
    """Tests for delta fill fields and order status cleanup."""

    @pytest.mark.asyncio
    async def test_build_execution_data_uses_last_qty_when_available(self) -> None:
        """Verify executor propagates exchange-provided last_qty/last_price.

        Given: ExecutionUpdate with last_qty and last_price from exchange,
        When: _build_execution_data is called,
        Then: last_size and last_price use exchange values directly.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="delta-1")
        execution = ExecutionUpdate(
            order_id="ex-1",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            average_price=50100.0,
            last_qty=0.5,
            last_price=50100.0,
        )
        _topic, fill = ex._build_execution_data(execution, "ex-1", order, "kraken")
        assert fill.size == pytest.approx(0.5)
        assert fill.price == pytest.approx(50100.0)
        assert fill.last_size == pytest.approx(0.5)
        assert fill.last_price == pytest.approx(50100.0)

    @pytest.mark.asyncio
    async def test_build_execution_data_fallback_delta_from_cumulative(self) -> None:
        """Verify executor computes delta from cumulative when last_qty missing.

        Given: ExecutionUpdate without last_qty/last_price,
        When: _build_execution_data is called with prior cumulative state,
        Then: last_size is computed as cum_qty minus last_seen_cum_qty,
            and the seen cumulative is NOT advanced — that registration
            belongs to the post-publish step in _process_execution so a
            failed publish never poisons the dedupe gate.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="delta-2")
        ex.pending_orders["delta-2"] = base_module.PendingOrderState(
            request=order, last_seen_cum_qty=0.3
        )
        execution = ExecutionUpdate(
            order_id="ex-2",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            average_price=50050.0,
        )
        _topic, fill = ex._build_execution_data(execution, "ex-2", order, "kraken")
        assert fill.size == pytest.approx(0.5)
        assert fill.last_size == pytest.approx(0.2)
        assert fill.last_price == pytest.approx(50050.0)
        assert ex.pending_orders["delta-2"].last_seen_cum_qty == pytest.approx(0.3)

    @pytest.mark.asyncio
    async def test_build_execution_data_two_partials_then_filled(self) -> None:
        """Verify correct delta across a sequence of partial fills.

        Given: Three execution events for the same order (partial, partial, filled),
        When: _build_execution_data is called for each,
        Then: Each event carries the correct incremental delta.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="delta-seq")

        partial_1 = ExecutionUpdate(
            order_id="ex-seq",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.3,
            average_price=50000.0,
            last_qty=0.3,
            last_price=50000.0,
        )
        _topic, fill_1 = ex._build_execution_data(partial_1, "ex-seq", order, "kraken")
        assert fill_1.last_size == pytest.approx(0.3)
        assert fill_1.last_price == pytest.approx(50000.0)
        assert fill_1.status == "partial"

        partial_2 = ExecutionUpdate(
            order_id="ex-seq",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            average_price=50050.0,
            last_qty=0.2,
            last_price=50100.0,
        )
        _topic, fill_2 = ex._build_execution_data(partial_2, "ex-seq", order, "kraken")
        assert fill_2.size == pytest.approx(0.5)
        assert fill_2.last_size == pytest.approx(0.2)
        assert fill_2.last_price == pytest.approx(50100.0)
        assert fill_2.status == "partial"

        final = ExecutionUpdate(
            order_id="ex-seq",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=datetime.now(UTC),
            cum_qty=0.8,
            average_price=50075.0,
            last_qty=0.3,
            last_price=50150.0,
        )
        _topic, fill_3 = ex._build_execution_data(final, "ex-seq", order, "kraken")
        assert fill_3.size == pytest.approx(0.8)
        assert fill_3.last_size == pytest.approx(0.3)
        assert fill_3.last_price == pytest.approx(50150.0)
        assert fill_3.status == "filled"

    @pytest.mark.asyncio
    async def test_last_seen_cum_qty_cleaned_on_filled(self) -> None:
        """Verify last_seen_cum_qty is removed after final fill.

        Given: Pending order with cumulative tracking state,
        When: Final fill is processed via _process_execution,
        Then: last_seen_cum_qty entry is cleaned up.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="cleanup-1")
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex-cleanup"] = order.client_order_id
        ex.pending_orders[order.client_order_id].last_seen_cum_qty = 0.3
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-cleanup",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=datetime.now(UTC),
            cum_qty=1.0,
            average_price=50000.0,
            last_qty=0.7,
            last_price=50100.0,
        )
        await ex._process_execution(execution)
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_last_seen_cum_qty_cleaned_on_canceled(self) -> None:
        """Verify last_seen_cum_qty is removed on order cancellation.

        Given: Pending order with cumulative tracking state,
        When: Cancellation event is processed,
        Then: last_seen_cum_qty entry is cleaned up.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="cancel-1")
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex-cancel"] = order.client_order_id
        ex.pending_orders[order.client_order_id].last_seen_cum_qty = 0.2
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-cancel",
            exec_type="canceled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
        )
        await ex._process_execution(execution)
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_last_seen_cum_qty_cleaned_on_expired(self) -> None:
        """Verify last_seen_cum_qty is removed on order expiration.

        Given: Pending order with cumulative tracking state,
        When: Expiration event is processed,
        Then: last_seen_cum_qty entry is cleaned up.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="expire-1")
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex-expire"] = order.client_order_id
        ex.pending_orders[order.client_order_id].last_seen_cum_qty = 0.1
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-expire",
            exec_type="expired",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.EXPIRED,
            timestamp=datetime.now(UTC),
        )
        await ex._process_execution(execution)
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_publish_order_status_filled_size_zero_for_submitted(self) -> None:
        """Verify submitted order status publishes filled_size=0.0.

        Given: Running executor with publisher,
        When: Order status is published as 'submitted',
        Then: filled_size is 0.0, not order.quantity.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(quantity=1.0)
        await ex._publish_order_status(order, "submitted")
        ex.msg_publisher.send.assert_awaited_once()
        published = ex.msg_publisher.send.call_args[0][1]
        assert published.filled_size == 0.0
        assert published.size == 1.0

    @pytest.mark.asyncio
    async def test_publish_order_status_filled_size_zero_for_accepted(self) -> None:
        """Verify accepted order status publishes filled_size=0.0.

        Given: Running executor with publisher,
        When: Order status is published as 'accepted',
        Then: filled_size is 0.0, not order.quantity.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(quantity=2.0)
        await ex._publish_order_status(order, "accepted", exchange_order_id="ex-abc")
        ex.msg_publisher.send.assert_awaited_once()
        published = ex.msg_publisher.send.call_args[0][1]
        assert published.filled_size == 0.0
        assert published.size == 2.0

    @pytest.mark.asyncio
    async def test_publish_order_status_filled_size_zero_for_rejected(self) -> None:
        """Verify rejected order status publishes filled_size=0.0.

        Given: Running executor with publisher,
        When: Order status is published as 'rejected',
        Then: filled_size is 0.0.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(quantity=1.5)
        await ex._publish_order_status(order, "rejected")
        ex.msg_publisher.send.assert_awaited_once()
        published = ex.msg_publisher.send.call_args[0][1]
        assert published.filled_size == 0.0

    @pytest.mark.asyncio
    async def test_publish_order_status_propagates_leverage_and_reduce_only(self) -> None:
        """Verify leverage and reduce_only are copied from request to OrderData event.

        Given: Running executor with publisher and an order request that
            carries leverage=3 and reduce_only=True,
        When: _publish_order_status is called,
        Then: The published OrderData event preserves both fields so the
            frontend / DB can render shorts and reduce-only intent correctly.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(quantity=1.0, leverage=3, reduce_only=True)
        await ex._publish_order_status(order, "submitted")
        ex.msg_publisher.send.assert_awaited_once()
        published = ex.msg_publisher.send.call_args[0][1]
        assert published.leverage == 3
        assert published.reduce_only is True

    @pytest.mark.asyncio
    async def test_publish_order_status_defaults_leverage_and_reduce_only(self) -> None:
        """Verify leverage/reduce_only default to None/False on the event.

        Given: An order request with no leverage and reduce_only=False,
        When: _publish_order_status is called,
        Then: The published OrderData event mirrors the defaults — leverage
            is None and reduce_only is False — so spot orders are not falsely
            tagged as margin or reduce-only.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(quantity=1.0)
        await ex._publish_order_status(order, "submitted")
        ex.msg_publisher.send.assert_awaited_once()
        published = ex.msg_publisher.send.call_args[0][1]
        assert published.leverage is None
        assert published.reduce_only is False


class TestExecutorBasePersistence:
    """Tests for DB persistence in executor base."""

    @pytest.mark.asyncio
    async def test_process_execution_logs_to_db_on_fill(self) -> None:
        """Verify _process_execution calls DB logging for fill with DB IDs.

        Given: Pending order with db_order_id and order_public_id set,
        When: Filled execution is processed,
        Then: _log_execution_to_db and _log_order_update_to_db are called.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="db-fill-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=42, order_public_id="pub-42"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-db"] = order.client_order_id
        mock_client = AsyncMock()
        ex.exchange_client = mock_client
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-db",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=datetime.now(UTC),
            cum_qty=1.0,
            average_price=50000.0,
            last_qty=1.0,
            last_price=50000.0,
            fee_usd_equiv=0.5,
        )
        await ex._process_execution(execution)
        mock_client._log_execution_to_db.assert_awaited_once()
        mock_client._log_order_update_to_db.assert_awaited_once()
        call_args = mock_client._log_order_update_to_db.call_args
        assert call_args.kwargs["db_order_id"] == 42
        assert call_args.kwargs["status"] == ExchangeOrderStatusEnum.CLOSED
        assert call_args.kwargs["filled_size"] == 1.0
        assert call_args.kwargs["average_price"] == 50000.0

    @pytest.mark.asyncio
    async def test_process_execution_partial_logs_open_status(self) -> None:
        """Verify partial fill logs OPEN status (not CLOSED) to DB.

        Given: Pending order with DB IDs,
        When: Partial fill is processed,
        Then: Order status update uses OPEN, order remains pending.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="db-partial-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=42, order_public_id="pub-42"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-partial"] = order.client_order_id
        mock_client = AsyncMock()
        mock_client._log_order_update_to_db = AsyncMock(return_value=77)
        ex.exchange_client = mock_client
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-partial",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.5,
            average_price=50000.0,
            last_qty=0.5,
            last_price=50000.0,
            fee_usd_equiv=0.25,
        )
        await ex._process_execution(execution)
        call_args = mock_client._log_order_update_to_db.call_args
        assert call_args.kwargs["status"] == ExchangeOrderStatusEnum.OPEN
        assert call_args.kwargs["filled_size"] == 0.5
        assert call_args.kwargs["average_price"] == 50000.0
        assert order.client_order_id in ex.pending_orders
        assert pending.db_order_id == 77

    @pytest.mark.asyncio
    async def test_persist_fill_keeps_db_order_id_when_update_fails(self) -> None:
        """A failed order-row update must not clobber the tracked id.

        Given: a pending partial order whose ``_log_order_update_to_db``
            returns None (repository unavailable or SQL error),
        When: the fill is processed,
        Then: ``pending.db_order_id`` keeps its prior value so the next
            partial retries against the last known version.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="db-partial-2")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=42, order_public_id="pub-42"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-partial-2"] = order.client_order_id
        mock_client = AsyncMock()
        mock_client._log_order_update_to_db = AsyncMock(return_value=None)
        ex.exchange_client = mock_client
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-partial-2",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=0.25,
            average_price=None,
            last_qty=0.25,
            last_price=49000.0,
            fee_usd_equiv=0.1,
        )
        await ex._process_execution(execution)
        call_args = mock_client._log_order_update_to_db.call_args
        assert call_args.kwargs["average_price"] is None
        assert pending.db_order_id == 42

    @pytest.mark.asyncio
    async def test_process_execution_no_db_ids_skips_logging(self) -> None:
        """Verify execution without DB IDs skips DB logging.

        Given: Pending order without db_order_id,
        When: Execution is processed,
        Then: No DB logging calls are made.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="no-db-1")
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex-nodb"] = order.client_order_id
        mock_client = AsyncMock()
        ex.exchange_client = mock_client
        ex._publish_execution = AsyncMock()
        execution = ExecutionUpdate(
            order_id="ex-nodb",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=datetime.now(UTC),
            cum_qty=1.0,
            average_price=50000.0,
            last_qty=1.0,
            last_price=50000.0,
        )
        await ex._process_execution(execution)
        mock_client._log_execution_to_db.assert_not_awaited()
        mock_client._log_order_update_to_db.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_handle_cancellation_logs_db_update(self) -> None:
        """Verify cancellation handler logs CANCELED status to DB.

        Given: Pending order with db_order_id,
        When: Canceled execution is handled,
        Then: _log_order_update_to_db is called with CANCELED status.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="cancel-db-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=99, order_public_id="pub-99"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-cancel-db"] = order.client_order_id
        mock_client = AsyncMock()
        ex.exchange_client = mock_client
        execution = ExecutionUpdate(
            order_id="ex-cancel-db",
            exec_type="canceled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
        )
        result = await ex._handle_cancellation(
            execution, "ex-cancel-db", order.client_order_id, "kraken"
        )
        assert result is True
        mock_client._log_order_update_to_db.assert_awaited_once()
        call_args = mock_client._log_order_update_to_db.call_args
        assert call_args.kwargs["db_order_id"] == 99
        assert call_args.kwargs["status"] == ExchangeOrderStatusEnum.CANCELED

    @pytest.mark.asyncio
    async def test_process_cancel_logs_db_update(self) -> None:
        """Verify _process_cancel logs CANCELED status to DB.

        Given: Pending order with db_order_id and successful cancel,
        When: Cancel is processed,
        Then: _log_order_update_to_db is called via exchange client.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="cancel-process-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=77, order_public_id="pub-77"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-cancel-proc"] = order.client_order_id
        mock_client = AsyncMock()
        cancel_result = MagicMock()
        cancel_result.status = ExchangeOrderStatusEnum.CANCELED
        cancel_result.filled = 0.0
        cancel_result.amount = 0.0
        mock_client.cancel_order = AsyncMock(return_value=cancel_result)
        ex.exchange_client = mock_client
        ex.msg_publisher = AsyncMock()
        cancel_data = OrderCancelData(
            session_id="",
            sequence_id=0,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            exchange_order_id="ex-cancel-proc",
            client_order_id=order.client_order_id,
        )
        await ex._process_cancel(cancel_data)
        mock_client._log_order_update_to_db.assert_awaited_once()
        assert order.client_order_id not in ex.pending_orders


def _passthrough_supervise_loop() -> Any:
    """Build a supervisor stand-in that runs the wrapped loop exactly once.

    Start() tests patch the supervisor so a mocked loop's immediate clean
    return is not treated as a death (the real supervisor would respawn
    it with live backoff and the gather would never finish).
    """

    async def _run_once(
        task_label: str,
        attempt: Callable[[], Awaitable[None]],
        pre_respawn: Callable[[], None] | None = None,
    ) -> None:
        await attempt()

    return _run_once


def _make_db_order(
    client_order_id: str = "c1",
    exchange_order_id: str = "ex-1",
    instrument: str = "BTC-USD",
    exchange: str = "kraken",
    status: str = "open",
    side: str = "buy",
    size: float = 1.0,
    filled_size: float = 0.0,
) -> dict[str, Any]:
    """Create a mock DB OrderRow dict for recovery tests."""
    return {
        "public_id": f"pub-{client_order_id}",
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
        "session_id": "s1",
        "sequence_id": 1,
        "instrument": instrument,
        "exchange": exchange,
        "client_order_id": client_order_id,
        "exchange_order_id": exchange_order_id,
        "created_at": datetime(2024, 1, 1, tzinfo=UTC),
        "updated_at": None,
        "side": side,
        "order_type": "market",
        "price": None,
        "size": size,
        "filled_size": filled_size,
        "average_price": None,
        "status": status,
        "time_in_force": None,
        "error": None,
    }


class TestExecutorRecovery:
    """Tests for executor startup recovery."""

    @pytest.mark.asyncio
    async def test_recover_pending_from_exchange_open_order(self) -> None:
        """Open order recovers with PLANE-honest seeds, not venue truth.

        Given: Exchange reports an open order with filled=0.3 while the
            published plane (executions) proves nothing was published,
        When: _recover_pending_orders runs,
        Then: The pending entry seeds last_seen from the published plane
            (0.0) and the venue-ahead gap is handed to the corrective
            machinery instead of being silently re-baselined away.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        snap = SimpleNamespace(
            id="ex-1",
            filled=0.3,
            remaining=0.7,
            status=ExchangeOrderStatusEnum.OPEN,
            db_order_id=None,
            db_order_public_id=None,
        )
        mock_client.get_orders = AsyncMock(return_value=[snap])
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[_make_db_order(exchange_order_id="ex-1", filled_size=0.3)]
        )
        mock_repo.get_executions_for_order = AsyncMock(return_value=[])
        ex.repository = mock_repo
        ex._reconcile_fill_gap = AsyncMock()
        await ex._recover_pending_orders("kraken")
        assert "c1" in ex.pending_orders
        pending = ex.pending_orders["c1"]
        assert pending.exchange_order_id == "ex-1"
        assert pending.last_seen_cum_qty == pytest.approx(0.0)
        assert pending.last_recorded_cum_qty == pytest.approx(0.0)
        assert "ex-1" in ex.client_by_exchange
        ex._reconcile_fill_gap.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_recover_db_order_missing_on_exchange_closed(self) -> None:
        """A terminal-during-downtime order is healed, projected, and popped.

        Given: DB says open, exchange says CLOSED with filled=1.0 and
            nothing was published pre-crash,
        When: _recover_pending_orders runs,
        Then: The downtime fill gap is handed to the corrective machinery
            and the terminal execution is emitted through the pipeline
            (which owns the pop and the status projection) — the old
            broken direct status write (sequence_id passed as PK) is gone.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        mock_client.get_orders = AsyncMock(return_value=[])
        closed_snap = SimpleNamespace(
            id="ex-1",
            filled=1.0,
            remaining=0.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
        mock_client.get_order = AsyncMock(return_value=closed_snap)
        mock_client._log_order_update_to_db = AsyncMock()
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[_make_db_order(exchange_order_id="ex-1")]
        )
        mock_repo.get_executions_for_order = AsyncMock(return_value=[])
        ex.repository = mock_repo
        ex._reconcile_fill_gap = AsyncMock()
        ex._emit_disappeared_terminal = AsyncMock(
            side_effect=lambda *a, **k: ex.pending_orders.pop("c1", None)
        )
        await ex._recover_pending_orders("kraken")
        assert "c1" not in ex.pending_orders
        ex._reconcile_fill_gap.assert_awaited_once()
        ex._emit_disappeared_terminal.assert_awaited_once()
        mock_client._log_order_update_to_db.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_recover_no_active_orders(self) -> None:
        """Verify clean start with no active orders.

        Given: No open orders on exchange or in DB,
        When: _recover_pending_orders runs,
        Then: No pending state created, no errors.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        mock_client.get_orders = AsyncMock(return_value=[])
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[])
        ex.repository = mock_repo
        await ex._recover_pending_orders("kraken")
        assert len(ex.pending_orders) == 0

    @pytest.mark.asyncio
    async def test_recover_exchange_query_failure_continues(self) -> None:
        """Verify recovery continues if exchange query fails.

        Given: Exchange get_orders raises exception,
        When: _recover_pending_orders runs,
        Then: Recovery continues with DB-only data.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        mock_client.get_orders = AsyncMock(side_effect=RuntimeError("network"))
        mock_client.get_order = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-1",
                filled=0.0,
                status=ExchangeOrderStatusEnum.OPEN,
            )
        )
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[_make_db_order()])
        ex.repository = mock_repo
        await ex._recover_pending_orders("kraken")
        assert "c1" in ex.pending_orders

    @pytest.mark.asyncio
    async def test_recover_no_repository_skips(self) -> None:
        """Verify recovery is skipped when no repository is configured.

        Given: Executor without repository,
        When: _recover_pending_orders runs,
        Then: Recovery is skipped gracefully.
        """
        ex: Any = MergedDummyExecutor()
        ex.exchange_client = AsyncMock()
        ex.repository = None
        await ex._recover_pending_orders("kraken")
        assert len(ex.pending_orders) == 0

    @pytest.mark.asyncio
    async def test_recover_order_unverifiable_on_exchange(self) -> None:
        """An unverifiable order is PARKED with DB seeds, not dropped.

        Given: DB active order, exchange get_order raises,
        When: _recover_pending_orders runs,
        Then: The order is registered in pending with DB-derived seeds
            and no emission — recon retries it every cycle instead of
            the order silently vanishing from tracking forever.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        mock_client.get_orders = AsyncMock(return_value=[])
        mock_client.get_order = AsyncMock(side_effect=RuntimeError("not found"))
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(return_value=[_make_db_order()])
        mock_repo.get_executions_for_order = AsyncMock(return_value=[])
        ex.repository = mock_repo
        ex._reconcile_fill_gap = AsyncMock()
        await ex._recover_pending_orders("kraken")
        assert "c1" in ex.pending_orders
        assert ex.pending_orders["c1"].last_seen_cum_qty == pytest.approx(0.0)
        ex._reconcile_fill_gap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_recover_skips_orders_without_exchange_id(self) -> None:
        """Verify orders without exchange_order_id are skipped.

        Given: DB active order with no exchange_order_id,
        When: _recover_pending_orders runs,
        Then: Order is skipped.
        """
        ex: Any = MergedDummyExecutor()
        mock_client = AsyncMock()
        mock_client.get_orders = AsyncMock(return_value=[])
        ex.exchange_client = mock_client
        mock_repo = AsyncMock()
        mock_repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[_make_db_order(exchange_order_id="")]
        )
        ex.repository = mock_repo
        await ex._recover_pending_orders("kraken")
        assert len(ex.pending_orders) == 0


@pytest.mark.asyncio
async def test_record_venue_event_writes_to_sqlalchemy_repo() -> None:
    """Venue event is written to DB when repository is SQLAlchemyRepository.

    Given: an executor with a mocked SQLAlchemyRepository as repository,
    When: _record_venue_event is called with fill_observed event,
    Then: insert_venue_event is called on the repository.
    """
    ex: Any = MergedDummyExecutor()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_venue_event = AsyncMock(return_value=1)
    ex.repository = mock_repo
    await ex._record_venue_event(
        {
            "event_type": "fill_observed",
            "exchange_name": "kraken",
            "instrument": "BTC-USD",
            "exchange_order_id": "ex-1",
            "client_order_id": "cid-1",
            "side": "buy",
            "status": "filled",
            "fill_price": 50000.0,
            "fill_size": 0.5,
        }
    )
    mock_repo.insert_venue_event.assert_called_once()
    call_dict = mock_repo.insert_venue_event.call_args.args[0]
    assert call_dict["event_type"] == "fill_observed"
    assert call_dict["shard_key"] == "kraken.BTC-USD.live"


@pytest.mark.asyncio
async def test_record_venue_event_paper_strategy_tag_shard_key() -> None:
    """Paper venue event with strategy_tag produces 4-segment shard_key.

    Given: an executor with SQLAlchemyRepository,
    When: _record_venue_event is called with exchange_name=paper and strategy_tag=scalp,
    Then: shard_key is paper.BTC-USD.paper.scalp.
    """
    ex: Any = MergedDummyExecutor()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_venue_event = AsyncMock(return_value=1)
    ex.repository = mock_repo
    await ex._record_venue_event(
        {
            "event_type": "fill_observed",
            "exchange_name": "paper",
            "instrument": "BTC-USD",
            "side": "buy",
            "strategy_tag": "scalp",
        }
    )
    mock_repo.insert_venue_event.assert_called_once()
    call_dict = mock_repo.insert_venue_event.call_args.args[0]
    assert call_dict["shard_key"] == "paper.BTC-USD.paper.scalp"


@pytest.mark.asyncio
async def test_record_venue_event_skips_when_required_identifiers_missing() -> None:
    """Venue event write is skipped when required identifiers are missing.

    Given: an executor with SQLAlchemyRepository,
    When: _record_venue_event is called without required identifying fields,
    Then: insert_venue_event is not called.
    """
    ex: Any = MergedDummyExecutor()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_venue_event = AsyncMock(return_value=1)
    ex.repository = mock_repo

    await ex._record_venue_event(
        {
            "exchange_name": "kraken",
            "instrument": "BTC-USD",
        }
    )

    mock_repo.insert_venue_event.assert_not_called()


@pytest.mark.asyncio
async def test_handle_cancellation_records_terminal_venue_event() -> None:
    """Cancellation records an order_terminal venue event through the record-once path.

    Given: an executor with a pending order and SQLAlchemyRepository,
    When: _handle_cancellation is called with a cancelled execution,
    Then: insert_order_terminal_once receives one order_terminal row for
        the tracked instrument.
    """
    ex: Any = MergedDummyExecutor()
    mock_client = AsyncMock()
    mock_client._log_order_update_to_db = AsyncMock()
    ex.exchange_client = mock_client
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_order_terminal_once = AsyncMock(return_value=True)
    ex.repository = mock_repo
    order_req = make_order(client_order_id="cid-1", instrument="BTC-USD")
    ex.pending_orders["cid-1"] = base_module.PendingOrderState(
        request=order_req, db_order_id=1, order_public_id="op-1"
    )
    ex.client_by_exchange["ex-1"] = "cid-1"
    execution = SimpleNamespace(exec_type="canceled", symbol="BTC-USD", cum_qty=None)
    result = await ex._handle_cancellation(execution, "ex-1", "cid-1", "kraken")
    assert result is True
    mock_repo.insert_order_terminal_once.assert_awaited_once()
    call_dict = mock_repo.insert_order_terminal_once.call_args.args[0]
    assert call_dict["event_type"] == "order_terminal"
    assert call_dict["instrument"] == "BTC-USD"
    assert call_dict["cum_fill_size"] is None
    mock_repo.insert_venue_event.assert_not_called()


@pytest.mark.asyncio
async def test_handle_cancellation_without_pending_uses_execution_symbol() -> None:
    """Cancellation for unknown order uses execution symbol for venue event.

    Given: an executor with no pending order for the client_order_id and
        no create or submit command for it,
    When: _handle_cancellation is called with an expired execution,
    Then: instrument is taken from execution.symbol as fallback and the
        terminal is recorded without a strategy tag.
    """
    ex: Any = MergedDummyExecutor()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_order_terminal_once = AsyncMock(return_value=True)
    mock_repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
    ex.repository = mock_repo
    ex.exchange_client = None
    execution = SimpleNamespace(exec_type="expired", symbol="ETH-USD", cum_qty=None)
    result = await ex._handle_cancellation(execution, "ex-99", "cid-99", "kraken")
    assert result is True
    call_dict = mock_repo.insert_order_terminal_once.call_args.args[0]
    assert call_dict["instrument"] == "ETH-USD"
    assert call_dict["status"] == "expired"
    assert call_dict["shard_key"] == "kraken.ETH-USD.live"


@pytest.mark.asyncio
async def test_record_venue_event_fail_closed() -> None:
    """VenueEvent write failure always fail-closes the executor.

    Given:
        An executor wired to a failing ``SQLAlchemyRepository``.

    When:
        ``_record_venue_event`` is called.

    Then:
        ``RuntimeError`` propagates unchanged — the durable-only path
        requires every venue event to persist before the executor
        acknowledges it.
    """
    ex: Any = MergedDummyExecutor()
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    mock_repo.insert_venue_event = AsyncMock(side_effect=RuntimeError("DB down"))
    ex.repository = mock_repo
    ex.settings = SimpleNamespace()
    with pytest.raises(RuntimeError, match="DB down"):
        await ex._record_venue_event(
            {
                "event_type": "fill_observed",
                "exchange_name": "kraken",
                "instrument": "BTC-USD",
            }
        )


def test_resolve_fee_prefers_usd_equiv() -> None:
    """Verify _resolve_fee prefers fee_usd_equiv over fees breakdown.

    Given: Execution with fee_usd_equiv=5.0 and fees=[EUR 3.0],
    When: _resolve_fee is called,
    Then: Returns (5.0, "USD").
    """
    execution = SimpleNamespace(
        fee_usd_equiv=5.0,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=3.0)],
    )
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (5.0, "USD")


def test_resolve_fee_negative_usd_rebate() -> None:
    """Verify _resolve_fee preserves negative fee_usd_equiv (rebates).

    Given: Execution with fee_usd_equiv=-0.5,
    When: _resolve_fee is called,
    Then: Returns (-0.5, "USD").
    """
    execution = SimpleNamespace(fee_usd_equiv=-0.5, fees=None)
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (-0.5, "USD")


def test_resolve_fee_falls_back_to_single_fee_entry() -> None:
    """Verify _resolve_fee uses fees breakdown when fee_usd_equiv is None.

    Given: Execution with fee_usd_equiv=None and fees=[PLN 2.5],
    When: _resolve_fee is called,
    Then: Returns (2.5, "PLN").
    """
    execution = SimpleNamespace(
        fee_usd_equiv=None,
        fees=[ExecutionFeeBreakdown(asset="PLN", quantity=2.5)],
    )
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (2.5, "PLN")


def test_resolve_fee_multi_asset_uses_first() -> None:
    """Verify _resolve_fee uses first non-zero entry for multi-asset fees.

    Given: Execution with fees=[ETH 0.1, BTC 0.001],
    When: _resolve_fee is called,
    Then: Returns (0.1, "ETH") from first entry.
    """
    execution = SimpleNamespace(
        fee_usd_equiv=None,
        fees=[
            ExecutionFeeBreakdown(asset="ETH", quantity=0.1),
            ExecutionFeeBreakdown(asset="BTC", quantity=0.001),
        ],
    )
    result = base_module.ExchangeExecutorService._resolve_fee(execution)
    assert result == (0.1, "ETH")


def test_resolve_fee_zero_quantity_entry_ignored() -> None:
    """Verify _resolve_fee ignores zero-quantity fee entries.

    Given: Execution with fees=[EUR 0.0],
    When: _resolve_fee is called,
    Then: Returns (0.0, "").
    """
    execution = SimpleNamespace(
        fee_usd_equiv=None,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.0)],
    )
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (0.0, "")


def test_resolve_fee_no_fee_returns_zero() -> None:
    """Verify _resolve_fee returns zero when no fee data available.

    Given: Execution with no fee data,
    When: _resolve_fee is called,
    Then: Returns (0.0, "").
    """
    execution = SimpleNamespace(fee_usd_equiv=None, fees=None)
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (0.0, "")


def test_resolve_fee_zero_usd_equiv_falls_through() -> None:
    """Verify fee_usd_equiv=0.0 falls through to fees breakdown.

    Given: Execution with fee_usd_equiv=0.0 and fees=[PLN 1.5],
    When: _resolve_fee is called,
    Then: Returns (1.5, "PLN") not (0.0, "USD").
    """
    execution = SimpleNamespace(
        fee_usd_equiv=0.0,
        fees=[ExecutionFeeBreakdown(asset="PLN", quantity=1.5)],
    )
    assert base_module.ExchangeExecutorService._resolve_fee(execution) == (1.5, "PLN")


@pytest.mark.parametrize(
    "fees",
    [
        None,
        [ExecutionFeeBreakdown(asset="", quantity=0.4)],
        [ExecutionFeeBreakdown(asset="BTC", quantity=0.01)],
        [ExecutionFeeBreakdown(asset="EUR", quantity=float("1e309"))],
        [
            ExecutionFeeBreakdown(asset="EUR", quantity=0.4),
            ExecutionFeeBreakdown(asset="BTC", quantity=1e-12),
        ],
        [
            ExecutionFeeBreakdown(asset="EUR", quantity=0.4),
            ExecutionFeeBreakdown(asset="BTC", quantity=0.01),
        ],
    ],
)
def test_fee_outside_the_quote_asset_keeps_the_usd_equivalent(
    fees: list[ExecutionFeeBreakdown] | None,
) -> None:
    """Only a lone quote fee replaces the USD equivalent.

    Given: A missing, unnamed, base-asset, non-finite or split fee with a USD equivalent,
    When: A quote fee is preferred,
    Then: The signed USD equivalent is booked, because it covers the whole fee.
    """
    execution = SimpleNamespace(fee_usd_equiv=-0.44, fees=fees)
    assert base_module.ExchangeExecutorService._resolve_fee(execution, quote_asset="EUR") == (
        -0.44,
        "USD",
    )


def test_single_tiny_quote_fee_ignores_only_exact_zeros() -> None:
    """Keep a small quote charge when the only other entry is an exact zero.

    Given: A 2e-12 EUR fee alongside a zero BTC entry,
    When: The executor checks for split fees,
    Then: The sole nonzero charge is booked in EUR.
    """
    execution = _kraken_fee_stream(make_order(instrument="BTC-EUR"))
    execution.fees = [
        ExecutionFeeBreakdown(asset="BTC", quantity=0.0),
        ExecutionFeeBreakdown(asset="EUR", quantity=2e-12),
    ]
    assert base_module.ExchangeExecutorService._resolve_fee(execution, quote_asset="EUR") == (
        2e-12,
        "EUR",
    )


@pytest.mark.asyncio
async def test_quote_fee_at_stream_threshold_survives_redelivery_and_restart() -> None:
    """Normalize a negligible stream fee once, before recording it.

    Given: A lone 1e-12 EUR fee and no USD equivalent,
    When: Publication fails on the original delivery and retry,
    Then: The stored row, both attempts and restart replay agree on the empty asset.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, _, published, recorded = _kraken_fee_executor(order)
    execution = _kraken_fee_stream(order)
    execution.fees = [ExecutionFeeBreakdown(asset="EUR", quantity=1e-12)]
    execution.fee_usd_equiv = None
    published.return_value = False
    await executor._process_execution(execution)
    await executor._process_execution(execution)
    recorded.assert_awaited_once()
    row = cast(RecordVenueEventParams, recorded.await_args_list[0].args[0])
    assert (row["fee"], row["fee_asset"]) == (0.0, "")
    restarted, pending, replayed, _ = _kraken_fee_executor(order)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = [row]
    repo.get_executions_for_order.return_value = []
    restarted.repository = repo
    pending.order_public_id = "pub-c1"
    assert await restarted._seed_adoption_watermarks(pending, order.client_order_id)
    snapshot = replace(_kraken_fee_snapshot(order), filled=0.4)
    assert await restarted._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [
        cast(ExecutionData, c.args[1]) for c in published.await_args_list + replayed.await_args_list
    ]
    assert [(f.fee, f.fee_asset) for f in fills] == [(0.0, "")] * 3


def test_resolve_fill_quantities_accumulates_when_only_last_qty_present() -> None:
    """Verify cum_qty falls back to ``prev_cum + last_qty`` when SDK omits cum_qty.

    Given: An ExecutionUpdate with ``cum_qty=None`` and ``last_qty != None``
        (the partial-fill shape some venues produce — only the per-event
        delta is reported, the running cumulative must be reconstructed),
    When: ``_resolve_fill_quantities`` is called with a non-zero
        ``prev_cum``,
    Then: Returns the additive cumulative ``prev_cum + last_qty`` and
        forwards ``last_qty/last_price`` as the per-event delta.
    """
    execution = ExecutionUpdate(
        order_id="ex-1",
        exec_type="trade",
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.FILLED,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        cum_qty=None,
        last_qty=0.4,
        last_price=100.0,
        average_price=100.0,
    )
    cum_qty, delta_size, delta_price, avg_price = (
        base_module.ExchangeExecutorService._resolve_fill_quantities(execution, prev_cum=0.6)
    )
    assert cum_qty == pytest.approx(1.0)
    assert delta_size == pytest.approx(0.4)
    assert delta_price == pytest.approx(100.0)
    assert avg_price == pytest.approx(100.0)


class TestWalletScopedExecutor:
    """Per-wallet executor: credential resolver + message filter.

    Covers the new ``wallet_public_id`` constructor parameter, the
    ``_resolve_credentials`` startup hook, and the ``_is_for_my_wallet``
    routing filter on incoming command messages. Both the legacy
    backwards-compat path (empty ``wallet_public_id``) and the
    The per-wallet path is exercised.
    """

    def test_default_parameters_include_wallet_public_id(self) -> None:
        """``get_default_parameters`` advertises wallet_public_id default.

        Given: A fresh ``AppSettings`` instance,
        When: ``ExchangeExecutorService.get_default_parameters`` runs,
        Then: The returned dict includes ``wallet_public_id=""`` so the
            process launcher knows the parameter exists.
        """
        defaults = ExchangeExecutorService.get_default_parameters(cast(Any, MagicMock()))
        assert defaults == {"wallet_public_id": ""}

    def test_init_stores_empty_wallet_by_default(self) -> None:
        """Default constructor preserves the legacy empty-wallet behaviour."""
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor()
        assert executor.wallet_public_id == ""
        assert executor._credentials is None

    def test_init_stores_wallet_public_id_when_provided(self) -> None:
        """Constructor accepts an explicit wallet_public_id."""
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
        assert executor.wallet_public_id == "019d5a8b3c7d4e5f"
        assert executor._credentials is None

    @pytest.mark.asyncio
    async def test_resolve_credentials_returns_immediately_when_wallet_empty(
        self,
    ) -> None:
        """Empty wallet_public_id keeps the legacy fallback path active.

        Given: An executor with the default empty wallet_public_id,
        When: ``_resolve_credentials`` is called,
        Then: It returns without consulting the repository and leaves
            ``self._credentials`` as None so concrete
            ``_create_exchange_client`` falls back to ``AppSettings``.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor()
        executor.repository = MagicMock()
        await executor._resolve_credentials("kraken")
        assert executor._credentials is None

    @pytest.mark.asyncio
    async def test_resolve_credentials_raises_when_repository_missing(self) -> None:
        """Lookup fails fast when called before repository init.

        Given: An executor with wallet_public_id but no repository,
        When: ``_resolve_credentials`` is called,
        Then: A ``RuntimeError`` is raised before any DB call so the
            startup ordering bug surfaces immediately.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
        executor.repository = None
        with pytest.raises(RuntimeError, match="repository initialization"):
            await executor._resolve_credentials("kraken")

    @pytest.mark.asyncio
    async def test_resolve_credentials_populates_credentials_dict(self) -> None:
        """Per-wallet startup loads credentials via CredentialResolver.

        Given: An executor with a non-empty wallet_public_id and an
            initialized repository,
        When: ``_resolve_credentials`` is called,
        Then: It instantiates ``CredentialResolver``, fetches the row
            for the wallet+exchange pair, and stores the decrypted
            envelope on ``self._credentials``.
        """
        envelope = SimpleNamespace(
            api_key_value="resolver-public-id",
            api_secret_value="resolver-signing-blob",
        )
        expected_envelope = {
            "api_key": envelope.api_key_value,
            "api_secret": envelope.api_secret_value,
        }
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
        executor.repository = MagicMock()
        resolver_instance = MagicMock()
        resolver_instance.get_credentials = AsyncMock(return_value=expected_envelope)
        with patch.object(
            base_module, "CredentialResolver", return_value=resolver_instance
        ) as resolver_cls:
            await executor._resolve_credentials("kraken")
        resolver_cls.assert_called_once_with(executor.repository)
        resolver_instance.get_credentials.assert_awaited_once_with(
            exchange="kraken", wallet_public_id="019d5a8b3c7d4e5f"
        )
        assert executor._credentials == expected_envelope

    def test_is_for_my_wallet_accepts_everything_in_legacy_mode(self) -> None:
        """Empty wallet_public_id never filters — legacy behaviour preserved.

        Given: An executor with the default empty wallet_public_id,
        When: ``_is_for_my_wallet`` is called with any message,
        Then: It always returns True so existing tests and the
            single-wallet template path keep routing every command.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor()
        msg = SimpleNamespace(wallet_public_id="some-other-wallet")
        assert executor._is_for_my_wallet(msg) is True
        msg_no_attr = SimpleNamespace()
        assert executor._is_for_my_wallet(msg_no_attr) is True

    def test_is_for_my_wallet_drops_messages_for_other_wallets(self) -> None:
        """Filter drops cross-wallet commands silently.

        Given: An executor bound to wallet ``aaa``,
        When: ``_is_for_my_wallet`` is called with a message tagged
            ``bbb``,
        Then: It returns False so the executor skips processing.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="aaa")
        msg = SimpleNamespace(wallet_public_id="bbb")
        assert executor._is_for_my_wallet(msg) is False

    def test_is_for_my_wallet_accepts_messages_for_my_wallet(self) -> None:
        """Filter accepts commands matching its own wallet.

        Given: An executor bound to wallet ``aaa``,
        When: ``_is_for_my_wallet`` is called with a matching message,
        Then: It returns True so the executor proceeds with processing.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="aaa")
        msg = SimpleNamespace(wallet_public_id="aaa")
        assert executor._is_for_my_wallet(msg) is True

    def test_is_for_my_wallet_drops_messages_with_no_wallet_field(self) -> None:
        """Filter rejects messages missing wallet_public_id.

        Given: An executor bound to wallet ``aaa``,
        When: ``_is_for_my_wallet`` is called with a message that has
            no ``wallet_public_id`` field (legacy strategy emission
            that has not been updated yet),
        Then: It returns False because the executor cannot prove
            the message belongs to its wallet.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="aaa")
        msg = SimpleNamespace()
        assert executor._is_for_my_wallet(msg) is False

    def test_is_for_my_wallet_treats_none_wallet_field_as_unset(self) -> None:
        """Explicit None on wallet_public_id is treated as empty string.

        Given: An executor bound to wallet ``aaa``,
        When: ``_is_for_my_wallet`` is called with
            ``wallet_public_id=None`` (the schema default for
            backwards-compat envelopes),
        Then: It returns False because None != "aaa".
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="aaa")
        msg = SimpleNamespace(wallet_public_id=None)
        assert executor._is_for_my_wallet(msg) is False

    @pytest.mark.asyncio
    async def test_handle_submit_drops_message_for_other_wallet(self) -> None:
        """Submit handler skips _process_order when wallet does not match.

        Given: An executor bound to wallet ``mine``,
        When: ``_handle_submit_command`` receives an OrderRequestData
            tagged with ``wallet_public_id="other"``,
        Then: ``_process_order`` is never invoked, exercising the
            early-return branch in the submit handler.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="mine")
        process_mock = AsyncMock()
        cast(Any, executor)._process_order = process_mock
        payload = json.dumps(
            {
                "type": "order_request",
                "session_id": "s",
                "sequence_id": 1,
                "public_id": "abc",
                "timestamp": "2026-04-08T00:00:00Z",
                "strategy_id": "manual",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.1,
                "client_order_id": "co1",
                "wallet_public_id": "other",
            }
        )
        await cast(Any, executor)._handle_submit_command(payload, "kraken", "BTC-USD")
        process_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_handle_cancel_drops_message_for_other_wallet(self) -> None:
        """Cancel handler skips _process_cancel when wallet does not match.

        Given: An executor bound to wallet ``mine``,
        When: ``_handle_cancel_command`` receives an OrderCancelData
            tagged with ``wallet_public_id="other"``,
        Then: ``_process_cancel`` is never invoked.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="mine")
        cancel_mock = AsyncMock()
        cast(Any, executor)._process_cancel = cancel_mock
        payload = json.dumps(
            {
                "type": "order_cancel",
                "session_id": "s",
                "sequence_id": 1,
                "public_id": "abc",
                "timestamp": "2026-04-08T00:00:00Z",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "exchange_order_id": "ex-123",
                "client_order_id": "co1",
                "wallet_public_id": "other",
            }
        )
        await cast(Any, executor)._handle_cancel_command(payload, "kraken", "BTC-USD")
        cancel_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_handle_replace_drops_message_for_other_wallet(self) -> None:
        """Replace handler skips _process_replace when wallet does not match.

        Given: An executor bound to wallet ``mine``,
        When: ``_handle_replace_command`` receives an OrderReplaceData
            tagged with ``wallet_public_id="other"``,
        Then: ``_process_replace`` is never invoked.
        """
        with patch("snapper.config.settings.get_settings") as mock_get_settings:
            mock_get_settings.return_value = MagicMock(db_url=TEST_DB_URL)
            executor = KrakenOrderExecutor(wallet_public_id="mine")
        replace_mock = AsyncMock()
        cast(Any, executor)._process_replace = replace_mock
        payload = json.dumps(
            {
                "type": "order_replace",
                "session_id": "s",
                "sequence_id": 1,
                "public_id": "abc",
                "timestamp": "2026-04-08T00:00:00Z",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "exchange_order_id": "ex-123",
                "client_order_id": "co1",
                "new_quantity": 0.2,
                "wallet_public_id": "other",
            }
        )
        await cast(Any, executor)._handle_replace_command(payload, "kraken", "BTC-USD")
        replace_mock.assert_not_awaited()


class TestAmbiguousSubmitHandling:
    """Money-safety pins for the UNKNOWN ambiguous-submit path.

    An ambiguous venue failure (the order MAY exist) must never reach
    the REJECTED path: a fabricated rejection clears the engine's
    in-flight intent and a re-emitted replacement can double real
    exposure. These tests pin the executor side of that contract.
    """

    def _executor(self, monkeypatch: pytest.MonkeyPatch) -> Any:
        """Build a running dummy executor with tracked publish/record mocks."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex._publish_order_status = AsyncMock()
        ex._record_venue_event = AsyncMock()
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        return ex

    @pytest.mark.asyncio
    async def test_ambiguous_submit_parks_unknown_never_rejects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Ambiguous failure publishes UNKNOWN, keeps pending, never REJECTED.

        Given: _execute_live_order raising AmbiguousOrderSubmitError,
        When: _process_order runs,
        Then: SUBMITTED then UNKNOWN are published (no REJECTED), an
            order_submit_unknown venue event is recorded (never
            order_rejected), and the pending entry is parked with
            submit_ambiguous set.
        """
        ex = self._executor(monkeypatch)
        ex._execute_live_order = AsyncMock(
            side_effect=AmbiguousOrderSubmitError(
                client_order_id="c1", instrument="BTC-USD", message="timeout after send"
            )
        )
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "unknown"]
        event_types = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert event_types == ["order_submit_unknown"]
        pending = ex.pending_orders[order.client_order_id]
        assert pending.submit_ambiguous is True
        assert pending.unknown_published is True
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_unknown_published_only_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Repeated ambiguous handling publishes a single UNKNOWN event.

        Given: A pending entry that already published UNKNOWN,
        When: _handle_ambiguous_submit runs again for the same order,
        Then: No second UNKNOWN publish is emitted.
        """
        ex = self._executor(monkeypatch)
        order = make_order()
        error = AmbiguousOrderSubmitError(
            client_order_id=order.client_order_id, instrument="BTC-USD", message="boom"
        )
        await ex._handle_ambiguous_submit(order, error)
        await ex._handle_ambiguous_submit(order, error)
        assert settled_statuses(ex) == ["unknown"]
        assert ex._publish_order_status.await_count == 2

    @pytest.mark.asyncio
    async def test_unknown_published_even_when_venue_event_write_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing durable write must not block the UNKNOWN publish.

        Given: _record_venue_event raising (likely the same outage),
        When: _handle_ambiguous_submit runs,
        Then: UNKNOWN is still published so the engine guard holds.
        """
        ex = self._executor(monkeypatch)
        ex._record_venue_event = AsyncMock(side_effect=RuntimeError("db down"))
        order = make_order()
        await ex._handle_ambiguous_submit(
            order,
            AmbiguousOrderSubmitError(
                client_order_id=order.client_order_id, instrument="BTC-USD", message="boom"
            ),
        )
        statuses = settled_statuses(ex)
        assert statuses == ["unknown"]

    @pytest.mark.asyncio
    async def test_accept_db_failure_never_publishes_rejected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A DB blip on a venue-accepted order must not fabricate REJECTED.

        Given: The venue accepted (exchange_order_id returned) but the
            durable order_accepted write raises,
        When: _process_order runs,
        Then: ACCEPTED is still published, the pending entry survives
            with accept_event_pending set for recon retry, the
            exchange-id mapping exists, and REJECTED never appears.
        """
        ex = self._executor(monkeypatch)
        ex._execute_live_order = AsyncMock(return_value="ex-live-9")
        ex._record_venue_event = AsyncMock(side_effect=RuntimeError("db down"))
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "accepted"]
        pending = ex.pending_orders[order.client_order_id]
        assert pending.accept_event_pending is True
        assert order.client_order_id in ex._unhealed_accept_events
        assert ex.client_by_exchange["ex-live-9"] == order.client_order_id
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_falsy_id_submit_parks_instead_of_rejecting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A venue response without an id is never treated as refusal.

        Given: _execute_live_order raising the falsy-id ambiguity,
        When: _process_order runs,
        Then: UNKNOWN is published and no resolving rejection row is written.
        """
        ex = self._executor(monkeypatch)
        ex._execute_live_order = AsyncMock(
            side_effect=AmbiguousOrderSubmitError(
                client_order_id="c1",
                instrument="BTC-USD",
                message="venue answered without an id",
                venue_answered=True,
            )
        )
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "unknown"]
        assert order.client_order_id in ex.pending_orders
        event_types = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert event_types == ["order_submit_unknown"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_accept_db_failure_without_pending_entry_still_accepts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Acceptance finalization survives a missing pending entry.

        Given: A venue-accepted order whose pending entry vanished
            (e.g. a racing cancel) AND a failing durable write,
        When: _finalize_accepted_submit runs,
        Then: ACCEPTED is still published and the id mapping exists —
            the flag write is simply skipped.
        """
        ex = self._executor(monkeypatch)
        ex._record_venue_event = AsyncMock(side_effect=RuntimeError("db down"))
        order = make_order()
        await ex._finalize_accepted_submit(order, "ex-live-10")
        statuses = settled_statuses(ex)
        assert statuses == ["accepted"]
        assert ex.client_by_exchange["ex-live-10"] == order.client_order_id
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_unknown_publish_failure_keeps_flag_unset_for_retry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing UNKNOWN publish never claims success.

        Given: _publish_order_status reporting failure on every retry,
        When: _handle_ambiguous_submit runs,
        Then: unknown_published stays False (a later retouch can retry)
            and all three bounded attempts were made.
        """
        ex = self._executor(monkeypatch)
        ex._publish_order_status = AsyncMock(return_value=False)
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        order = make_order()
        await ex._handle_ambiguous_submit(
            order,
            AmbiguousOrderSubmitError(
                client_order_id=order.client_order_id, instrument="BTC-USD", message="boom"
            ),
        )
        pending = ex.pending_orders[order.client_order_id]
        assert pending.unknown_published is False
        assert settled_statuses(ex) == ["unknown"] * 3

    @pytest.mark.asyncio
    async def test_unknown_publish_retries_until_confirmed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A transient publish failure is retried to a confirmed send.

        Given: _publish_order_status failing once then succeeding,
        When: _handle_ambiguous_submit runs,
        Then: unknown_published is True after the second attempt.
        """
        ex = self._executor(monkeypatch)
        ex._publish_order_status = AsyncMock(side_effect=[False, False, True])
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        order = make_order()
        await ex._handle_ambiguous_submit(
            order,
            AmbiguousOrderSubmitError(
                client_order_id=order.client_order_id, instrument="BTC-USD", message="boom"
            ),
        )
        pending = ex.pending_orders[order.client_order_id]
        assert pending.unknown_published is True
        assert settled_statuses(ex) == ["unknown"] * 2

    @pytest.mark.asyncio
    async def test_accept_publish_failure_never_rejects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing ACCEPTED publish must not fabricate any rejection.

        Given: A venue-accepted order whose ACCEPTED publish fails,
        When: _process_order runs,
        Then: No REJECTED publish happens and the pending entry with
            its exchange-id mapping survives for fills/recon.
        """
        ex = self._executor(monkeypatch)
        ex._publish_order_status = AsyncMock(return_value=False)
        ex._execute_live_order = AsyncMock(return_value="ex-live-11")
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "accepted"]
        assert ex.client_by_exchange["ex-live-11"] == order.client_order_id
        assert order.client_order_id in ex.pending_orders
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


class TestUnusableVenueOrderId:
    """Treat a blank venue order id as missing.

    Accepting it would record ``order_accepted`` and end the search for the
    command, while the venue can never answer for that id. It is not proof of
    refusal either, so the executor asks the venue by client id.
    """

    def test_predicate_refuses_absent_and_blank_ids(self) -> None:
        """Absent and whitespace-only ids are both unusable.

        Given: None, the empty string, spaces, and mixed whitespace,
        When: _is_usable_venue_order_id judges them,
        Then: All are refused — the whitespace cases are the ones the
            old falsy test let through.
        """
        assert base_module._is_usable_venue_order_id(None) is False
        assert base_module._is_usable_venue_order_id("") is False
        assert base_module._is_usable_venue_order_id("   ") is False
        assert base_module._is_usable_venue_order_id("\t\n") is False

    def test_predicate_accepts_real_venue_ids(self) -> None:
        """A genuine venue id is accepted, padded or not.

        Given: A normal Kraken transaction id and a padded one,
        When: _is_usable_venue_order_id judges them,
        Then: Both are usable — the predicate decides usability only and
            never rewrites the venue's bytes, so a padded id keeps its
            padding for cancel and WS fill correlation.
        """
        assert base_module._is_usable_venue_order_id("OQCLML-BW3P3-BUCMWZ") is True
        assert base_module._is_usable_venue_order_id(" OQCLML ") is True

    def _live_executor(self, monkeypatch: pytest.MonkeyPatch, venue_id: str | None) -> Any:
        """Build an executor whose venue answers the submit with ``venue_id``."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._reconcile_disappeared_order = AsyncMock()
        ex.exchange_client = MagicMock()
        ex.exchange_client.create_order = AsyncMock(
            return_value=SimpleNamespace(
                id=venue_id,
                db_order_id=None,
                db_order_public_id=None,
            )
        )
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        _given_durable_intent(ex, _durable_command("c1"))
        return ex

    @pytest.mark.parametrize("venue_id", ["", "   ", "\t\n"])
    @pytest.mark.asyncio
    async def test_blank_venue_id_never_fabricates_acceptance(
        self, monkeypatch: pytest.MonkeyPatch, venue_id: str
    ) -> None:
        """Every blank id shape leaves placement unproven.

        Given: A venue answering the submit with an empty or
            whitespace-only order id,
        When: _execute_live_order runs,
        Then: The venue-answered ambiguity surfaces instead of a usable
            id, and the offending value is quoted in the message so the
            durable evidence row tells an operator exactly what the
            venue sent.
        """
        ex = self._live_executor(monkeypatch, venue_id)
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await ex._execute_live_order(
                make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
            )
        assert exc_info.value.venue_answered is False
        assert repr(venue_id) in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_real_venue_id_still_passes_through(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The regression pin: a normal submit is untouched.

        Given: A venue answering with a genuine transaction id,
        When: _execute_live_order runs,
        Then: The id is returned verbatim and recorded on the pending
            entry — this test would also pass against the old falsy
            gate, which is exactly its job.
        """
        ex = self._live_executor(monkeypatch, "OQCLML-BW3P3-BUCMWZ")
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        assert await ex._execute_live_order(order) == "OQCLML-BW3P3-BUCMWZ"
        assert ex.pending_orders[order.client_order_id].exchange_order_id == "OQCLML-BW3P3-BUCMWZ"

    @pytest.mark.asyncio
    async def test_whitespace_id_reaches_rejected_only_on_verified_absence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A whitespace id ends REJECTED — terminal, and out of the sweep.

        Given: A venue answering the submit with ``"   "`` and then
            authoritatively denying the client id twice,
        When: _process_order runs the whole submit,
        Then: REJECTED is published, a resolving ``order_rejected`` row
            is written (which is what permanently exempts the command
            from the unresolved-dispatched sweep), the pending entry is
            gone so the in-memory recon loop stops revisiting it, and no
            ``client_by_exchange`` mapping was ever minted under the
            unusable id.

        The rejection is reached through venue truth, not through the
        blank id itself — the two absence answers are what authorize it.
        """
        ex = self._live_executor(monkeypatch, "   ")
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "rejected"]
        event_types = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert event_types == ["order_rejected"]
        assert order.client_order_id not in ex.pending_orders
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_whitespace_id_order_the_venue_holds_is_adopted_not_rejected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The money-safety pin: an unusable id is not proof of refusal.

        Given: A venue answering the submit with ``"   "`` while
            actually holding the order, which the client-id lookup then
            finds OPEN under a real transaction id,
        When: _process_order runs,
        Then: The order is adopted as ACCEPTED under the venue's real
            id and REJECTED is never published.

        This is the case a "blank id means rejected" rule would get
        wrong, and it is the reason this path verifies instead of
        concluding. Rejecting here would strand a live order on the
        exchange while the engine re-armed.
        """
        ex = self._live_executor(monkeypatch, "   ")
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="OREAL-1", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert "rejected" not in statuses
        assert statuses == ["submitted", "accepted"]
        assert ex.client_by_exchange == {"OREAL-1": order.client_order_id}
        assert ex.pending_orders[order.client_order_id].exchange_order_id == "OREAL-1"


class TestUnaddressableAdoptionRefusal:
    """Refuse to adopt an order whose looked-up id is blank.

    The venue answered, so the order exists: the refusal must not count as
    absence, and the command must stay open for later sweeps.
    """

    def _ambiguous_executor(self, monkeypatch: pytest.MonkeyPatch) -> Any:
        """Build an executor whose submit answers with a whitespace-only id."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._reconcile_disappeared_order = AsyncMock()
        ex.exchange_client = MagicMock()
        ex.exchange_client.create_order = AsyncMock(
            return_value=SimpleNamespace(id="   ", db_order_id=None, db_order_public_id=None)
        )
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        _given_durable_intent(ex, _durable_command("c1"))
        return ex

    @pytest.mark.asyncio
    async def test_lookup_echoing_a_blank_id_parks_unknown_instead_of_adopting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The correlated-serializer chain stops at adoption.

        Given: A venue that answers the submit with ``"   "`` and then
            echoes the SAME blank id back from the client-id lookup
            with status OPEN — one broken serializer answering twice,
        When: _process_order runs the whole submit,
        Then: Nothing is adopted: no ``order_accepted`` row, no
            ``client_by_exchange`` entry under the blank id, and no
            exchange order id on the pending entry. The order parks
            UNKNOWN with a non-resolving ``order_submit_unknown`` row,
            so the unresolved-dispatched sweep stays armed on it.

        Without the adoption gate this exact input produced a durable
        ``order_accepted``, a permanent sweep exemption, and a
        reconciliation loop calling ``get_order("   ")`` forever.
        """
        ex = self._ambiguous_executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(id="   ", status=base_module.ExchangeOrderStatusEnum.OPEN)
        )
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "unknown"]
        event_types = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert event_types == ["order_submit_unknown"]
        assert ex.client_by_exchange == {}
        pending = ex.pending_orders[order.client_order_id]
        assert pending.submit_ambiguous is True
        assert pending.exchange_order_id is None

    @pytest.mark.asyncio
    async def test_blank_snapshot_never_counts_toward_the_absence_rejection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unreadable answer resets the absence streak, never feeds it.

        Given: A venue answering the submit with ``"   "`` and then
            three lookups in a row: absent, a blank-id snapshot, absent,
        When: _process_order runs,
        Then: REJECTED is never published — the middle answer PROVES
            the order exists, so the two absences around it are not
            consecutive and the two-answer rejection rule is not met.
            The order parks UNKNOWN for the next cycle instead.

        Letting the refusal fall through to the absence counter would
        reject a live order on the strength of an answer that said the
        opposite.
        """
        ex = self._ambiguous_executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=[
                None,
                SimpleNamespace(id="   ", status=base_module.ExchangeOrderStatusEnum.OPEN),
                None,
            ]
        )
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "unknown"]
        assert ex.exchange_client.find_order_by_client_id.await_count == 3
        event_types = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert event_types == ["order_submit_unknown"]

    @pytest.mark.asyncio
    async def test_stale_frame_with_an_unaddressable_snapshot_drops_silently(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stale-frame gate refuses the same id and drops, never rejects.

        Given: A frame far past the dispatch TTL whose client-id lookup
            answers with an OPEN order carrying a blank venue id,
        When: _process_order runs,
        Then: Nothing publishes and nothing is recorded: the frame is
            consumed without adopting (no ``client_by_exchange``, no
            pending entry left holding an unresolvable id) and without
            rejecting — the venue answered, the order exists, and the
            row stays DISPATCHED for the reconciler and the sweep.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex.settings = SimpleNamespace(trade_command_dispatch_ttl_s=30.0)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._execute_live_order = AsyncMock(return_value="ex-stale-1")
        ex.exchange_client = MagicMock()
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(id=" ", status=base_module.ExchangeOrderStatusEnum.OPEN)
        )
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        ex.exchange_client.find_order_by_client_id.assert_awaited_once()
        ex._publish_order_status.assert_not_awaited()
        ex._record_venue_event.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()
        assert ex.client_by_exchange == {}
        assert order.client_order_id not in ex.pending_orders


class TestAmbiguousVerification:
    """Venue-truth verification of ambiguous submits."""

    def _executor(self, monkeypatch: pytest.MonkeyPatch) -> Any:
        """Build a running executor with a verifying exchange client."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._reconcile_disappeared_order = AsyncMock()
        ex.exchange_client = MagicMock()
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        return ex

    def _ambiguous(self, order: OrderRequestData) -> AmbiguousOrderSubmitError:
        """Build the ambiguous error for the given order."""
        return AmbiguousOrderSubmitError(
            client_order_id=order.client_order_id, instrument="BTC-USD", message="boom"
        )

    @pytest.mark.asyncio
    async def test_found_open_resolves_to_accepted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A live order found by client id resolves as accepted.

        Given: The venue returning an OPEN snapshot for the client id,
        When: _handle_ambiguous_submit runs,
        Then: ACCEPTED is published with the venue id, no UNKNOWN and
            no REJECTED appear, and the ambiguous flag is cleared.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-ver-1", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["accepted"]
        assert ex.client_by_exchange["ex-ver-1"] == order.client_order_id
        pending = ex.pending_orders[order.client_order_id]
        assert pending.submit_ambiguous is False
        assert pending.exchange_order_id == "ex-ver-1"
        ex._reconcile_disappeared_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_found_terminal_routes_through_reconciler(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An already-terminal order projects via the disappeared-order path.

        Given: The venue returning a CLOSED snapshot for the client id,
        When: _handle_ambiguous_submit runs,
        Then: ACCEPTED is published and _reconcile_disappeared_order is
            invoked so fills and the terminal event project normally.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-ver-2", status=base_module.ExchangeOrderStatusEnum.CLOSED, symbol="BTC-USD"
            )
        )
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["accepted"]
        ex._reconcile_disappeared_order.assert_awaited_once()
        assert ex._reconcile_disappeared_order.await_args.args[1] == "ex-ver-2"

    @pytest.mark.asyncio
    async def test_two_consecutive_not_found_rejects_safely(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two authoritative absences make the rejection venue-truth-based.

        Given: A proven durable intent and the venue answering authoritative-absent twice,
        When: _handle_ambiguous_submit runs,
        Then: REJECTED is published, the order_rejected venue event
            carries the verified-absent error, and the entry is gone.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        _given_durable_intent(ex, _durable_command())
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        ex._unrecorded_order_terminal_dropped_cids.add(order.client_order_id)
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["rejected"]
        assert order.client_order_id not in ex.pending_orders
        assert order.client_order_id not in ex._unrecorded_order_terminal_dropped_cids
        event = ex._record_venue_event.await_args_list[-1].args[0]
        assert event["event_type"] == "order_rejected"
        assert "venue verified order absent" in event["error"]
        assert ex.exchange_client.find_order_by_client_id.await_count == 2
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_transport_ambiguous_errors_omit_tunnel_details_from_durable_events(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep internal proxy/tunnel hosts and URLs out of order_rejected and order_submit_unknown.

        Given: Transport failures (``venue_answered=False``) with and without
            ``__cause__`` containing internal hostnames, IPs, ports, and URLs,
            plus a synchronous venue refusal (``venue_answered=True``) carrying
            both a refusal code and an embedded URL.
        When: ``_ambiguous_rejection_reason`` and ``_handle_ambiguous_submit``
            build durable venue event error strings.
        Then: Transport failures record only the error class name without host,
            IP, port, or URL details, while synchronous venue refusals keep the
            refusal text with any embedded URL redacted.
        """
        caused = AmbiguousOrderSubmitError(
            client_order_id="c-net",
            instrument="BTC-EUR",
            message=(
                "Kraken Spot create_order network failure: "
                "POST https://tunnel-internal.local:8443/0/private/AddOrder"
            ),
            venue_answered=False,
        )
        caused.__cause__ = ccxt.NetworkError(
            "cannot reach https://tunnel-internal.local:8443/0/private/AddOrder"
        )
        uncaused = AmbiguousOrderSubmitError(
            client_order_id="c-bare",
            instrument="BTC-EUR",
            message="connection reset at 10.20.30.40:9443",
            venue_answered=False,
        )
        answered = AmbiguousOrderSubmitError(
            client_order_id="c-ans",
            instrument="BTC-EUR",
            message=(
                "EOrder:Insufficient margin via https://proxy.internal:8443/0/private/AddOrder"
            ),
            venue_answered=True,
        )

        assert (
            ExchangeExecutorService._ambiguous_rejection_reason(caused)
            == "ambiguous submit; venue verified order absent; originating failure: NetworkError"
        )
        assert (
            ExchangeExecutorService._ambiguous_rejection_reason(uncaused)
            == "ambiguous submit; venue verified order absent; "
            "originating failure: AmbiguousOrderSubmitError"
        )
        answered_reason = ExchangeExecutorService._ambiguous_rejection_reason(answered)
        assert "EOrder:Insufficient margin" in answered_reason
        assert "[redacted-url]" in answered_reason
        assert "proxy.internal" not in answered_reason
        assert ExchangeExecutorService._ambiguous_rejection_reason(None) == (
            "ambiguous submit; venue verified order absent"
        )

        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=ccxt.NetworkError("venue unreachable")
        )
        order = make_order(
            client_order_id="c-net",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._handle_ambiguous_submit(order, caused)
        unknown_event = ex._record_venue_event.await_args_list[-1].args[0]
        assert unknown_event["event_type"] == "order_submit_unknown"
        assert unknown_event["error"] == "NetworkError"
        assert "tunnel-internal.local" not in unknown_event["error"]

    @pytest.mark.asyncio
    async def test_single_not_found_after_error_does_not_reject(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A lone absence answer between failures is not enough to reject.

        Given: Verification answering error, absent, error,
        When: _handle_ambiguous_submit runs,
        Then: The order parks UNKNOWN — one not-found surrounded by
            failures never converts into a rejection.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=[RuntimeError("down"), None, RuntimeError("down")]
        )
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["unknown"]
        assert ex.pending_orders[order.client_order_id].submit_ambiguous is True

    @pytest.mark.asyncio
    async def test_unsupported_lookup_parks_immediately(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A venue without client-id lookup parks without burning retries.

        Given: find_order_by_client_id raising NotImplementedError,
        When: _handle_ambiguous_submit runs,
        Then: Exactly one lookup attempt happens and the order parks.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=NotImplementedError("no lookup")
        )
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["unknown"]
        assert ex.exchange_client.find_order_by_client_id.await_count == 1

    @pytest.mark.asyncio
    async def test_all_attempts_failing_parks_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Unreachable verification parks the order after three attempts.

        Given: Every lookup raising (same outage as the submit),
        When: _handle_ambiguous_submit runs,
        Then: Three attempts are made and the order parks UNKNOWN.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(side_effect=TimeoutError())
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert statuses == ["unknown"]
        assert ex.exchange_client.find_order_by_client_id.await_count == 3

    @pytest.mark.asyncio
    async def test_found_open_flushes_orphans(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A live verified order flushes buffered orphan executions.

        Given: A FOUND-open verification result,
        When: _handle_ambiguous_submit resolves it,
        Then: Orphan flushing runs for the venue order id (normal
            acceptance semantics).
        """
        ex = self._executor(monkeypatch)
        ex._apply_buffered_execution = AsyncMock()
        orphan = _orphan_trade("ex-ver-3", "f1", cum_qty=0.1, last_qty=0.1, price=1.0)
        ex.orphaned_executions["ex-ver-3"] = [(orphan, 0.0)]
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-ver-3", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        ex._apply_buffered_execution.assert_awaited_once()
        assert ex._apply_buffered_execution.await_args.args[0] is orphan
        assert not ex.orphaned_executions

    @pytest.mark.asyncio
    async def test_found_terminal_drains_orphan_inline_before_reconcile(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A terminal verified order drains its orphan fill inline first.

        Given: A FOUND-CLOSED verification result with a buffered
            orphan execution for the venue order id,
        When: _handle_ambiguous_submit resolves it,
        Then: The buffered WS fill is processed synchronously BEFORE
            the REST reconciler runs — full fill fidelity (exec ids,
            fees) is preserved and no background task can interleave
            with the synthetic terminal projection.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-ver-4", status=base_module.ExchangeOrderStatusEnum.CLOSED, symbol="BTC-USD"
            )
        )
        call_order: list[str] = []

        async def record_execution(_execution: Any) -> None:
            call_order.append("orphan-fill")

        async def record_reconcile(*_args: Any) -> None:
            call_order.append("reconcile")

        async def record_correlated(*_args: Any) -> None:
            call_order.append("orphan-fill")

        ex._process_execution = record_execution
        ex._apply_correlated_execution = record_correlated
        ex._reconcile_disappeared_order = AsyncMock(side_effect=record_reconcile)
        orphan = SimpleNamespace(order_id="ex-ver-4", exec_type="trade")
        ex.orphaned_executions["ex-ver-4"] = [(orphan, 0.0)]
        order = make_order()
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        assert call_order == ["orphan-fill", "reconcile"]
        assert "ex-ver-4" not in ex.orphaned_executions

    @pytest.mark.asyncio
    async def test_verification_queries_the_core_order_id_not_the_error_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The venue is queried with the command's id, never the error's.

        Given: An ambiguous submit whose error object carries a
            DIFFERENT client_order_id from the core order — the exact
            shape a venue adapter produced when it substituted a
            fabricated idempotency key for a caller-supplied one,
        When: The verification round runs,
        Then: find_order_by_client_id is called with the CORE order's
            client_order_id and its instrument, never the error's id.

        This is the assertion that would have caught the substitution
        defect. The id on the error is context only; the executor
        resolves the order's fate by querying order.client_order_id, so
        an adapter that puts anything else on the wire leaves the venue
        holding an order under an identity nothing can ever look up.
        The two-consecutive-absence path then publishes a false
        REJECTED plus a sweep-exempting order_rejected row for an order
        that may be live and filling.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-ver-fid", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        order = make_order(client_order_id="core-id-1", instrument="BTC-USD")
        divergent = AmbiguousOrderSubmitError(
            client_order_id="fabricated-uuid4",
            instrument="BTC-USD",
            message="boom",
        )
        await ex._handle_ambiguous_submit(order, divergent)
        ex.exchange_client.find_order_by_client_id.assert_awaited_once_with("core-id-1", "BTC-USD")
        statuses = settled_statuses(ex)
        assert statuses == ["accepted"]

    @pytest.mark.asyncio
    async def test_echoed_client_id_adopts_instead_of_rejecting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A venue that echoes the id we sent gets adopted, not rejected.

        Given: A Kraken-shaped ambiguous submit where the correlation id
            DID reach the wire, so the venue lookup matches on the echo
            and returns the live order,
        When: The verification round runs,
        Then: The order is ADOPTED — accepted, exchange id mapped,
            ambiguous flag cleared — and no REJECTED is published and no
            durable order_rejected written.

        The regression pin for the omission defect. With no id on the
        wire the venue stores none, the echo double-check can never
        match, and the lookup answers None — contractually ABSENCE —
        which after two rounds fabricates a REJECTED for a live order
        and writes the very row that exempts the command from the
        unresolved-dispatched sweep.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-kraken-live",
                status=base_module.ExchangeOrderStatusEnum.OPEN,
                symbol="BTC-USD",
            )
        )
        order = make_order(client_order_id="core-id-2")
        await ex._handle_ambiguous_submit(order, self._ambiguous(order))
        statuses = settled_statuses(ex)
        assert "rejected" not in statuses
        assert statuses == ["accepted"]
        assert ex.client_by_exchange["ex-kraken-live"] == "core-id-2"
        assert ex.pending_orders["core-id-2"].submit_ambiguous is False
        recorded = [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]
        assert "order_rejected" not in recorded

    @pytest.mark.asyncio
    async def test_active_only_lookup_miss_still_parks_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A venue that cannot answer absence parks the order, unchanged.

        Given: A Walutomat-shaped lookup that raises NotImplementedError
            on any miss, because it can only scan ACTIVE orders and
            therefore cannot distinguish "never placed" from "placed and
            already filled",
        When: The verification round runs,
        Then: Verification returns False, the order parks UNKNOWN, and
            nothing terminal is published or written.

        This behaviour is DELIBERATELY unchanged by the correlation fix
        and the test documents that. Parking is the safe answer for a
        venue that cannot prove absence, but it is not self-healing: the
        engine holds its in-flight guard with no timeout valve, the park
        dies with the process, and the cross-restart sweep re-fails
        identically every cycle. An ambiguous Walutomat submit that
        filled therefore leaves a real unaccounted FX position. Closing
        that needs account-history plumbing and a scoping decision about
        what history can prove, which is a separate task — not something
        this fix should be read as having addressed.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=NotImplementedError("active-set scan only")
        )
        order = make_order(client_order_id="core-id-3")
        pending = base_module.PendingOrderState(request=order, submit_ambiguous=True)
        ex.pending_orders["core-id-3"] = pending
        resolved = await ex._verify_ambiguous_submit(order, pending, None)
        assert resolved is False
        assert ex.pending_orders["core-id-3"] is pending
        ex._record_venue_event.assert_not_awaited()
        ex._publish_order_status.assert_not_awaited()


class TestDuplicateSubmitGuard:
    """Replayed dispatches never reach the venue twice."""

    def _executor(self, monkeypatch: pytest.MonkeyPatch) -> Any:
        """Build a running executor with tracked submit-path mocks."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._execute_live_order = AsyncMock(return_value="ex-dup-1")
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        return ex

    @pytest.mark.parametrize(
        ("wallet", "venue", "mode"),
        [
            ("other", "kraken", "live"),
            (_INTENT_WALLET, "other", "live"),
            (_INTENT_WALLET, "kraken", "paper"),
        ],
    )
    async def test_duplicate_probe_requires_own_live_delivery(
        self, monkeypatch: pytest.MonkeyPatch, wallet: str, venue: str, mode: str
    ) -> None:
        """A valid CREATE must survive an unrelated legacy client ID collision.

        Given: A foreign event with the same client ID persisted before a restart.
        When: A fresh executor probes for prior delivery, then a matching event arrives.
        Then: Only the matching live event stops the request as a replay.
        """
        repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        try:
            ex = self._executor(monkeypatch)
            ex.wallet_public_id = _INTENT_WALLET
            ex.repository = repo
            order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
            now = datetime.now(UTC)
            event: VenueEventInsertRow = {
                "event_type": "order_accepted",
                "wallet_public_id": wallet,
                "shard_key": "kraken.BTC-USD.live",
                "exchange": venue,
                "mode": mode,
                "client_order_id": order.client_order_id,
                "instrument": order.instrument,
                "session_id": "session",
                "sequence_id": 1,
                "received_at": now,
                "timestamp": now,
            }
            await repo.insert_venue_event(event)
            assert not await ex._is_duplicate_submit(order)
            event.update(
                {
                    "wallet_public_id": _INTENT_WALLET,
                    "mode": "live",
                    "exchange": "kraken",
                    "sequence_id": 2,
                }
            )
            await repo.insert_venue_event(event)
            assert await ex._is_duplicate_submit(order)
        finally:
            await repo.engine.dispose()

    @pytest.mark.parametrize("event", ["order_breaker_open", "order_interlock_blocked", None])
    async def test_paper_duplicate_keeps_legacy_evidence_lookup(self, event: str | None) -> None:
        """Paper duplicates retain their existing non-live evidence path.

        Given: A simulated order with optional local refusal evidence.
        When: A repeated dispatch reaches the executor.
        Then: Its refusal is discoverable without a live command or guard.
        """
        executor = DummyExecutor(MergedDummyClient())
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_venue_event = AsyncMock(side_effect=lambda _, kind: kind == event)
        order = make_order(exchange="paper", mode="paper")
        observed = await executor._replayed_submit_evidence(order, repo)
        assert observed == (frozenset({event}) if event else frozenset())

    @pytest.mark.asyncio
    async def test_pending_duplicate_is_dropped_and_state_preserved(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A same-process replay never overwrites live pending state.

        Given: A parked-UNKNOWN pending entry with fill tracking for
            the client id,
        When: A replayed dispatch of the same id arrives,
        Then: Nothing is published, the venue is never called, and the
            ORIGINAL entry object with its ambiguous/fill state
            survives untouched.
        """
        ex = self._executor(monkeypatch)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        original = base_module.PendingOrderState(request=order)
        original.submit_ambiguous = True
        original.last_seen_cum_qty = 0.7
        ex.pending_orders[order.client_order_id] = original
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()
        survivor = ex.pending_orders[order.client_order_id]
        assert survivor is original
        assert survivor.submit_ambiguous is True
        assert survivor.last_seen_cum_qty == pytest.approx(0.7)

    @pytest.mark.asyncio
    async def test_unhealed_accept_duplicate_is_dropped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An accepted order awaiting durable heal blocks its replay.

        Given: The client id queued in _unhealed_accept_events with no
            pending entry (terminal fill popped it),
        When: A replayed dispatch arrives,
        Then: The command is dropped silently.
        """
        ex = self._executor(monkeypatch)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        ex._unhealed_accept_events[order.client_order_id] = {"event_type": "order_accepted"}
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_durable_evidence_drops_crash_replay(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A fresh process drops a replay backed by venue-event evidence.

        Given: Empty in-memory state and a repository reporting durable
            submit evidence for the id,
        When: The crash-replayed dispatch arrives,
        Then: The command is dropped before any publish or venue call.
        """
        ex = self._executor(monkeypatch)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence = AsyncMock(return_value=True)
        repo.has_venue_event = AsyncMock(return_value=False)
        ex.repository = repo
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        repo.has_order_submit_evidence.assert_awaited_once_with(
            GuardKey(ex.wallet_public_id, "kraken", order.client_order_id)
        )
        ex._publish_order_status.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_breaker_evidence_replay_reruns_disposition(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A replay with breaker-open evidence reruns the terminal release.

        Given: Durable evidence whose breaker probe answers True (an
            executor crashed between the breaker event write and the
            REJECTED publish — the in-memory retry queue died with it),
        When: The redispatched frame arrives,
        Then: Instead of a silent drop the disposition reruns
            idempotently — no duplicate event write, the command row
            CAS-es FAILED, and REJECTED publishes so the engine intent
            releases deterministically; the venue is never touched.
        """
        ex = self._executor(monkeypatch)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence = AsyncMock(return_value=True)
        repo.has_venue_event = AsyncMock(return_value=True)
        _given_durable_intent(ex, _durable_command(), repository=repo)
        ex._require_dispatch_guard = AsyncMock(
            side_effect=DispatchAlreadyDeliveredError(frozenset({"order_breaker_open"}))
        )
        repo.advance_trade_command_lifecycle = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        ex._record_venue_event.assert_not_awaited()
        statuses = settled_statuses(ex)
        assert statuses == ["rejected"]
        ex._execute_live_order.assert_not_awaited()

    @pytest.mark.parametrize("reason", [None, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED])
    async def test_interlock_evidence_replay_reruns_disposition(
        self, monkeypatch: pytest.MonkeyPatch, reason: str | None
    ) -> None:
        """A replay with interlock-blocked evidence reruns the terminal release.

        Given: Durable evidence whose breaker probe answers False but the
            interlock probe answers True (an executor crashed between the
            interlock event write and the REJECTED publish — the in-memory
            retry queue died with it),
        When: The redispatched frame arrives,
        Then: Instead of a silent drop the disposition reruns idempotently
            — no duplicate event write, the command row CAS-es FAILED, and
            REJECTED publishes so the engine intent releases; the venue is
            never touched.
        """
        ex = self._executor(monkeypatch)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence = AsyncMock(return_value=True)

        async def _has_event(_cid: str, event_type: str) -> bool:
            return event_type == "order_interlock_blocked"

        repo.has_venue_event = AsyncMock(side_effect=_has_event)
        _given_durable_intent(ex, _durable_command(), repository=repo)
        ex._require_dispatch_guard = AsyncMock(
            side_effect=DispatchAlreadyDeliveredError(frozenset({"order_interlock_blocked"}))
        )
        repo.advance_trade_command_lifecycle = AsyncMock(return_value=True)
        repo.get_order_lifecycle_events = AsyncMock(
            return_value=[
                {"event_type": "order_created", "error": None},
                {"event_type": "order_interlock_blocked", "error": "order_interlock_blocked"},
                {"event_type": "order_interlock_blocked", "error": None},
                {
                    "event_type": "order_interlock_blocked",
                    "wallet_public_id": _INTENT_WALLET,
                    "exchange": "kraken",
                    "mode": "live",
                    "error": reason,
                },
            ]
        )
        ex._record_venue_event = AsyncMock()
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        ex._record_venue_event.assert_not_awaited()
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["rejected"]
        assert ex._publish_order_status.await_args.kwargs["reason"] == (
            reason or "live_trading_mode_unavailable"
        )
        ex._execute_live_order.assert_not_awaited()

    @pytest.mark.parametrize(
        ("price", "mark", "wire_refusal"),
        [
            (25_000.0, 24_000.0, None),
            (25_001.0, 24_000.0, None),
            (12_000.0, 25_000.0, None),
            (25_000.0, 24_000.0, OrderLimitPriceUnconfirmedError),
            (25_000.0, 24_000.0, OrderNotionalWireBoundError),
        ],
    )
    async def test_live_executor_caps_full_leveraged_sell_before_venue(
        self,
        monkeypatch: pytest.MonkeyPatch,
        price: float,
        mark: float,
        wire_refusal: type[OrderLimitPriceUnconfirmedError | OrderNotionalWireBoundError] | None,
    ) -> None:
        """Leverage and an unattributed sell do not reduce its EUR notional.

        Given: A leveraged sell with durable matching intent.
        When: It reaches the executor at or above the cap, or price formatting raises the limit.
        Then: Only the proven bound permits submission, and any refusal is durable.
        """
        executor = MergedDummyExecutor()
        executor.running = True
        _enable_live_trading(executor, check_notional=True)
        monkeypatch.setattr(base_module, "is_tradeable", lambda _symbol, _venue: True)
        submit = AsyncMock(
            return_value=MagicMock(id="ex-live", db_order_id=None, db_order_public_id=None)
        )
        if wire_refusal:
            submit.side_effect = wire_refusal("Wire terms would round up")
        status = AsyncMock(return_value=True)
        event = AsyncMock()
        executor.exchange_client = MagicMock(spec=MergedDummyClient, create_order=submit)
        monkeypatch.setattr(base_module, "require_unrotated_submit", AsyncMock(return_value=False))
        monkeypatch.setattr(executor, "_publish_order_status", status)
        monkeypatch.setattr(executor, "_record_venue_event", event)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence.return_value = False
        repo.has_venue_event.return_value = False
        repo.get_active_setting_value.side_effect = lambda key: (LIVE_NOTIONAL_DEFAULTS[key], False)
        session = repo.session.return_value.__aenter__.return_value
        session.execute = AsyncMock(return_value=MagicMock(one_or_none=lambda: ("false", False)))
        repo.get_active_latest_1m_candle_price.return_value = sell_limit_mark(mark)
        repo.get_instrument_public_id_by_symbol.return_value = "btc-eur"
        repo.get_active_instrument_valuation_metadata.return_value = {
            "exchange": "kraken",
            "base": "BTC",
            "quote": "EUR",
            "spec": None,
        }
        repo.advance_trade_command_lifecycle.return_value = True
        command = _durable_command(
            material={"instrument": "BTC-EUR", "side": "sell", "quantity": 0.001, "price": price},
        )
        command["leverage"] = 5
        _given_durable_intent(executor, command, repository=repo, check_notional=True)
        monkeypatch.setattr(
            executor, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
        )
        order = make_order(
            exchange="kraken",
            mode="live",
            instrument="BTC-EUR",
            side="sell",
            quantity=0.001,
            price=price,
            leverage=5,
            wallet_public_id=_INTENT_WALLET,
        )
        await executor._process_order(order)
        if price == 25_000 and not wire_refusal:
            submitted = submit.await_args
            assert submitted is not None
            assert submitted.args[0].leverage == 5
            assert submitted.args[0].enforce_notional_bound
        else:
            if wire_refusal:
                submit.assert_awaited_once()
            else:
                submit.assert_not_awaited()
            recorded = event.await_args
            assert recorded is not None
            assert recorded.args[0]["event_type"] == "order_interlock_blocked"
            assert recorded.args[0]["error"] == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
            assert (
                repo.advance_trade_command_lifecycle.await_args.kwargs["last_error"]
                == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
            )
            status.assert_awaited_with(order, "rejected", reason=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)

    @pytest.mark.parametrize(
        ("leverage", "refusal"),
        [(5, None), (None, None), (5, LIVE_HALT_LATCHED), (5, LIVE_HALT_STATE_UNAVAILABLE)],
    )
    async def test_final_live_halt_recheck_and_native_reduce_only(
        self, monkeypatch: pytest.MonkeyPatch, leverage: int | None, refusal: str | None
    ) -> None:
        """Use fresh latch evidence at the last venue boundary.

        Given: A cash or leveraged order backed by matching durable intent.
        When: Final pricing completes and the latch admits a reduction or refuses it.
        Then: The latch judges the exact terms, which reach the venue unchanged, and no
            refused order is sent.
        """
        executor = MergedDummyExecutor()
        command = _durable_command(material={"side": "sell"})
        command["leverage"] = leverage
        command["reduce_only"] = leverage is not None
        _given_durable_intent(executor, command)
        check_notional = AsyncMock()
        monkeypatch.setattr(executor, "_require_final_live_notional", check_notional)
        monkeypatch.setattr(
            executor,
            "_require_live_halt_clear",
            ExchangeExecutorService._require_live_halt_clear.__get__(executor),
        )
        submit = AsyncMock(return_value=MagicMock(id="venue-order", db_order_id=None))
        executor.exchange_client = MagicMock(spec=MergedDummyClient, create_order=submit)
        order = make_order(
            exchange="kraken",
            mode="live",
            side="sell",
            leverage=leverage,
            reduce_only=leverage is not None,
            wallet_public_id=_INTENT_WALLET,
        )

        async def admitted(repository: Repository, order: LiveHaltOrder) -> bool:
            """Provide fresh latch evidence after the final pricing check finishes."""
            check_notional.assert_awaited_once()
            assert (order.side, order.leverage) == ("sell", leverage)
            assert order.reduce_only is (leverage is not None)
            assert repository is executor.repository
            if refusal:
                raise LiveSubmitRefusalError(refusal)
            return True

        monkeypatch.setattr(base_module, "require_live_halt_admission", admitted)
        if refusal:
            with pytest.raises(LiveSubmitRefusalError, match=refusal):
                await executor._execute_live_order(order)
            submit.assert_not_awaited()
        else:
            assert await executor._execute_live_order(order) == "venue-order"
            sent = submit.await_args
            assert sent is not None and sent.args[0].reduce_only is (leverage is not None)

    @pytest.mark.parametrize("exchange", ["paper", "kraken"])
    async def test_live_halt_requires_storage_only_for_live_venue(self, exchange: str) -> None:
        """Keep paper execution available during live halt storage failures.

        Given: An executor with no repository.
        When: A request reaches the final halt gate for paper or a live venue.
        Then: Paper is exempt and the live venue fails closed.
        """
        executor = MergedDummyExecutor()
        executor.repository = None
        order = make_order()
        if exchange == "paper":
            await executor._require_live_halt_clear(order, exchange)
            return
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
            await executor._require_live_halt_clear(order, exchange)

    @pytest.mark.parametrize("author", ["direct", "legacy-plan", "missing-plan", "missing-manual"])
    async def test_live_executor_requires_current_principal_caps(self, author: str) -> None:
        """Refuse an attributed live order after losing its caps row.

        Given: A user-authored order, including a retained child missing frame attribution.
        When: Current cap evidence or legacy plan attribution is absent.
        Then: The final executor check refuses the order.
        """
        executor = MergedDummyExecutor()
        repo = MagicMock(spec=SQLAlchemyRepository)
        executor.repository = repo
        order = make_order(exchange="kraken", mode="live")
        command = _durable_command()
        command["source_surface"] = "rest" if author == "missing-manual" else "strategy"
        if author in {"legacy-plan", "missing-plan"}:
            command["plan_public_id"] = "plan"
        if author == "direct":
            order = order.model_copy(update={"user_public_id": "person"})
        repo.get_active_create_command_by_client_order_id.return_value = command
        repo.get_execution_plan.return_value = (
            {"created_by_user_id": "person"} if author == "legacy-plan" else None
        )
        repo.get_user_trading_caps.return_value = None
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAPS_ROW_REQUIRED):
            await executor._require_final_live_notional(order, "kraken")
        repo.get_active_setting_value.assert_not_awaited()

    @pytest.mark.parametrize("has_repository", [True, False])
    async def test_live_executor_refuses_missing_durable_notional_context(
        self, has_repository: bool
    ) -> None:
        """Stop the final submit when the verified intent becomes unavailable.

        Given: A request without an accessible repository or current command row.
        When: The final risk check tries to prove the live notional bound.
        Then: It raises the durable notional refusal.
        """
        executor = MergedDummyExecutor()
        if has_repository:
            repo = MagicMock(spec=SQLAlchemyRepository)
            repo.get_active_create_command_by_client_order_id.return_value = None
            executor.repository = repo
        order = make_order(exchange="kraken", mode="live")
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
            await executor._require_final_live_notional(order, "kraken")

    @pytest.mark.asyncio
    async def test_no_evidence_proceeds_with_normal_submit(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A fresh command with clean history submits normally.

        Given: A repository reporting no durable evidence,
        When: The dispatch arrives,
        Then: The full submit flow runs (SUBMITTED then ACCEPTED).
        """
        ex = self._executor(monkeypatch)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence = AsyncMock(return_value=False)
        ex.repository = repo
        _given_durable_intent(ex, _durable_command("c1"), repository=ex.repository)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        ex._execute_live_order.assert_awaited_once()
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_starts_and_accepts_live_order_without_vpn(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Start the order path with a private catalog load and an absent VPN.

        Given: A Spot executor with no VPN pool and a valid durable order.
        When: Startup loads the market catalog and dispatches the order task.
        Then: Catalog discovery goes direct and the executor publishes acceptance.
        """
        reset_egress_pool()
        ex = self._executor(monkeypatch)
        ex.running = False
        ex._settings_service.get_setting = MagicMock(return_value=False)
        client = KrakenExchangeClient()
        ex.exchange_client = client
        ex.repository = MagicMock(spec=SQLAlchemyRepository)
        ex.repository.has_order_submit_evidence = AsyncMock(return_value=False)
        _given_durable_intent(ex, _durable_command("c1"), repository=ex.repository)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")

        def load_markets() -> dict[str, object]:
            """Record that market discovery has the executor identity and a direct session."""
            identity = current_egress_identity()
            assert identity is not None
            assert identity.owner == "executor"
            assert identity.traffic_class == "private"
            assert not client._ccxt_client.session.proxies
            return {}

        monkeypatch.setattr(client._ccxt_client, "load_markets", load_markets)
        monkeypatch.setattr(ex, "_initialize_execution_client", AsyncMock(return_value=False))
        monkeypatch.setattr(ex, "_prepare_connected_execution_source", AsyncMock())
        monkeypatch.setattr(ex, "_recover_pending_orders", AsyncMock())
        monkeypatch.setattr(
            ex,
            "_create_supervised_tasks",
            lambda _ws: [asyncio.create_task(ex._process_order(order))],
        )
        await ex.start()

        assert get_egress_pool() is None
        assert ex.running
        assert [c.args[1] for c in ex._publish_order_status.await_args_list] == [
            "submitted",
            "accepted",
        ]
        ex._execute_live_order.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_non_sqlalchemy_repository_requires_matching_material(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A non-SQL backend still supplies explicit durable material proof.

        Given: A Repository contract double with fixed matching intent proof,
        When: The dispatch arrives,
        Then: The submit proceeds after the same material proof boundary.
        """
        ex = self._executor(monkeypatch)
        ex.repository = MagicMock(spec=Repository)
        _given_durable_intent(ex, _durable_command("c1"), repository=ex.repository)
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_evidence_check_failure_drops_fail_closed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failing durable check drops the command, never submits.

        Given: The evidence query raising (DB blip),
        When: The dispatch arrives,
        Then: FAIL-CLOSED — dropped with an ERROR log; a true duplicate
            would double a MARKET position while a fresh command
            re-emits via the engine timeout valve.
        """
        ex = self._executor(monkeypatch)
        repo = MagicMock(spec=SQLAlchemyRepository)
        repo.has_order_submit_evidence = AsyncMock(side_effect=RuntimeError("db down"))
        ex.repository = repo
        order = make_order(wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live")
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()


class TestStaleCommandGate:
    """Outage-backlog frames reject before any venue call."""

    def _executor(self, monkeypatch: pytest.MonkeyPatch, ttl: float = 30.0) -> Any:
        """Build a running executor with the TTL configured.

        The venue client answers authoritative absence by default so
        the reject path is reachable; adoption/unverifiable tests
        override the lookup.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex.settings = SimpleNamespace(trade_command_dispatch_ttl_s=ttl)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._execute_live_order = AsyncMock(return_value="ex-stale-1")
        ex.exchange_client = MagicMock()
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        return ex

    @pytest.mark.asyncio
    async def test_stale_frame_rejects_before_venue(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A frame older than the TTL rejects without touching the venue.

        Given: An order whose signaled_at is far beyond the TTL,
        When: _process_order runs,
        Then: REJECTED publishes with a stale-command venue event and
            create_order is never reached; no pending entry appears.
        """
        ex = self._executor(monkeypatch)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["rejected"]
        event = ex._record_venue_event.await_args.args[0]
        assert event["event_type"] == "order_rejected"
        assert "stale command" in event["error"]
        ex._execute_live_order.assert_not_awaited()
        assert order.client_order_id not in ex.pending_orders
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_stale_reject_publish_failure_writes_no_terminal_event(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed REJECTED publish never records the terminal row.

        Given: A stale frame with verified venue absence whose REJECTED
            publish returns False,
        When: _process_order runs,
        Then: The frame is consumed WITHOUT an order_rejected venue
            event — a terminal row before a confirmed publish would
            exempt the command from the dispatched-verification sweep
            while the engine guard stays held forever.
        """
        ex = self._executor(monkeypatch)
        ex._publish_order_status = AsyncMock(return_value=False)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        ex._record_venue_event.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()
        assert order.client_order_id not in ex.pending_orders
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_fresh_frame_proceeds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A frame inside the TTL submits normally."""
        ex = self._executor(monkeypatch)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=1),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_frame_without_age_anchor_proceeds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Legacy frames without signaled_at skip the gate."""
        ex = self._executor(monkeypatch)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=None, wallet_public_id=_INTENT_WALLET, exchange="kraken", mode="live"
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_disabled_ttl_proceeds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """TTL <= 0 disables the gate entirely."""
        ex = self._executor(monkeypatch, ttl=0.0)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=9000),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_unparseable_settings_disable_gate(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Absent or non-numeric settings disable the gate rather than crash.

        Given: Settings lacking the TTL attribute, then carrying a
            non-numeric value,
        When: A very old frame arrives in each case,
        Then: The gate stays disabled and the submit proceeds.
        """
        ex = self._executor(monkeypatch)
        ex.settings = SimpleNamespace()
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=9000),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        ex._publish_order_status.reset_mock()
        ex.settings = SimpleNamespace(trade_command_dispatch_ttl_s="not-a-number")
        ex.pending_orders.clear()
        _given_durable_intent(ex, _durable_command("c-unparse-2"))
        await ex._process_order(
            make_order(
                client_order_id="c-unparse-2",
                wallet_public_id=_INTENT_WALLET,
                exchange="kraken",
                mode="live",
            )
        )
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["submitted", "accepted"]
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_stale_duplicate_drops_silently_not_rejected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The duplicate guard outranks the stale gate — ordering invariant.

        Given: A stale frame whose client id is already pending (a
            replayed dispatch of a live order),
        When: _process_order runs,
        Then: It drops SILENTLY as a duplicate — TTL-rejecting it would
            publish REJECTED for a possibly-live order (exactly the
            fabricated-terminal-state failure the UNKNOWN state exists
            to prevent).
        """
        ex = self._executor(monkeypatch)
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._record_venue_event.assert_not_awaited()
        cast(
            MagicMock, ex.repository
        ).require_consistent_trade_command_material.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stale_replay_of_placed_order_is_adopted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stale frame whose order EXISTS on the venue adopts, never rejects.

        Given: A stale frame and the venue answering with a live order
            for the client id (crash-window replay whose unknown-event
            durable write also failed — no evidence for the duplicate
            guard),
        When: _process_order runs,
        Then: The order is adopted as accepted; REJECTED never appears.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-stale-live",
                status=base_module.ExchangeOrderStatusEnum.OPEN,
                symbol="BTC-USD",
            )
        )
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = [c.args[1] for c in ex._publish_order_status.await_args_list]
        assert statuses == ["accepted"]
        accepted_kwargs = ex._publish_order_status.await_args_list[0].kwargs
        assert accepted_kwargs.get("reason") == "adopted"
        assert ex.client_by_exchange["ex-stale-live"] == order.client_order_id
        ex._execute_live_order.assert_not_awaited()
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_stale_unverifiable_drops_silently(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An unverifiable stale frame drops without fabricating REJECTED.

        Given: A stale frame and a venue lookup that raises (outage or
            unsupported venue),
        When: _process_order runs,
        Then: Nothing publishes — rejecting without venue truth could
            fabricate a terminal state for a live order; the reconciler
            WARN and engine valve cover the silence.
        """
        ex = self._executor(monkeypatch)
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=NotImplementedError("no lookup")
        )
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._record_venue_event.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_stale_without_exchange_client_drops_silently(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stale frame with no venue client to ask drops silently."""
        ex = self._executor(monkeypatch)
        ex.exchange_client = None
        _given_durable_intent(ex, _durable_command("c1"))
        order = make_order(
            signaled_at=datetime.now(tz=UTC) - timedelta(seconds=300),
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        ex._publish_order_status.assert_not_awaited()
        ex._record_venue_event.assert_not_awaited()
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


class TestSupervisedExecutionStream:
    """Tests for the execution-stream supervisor respawn semantics."""

    def _executor(self) -> Any:
        """Build a running executor with a streaming-capable client stub."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = MagicMock()
        ex.exchange_client.supports_websocket_executions = True
        ex._sleep_with_jitter = AsyncMock()
        return ex

    @pytest.mark.asyncio
    async def test_respawns_after_deaths_then_propagates_cancel(self) -> None:
        """Death by exception and clean return both respawn; cancel exits.

        Given: A handler that dies twice (exception, then clean return)
            and is then cancelled,
        When: The supervisor runs,
        Then: It respawns after each death with doubled backoff, counts
            both respawns, and lets CancelledError propagate.
        """
        ex = self._executor()
        ex._execution_handler = AsyncMock(
            side_effect=[ConnectionError("ws lost"), None, asyncio.CancelledError()]
        )
        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_execution_stream()
        assert ex._execution_handler.await_count == 3
        sleep_args = [c.args[0] for c in ex._sleep_with_jitter.await_args_list]
        assert sleep_args == [1.0, 2.0]
        assert ex._exec_stream_restarts == 2

    @pytest.mark.asyncio
    async def test_not_implemented_exits_permanently(self) -> None:
        """A venue that cannot stream executions stops supervision for good.

        Given: A handler raising NotImplementedError,
        When: The supervisor runs,
        Then: It returns after one attempt with no backoff sleep and no
            respawn count.
        """
        ex = self._executor()
        ex._execution_handler = AsyncMock(side_effect=NotImplementedError())
        await ex._supervise_execution_stream()
        assert ex._execution_handler.await_count == 1
        ex._sleep_with_jitter.assert_not_awaited()
        assert ex._exec_stream_restarts == 0

    @pytest.mark.asyncio
    async def test_exits_when_not_running(self) -> None:
        """Shutdown before the first attempt never touches the handler."""
        ex = self._executor()
        ex.running = False
        ex._execution_handler = AsyncMock()
        await ex._supervise_execution_stream()
        ex._execution_handler.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exits_when_client_missing(self) -> None:
        """A missing exchange client makes supervision pointless."""
        ex = self._executor()
        ex.exchange_client = None
        ex._execution_handler = AsyncMock()
        await ex._supervise_execution_stream()
        ex._execution_handler.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exits_when_ws_unsupported(self) -> None:
        """A venue without WS executions support exits the supervisor."""
        ex = self._executor()
        ex.exchange_client.supports_websocket_executions = False
        ex._execution_handler = AsyncMock()
        await ex._supervise_execution_stream()
        ex._execution_handler.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_clean_return_after_stop_exits_without_respawn(self) -> None:
        """A clean handler return during shutdown is not treated as death.

        Given: A handler whose pass ends because running was cleared,
        When: The supervisor inspects the clean return,
        Then: It exits without logging a respawn or sleeping.
        """
        ex = self._executor()

        async def stop_and_return() -> None:
            ex.running = False

        ex._execution_handler = AsyncMock(side_effect=stop_and_return)
        await ex._supervise_execution_stream()
        ex._sleep_with_jitter.assert_not_awaited()
        assert ex._exec_stream_restarts == 0

    @pytest.mark.asyncio
    async def test_backoff_doubles_to_cap(self) -> None:
        """Backoff follows 1,2,4,...,cap and stays at the cap.

        Given: A handler that keeps dying,
        When: Eight respawns happen,
        Then: Sleeps follow the doubling schedule capped at 60s.
        """
        ex = self._executor()
        ex._execution_handler = AsyncMock(side_effect=ConnectionError("down"))
        sleeps: list[float] = []

        async def record_sleep(delay_s: float) -> None:
            sleeps.append(delay_s)
            if len(sleeps) >= 8:
                ex.running = False

        ex._sleep_with_jitter = AsyncMock(side_effect=record_sleep)
        await ex._supervise_execution_stream()
        assert sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0]

    @pytest.mark.asyncio
    async def test_healthy_runtime_resets_backoff(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A long-lived stream's death restarts backoff from the initial value.

        Given: Two quick deaths (backoff grows to 4s), then a stream that
            lived past the healthy-runtime threshold,
        When: The third death is handled,
        Then: The backoff resets to the initial 1s instead of continuing
            the doubling from the old incident.
        """
        ex = self._executor()
        ex._execution_handler = AsyncMock(side_effect=ConnectionError("down"))
        clock = iter([0.0, 1.0, 10.0, 11.0, 20.0, 321.0])
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
        sleeps: list[float] = []

        async def record_sleep(delay_s: float) -> None:
            sleeps.append(delay_s)
            if len(sleeps) >= 3:
                ex.running = False

        ex._sleep_with_jitter = AsyncMock(side_effect=record_sleep)
        await ex._supervise_execution_stream()
        assert sleeps == [1.0, 2.0, 1.0]

    @pytest.mark.asyncio
    async def test_sleep_with_jitter_bounds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Jitter scales the delay within ±20 percent.

        Given: random.random pinned to its extremes,
        When: _sleep_with_jitter runs,
        Then: The actual sleep argument is delay*1.2 and delay*0.8.
        """
        ex: Any = MergedDummyExecutor()
        recorded: list[float] = []

        async def fake_sleep(delay: float) -> None:
            recorded.append(delay)

        monkeypatch.setattr(base_module.asyncio, "sleep", fake_sleep)
        monkeypatch.setattr(base_module.random, "random", lambda: 1.0)
        await ex._sleep_with_jitter(10.0)
        monkeypatch.setattr(base_module.random, "random", lambda: 0.0)
        await ex._sleep_with_jitter(10.0)
        assert recorded == [pytest.approx(12.0), pytest.approx(8.0)]

    @pytest.mark.asyncio
    async def test_start_spawns_supervisor_not_bare_handler(self) -> None:
        """start() wires the stream through the supervisor task."""
        ex: Any = MergedDummyExecutor()
        assert hasattr(ex, "_supervise_execution_stream")
        assert hasattr(ex, "_exec_stream_restarts")
        assert ex._exec_stream_restarts == 0


class TestFillDedupe:
    """Tests for the executor-level fill dedupe gate."""

    def _executor(self, quantity: float = 2.0) -> tuple[Any, Any]:
        """Build a running executor with one pending order mapped to ex1."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=quantity)
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex._publish_execution = AsyncMock()
        ex._record_venue_event = AsyncMock()
        return ex, order

    @staticmethod
    def _fill(
        exec_id: str | None,
        last_qty: float | None,
        cum_qty: float | None,
        last_price: float | None = 100.0,
        order_status: Any = None,
    ) -> SimpleNamespace:
        """Build a minimal execution frame correlated to ex1."""
        return SimpleNamespace(
            order_id="ex1",
            exec_type="trade",
            exec_id=exec_id,
            order_status=order_status,
            cum_qty=cum_qty,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=last_qty,
            last_price=last_price,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )

    @pytest.mark.asyncio
    async def test_duplicate_exec_id_dropped_futures_shape(self) -> None:
        """The same delta fill redelivered (no cum_qty) books exactly once.

        Given: A futures-shaped fill (fill_id, last_qty, no cum_qty)
            delivered twice,
        When: Both frames are processed,
        Then: One publish, one venue event, and the cumulative advances
            once — the redelivery is absorbed by the exec-id LRU.
        """
        ex, order = self._executor()
        await ex._process_execution(self._fill("f1", 0.5, None))
        await ex._process_execution(self._fill("f1", 0.5, None))
        assert ex._publish_execution.await_count == 1
        assert ex._record_venue_event.await_count == 1
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5

    @pytest.mark.asyncio
    async def test_replayed_cum_dropped_with_fresh_exec_id(self) -> None:
        """A non-advancing cum_qty is dropped even under a new exec id.

        Given: A spot-shaped fill published, then a replay carrying the
            same cumulative under a NEVER-seen exec id,
        When: The replay is processed,
        Then: The cum-monotonic guard drops it — this is the cross-key
            hole the exec-id LRU alone cannot close.
        """
        ex, order = self._executor()
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        await ex._process_execution(self._fill("b2", 0.5, 0.5))
        assert ex._publish_execution.await_count == 1
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5

    @pytest.mark.asyncio
    async def test_advancing_fill_passes(self) -> None:
        """A genuinely advancing cumulative is published normally."""
        ex, order = self._executor(quantity=3.0)
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        await ex._process_execution(self._fill("a2", 0.5, 1.0))
        assert ex._publish_execution.await_count == 2
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 1.0

    @pytest.mark.asyncio
    async def test_status_only_frame_passes_despite_seen_exec_id(self) -> None:
        """Terminal status frames carry no quantity and are never deduped.

        The frame carries a TERMINAL venue status so it reaches the fill path
        (a non-terminal quantity-less ack is intercepted as a lifecycle
        acknowledgement upstream and never reaches dedup).
        """
        ex, _order = self._executor()
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        await ex._process_execution(
            self._fill("a1", None, None, order_status=ExchangeOrderStatusEnum.CLOSED)
        )
        assert ex._publish_execution.await_count == 2

    @pytest.mark.asyncio
    async def test_malformed_real_fill_aborts_whole_booking(self) -> None:
        """A real fill with a zero price is dropped entirely, never booked.

        Given: a real fill frame (positive durable size) whose price is
            zero (the production poison shape),
        When: the fill is processed,
        Then: the writer bulwark (S5.4 P0-4) aborts the whole booking —
            no durable venue row is written AND nothing is published to
            the engine, so neither the durable plane nor the live
            position is poisoned; the order stays pending for
            reconciliation.
        """
        ex, order = self._executor()
        await ex._process_execution(self._fill("a1", 0.5, 0.5, last_price=0.0))
        assert ex._record_venue_event.await_count == 0
        assert ex._publish_execution.await_count == 0
        assert order.client_order_id in ex.pending_orders

    @pytest.mark.asyncio
    async def test_negative_delta_fill_aborts_before_publish(self) -> None:
        """A negative published delta never reaches the engine's fold.

        Given: a delta-only fill frame whose last_qty is negative (a
            futures bust / correction shape),
        When: the fill is processed,
        Then: the booking aborts before both the durable write AND the
            publish — a negative delta would spuriously reduce the live
            position with no economics guard on the engine side (S5.4
            review MAJOR: the abort must cover the non-positive quadrant,
            not only durable_size > 0).
        """
        ex, order = self._executor()
        await ex._process_execution(self._fill("a1", -0.5, None))
        assert ex._record_venue_event.await_count == 0
        assert ex._publish_execution.await_count == 0
        assert order.client_order_id in ex.pending_orders

    @pytest.mark.asyncio
    async def test_nonfinite_cumulative_fill_aborts_before_publish(self) -> None:
        """A NaN cumulative resolves to a NaN published delta and is aborted.

        Given: a cum-carrying fill frame whose cum_qty is NaN,
        When: the fill is processed,
        Then: the booking aborts before the publish — a NaN published
            delta would fold the live position to NaN for the process
            lifetime.
        """
        ex, order = self._executor()
        await ex._process_execution(self._fill("a1", None, float("nan")))
        assert ex._record_venue_event.await_count == 0
        assert ex._publish_execution.await_count == 0
        assert order.client_order_id in ex.pending_orders

    @pytest.mark.asyncio
    async def test_status_only_frame_writes_no_zero_size_row(self) -> None:
        """A terminal status frame publishes but never writes a zero-size fill row.

        Given: a real fill followed by a terminal-status frame (no last_qty,
            no cum_qty — zero durable size),
        When: both are processed,
        Then: both publish (the terminal status reaches the engine) but only
            the real fill writes a durable row — the zero-size status frame is
            suppressed so recovery never sees a malformed zero-size fill
            (S5.4 P0-4 Guard 2). A non-terminal quantity-less ack instead takes
            the lifecycle-ack path and publishes nothing.
        """
        ex, _order = self._executor()
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        await ex._process_execution(
            self._fill("a1", None, None, order_status=ExchangeOrderStatusEnum.CLOSED)
        )
        assert ex._publish_execution.await_count == 2
        assert ex._record_venue_event.await_count == 1

    def test_fill_economics_sound_branches(self) -> None:
        """The writer soundness helper rejects each malformed shape."""
        sound = base_module.ExchangeExecutorService._fill_economics_sound
        assert sound(0.5, 100.0, "buy") is True
        assert sound(0.5, 100.0, "SELL") is True
        assert sound(0.0, 100.0, "buy") is False
        assert sound(-1.0, 100.0, "buy") is False
        assert sound(0.5, 0.0, "buy") is False
        assert sound(0.5, -1.0, "buy") is False
        assert sound(0.5, float("nan"), "buy") is False
        assert sound(float("inf"), 100.0, "buy") is False
        assert sound(0.5, 100.0, "long") is False
        assert sound(0.5, 100.0, "") is False

    def test_published_fill_harmful_branches(self) -> None:
        """The published-delta harm check gates each publish-side shape."""
        ex = self._executor()[0]

        def fill(last_size: float, last_price: float = 100.0, side: str = "buy") -> Any:
            return SimpleNamespace(last_size=last_size, last_price=last_price, side=side)

        assert ex._published_fill_harmful(fill(0.5)) is False
        assert ex._published_fill_harmful(fill(0.0, last_price=0.0)) is False
        assert ex._published_fill_harmful(fill(-0.5)) is True
        assert ex._published_fill_harmful(fill(float("nan"))) is True
        assert ex._published_fill_harmful(fill(float("inf"))) is True
        assert ex._published_fill_harmful(fill(0.5, last_price=0.0)) is True
        assert ex._published_fill_harmful(fill(0.5, side="long")) is True

    @pytest.mark.asyncio
    async def test_failed_publish_keeps_redelivery_alive(self) -> None:
        """Neither dedupe key survives a publisher send failure.

        Given: A first delivery whose REAL _publish_execution reports
            failure because msg_publisher.send raised,
        When: The venue redelivers the same fill,
        Then: Nothing was committed (publish watermark unmoved, exec id
            unregistered), so the redelivery is processed and published
            instead of being mistaken for a replay; the redelivery's
            durable gap is zero, and the writer bulwark (S5.4 P0-4)
            SUPPRESSES that zero-size durable row rather than persisting a
            malformed fill that recovery would later quarantine — so only
            the first, non-zero row reaches the durable plane.
        """
        ex, order = self._executor()
        del ex._publish_execution
        ex.msg_publisher = SimpleNamespace(
            send=AsyncMock(side_effect=[RuntimeError("zmq down"), None])
        )
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.0
        assert "a1" not in ex._seen_exec_ids
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex.msg_publisher.send.await_count == 2
        assert "a1" in ex._seen_exec_ids
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5
        durable_sizes = [c.args[0]["fill_size"] for c in ex._record_venue_event.await_args_list]
        assert durable_sizes == [pytest.approx(0.5)]
        assert sum(durable_sizes) == pytest.approx(0.5)

    @pytest.mark.asyncio
    async def test_failed_venue_event_keeps_redelivery_alive(self) -> None:
        """A FAIL-CLOSED venue-event write failure must not mark seen."""
        ex, order = self._executor()
        ex._record_venue_event = AsyncMock(side_effect=[RuntimeError("db down"), None])
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex._publish_execution.await_count == 0
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex._publish_execution.await_count == 1
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5

    @pytest.mark.asyncio
    async def test_exec_id_none_fill_still_cum_guarded(self) -> None:
        """Fills without exec ids fall through to the cumulative guard."""
        ex, order = self._executor()
        await ex._process_execution(self._fill(None, 0.5, 0.5))
        await ex._process_execution(self._fill(None, 0.5, 0.5))
        assert ex._publish_execution.await_count == 1
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5

    @pytest.mark.asyncio
    async def test_lru_evicts_oldest(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The seen-exec-id LRU stays bounded by evicting oldest entries."""
        ex: Any = MergedDummyExecutor()
        monkeypatch.setattr(base_module, "_SEEN_EXEC_IDS_MAX", 2)
        ex._register_seen_exec_id("e1")
        ex._register_seen_exec_id("e2")
        ex._register_seen_exec_id("e3")
        assert list(ex._seen_exec_ids) == ["e2", "e3"]
        ex._register_seen_exec_id(None)
        assert list(ex._seen_exec_ids) == ["e2", "e3"]

    @pytest.mark.asyncio
    async def test_registration_tolerates_popped_pending(self) -> None:
        """Exec-id registration survives a concurrently popped order.

        Given: A publish during which the pending entry disappears,
        When: The post-publish registration runs,
        Then: The exec id is still registered (the reservation taken
            before the pop is simply moot).
        """
        ex, order = self._executor()

        async def publish_and_pop(topic: str, fill: Any) -> bool:
            ex.pending_orders.pop(order.client_order_id, None)
            return True

        ex._publish_execution = AsyncMock(side_effect=publish_and_pop)
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert "a1" in ex._seen_exec_ids

    @pytest.mark.asyncio
    async def test_fill_lock_excludes_concurrent_same_cum_twin(self) -> None:
        """A paused in-flight fill still excludes its concurrent twin.

        Given: A recon corrective holding the order's fill lock, paused
            inside its durable venue-event write,
        When: The live stream delivers the SAME cumulative under a fresh
            exec id during the pause,
        Then: The live twin parks on the lock and is gate-dropped once the
            corrective commits — exactly one fill is published.
        """
        ex, order = self._executor()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def pausing_record(params: Any) -> None:
            entered.set()
            await release.wait()

        ex._record_venue_event = AsyncMock(side_effect=pausing_record)
        corrective = asyncio.create_task(ex._process_execution(self._fill("recon-1", 0.5, 0.5)))
        await entered.wait()
        ex._record_venue_event = AsyncMock()
        live = asyncio.create_task(ex._process_execution(self._fill("live-1", 0.5, 0.5)))
        await asyncio.sleep(0.01)
        assert ex._publish_execution.await_count == 0
        release.set()
        await asyncio.gather(corrective, live)
        assert ex._publish_execution.await_count == 1
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.5

    @pytest.mark.asyncio
    async def test_unpublished_gap_replayed_before_next_cum_fill(self) -> None:
        """Replay a recorded predecessor before computing the successor's delta.

        Given: Fill A (cum 0.5) whose publish failed,
        When: Fill B (cum 1.0) arrives before A's redelivery,
        Then: Both publish their own deltas and A's late redelivery is dropped.
        """
        ex, order = self._executor(quantity=3.0)
        del ex._publish_execution
        ex.msg_publisher = SimpleNamespace(
            send=AsyncMock(side_effect=[RuntimeError("zmq down"), None, None])
        )
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.0
        await ex._process_execution(self._fill("b2", 0.5, 1.0))
        fills = [cast(ExecutionData, c.args[1]) for c in ex.msg_publisher.send.await_args_list[1:]]
        assert [(f.trade_id, f.last_size, f.size) for f in fills] == [
            ("a1", 0.5, 0.5),
            ("b2", 0.5, 1.0),
        ]
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 1.0
        durable_sizes = [c.args[0]["fill_size"] for c in ex._record_venue_event.await_args_list]
        assert durable_sizes == [pytest.approx(0.5), pytest.approx(0.5)]
        assert sum(durable_sizes) == pytest.approx(fills[-1].size)
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex.msg_publisher.send.await_count == 3

    @pytest.mark.asyncio
    async def test_record_failure_gap_absorbed_durably_by_next_fill(self) -> None:
        """A lost durable row's quantity lands in the successor's row.

        Given: Fill A whose durable venue-event write raised (no row
            persisted, nothing committed),
        When: Fill B (cum 1.0) arrives and persists,
        Then: B's durable fill_size is the gap from the DURABLE watermark
            (1.0, not the venue's 0.5) so additive checkpoint replay
            recovers exactly venue truth — the sibling of the
            publish-failure case, anchored to the other watermark.
        """
        ex, order = self._executor(quantity=3.0)
        ex._record_venue_event = AsyncMock(side_effect=[RuntimeError("db down"), None])
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex._publish_execution.await_count == 0
        assert ex.pending_orders[order.client_order_id].last_recorded_cum_qty == 0.0
        await ex._process_execution(self._fill("b2", 0.5, 1.0))
        durable_row = ex._record_venue_event.await_args_list[1].args[0]
        assert durable_row["fill_size"] == pytest.approx(1.0)
        assert durable_row["cum_fill_size"] == pytest.approx(1.0)
        assert ex.pending_orders[order.client_order_id].last_recorded_cum_qty == 1.0
        published = ex._publish_execution.await_args_list[0].args[1]
        assert published.last_size == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_fill_books_on_captured_holder_when_popped_mid_section(self) -> None:
        """An entry popped inside the locked section still books safely.

        Given: The pending entry vanishes while _handle_cancellation runs
            under the order's captured fill_lock,
        When: The fill proceeds to booking,
        Then: It publishes normally — committed state is simply absent
            (the pop carried the final lifecycle truth).
        """
        ex, order = self._executor()

        async def pop_and_pass(*args: Any, **kwargs: Any) -> bool:
            ex.pending_orders.pop(order.client_order_id, None)
            return False

        ex._handle_cancellation = AsyncMock(side_effect=pop_and_pass)
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex._publish_execution.await_count == 1

    @pytest.mark.asyncio
    async def test_resolve_pop_race_drops_frame_defensively(self) -> None:
        """A frame whose entry vanished at resolve time is dropped whole.

        Given: _resolve_execution_order returned a correlation whose
            pending entry no longer exists (defensive guard),
        When: _process_execution looks up the fill-lock holder,
        Then: The frame is dropped — redelivery or recon re-orphans it.
        """
        ex, order = self._executor()
        ex._resolve_execution_order = MagicMock(return_value=("ex1", "ghost-cid", order))
        await ex._process_execution(self._fill("a1", 0.5, 0.5))
        assert ex._publish_execution.await_count == 0

    @pytest.mark.asyncio
    async def test_zero_qty_fill_commits_nothing(self) -> None:
        """A zero-quantity delta frame advances no committed cumulative."""
        ex, order = self._executor()
        await ex._process_execution(self._fill("z1", 0.0, None))
        assert ex.pending_orders[order.client_order_id].last_seen_cum_qty == 0.0
        assert ex._publish_execution.await_count == 1


class TestOrderRowTerminalGate:
    """The order row projects CLOSED only when a fill affirmatively closes it.

    Regression for the live UAT (2026-07-19): a resting Kraken limit order's
    ``new`` acknowledgement normalizes to OPEN with no cumulative, so
    :func:`to_fill_status` defaults it to FILLED. Booking that as terminal
    projected the order row CLOSED with zero filled while the order rested on
    the venue reserving funds, and dropped it from tracking. The row must stay
    OPEN and tracked until the venue reports a real fill or a cancel.
    """

    @staticmethod
    def _terminal(status: str, order_status: Any, persisted_cum: float, expected: float) -> bool:
        """Invoke the static terminal gate with SimpleNamespace stand-ins."""
        fill = SimpleNamespace(status=status)
        execution = SimpleNamespace(order_status=order_status)
        return base_module.ExchangeExecutorService._fill_terminalizes_order(
            fill, execution, persisted_cum, expected
        )

    def test_zero_fill_open_ack_does_not_terminalize(self) -> None:
        """A FILLED verdict with zero persisted cum on an OPEN order is not terminal."""
        assert (
            self._terminal(FillStatusEnum.FILLED, ExchangeOrderStatusEnum.OPEN, 0.0, 10.0) is False
        )

    def test_quantity_complete_terminalizes(self) -> None:
        """A FILLED verdict whose persisted cum reached the order quantity is terminal."""
        assert (
            self._terminal(FillStatusEnum.FILLED, ExchangeOrderStatusEnum.OPEN, 10.0, 10.0) is True
        )

    def test_venue_terminal_status_terminalizes_short_cum(self) -> None:
        """A FILLED verdict with a terminal venue status closes even a short cum."""
        assert (
            self._terminal(FillStatusEnum.FILLED, ExchangeOrderStatusEnum.CLOSED, 0.0, 10.0) is True
        )

    def test_partial_never_terminalizes(self) -> None:
        """A PARTIAL verdict never closes the order row."""
        assert (
            self._terminal(FillStatusEnum.PARTIAL, ExchangeOrderStatusEnum.CLOSED, 10.0, 10.0)
            is False
        )

    def _executor_with_db_order(self) -> tuple[Any, Any]:
        """Build a running executor whose pending order carries a db_order_id."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.repository = None
        order = make_order(quantity=10.0)
        pending = base_module.PendingOrderState(request=order)
        pending.db_order_id = 1
        pending.order_public_id = None
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=2)
        return ex, order

    @staticmethod
    def _fill(status: str, size: float) -> Any:
        """Build a minimal fill payload for the persist path."""
        return SimpleNamespace(
            status=status, size=size, last_size=None, last_price=None, fee=0.0, fee_asset=""
        )

    @pytest.mark.asyncio
    async def test_resting_ack_projects_open_and_keeps_tracking(self) -> None:
        """A zero-fill FILLED ack on a tracked order writes OPEN and stays tracked.

        Given: A tracked order (db_order_id set) and a resting-order ack —
            FILLED status, zero size, OPEN venue status, no cumulative,
        When: the fill is persisted and the removal decision applied,
        Then: the order row is written OPEN (never CLOSED), the persist call
            returns False, and the order remains in both tracking maps so a
            real later fill is still correlated.
        """
        ex, order = self._executor_with_db_order()
        fill = self._fill(FillStatusEnum.FILLED, 0.0)
        execution = SimpleNamespace(
            order_status=ExchangeOrderStatusEnum.OPEN, cum_qty=None, average_price=None
        )

        order_terminal = await ex._persist_correlated_fill(
            execution, fill, order.client_order_id, "wallet-1"
        )
        ex._remove_filled_order(order_terminal, order.client_order_id, "ex1", "kraken")

        assert order_terminal is False
        call = ex.exchange_client._log_order_update_to_db.await_args
        assert call.kwargs["status"] == ExchangeOrderStatusEnum.OPEN
        assert order.client_order_id in ex.pending_orders
        assert "ex1" in ex.client_by_exchange

    @pytest.mark.asyncio
    async def test_full_fill_projects_closed_and_removes_tracking(self) -> None:
        """A fill reaching the order quantity writes CLOSED and drops tracking."""
        ex, order = self._executor_with_db_order()
        ex._unrecorded_order_terminal_dropped_cids.add(order.client_order_id)
        fill = self._fill(FillStatusEnum.FILLED, 10.0)
        execution = SimpleNamespace(
            order_status=ExchangeOrderStatusEnum.OPEN, cum_qty=10.0, average_price=0.8
        )

        order_terminal = await ex._persist_correlated_fill(
            execution, fill, order.client_order_id, "wallet-1"
        )
        ex._remove_filled_order(order_terminal, order.client_order_id, "ex1", "kraken")

        assert order_terminal is True
        call = ex.exchange_client._log_order_update_to_db.await_args
        assert call.kwargs["status"] == ExchangeOrderStatusEnum.CLOSED
        assert order.client_order_id not in ex.pending_orders
        assert order.client_order_id not in ex._unrecorded_order_terminal_dropped_cids
        assert "ex1" not in ex.client_by_exchange

    @pytest.mark.asyncio
    async def test_untracked_order_preserves_legacy_removal(self) -> None:
        """With no db_order_id, the terminal decision falls back to the FILLED verdict."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=10.0)
        pending = base_module.PendingOrderState(request=order)
        pending.order_public_id = None
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex.exchange_client = AsyncMock()

        order_terminal = await ex._persist_correlated_fill(
            SimpleNamespace(order_status=ExchangeOrderStatusEnum.OPEN, cum_qty=None),
            self._fill(FillStatusEnum.FILLED, 0.0),
            order.client_order_id,
            "wallet-1",
        )

        assert order_terminal is True

    @pytest.mark.asyncio
    async def test_no_pending_returns_filled_verdict(self) -> None:
        """A persist for an untracked cid returns the bare FILLED verdict."""
        ex: Any = MergedDummyExecutor()
        ex.exchange_client = AsyncMock()

        order_terminal = await ex._persist_correlated_fill(
            SimpleNamespace(order_status=ExchangeOrderStatusEnum.CLOSED, cum_qty=1.0),
            self._fill(FillStatusEnum.PARTIAL, 1.0),
            "missing-cid",
            "wallet-1",
        )

        assert order_terminal is False


class TestLifecycleAck:
    """A resting-order acknowledgement is projected OPEN, never booked as a fill.

    Regression for the live UAT (2026-07-19): a resting Kraken limit order's
    quantity-less ``new`` acknowledgement must not be published as a
    lifecycle-terminal FILLED event — that releases the engine's in-flight
    guard and retires the command while the order still rests reserving funds.
    """

    @staticmethod
    def _ack(order_status: Any) -> Any:
        """Build a quantity-less acknowledgement frame correlated to ex1."""
        return SimpleNamespace(
            order_id="ex1",
            exec_type="new",
            exec_id=None,
            order_status=order_status,
            cum_qty=None,
            last_qty=None,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_price=None,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
        )

    def _executor(self, *, db_order_id: int | None = 1) -> tuple[Any, Any]:
        """Build a running executor tracking one resting order."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=10.0)
        pending = base_module.PendingOrderState(request=order)
        pending.db_order_id = db_order_id
        pending.order_public_id = None
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex._publish_execution = AsyncMock()
        ex._record_venue_event = AsyncMock()
        ex.exchange_client = AsyncMock()
        ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=2)
        return ex, order

    @pytest.mark.asyncio
    async def test_open_ack_projects_open_publishes_nothing_keeps_tracking(self) -> None:
        """An OPEN ack writes OPEN, publishes nothing, and stays tracked.

        Given: A tracked resting order and a quantity-less OPEN acknowledgement,
        When: it is processed,
        Then: the order row is written OPEN, no EXECUTED is published (so the
            engine guard is not released), and the order stays tracked.
        """
        ex, order = self._executor()

        await ex._process_execution(self._ack(ExchangeOrderStatusEnum.OPEN))

        ex._publish_execution.assert_not_awaited()
        call = ex.exchange_client._log_order_update_to_db.await_args
        assert call.kwargs["status"] == ExchangeOrderStatusEnum.OPEN
        assert order.client_order_id in ex.pending_orders
        assert ex.pending_orders[order.client_order_id].open_row_projected is True

    @pytest.mark.asyncio
    async def test_repeated_ack_is_idempotent(self) -> None:
        """A second OPEN ack does not re-write the order row."""
        ex, _order = self._executor()

        await ex._process_execution(self._ack(ExchangeOrderStatusEnum.OPEN))
        await ex._process_execution(self._ack(ExchangeOrderStatusEnum.OPEN))

        assert ex.exchange_client._log_order_update_to_db.await_count == 1

    @pytest.mark.asyncio
    async def test_ack_without_db_row_keeps_tracking(self) -> None:
        """An ack for a tracked order whose row insert failed keeps it tracked.

        Given: A live order whose db_order_id is None (post-accept persistence
            failure) and an OPEN acknowledgement,
        When: it is processed,
        Then: no order-row write is attempted and the order stays tracked, so a
            real later fill is still correlated rather than orphaned.
        """
        ex, order = self._executor(db_order_id=None)

        await ex._process_execution(self._ack(ExchangeOrderStatusEnum.OPEN))

        ex.exchange_client._log_order_update_to_db.assert_not_awaited()
        ex._publish_execution.assert_not_awaited()
        assert order.client_order_id in ex.pending_orders

    @pytest.mark.asyncio
    async def test_ack_for_untracked_cid_is_absorbed(self) -> None:
        """A lifecycle ack for an unknown cid is handled without a write.

        The dedicated ``pending is None`` guard is reached only by a direct
        call: ``_process_execution`` already drops an uncorrelated frame at the
        holder lookup before the lifecycle branch runs.
        """
        ex, _order = self._executor()

        handled = await ex._handle_lifecycle_ack(
            self._ack(ExchangeOrderStatusEnum.OPEN), "ghost-cid", "kraken"
        )

        assert handled is True
        ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_ack_tolerates_missing_successor_row_id(self) -> None:
        """A None successor id leaves db_order_id intact but marks the row projected."""
        ex, order = self._executor()
        ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=None)

        await ex._process_execution(self._ack(ExchangeOrderStatusEnum.OPEN))

        pending = ex.pending_orders[order.client_order_id]
        assert pending.db_order_id == 1
        assert pending.open_row_projected is True

    @pytest.mark.asyncio
    async def test_handle_lifecycle_ack_returns_false_for_a_fill(self) -> None:
        """A frame carrying quantity is not a lifecycle ack and falls through."""
        ex, _order = self._executor()

        handled = await ex._handle_lifecycle_ack(
            SimpleNamespace(order_status=ExchangeOrderStatusEnum.OPEN, cum_qty=5.0, last_qty=5.0),
            _order.client_order_id,
            "kraken",
        )

        assert handled is False


class TestExecutionHandlerStreamClose:
    """Tests for deterministic stream finalization in the handler."""

    @pytest.mark.asyncio
    async def test_non_generator_stream_completes_without_aclose(self) -> None:
        """A plain async iterator (test double) needs no aclose call.

        Given: A subscribe_executions returning a non-generator iterator
            that completes cleanly,
        When: _execution_handler consumes it,
        Then: The handler finishes without attempting aclose on it.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True

        class PlainIterator:
            def __aiter__(self) -> PlainIterator:
                return self

            async def __anext__(self) -> ExecutionUpdate:
                raise StopAsyncIteration

        class Client:
            supports_websocket_executions = True

            def subscribe_executions(self) -> PlainIterator:
                return PlainIterator()

        ex.exchange_client = Client()
        await ex._execution_handler()

    @pytest.mark.asyncio
    async def test_generator_stream_acloses_on_break(self) -> None:
        """A real async generator is aclosed when the handler stops early.

        Given: A generator-backed stream and running flipped off after the
            first message,
        When: The handler breaks out of iteration,
        Then: The generator's finalizer runs before the handler returns —
            the seam that lets a supervisor respawn without a stale
            generator's deferred cleanup racing the fresh stream.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._process_execution = AsyncMock()
        finalized: list[str] = []

        class Client:
            supports_websocket_executions = True

            def subscribe_executions(self) -> Any:
                async def _gen() -> Any:
                    try:
                        while True:
                            ex.running = False
                            yield SimpleNamespace()
                    finally:
                        finalized.append("closed")

                return _gen()

        ex.exchange_client = Client()
        await ex._execution_handler()
        assert finalized == ["closed"]


class TestReconInterplay:
    """Tests for recon-lock serialization and the post-reconnect heal."""

    @pytest.mark.asyncio
    async def test_recon_lock_serializes_cycles(self) -> None:
        """Two concurrent recon callers never interleave their cycles.

        Given: A first cycle stalled inside the lock,
        When: A second caller invokes _reconcile_with_exchange,
        Then: It only enters after the first completes — preventing two
            cycles from double-emitting the same corrective fill.
        """
        ex: Any = MergedDummyExecutor()
        entered = asyncio.Event()
        release = asyncio.Event()
        order: list[str] = []

        async def stalled_cycle() -> None:
            order.append("first-in")
            entered.set()
            await release.wait()
            order.append("first-out")

        ex._reconcile_with_exchange_unlocked = AsyncMock(side_effect=stalled_cycle)
        first = asyncio.create_task(ex._reconcile_with_exchange())
        await entered.wait()

        async def second_cycle() -> None:
            order.append("second-in")

        ex._reconcile_with_exchange_unlocked = AsyncMock(side_effect=second_cycle)
        second = asyncio.create_task(ex._reconcile_with_exchange())
        await asyncio.sleep(0.01)
        assert "second-in" not in order
        release.set()
        await asyncio.gather(first, second)
        assert order == ["first-in", "first-out", "second-in"]

    @pytest.mark.asyncio
    async def test_post_death_recon_runs_before_reentry(self) -> None:
        """A respawn heals the dark window before resubscribing.

        Given: A stream that dies once and is then cancelled,
        When: The supervisor re-enters,
        Then: _post_reconnect_reconcile runs after the death and before
            the second handler attempt; the first attempt has no recon.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = MagicMock()
        ex.exchange_client.supports_websocket_executions = True
        ex._sleep_with_jitter = AsyncMock()
        calls: list[str] = []

        async def dying_handler() -> None:
            calls.append("handler")
            if len([c for c in calls if c == "handler"]) >= 2:
                raise asyncio.CancelledError()
            raise ConnectionError("down")

        async def recon() -> None:
            calls.append("recon")

        ex._execution_handler = AsyncMock(side_effect=dying_handler)
        ex._post_reconnect_reconcile = AsyncMock(side_effect=recon)
        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_execution_stream()
        assert calls == ["handler", "recon", "handler"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("failures", "kept"), [(2, 0), (3, 3)])
    async def test_unanswered_cycle_neither_adds_nor_ends_a_halt(
        self, monkeypatch: pytest.MonkeyPatch, failures: int, kept: int
    ) -> None:
        """An unanswered cycle breaks a failure streak but not an active halt.

        Given: Two failures so far, or the three that recommend a halt,
        When: One cycle returns without an answer from the venue,
        Then: Only the active halt keeps its count.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._venue_recon_failure_count = failures

        async def recon() -> bool:
            """Stop after one unanswered cycle."""
            ex.running = False
            return False

        ex._reconcile_with_exchange = AsyncMock(side_effect=recon)
        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=AsyncMock(), timeout=asyncio.timeout)
        )
        await ex._reconciliation_handler()
        assert ex._venue_recon_failure_count == kept

    @pytest.mark.asyncio
    async def test_post_reconnect_reconcile_swallows_failure(self) -> None:
        """A failing heal never blocks the resubscribe attempt."""
        ex: Any = MergedDummyExecutor()
        ex._reconcile_with_exchange = AsyncMock(side_effect=RuntimeError("venue down"))
        await ex._post_reconnect_reconcile()
        ex._reconcile_with_exchange.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("outcome", "streak"), [(True, 1), (False, 0), (None, 0)])
    async def test_post_reconnect_reconcile_never_extends_the_recovery_streak(
        self, outcome: bool | None, streak: int
    ) -> None:
        """A reconnect pass can only restart the streak.

        Given: One answered periodic cycle,
        When: The reconnect pass is answered, unanswered or fails,
        Then: The streak stays at one only when it was answered.
        """
        ex: Any = MergedDummyExecutor()
        ex._venue_recon_success_streak = 1
        ex._reconcile_with_exchange = AsyncMock(
            return_value=outcome, side_effect=RuntimeError("down") if outcome is None else None
        )
        await ex._post_reconnect_reconcile()
        assert ex._venue_recon_success_streak == streak

    @pytest.mark.asyncio
    async def test_cycle_without_a_client_is_not_answered(self) -> None:
        """A cycle that asked no venue proves nothing about it."""
        ex: Any = MergedDummyExecutor()
        ex.exchange_client = None
        assert await ex._reconcile_with_exchange() is False


class TestDeltaOnlyDurableAnchoring:
    """Tests for futures-style delta-only frames vs the durable plane."""

    @pytest.mark.asyncio
    async def test_delta_only_successor_writes_venue_delta(self) -> None:
        """A delta-only successor's row carries the venue delta, not a gap.

        Given: Futures fill A (delta 0.5, no cum) whose row persisted but
            whose publish failed, then DISTINCT fill B (delta 0.5),
        When: B is booked,
        Then: B's durable row writes the venue's own 0.5 (a watermark gap
            computed from B's FABRICATED cumulative would write zero and
            underbook exec-id-deduped additive replay) — rows sum to
            venue truth 1.0 even though the live engine catches up only
            via A's redelivery or the recon corrective.
        """
        ex: Any = MergedDummyExecutor()
        ex._get_exchange_name = lambda: "kraken_futures"
        ex.running = True
        order = make_order(quantity=3.0)
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex._record_venue_event = AsyncMock()
        ex.msg_publisher = SimpleNamespace(
            send=AsyncMock(side_effect=[RuntimeError("zmq down"), None])
        )

        def frame(exec_id: str) -> SimpleNamespace:
            return SimpleNamespace(
                order_id="ex1",
                exec_type="trade",
                exec_id=exec_id,
                order_status=None,
                cum_qty=None,
                average_price=None,
                fee_usd_equiv=None,
                fees=None,
                last_qty=0.5,
                last_price=100.0,
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                side=SimpleNamespace(value="buy"),
                trade_id=None,
                liquidity_ind=None,
            )

        await ex._process_execution(frame("f-a"))
        await ex._process_execution(frame("f-b"))
        durable_sizes = [c.args[0]["fill_size"] for c in ex._record_venue_event.await_args_list]
        assert durable_sizes == [pytest.approx(0.5), pytest.approx(0.5)]
        pending = ex.pending_orders[order.client_order_id]
        assert pending.last_seen_cum_qty == pytest.approx(0.5)

    @pytest.mark.asyncio
    async def test_cancellation_parks_on_fill_lock(self) -> None:
        """A cancel frame cannot pop the order mid-booking.

        Given: A fill booking holding the order's fill_lock, paused in
            its durable write,
        When: A cancellation frame for the same order arrives,
        Then: The cancel parks on the lock and pops only after the
            booking committed — the in-flight fill is never stranded by
            a concurrent lifecycle pop.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=3.0)
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex._publish_execution = AsyncMock()
        entered = asyncio.Event()
        release = asyncio.Event()

        async def pausing_record(params: Any) -> None:
            entered.set()
            await release.wait()

        ex._record_venue_event = AsyncMock(side_effect=pausing_record)
        fill_frame = SimpleNamespace(
            order_id="ex1",
            exec_type="trade",
            exec_id="f1",
            order_status=None,
            cum_qty=0.5,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=0.5,
            last_price=100.0,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )
        booking = asyncio.create_task(ex._process_execution(fill_frame))
        await entered.wait()
        ex._record_venue_event = AsyncMock()
        cancel_frame = SimpleNamespace(
            order_id="ex1",
            exec_type="canceled",
            exec_id=None,
            order_status=None,
            cum_qty=None,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=None,
            last_price=None,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )
        cancel = asyncio.create_task(ex._process_execution(cancel_frame))
        await asyncio.sleep(0.01)
        assert order.client_order_id in ex.pending_orders
        release.set()
        await asyncio.gather(booking, cancel)
        assert ex._publish_execution.await_count == 1
        assert order.client_order_id not in ex.pending_orders


class TestRestCancelLifecycleLock:
    """Tests for the REST cancel path's serialized lifecycle pop."""

    @pytest.mark.asyncio
    async def test_rest_cancel_parks_on_fill_lock(self) -> None:
        """A REST cancel cannot pop the order mid-booking.

        Given: A fill booking holding the order's fill_lock, paused in
            its durable write,
        When: _process_cancel gets a CANCELED venue result for the same
            order,
        Then: Its lifecycle pop parks on the lock and runs only after the
            booking committed — the in-flight fill is published, not
            stranded as an orphan.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=3.0)
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex1"] = order.client_order_id
        ex._publish_execution = AsyncMock()
        ex._publish_cancel_event = AsyncMock()
        ex.exchange_client = MagicMock()
        ex.exchange_client.cancel_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0
            )
        )
        entered = asyncio.Event()
        release = asyncio.Event()

        async def pausing_record(params: Any) -> None:
            entered.set()
            await release.wait()

        ex._record_venue_event = AsyncMock(side_effect=pausing_record)
        fill_frame = SimpleNamespace(
            order_id="ex1",
            exec_type="trade",
            exec_id="f1",
            order_status=None,
            cum_qty=0.5,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=0.5,
            last_price=100.0,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )
        booking = asyncio.create_task(ex._process_execution(fill_frame))
        await entered.wait()
        ex._record_venue_event = AsyncMock()
        cancel_data = SimpleNamespace(
            exchange_order_id="ex1",
            instrument="BTC-USD",
            client_order_id=order.client_order_id,
        )
        cancel = asyncio.create_task(ex._process_cancel(cancel_data))
        await asyncio.sleep(0.01)
        assert order.client_order_id in ex.pending_orders
        release.set()
        await asyncio.gather(booking, cancel)
        assert ex._publish_execution.await_count == 1
        assert order.client_order_id not in ex.pending_orders
        assert "ex1" not in ex.client_by_exchange

    @pytest.mark.asyncio
    async def test_rest_cancel_without_tracked_order_cleans_mapping(self) -> None:
        """A cancel for an untracked order still clears the id mapping."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._publish_cancel_event = AsyncMock()
        ex.exchange_client = MagicMock()
        ex.exchange_client.cancel_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0
            )
        )
        ex.client_by_exchange["ex-gone"] = "cid-gone"
        cancel_data = SimpleNamespace(
            exchange_order_id="ex-gone", instrument="BTC-USD", client_order_id="cid-gone"
        )
        await ex._process_cancel(cancel_data)
        assert "ex-gone" not in ex.client_by_exchange
        ex._publish_cancel_event.assert_awaited_once()


def _kraken_fee_stream(order: OrderRequestData, *, final: bool = False) -> ExecutionUpdate:
    """Build a spot trade carrying both fee representations."""
    quantity = 1.0 if final else 0.4
    fee = ExecutionFeeBreakdown(asset=order.instrument.partition("-")[2], quantity=quantity)
    return ExecutionUpdate(
        order_id="ex-1",
        exec_id="ws-fee",
        exec_type="trade",
        symbol=order.instrument,
        side=OrderSideEnum(order.side),
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=(
            ExchangeOrderStatusEnum.CLOSED if final else ExchangeOrderStatusEnum.PARTIALLY_FILLED
        ),
        timestamp=datetime.now(UTC),
        cum_qty=quantity,
        last_qty=quantity,
        last_price=100.0,
        fees=[fee],
        fee_usd_equiv=quantity * 1.1,
    )


def _kraken_fee_snapshot(order: OrderRequestData) -> ExchangeOrderSnapshot:
    """Report the full sell or buy and its cumulative quote commission."""
    return ExchangeOrderSnapshot(
        id="ex-1",
        client_order_id=order.client_order_id,
        symbol=order.instrument,
        side=OrderSideEnum(order.side),
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.CLOSED,
        amount=1.0,
        filled=1.0,
        remaining=0.0,
        price=100.0,
        timestamp=datetime.now(UTC).timestamp(),
        fee=1.0,
        fee_currency=order.instrument.partition("-")[2],
    )


def _kraken_fee_executor(
    order: OrderRequestData,
) -> tuple[MergedDummyExecutor, base_module.PendingOrderState, AsyncMock, AsyncMock]:
    """Track a spot order and capture fees published and durably recorded."""
    executor = MergedDummyExecutor()
    executor.running = True
    pending = base_module.PendingOrderState(request=order, exchange_order_id="ex-1", oneshot=False)
    executor.pending_orders[order.client_order_id] = pending
    executor.client_by_exchange["ex-1"] = order.client_order_id
    published = AsyncMock(return_value=True)
    recorded = AsyncMock()
    executor._publish_execution = published
    executor._record_venue_event = recorded
    return executor, pending, published, recorded


@pytest.mark.asyncio
async def test_kraken_redelivery_with_other_fee_fields_keeps_recorded_fee() -> None:
    """A redelivery must not change the fee matching a durable fill.

    Given: The journal lookup fails and P1, sent without its EUR fee, is recorded in USD,
    When: Publication fails, the lookup recovers and P1 comes again with its EUR fee,
    Then: Redelivered P1 publishes the original USD fee and only P2 uses EUR.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    pending.recovered = True
    pending.oneshot = None
    executor.repository = MagicMock(spec=SQLAlchemyRepository)
    published.side_effect = [False, True, True]
    complete = replace(_kraken_fee_stream(order), exec_id="P1", fee_usd_equiv=0.44)
    first = replace(complete, fees=None)
    with patch.object(
        base_module, "is_oneshot_client", side_effect=[RuntimeError(), False]
    ) as lookup:
        await executor._process_execution(first)
        assert pending.oneshot is None
        recorded.assert_awaited_once()
        row = cast(RecordVenueEventParams, recorded.await_args_list[0].args[0])
        assert (row["exec_id"], row["fee"], row["fee_asset"]) == ("P1", 0.44, "USD")
        published.assert_awaited_once()
        assert pending.last_seen_cum_qty == 0.0
        await executor._process_execution(complete)
        assert lookup.await_count == 2
        assert pending.oneshot is False

    recorded.assert_awaited_once()
    assert published.await_count == 2
    retry = cast(ExecutionData, published.await_args_list[1].args[1])
    assert (retry.trade_id, retry.fee, retry.fee_asset) == ("P1", row["fee"], row["fee_asset"])
    assert pending.last_published_fee == pending.last_recorded_fee == {"USD": 0.44}
    second = replace(_kraken_fee_stream(order), exec_id="P2", cum_qty=0.8)
    await executor._process_execution(second)
    later = cast(ExecutionData, published.await_args_list[2].args[1])
    assert (later.trade_id, later.fee, later.fee_asset) == ("P2", 0.4, "EUR")


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["restart", "adopt"])
@pytest.mark.parametrize(("fee", "asset"), [(0.44, "USD"), (-1e-12, "EUR"), (0.0, "EUR")])
async def test_kraken_unpublished_fee_survives_recovery(route: str, fee: float, asset: str) -> None:
    """Keep the first durable fee across a change in journal availability.

    Given: A published prefix and duplicate unpublished rows with different fees,
    When: Adoption or a failed restart replay precedes a stream redelivery,
    Then: Only the first unpublished fee is retried and no row is rewritten.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    expected = (fee, asset)
    first = _fill_row(0.4, 0.3, "ws-fee", fee=fee)
    first["fee_asset"] = asset
    repo.get_fill_venue_events_for_order_identity.return_value = [
        _fill_row(0.1, 0.1, "prefix"),
        first,
        _fill_row(0.4, 0.3, "ws-fee", fee=9.0),
    ]
    repo.get_executions_for_order.return_value = [{"size": 0.1, "exec_id": "prefix"}]
    executor.repository = repo
    executor._recovered_oneshot = AsyncMock(return_value=False)
    if route == "restart":
        client = MagicMock(spec=KrakenExchangeClient)
        client.get_order.side_effect = RuntimeError("offline")
        executor.exchange_client = client
        executor.pending_orders.clear()
        published.return_value = False
        db_order = _make_db_order(instrument=order.instrument, side=order.side)
        assert await executor._recover_single_order(db_order, {}, "kraken")
        pending = executor.pending_orders[order.client_order_id]
        replay = cast(ExecutionData, published.await_args_list[0].args[1])
        assert (replay.trade_id, replay.fee, replay.fee_asset) == ("ws-fee", *expected)
        published.assert_awaited_once()
        published.return_value = True
    else:
        pending.order_public_id = "pub-c1"
        assert await executor._seed_adoption_watermarks(pending, order.client_order_id)
    assert pending.unpublished_fees == {"ws-fee": expected}
    await executor._process_execution(replace(_kraken_fee_stream(order), last_qty=0.3))
    retry = cast(ExecutionData, published.await_args_list[-1].args[1])
    assert (retry.trade_id, retry.fee, retry.fee_asset) == ("ws-fee", *expected)
    assert pending.unpublished_fees == {}
    assert pending.last_seen_cum_qty == 0.4
    recorded.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("filled", "cum_qty"), [(0.4, 0.4), (1.0, 0.4), (0.4, None)])
async def test_kraken_unpublished_stream_precedes_gap(filled: float, cum_qty: float | None) -> None:
    """Replay the actual fill before computing any remaining correction.

    Given: A USD-equivalent stream fill whose publish failed,
    When: A quote-denominated snapshot arrives before redelivery,
    Then: Even a second failure cannot replace the original identity or fee.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.side_effect = [False, False, True, True]
    stream = replace(
        _kraken_fee_stream(order),
        fees=None,
        fee_usd_equiv=0.44,
        last_price=99.0,
        cum_qty=cum_qty,
    )
    await executor._process_execution(stream)
    snapshot = replace(_kraken_fee_snapshot(order), filled=filled, fee=filled)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "deferred"
    recorded.assert_awaited_once()
    assert pending.last_recorded_fee == {"USD": 0.44}
    assert pending.last_published_fee == {}
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [cast(ExecutionData, entry.args[1]) for entry in published.await_args_list]
    assert [(f.trade_id, f.last_price, f.fee, f.fee_asset) for f in fills[:3]] == [
        ("ws-fee", 99.0, 0.44, "USD")
    ] * 3
    assert pending.last_seen_cum_qty == filled
    assert pending.last_published_fee == pending.last_recorded_fee
    if filled == 1.0:
        assert len(fills) == 4
        assert (fills[-1].trade_id, fills[-1].last_size) == ("recon-ex-1-c1.0", 0.6)
        assert recorded.await_count == 2
    else:
        assert len(fills) == 3
        recorded.assert_awaited_once()


@pytest.mark.asyncio
async def test_kraken_unpublished_corrective_keeps_quote_fee_in_executions(tmp_path: Path) -> None:
    """Retry a cumulative frame using its durable delta even if the snapshot changes.

    Given: A published partial and an unpublished cumulative corrective in EUR,
    When: The same corrective ID returns with a different currency and amount,
    Then: Both watermarks and the SQL executions agree with the first write.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, _ = _kraken_fee_executor(order)
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fees.db'}")
    executor.repository = repository
    del executor._record_venue_event
    client = KrakenExchangeClient(repository=repository)
    client.set_tracker(executor._tracker)
    executor.exchange_client = client
    executor.wallet_public_id = _INTENT_WALLET
    instrument_id = "00000000-0000-7000-8000-000000000590"
    now = datetime.now(UTC)
    try:
        await repository.create_all()
        await seed_instrument(repository, instrument_id, order.instrument, None)
        _, public_id = await repository.insert_order(
            instrument_public_id=instrument_id,
            wallet_public_id=_INTENT_WALLET,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
            created_at=now,
            side="sell",
            order_type="limit",
            price=100.0,
            size=1.0,
            status="open",
            session_id="s1",
            sequence_id=1,
            timestamp=now,
        )
        pending.order_public_id = public_id
        published.side_effect = [True, False, True]
        await executor._process_execution(_kraken_fee_stream(order))
        corrective = executor._build_corrective_fill(
            "ex-1", pending, _kraken_fee_snapshot(order), 0.6, 100.0, None
        )
        await executor._process_execution(corrective)
        await executor._process_execution(replace(corrective, cum_fee=1.2, cum_fee_currency="USD"))
        rows = await repository.get_executions_for_order(public_id, datetime.now(UTC))
        events = await repository.get_fill_venue_events_for_order(order.client_order_id)
    finally:
        await repository.engine.dispose()
    assert [(r["fee"], r["fee_asset"]) for r in rows] == [(0.4, "EUR"), (0.6, "EUR")]
    assert len(events) == 2
    engine = TradingEngineService(
        order.instrument,
        MagicMock(spec=MessagePublisher),
        exchange="kraken",
        wallet_public_id=_INTENT_WALLET,
    )
    for attempt, event in zip((0, 2), events, strict=True):
        fill = cast(ExecutionData, published.await_args_list[attempt].args[1])
        live = TraderCoordinator._live_fill_event(fill, engine)
        assert resolve_live_fill_event(live, events) == event
        assert (fill.fee, fill.fee_asset) == (event["fee"], event["fee_asset"])
    retry = cast(ExecutionData, published.await_args_list[-1].args[1])
    assert (retry.fee, retry.fee_asset) == (0.6, "EUR")
    assert pending.last_published_fee == pending.last_recorded_fee == {"EUR": 1.0}
    assert pending.unpublished_fees == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["recon", "stream"])
async def test_kraken_unpublished_restart_tail_stops_at_failed_row(route: str) -> None:
    """Keep the outstanding tail ordered through restart and reconciliation.

    Given: Two unpublished Kraken executions with different prices and fees,
    When: Restart cannot publish the first and recon or the stream later retries,
    Then: Each fill commits its own delta under its original ID in sequence.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, _, published, recorded = _kraken_fee_executor(order)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        _fill_row(0.4, 0.4, "first", price=98.0, fee=0.44),
        _fill_row(1.0, 0.6, "last", price=99.0, fee=-0.02),
    ]
    repo.get_executions_for_order.return_value = []
    executor.repository = repo
    executor._recovered_oneshot = AsyncMock(return_value=False)
    client = MagicMock(spec=KrakenExchangeClient)
    client.get_order.side_effect = RuntimeError("offline")
    executor.exchange_client = client
    executor.pending_orders.clear()
    published.side_effect = [False, True, True]
    db_order = _make_db_order(instrument=order.instrument, side=order.side)
    assert await executor._recover_single_order(db_order, {}, "kraken")
    published.assert_awaited_once()
    pending = executor.pending_orders[order.client_order_id]
    if route == "stream":
        await executor._process_execution(_kraken_fee_stream(order, final=True))
    else:
        result = await executor._reconcile_fill_gap(
            "kraken", "ex-1", pending, _kraken_fee_snapshot(order)
        )
        assert result == "emitted"
    fills = [cast(ExecutionData, entry.args[1]) for entry in published.await_args_list[1:]]
    assert [(f.trade_id, f.last_size, f.last_price, f.fee, f.fee_asset) for f in fills] == [
        ("first", 0.4, 98.0, 0.44, "USD"),
        ("last", 0.6, 99.0, -0.02, "USD"),
    ]
    assert pending.unpublished_fees == {}
    recorded.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("corrective", [False, True])
async def test_recorded_fill_shows_whether_its_time_is_proven(corrective: bool) -> None:
    """A stored fill tells the books when its time doesn't date the whole quantity.

    Given: An order of 1.0 with nothing booked, whose first execution was missed,
    When: Its newest execution of 0.4 arrives, or a corrective for the whole gap,
    Then: The durable row covers 1.0, and its time isn't taken as proven.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="buy")
    executor, pending, _, recorded = _kraken_fee_executor(order)
    execution = replace(_kraken_fee_stream(order), last_qty=0.4, cum_qty=1.0)
    if corrective:
        snapshot = _kraken_fee_snapshot(order)
        execution = executor._build_corrective_fill("ex-1", pending, snapshot, 1.0, 100.0, None)
    await executor._process_execution(execution)
    row = recorded.await_args_list[0].args[0]
    assert row["fill_size"] == pytest.approx(1.0)
    assert row["venue_timestamp"] is not None
    window = fill_window(None, (row["exec_id"],), row["payload_json"], row["venue_timestamp"])
    assert window.earliest < row["venue_timestamp"]
    assert datetime.now(UTC) < window.latest < datetime.now(UTC) + timedelta(minutes=1)


@pytest.mark.asyncio
async def test_kraken_unpublished_fill_during_gap_lookup() -> None:
    """Close the race between fetching the snapshot price and locking the order.

    Given: A gap whose price lookup yields to a stream fill that fails publication,
    When: The stale corrective reaches the order lock,
    Then: The corrective waits until the original stream fill can be replayed.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.side_effect = [False, True, True]
    stream = _kraken_fee_stream(order)
    snapshot = _kraken_fee_snapshot(order)
    corrective = executor._build_corrective_fill("ex-1", pending, snapshot, 1.0, 100.0, None)
    await executor._process_execution(stream)
    await executor._process_execution(corrective)
    recorded.assert_awaited_once()
    published.assert_awaited_once()
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [cast(ExecutionData, entry.args[1]) for entry in published.await_args_list[1:]]
    assert [(f.trade_id, f.last_size, f.fee) for f in fills] == [
        ("ws-fee", 0.4, 0.4),
        ("recon-ex-1-c1.0", 0.6, 0.6),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("with_fees", [False, True])
async def test_kraken_unpublished_fee_replayed_before_next_stream_fill(with_fees: bool) -> None:
    """Publish each stream fill before reconciling the remaining gap.

    Given: The first trade is recorded but never redelivered,
    When: A later cumulative trade arrives with its own price and fee,
    Then: Each successful publication matches its durable economics.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.side_effect = [False, True, True, True]
    stream = _kraken_fee_stream(order)
    successor = replace(stream, exec_id="next", cum_qty=0.8, last_price=101.0)
    if with_fees:
        successor.fees = [ExecutionFeeBreakdown(asset="EUR", quantity=0.3)]
    else:
        stream = replace(stream, fees=None, fee_usd_equiv=None)
        successor = replace(successor, fees=None, fee_usd_equiv=None)
    await executor._process_execution(stream)
    await executor._process_execution(successor)
    assert pending.unpublished_fees == {}
    snapshot = _kraken_fee_snapshot(order)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [cast(ExecutionData, c.args[1]) for c in published.await_args_list[1:]]
    rows = [cast(RecordVenueEventParams, c.args[0]) for c in recorded.await_args_list]
    assert [f.trade_id for f in fills] == ["ws-fee", "next", "recon-ex-1-c1.0"]
    expected_fees = [0.4, 0.3, 0.3] if with_fees else [0.0, 0.0, 1.0]
    assert [f.fee for f in fills] == pytest.approx(expected_fees)
    for fill, row in zip(fills, rows, strict=True):
        assert (fill.last_size, fill.last_price, fill.fee, fill.fee_asset) == (
            row["fill_size"],
            row["fill_price"],
            row["fee"],
            row["fee_asset"],
        )
    assert pending.last_published_fee == pending.last_recorded_fee == {"EUR": 1.0}


@pytest.mark.asyncio
async def test_kraken_gap_retry_after_stream_publish_failure_preserves_fees() -> None:
    """A failed corrective must retry only its own share of the commission.

    Given: A failed first stream publication followed by another trade,
    When: The remaining gap also fails to publish once,
    Then: Successful publications and durable rows charge exactly the same total.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    failures = {"ws-fee", "recon-ex-1-c1.0"}
    delivered: list[ExecutionData] = []

    async def publish(topic: str, fill: ExecutionData) -> bool:
        assert fill.trade_id is not None
        if fill.trade_id in failures:
            failures.remove(fill.trade_id)
            return False
        delivered.append(fill)
        return True

    published.side_effect = publish
    stream = _kraken_fee_stream(order)
    await executor._process_execution(stream)
    await executor._process_execution(replace(stream, exec_id="next", cum_qty=0.8))
    snapshot = _kraken_fee_snapshot(order)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "deferred"
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    rows = [cast(RecordVenueEventParams, c.args[0]) for c in recorded.await_args_list]
    assert sum(f.fee for f in delivered) == sum(r["fee"] or 0.0 for r in rows) == 1.0
    assert [f.fee_asset for f in delivered] == ["EUR"] * 3
    assert len(rows) == 3
    assert pending.unpublished_fills == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("cum_qty", [0.8, None], ids=["stream", "orphan-delta"])
async def test_kraken_stream_waits_for_failed_replay(cum_qty: float | None) -> None:
    """Keep a later trade durable when replay of its predecessor fails.

    Given: The first trade is recorded but cannot be published,
    When: Its replay also fails during a stream or buffered orphan trade,
    Then: Recon publishes both original trades without a venue redelivery.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.side_effect = [False, False, True, True]
    stream = _kraken_fee_stream(order)
    successor = replace(
        stream,
        exec_id="next",
        cum_qty=cum_qty,
        last_price=101.0,
        cum_fee=0.7,
        cum_fee_currency="EUR",
    )
    await executor._process_execution(stream)
    if cum_qty is None:
        await executor._drain_orphans("ex-1", [(successor, time_module.monotonic())])
    else:
        await executor._process_execution(successor)
    assert list(pending.unpublished_fills) == ["ws-fee", "next"]
    assert pending.unpublished_fees["next"] == (0.7 - 0.4, "EUR")
    assert pending.last_seen_cum_qty == 0.0
    assert pending.last_published_fee == {}
    assert pending.last_recorded_cum_qty == 0.8
    assert pending.last_recorded_fee == {"EUR": 0.7}
    rows = [cast(RecordVenueEventParams, c.args[0]) for c in recorded.await_args_list]
    assert [(r["exec_id"], r["cum_fill_size"], r["fill_size"], r["fee"]) for r in rows] == [
        ("ws-fee", 0.4, 0.4, 0.4),
        ("next", 0.8, 0.4, 0.7 - 0.4),
    ]
    snapshot = replace(_kraken_fee_snapshot(order), filled=0.8, fee=0.7)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [cast(ExecutionData, c.args[1]) for c in published.await_args_list]
    assert [f.trade_id for f in fills] == ["ws-fee", "ws-fee", "ws-fee", "next"]
    assert (fills[-1].last_size, fills[-1].last_price, fills[-1].fee, fills[-1].fee_asset) == (
        0.4,
        101.0,
        0.7 - 0.4,
        "EUR",
    )
    assert recorded.await_count == 2
    assert pending.last_published_fee == pending.last_recorded_fee
    assert pending.unpublished_fills == pending.unpublished_fees == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("exec_id", [None, ""])
async def test_failed_prefix_leaves_idless_trade_for_reconciliation(exec_id: str | None) -> None:
    """Leave a trade without an ID for reconciliation when ordered replay stalls.

    Given: A Kraken fill still cannot publish,
    When: A later trade arrives without a usable execution ID,
    Then: The next snapshot closes the gap after the prefix publishes.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.side_effect = [False, False, True, True]
    stream = _kraken_fee_stream(order)
    await executor._process_execution(stream)
    await executor._process_execution(replace(stream, exec_id=exec_id, cum_qty=0.8))
    recorded.assert_awaited_once()
    assert pending.last_recorded_cum_qty == 0.4
    assert list(pending.unpublished_fills) == ["ws-fee"]
    snapshot = replace(_kraken_fee_snapshot(order), filled=0.8, fee=0.8)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    fills = [cast(ExecutionData, c.args[1]) for c in published.await_args_list[2:]]
    rows = [cast(RecordVenueEventParams, c.args[0]) for c in recorded.await_args_list]
    assert [(f.trade_id, f.last_size, f.fee) for f in fills] == [
        ("ws-fee", 0.4, 0.4),
        ("recon-ex-1-c0.8", 0.4, 0.4),
    ]
    assert [(r["exec_id"], r["fill_size"], r["fee"]) for r in rows] == [
        (f.trade_id, f.last_size, f.fee) for f in fills
    ]


@pytest.mark.asyncio
async def test_failed_prefix_ignores_duplicate_deferred_trades() -> None:
    """Keep the durable tail stable across redeliveries while publication is down.

    Given: Two recorded trades still await publication,
    When: The second delta-only trade repeats and a different ID repeats its cumulative,
    Then: The durable quantity, fees and ordered rows stay at the second trade.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    published.return_value = False
    stream = _kraken_fee_stream(order)
    successor = replace(stream, exec_id="next", cum_qty=None)
    await executor._process_execution(stream)
    await executor._process_execution(successor)
    await executor._process_execution(successor)
    await executor._process_execution(replace(successor, exec_id="alias", cum_qty=0.8 + 5e-13))
    assert recorded.await_count == 2
    assert list(pending.unpublished_fills) == ["ws-fee", "next"]
    assert pending.last_recorded_cum_qty == 0.8
    assert pending.last_recorded_fee == {"EUR": 0.8}
    assert pending.last_seen_cum_qty == 0.0
    published.return_value = True
    assert await executor._replay_before_correction(pending, "ex-1")
    assert pending.last_published_fee == pending.last_recorded_fee
    assert pending.last_seen_cum_qty == 0.8


@pytest.mark.asyncio
@pytest.mark.parametrize("fee", [-0.1, 0.0, None])
async def test_adopted_seen_fill_restores_published_watermarks(fee: float | None) -> None:
    """Resume replay after an execution insert was lost in this process.

    Given: A published fill whose execution row is missing at adoption,
    When: Adoption restores the prefix from the local publication cache and another trade arrives,
    Then: Only the later fill publishes and its quantity and fee exclude the prefix.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    stream = replace(
        _kraken_fee_stream(order),
        fees=None,
        fee_usd_equiv=None,
        cum_fee=fee,
        cum_fee_currency="EUR",
    )
    await executor._process_execution(stream)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        recorded.await_args_list[0].args[0]
    ]
    repo.get_executions_for_order.return_value = []
    executor.repository = repo
    pending.order_public_id = "pub-c1"
    assert await executor._seed_adoption_watermarks(pending, order.client_order_id)
    assert pending.last_seen_cum_qty == 0.4
    if fee == 0.0:
        assert await executor._replay_before_correction(pending, "ex-1")
        assert pending.last_published_fee == {"EUR": 0.0}
    await executor._process_execution(replace(stream, exec_id="next", cum_qty=0.8, cum_fee=0.5))
    fills = [cast(ExecutionData, c.args[1]) for c in published.await_args_list]
    assert [(f.trade_id, f.last_size, f.fee) for f in fills] == [
        ("ws-fee", 0.4, fee or 0.0),
        ("next", 0.4, 0.5 - (fee or 0.0)),
    ]
    assert pending.last_published_fee == pending.last_recorded_fee == {"EUR": 0.5}
    assert pending.last_seen_cum_qty == 0.8
    assert pending.unpublished_fills == pending.unpublished_fees == {}
    assert recorded.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("second_size", [0.3, 0.4])
async def test_adoption_counts_each_published_fee_once(second_size: float) -> None:
    """Restore a missing execution without charging the following one twice.

    Given: Two published Kraken trades but only the second execution insert succeeded,
    When: The same process adopts the order and corrects the remaining gap,
    Then: The corrective publishes exactly the fee charged by its durable row.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    stream = _kraken_fee_stream(order)
    await executor._process_execution(stream)
    await executor._process_execution(
        replace(
            stream,
            exec_id="next",
            last_qty=second_size,
            cum_qty=0.4 + second_size,
            cum_fee=0.7,
            cum_fee_currency="EUR",
        )
    )
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        c.args[0] for c in recorded.await_args_list
    ]
    repo.get_executions_for_order.return_value = [
        {"size": second_size, "exec_id": "next", "fee": 0.7 - 0.4, "fee_asset": "EUR"}
    ]
    executor.repository = repo
    pending.order_public_id = "pub-c1"
    assert await executor._seed_adoption_watermarks(pending, order.client_order_id)
    snapshot = _kraken_fee_snapshot(order)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    assert published.await_count == recorded.await_count == 3
    fill = cast(ExecutionData, published.await_args_list[-1].args[1])
    row = cast(RecordVenueEventParams, recorded.await_args_list[-1].args[0])
    assert fill.trade_id == row["exec_id"] == "recon-ex-1-c1.0"
    assert fill.last_size == row["fill_size"] == pytest.approx(0.6 - second_size)
    assert fill.fee_asset == row["fee_asset"] == "EUR"
    assert fill.fee == row["fee"] == pytest.approx(0.3)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("route", "exchange", "second_size"),
    [
        ("restart", "kraken", 0.3),
        ("restart", "kraken", 0.4),
        ("adopt", "kraken", 0.3),
        ("adopt", "kraken", 0.4),
        ("restart", "walutomat", 0.3),
    ],
)
async def test_recovery_replays_execution_insert_hole(
    route: str, exchange: OrderExchange, second_size: float
) -> None:
    """Recover an earlier fill by identity when the later execution is already stored.

    Given: Two published fills with durable venue rows, but only the second execution insert succeeds,
    When: A fresh executor restarts or adopts the order and discovers a venue-ahead fill,
    Then: It repairs the missing execution under its original ID and books the corrective once.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-EUR"
    asset = instrument.partition("-")[2]
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    original, pending, published, recorded = _kraken_fee_executor(order)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.insert_execution.side_effect = [SQLAlchemyError("first execution insert failed"), None]
    client = AsyncMock(spec=ExchangeClientBase)
    client.repository = repo
    client._tracker = SequenceTracker()
    client._log_execution_to_db = ExchangeClientBase._log_execution_to_db.__get__(client)
    original.exchange_client = client
    original._get_exchange_name = MagicMock(return_value=exchange)
    pending.order_public_id = "pub-c1"
    first = replace(_kraken_fee_stream(order), exec_id="first", cum_fee=0.4, cum_fee_currency=asset)
    second_cum = 0.4 + second_size
    await original._process_execution(first)
    await original._process_execution(
        replace(first, exec_id="second", last_qty=second_size, cum_qty=second_cum, cum_fee=0.7)
    )
    repo.get_fill_venue_events_for_order_identity.return_value = [
        entry.args[0] for entry in recorded.await_args_list
    ]
    repo.get_executions_for_order.return_value = [repo.insert_execution.await_args_list[1].kwargs]
    repo.insert_execution.side_effect = None

    recovered, _, replayed, rewrites = _kraken_fee_executor(order)
    recovered.pending_orders.clear()
    recovered.client_by_exchange.clear()
    recovered.repository = repo
    recovered.exchange_client = client
    recovered._get_exchange_name = MagicMock(return_value=exchange)
    recovered._publish_order_status = AsyncMock(return_value=True)
    recovered._recovered_oneshot = AsyncMock(return_value=False)
    snapshot = replace(_kraken_fee_snapshot(order), status=ExchangeOrderStatusEnum.OPEN, amount=2.0)
    if route == "restart":
        db_order = _make_db_order(instrument=instrument, exchange=exchange, size=2.0)
        assert await recovered._recover_single_order(db_order, {"ex-1": snapshot}, exchange)
    else:
        repo.get_order_identity_for_client_order_id.return_value = (
            1,
            "pub-c1",
            "ex-1",
            0.0,
            "open",
            None,
        )
        command = _durable_command(material={"instrument": instrument, "quantity": 2.0})
        await recovered._adopt_dispatched_snapshot(command, order, snapshot, "c1", exchange)
        adopted = recovered.pending_orders[order.client_order_id]
        assert await recovered._reconcile_fill_gap(exchange, "ex-1", adopted, snapshot) == "emitted"

    expected = [
        ("first", 0.4, 0.4, asset),
        ("second", pytest.approx(second_size), pytest.approx(0.3), asset),
        ("recon-ex-1-c1.0", pytest.approx(1.0 - second_cum), pytest.approx(0.3), asset),
    ]
    history = [cast(ExecutionData, entry.args[1]) for entry in published.await_args_list]
    replay = [cast(ExecutionData, entry.args[1]) for entry in replayed.await_args_list]
    assert [
        (fill.trade_id, fill.last_size, fill.fee, fill.fee_asset) for fill in history
    ] == expected[:2]
    assert [(fill.trade_id, fill.last_size, fill.fee, fill.fee_asset) for fill in replay] == [
        expected[0],
        expected[2],
    ]
    rows = [
        cast(RecordVenueEventParams, entry.args[0])
        for entry in recorded.await_args_list + rewrites.await_args_list
        if entry.args[0]["event_type"] == "fill_observed"
    ]
    assert [
        (row["exec_id"], row["fill_size"], row["fee"], row["fee_asset"]) for row in rows
    ] == expected
    fees_by_id = {row["exec_id"]: row["fee"] for row in rows}
    assert all(fill.fee == fees_by_id[fill.trade_id] for fill in history + replay)
    inserts = [entry.kwargs for entry in repo.insert_execution.await_args_list[1:]]
    assert [(row["exec_id"], row["size"], row["fee"], row["fee_asset"]) for row in inserts] == [
        expected[1],
        expected[0],
        expected[2],
    ]


def _ledger_executor(
    order: OrderRequestData,
    exchange: OrderExchange,
    repo: AsyncMock,
    outcomes: list[bool],
    ledger: list[ExecutionData],
) -> tuple[MergedDummyExecutor, base_module.PendingOrderState, AsyncMock]:
    """Track one order and keep only the fills whose publish succeeded."""
    executor, pending, _, recorded = _kraken_fee_executor(order)

    async def publish(topic: str, fill: ExecutionData) -> bool:
        """Consume the next scripted outcome and log a successful fill."""
        delivered = outcomes.pop(0) if outcomes else True
        if delivered:
            ledger.append(fill)
        return delivered

    executor._publish_execution = AsyncMock(side_effect=publish)
    client = AsyncMock(spec=ExchangeClientBase)
    client.repository = repo
    client._tracker = SequenceTracker()
    client._log_execution_to_db = ExchangeClientBase._log_execution_to_db.__get__(client)
    executor.exchange_client = client
    executor._get_exchange_name = MagicMock(return_value=exchange)
    executor._publish_order_status = AsyncMock(return_value=True)
    executor._recovered_oneshot = AsyncMock(return_value=False)
    pending.db_order_id = 1
    pending.order_public_id = "pub-c1"
    return executor, pending, recorded


def _venue_fill(
    order: OrderRequestData, exchange: OrderExchange, exec_id: str, size: float, cum: float
) -> ExecutionUpdate:
    """Build a Walutomat cumulative poll or a Kraken Futures delta-only fill."""
    asset = order.instrument.partition("-")[2]
    frame = replace(
        _kraken_fee_stream(order),
        exec_id=exec_id,
        last_qty=size,
        fees=[ExecutionFeeBreakdown(asset=asset, quantity=size)],
    )
    if exchange == "walutomat":
        return replace(frame, cum_qty=cum, cum_fee=cum, cum_fee_currency=asset)
    return replace(frame, cum_qty=None)


def _venue_snapshot(order: OrderRequestData, filled: float) -> ExchangeOrderSnapshot:
    """Report an open order with its filled quantity and cumulative fee."""
    return replace(
        _kraken_fee_snapshot(order),
        status=ExchangeOrderStatusEnum.OPEN,
        amount=2.0,
        filled=filled,
        fee=filled,
    )


def _durable_fill_rows(*recorders: AsyncMock) -> list[RecordVenueEventParams]:
    """Collect the fill rows that the executors wrote, in order."""
    return [
        cast(RecordVenueEventParams, entry.args[0])
        for recorder in recorders
        for entry in recorder.await_args_list
        if entry.args[0]["event_type"] == "fill_observed"
    ]


def _assert_booked_once(
    ledger: list[ExecutionData], rows: list[RecordVenueEventParams], filled: float
) -> None:
    """Check that every durable fill published once with its own recorded fee."""
    trade_ids = [fill.trade_id for fill in ledger]
    assert len(trade_ids) == len(set(trade_ids))
    assert sum(fill.last_size for fill in ledger) == pytest.approx(filled)
    fees: dict[str | None, float] = {}
    for row in rows:
        fees.setdefault(row["exec_id"], row["fee"] or 0.0)
    assert set(trade_ids) == set(fees)
    for fill in ledger:
        assert fill.fee >= 0
        assert fill.fee == pytest.approx(fees[fill.trade_id])


async def _restart_from_durable_planes(
    order: OrderRequestData,
    exchange: OrderExchange,
    repo: AsyncMock,
    rows: list[RecordVenueEventParams],
    ledger: list[ExecutionData],
) -> AsyncMock:
    """Start a fresh executor from the rows and executions written so far."""
    repo.get_fill_venue_events_for_order_identity.return_value = list(rows)
    repo.get_executions_for_order.return_value = [
        entry.kwargs for entry in repo.insert_execution.await_args_list
    ]
    recovered, _, rewrites = _ledger_executor(order, exchange, repo, [], ledger)
    recovered.pending_orders.clear()
    recovered.client_by_exchange.clear()
    recovered.repository = repo
    db_order = _make_db_order(instrument=order.instrument, exchange=exchange, size=2.0)
    await recovered._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.7)}, exchange)
    return rewrites


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exchange", "follow_up"),
    [
        ("walutomat", "stream"),
        ("walutomat", "recon"),
        ("kraken_futures", "stream"),
        ("kraken_futures", "recon"),
    ],
)
async def test_non_kraken_failed_publish_heals_before_restart(
    exchange: OrderExchange, follow_up: str
) -> None:
    """Replay a failed non-Kraken publish under its own ID before anything absorbs it.

    Given: A Walutomat or Kraken Futures fill whose publish failed after its durable row,
    When: A later stream fill or a reconciliation corrective arrives, then the executor restarts,
    Then: Every fill publishes once with its recorded fee and the restart publishes nothing more.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-USD"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, pending, recorded = _ledger_executor(order, exchange, repo, [False], ledger)
    await original._process_execution(_venue_fill(order, exchange, "F1", 0.4, 0.4))
    if follow_up == "stream":
        await original._process_execution(_venue_fill(order, exchange, "F2", 0.3, 0.7))
    else:
        snapshot = _venue_snapshot(order, 0.4)
        assert await original._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "emitted"
        await original._process_execution(_venue_fill(order, exchange, "F2", 0.3, 0.7))

    rewrites = await _restart_from_durable_planes(
        order, exchange, repo, _durable_fill_rows(recorded), ledger
    )

    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    _assert_booked_once(ledger, _durable_fill_rows(recorded, rewrites), 0.7)


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["walutomat", "kraken_futures"])
async def test_live_fill_during_stalled_replay_publishes_under_its_own_id(
    exchange: OrderExchange,
) -> None:
    """Queue a live fill that arrives while a recovered replay still fails.

    Given: A restarted executor whose replay of an unpublished durable fill keeps failing,
    When: A live fill arrives during the stall and publication later heals,
    Then: Both fills publish in order under their own IDs, and a second restart adds nothing.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-USD"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, exchange, repo, [False], ledger)
    await original._process_execution(_venue_fill(order, exchange, "F1", 0.4, 0.4))
    repo.get_fill_venue_events_for_order_identity.return_value = _durable_fill_rows(recorded)
    repo.get_executions_for_order.return_value = []
    outcomes = [False] * 10
    stalled, _, live_rows = _ledger_executor(order, exchange, repo, outcomes, ledger)
    stalled.pending_orders.clear()
    stalled.client_by_exchange.clear()
    stalled.repository = repo
    db_order = _make_db_order(instrument=instrument, exchange=exchange, size=2.0)
    await stalled._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.4)}, exchange)
    await stalled._process_execution(_venue_fill(order, exchange, "F2", 0.3, 0.7))
    adopted = stalled.pending_orders[order.client_order_id]
    assert list(adopted.unpublished_fills) == ["F1", "F2"]
    assert ledger == []
    outcomes.clear()

    snapshot = _venue_snapshot(order, 0.7)
    assert await stalled._reconcile_fill_gap(exchange, "ex-1", adopted, snapshot) == "emitted"
    assert [(fill.trade_id, fill.last_size) for fill in ledger] == [
        ("F1", 0.4),
        ("F2", pytest.approx(0.3)),
    ]
    rows = _durable_fill_rows(recorded, live_rows)
    rewrites = await _restart_from_durable_planes(order, exchange, repo, rows, ledger)

    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    _assert_booked_once(ledger, rows + _durable_fill_rows(rewrites), 0.7)


def _assert_fill_invariants(
    ledger: list[ExecutionData], rows: list[RecordVenueEventParams] | list[VenueEventRow]
) -> None:
    """Check that each fill published at most once with its durable fee and currency."""
    trade_ids = [fill.trade_id for fill in ledger]
    assert len(trade_ids) == len(set(trade_ids))
    durable: dict[str | None, tuple[float, str]] = {}
    for row in rows:
        durable.setdefault(row["exec_id"], (row["fee"] or 0.0, row["fee_asset"] or ""))
    for fill in ledger:
        fee, asset = durable[fill.trade_id]
        assert fill.fee >= 0
        assert fill.fee == pytest.approx(fee)
        assert fill.fee_asset == asset


def _blocked_fill(
    order: OrderRequestData, exchange: OrderExchange, exec_id: str, size: float, cum: float
) -> ExecutionUpdate:
    """Build a venue fill, carrying the cumulative on Kraken spot as well."""
    frame = _venue_fill(order, exchange, exec_id, size, cum)
    return replace(frame, cum_qty=cum) if exchange == "kraken" else frame


def _fresh_ledger_executor(
    order: OrderRequestData,
    exchange: OrderExchange,
    repo: AsyncMock,
    outcomes: list[bool],
    ledger: list[ExecutionData],
) -> tuple[MergedDummyExecutor, AsyncMock]:
    """Build a restarted executor that tracks nothing yet."""
    executor, _, recorded = _ledger_executor(order, exchange, repo, outcomes, ledger)
    executor.pending_orders.clear()
    executor.client_by_exchange.clear()
    executor.repository = repo
    return executor, recorded


def _absorbed_legacy_planes(repo: AsyncMock) -> list[VenueEventRow]:
    """Seed F0 with a lost execution insert and F1 absorbed by a corrective."""
    rows = [_fill_row(0.1, 0.1, "F0", fee=0.01), _fill_row(0.5, 0.4, "F1", fee=0.04)]
    for row in rows:
        row["fee_asset"] = "PLN"
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = [
        {"exec_id": "recon-ex-1-c0.5", "size": 0.4, "fee": 0.04, "fee_asset": "PLN"}
    ]
    return cast(list[VenueEventRow], rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["restart", "adopt"])
async def test_absorbed_fill_behind_insert_gap_blocks_recovery(route: str) -> None:
    """Block an order whose published fills cannot be proven by exec id.

    Given: F0 published but lost its execution insert, and a corrective absorbed unpublished F1,
    When: A fresh executor restarts or adopts the order and later fills arrive,
    Then: Nothing publishes, the order is blocked with a critical alert, and the terminal is held.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    rows = _absorbed_legacy_planes(repo)
    ledger: list[ExecutionData] = []
    executor, recorded = _fresh_ledger_executor(order, "walutomat", repo, [], ledger)
    snapshot = _venue_snapshot(order, 0.5)
    with patch.object(base_module.logger, "critical") as critical:
        if route == "restart":
            db_order = _make_db_order(instrument="EUR-PLN", exchange="walutomat", size=2.0)
            assert await executor._recover_single_order(db_order, {"ex-1": snapshot}, "walutomat")
            pending = executor.pending_orders[order.client_order_id]
        else:
            pending = base_module.PendingOrderState(
                request=order, exchange_order_id="ex-1", order_public_id="pub-c1", oneshot=False
            )
            executor.pending_orders[order.client_order_id] = pending
            executor.client_by_exchange["ex-1"] = order.client_order_id
            assert await executor._seed_adoption_watermarks(pending, order.client_order_id)
            assert (
                await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot)
                == "deferred"
            )
    assert ledger == []
    assert "Fill recovery BLOCKED" in critical.call_args.args[0]
    assert pending.recovery_blocked is not None
    assert pending.unpublished_fills == {}

    await executor._process_execution(_venue_fill(order, "walutomat", "F2", 0.2, 0.7))
    closed = replace(snapshot, status=ExchangeOrderStatusEnum.CLOSED, filled=0.7)
    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, closed) == "deferred"
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=closed)
    await executor._reconcile_disappeared_order("walutomat", "ex-1", pending)

    assert ledger == []
    assert executor.pending_orders[order.client_order_id] is pending
    assert "fill recovery blocked orders: 1" in executor._heartbeat_warning_reasons(0.0, 0.0, {})
    written = _durable_fill_rows(recorded)
    assert [(row["exec_id"], row["fill_size"]) for row in written] == [("F2", pytest.approx(0.2))]
    _assert_fill_invariants(ledger, rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "walutomat", "kraken_futures"])
async def test_failed_executions_read_blocks_until_proven(exchange: OrderExchange) -> None:
    """Publish nothing while the executions plane is unreadable, then book each fill once.

    Given: A recorded but unpublished F1 and an executions read that fails at restart,
    When: A live F2 arrives while blocked, then the read heals at the next reconciliation,
    Then: Nothing publishes while blocked, and the proven replay books F1 and F2 once each.
    """
    instrument = {"kraken": "BTC-EUR", "walutomat": "EUR-PLN"}.get(exchange, "BTC-USD")
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, exchange, repo, [False], ledger)
    await original._process_execution(_blocked_fill(order, exchange, "F1", 0.4, 0.4))
    repo.get_fill_venue_events_for_order_identity.return_value = _durable_fill_rows(recorded)
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    executor, live_rows = _fresh_ledger_executor(order, exchange, repo, [], ledger)
    db_order = _make_db_order(instrument=instrument, exchange=exchange, size=2.0)
    await executor._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.4)}, exchange)
    assert ledger == []
    pending = executor.pending_orders[order.client_order_id]
    assert pending.recovery_blocked is not None
    await executor._process_execution(_blocked_fill(order, exchange, "F2", 0.3, 0.7))
    assert ledger == []

    rows = _durable_fill_rows(recorded, live_rows)
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.side_effect = None
    repo.get_executions_for_order.return_value = []
    snapshot = _venue_snapshot(order, 0.7)
    assert await executor._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "no_gap"

    assert pending.recovery_blocked is None
    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    _assert_booked_once(ledger, rows, 0.7)


def _confirmed_cancel(order: OrderRequestData, exchange: OrderExchange) -> OrderCancelData:
    """Build the cancel request that the venue confirms for order ex-1."""
    return OrderCancelData(
        session_id="",
        sequence_id=0,
        public_id="cancel-1",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange=exchange,
        instrument=order.instrument,
        exchange_order_id="ex-1",
        client_order_id=order.client_order_id,
    )


async def _cancel_queued_fill(
    order: OrderRequestData, exchange: OrderExchange, path: str, outcomes: list[bool]
) -> tuple[MergedDummyExecutor, list[ExecutionData], list[int]]:
    """Queue an unpublished F1, then confirm a cancel by request or by stream."""
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, _, _ = _ledger_executor(order, exchange, repo, outcomes, ledger)
    terminals: list[int] = []

    async def terminal(*args: object, **kwargs: object) -> bool:
        """Note how many fills had published when the terminal went out."""
        terminals.append(len(ledger))
        return True

    executor._record_or_hold_order_terminal = AsyncMock(return_value=order.instrument)
    executor._publish_cancel_event = AsyncMock(side_effect=terminal)
    executor._publish_stream_terminal_event = AsyncMock(side_effect=terminal)
    await executor._process_execution(_blocked_fill(order, exchange, "F1", 0.4, 0.4))
    canceled = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )
    if path == "request":
        await executor._handle_cancel_result(_confirmed_cancel(order, exchange), canceled, exchange)
    else:
        frame = replace(
            _kraken_fee_stream(order),
            exec_type="canceled",
            exec_id=None,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            cum_qty=None,
            last_qty=None,
            fees=None,
        )
        await executor._process_execution(frame)
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=canceled)
    return executor, ledger, terminals


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "walutomat"])
@pytest.mark.parametrize("path", ["request", "stream"])
async def test_cancel_publishes_queued_fill_before_terminal(
    exchange: OrderExchange, path: str
) -> None:
    """Drain an unpublished fill before a confirmed cancel ends tracking.

    Given: F1 recorded but its publish failed, and the venue then confirms a cancel,
    When: The cancel is handled with publication healthy again,
    Then: F1 publishes once before the terminal and tracking ends.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-EUR"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    executor, ledger, terminals = await _cancel_queued_fill(order, exchange, path, [False])

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert terminals[0] == 1
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "walutomat"])
@pytest.mark.parametrize("path", ["request", "stream"])
async def test_cancel_keeps_fill_that_still_cannot_publish(
    exchange: OrderExchange, path: str
) -> None:
    """Keep tracking a queued fill whose publish fails again during a confirmed cancel.

    Given: F1 recorded but unpublished, and its retry fails while the cancel is handled,
    When: The next reconciliation finds the canceled order with publication healthy,
    Then: F1 publishes exactly once before the stream terminal and tracking then ends.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-EUR"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    executor, ledger, terminals = await _cancel_queued_fill(order, exchange, path, [False, False])
    pending = executor.pending_orders[order.client_order_id]
    assert list(pending.unpublished_fills) == ["F1"]
    assert ledger == []

    await executor._reconcile_disappeared_order(exchange, "ex-1", pending)

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert terminals[-1] == 1
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["request", "stream"])
async def test_cancel_drain_stops_when_replayed_fill_completes_order(path: str) -> None:
    """Stop draining and emit no cancel terminal once a replayed fill completes the order.

    Given: A fully sized F1 recorded but unpublished, then a venue-confirmed or stream cancel,
    When: The drain replays F1 and that fill completes the order,
    Then: F1 publishes once, no cancel terminal is recorded or published, and no tracking remains.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=0.4)
    executor, ledger, terminals = await _cancel_queued_fill(order, "kraken", path, [False])

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert terminals == []
    cast(AsyncMock, executor._record_or_hold_order_terminal).assert_not_awaited()
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["no_public_id", "fill_rows_unreadable"])
async def test_blocked_recovery_stays_blocked_without_evidence(evidence: str) -> None:
    """Keep the block while the durable planes cannot be read again.

    Given: A blocked order whose venue fill exceeds the proven prefix,
    When: Reconciliation lacks the order identity or cannot read the fill rows,
    Then: The gap defers and nothing publishes.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.side_effect = SQLAlchemyError(
        "fill rows unreadable"
    )
    ledger: list[ExecutionData] = []
    executor, pending, _ = _ledger_executor(order, "walutomat", repo, [], ledger)
    executor.repository = repo
    pending.recovery_blocked = "the executions read failed"
    if evidence == "no_public_id":
        pending.order_public_id = None
    snapshot = _venue_snapshot(order, 0.4)

    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot) == "deferred"
    assert ledger == []
    assert pending.recovery_blocked is not None


@pytest.mark.asyncio
async def test_published_total_beyond_executions_blocks_recovery() -> None:
    """Block a restart whose order row records a publication that no execution explains.

    Given: A legacy F1 row of 0.4 with no execution, and an order row recording 0.4 filled
        because a corrective published it and then lost its execution insert,
    When: A fresh executor restarts the order and reconciliation retries the proof,
    Then: F1 is not republished and the order stays blocked until F1's execution is repaired.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    row = _fill_row(0.4, 0.4, "F1", fee=0.04)
    row["fee_asset"] = "PLN"
    rows = cast(list[VenueEventRow], [row])
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = []
    ledger: list[ExecutionData] = []
    executor, _ = _fresh_ledger_executor(order, "walutomat", repo, [], ledger)
    snapshot = _venue_snapshot(order, 0.4)
    db_order = _make_db_order(instrument="EUR-PLN", exchange="walutomat", size=2.0, filled_size=0.4)
    with patch.object(base_module.logger, "critical") as critical:
        assert await executor._recover_single_order(db_order, {"ex-1": snapshot}, "walutomat")
    pending = executor.pending_orders[order.client_order_id]
    assert ledger == []
    assert "Fill recovery BLOCKED" in critical.call_args.args[0]
    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot) == "deferred"
    assert ledger == []
    assert pending.recovery_blocked is not None

    repo.get_executions_for_order.return_value = [
        {"exec_id": "F1", "size": 0.4, "fee": 0.04, "fee_asset": "PLN"}
    ]
    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot) == "no_gap"

    assert pending.recovery_blocked is None
    assert ledger == []
    _assert_fill_invariants(ledger, rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["walutomat", "kraken_futures"])
async def test_stale_venue_snapshot_never_lifts_a_block(exchange: OrderExchange) -> None:
    """Lift a block only on a durable proof, never on a venue snapshot.

    Given: F1 published 0.4 with its execution, and a restart whose executions read fails,
    When: Reconciliation sees a stale zero snapshot and then 0.4 while executions stay unreadable,
    Then: Nothing more publishes until a readable executions plane proves F1 and lifts the block.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-USD"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, exchange, repo, [], ledger)
    await original._process_execution(_venue_fill(order, exchange, "F1", 0.4, 0.4))
    rows = _durable_fill_rows(recorded)
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    executor, _ = _fresh_ledger_executor(order, exchange, repo, [], ledger)
    db_order = _make_db_order(instrument=instrument, exchange=exchange, size=2.0, filled_size=0.4)
    await executor._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.4)}, exchange)
    pending = executor.pending_orders[order.client_order_id]

    for filled in (0.0, 0.4):
        snapshot = _venue_snapshot(order, filled)
        assert await executor._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "deferred"
        assert pending.recovery_blocked is not None
    assert [fill.trade_id for fill in ledger] == ["F1"]

    repo.get_executions_for_order.side_effect = None
    repo.get_executions_for_order.return_value = [
        entry.kwargs for entry in repo.insert_execution.await_args_list
    ]
    snapshot = _venue_snapshot(order, 0.4)
    assert await executor._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "no_gap"
    assert pending.recovery_blocked is None
    assert [fill.trade_id for fill in ledger] == ["F1"]
    _assert_fill_invariants(ledger, rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "walutomat"])
async def test_cancel_reporting_unbooked_fill_keeps_tracking(exchange: OrderExchange) -> None:
    """Keep tracking when the cancel response reports fills nobody booked.

    Given: A tracked order with nothing booked, and a cancel response reporting 0.4 filled,
    When: The confirmed cancel is handled and reconciliation then reads the canceled order,
    Then: Tracking survives the cancel with an error, and reconciliation books 0.4 once.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-EUR"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, pending, recorded = _ledger_executor(order, exchange, repo, [], ledger)
    executor._record_or_hold_order_terminal = AsyncMock(return_value=order.instrument)
    executor._publish_cancel_event = AsyncMock(return_value=True)
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    canceled = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )

    with patch.object(base_module.logger, "error") as error:
        await executor._handle_cancel_result(_confirmed_cancel(order, exchange), canceled, exchange)

    assert executor.pending_orders[order.client_order_id] is pending
    assert any("cancel reports" in entry.args[0] for entry in error.call_args_list)
    assert ledger == []
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=canceled)
    await executor._reconcile_disappeared_order(exchange, "ex-1", pending)
    assert [(fill.trade_id, fill.last_size) for fill in ledger] == [
        ("recon-ex-1-c0.4", pytest.approx(0.4))
    ]
    assert order.client_order_id not in executor.pending_orders
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
async def test_fill_waiting_on_cancel_lock_rechecks_its_holder() -> None:
    """Re-check correlation after the fill lock is acquired.

    Given: A Kraken corrective recorded but unpublished, and a confirmed cancel holding
        the fill lock while the real fill waits behind it,
    When: The cancel publishes the corrective and ends tracking before the fill resumes,
    Then: The real fill publishes nothing, so the quantity books once.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, pending, recorded = _ledger_executor(order, "kraken", repo, [False], ledger)
    executor._record_or_hold_order_terminal = AsyncMock(return_value=order.instrument)
    executor._publish_cancel_event = AsyncMock(return_value=True)
    snapshot = _venue_snapshot(order, 0.4)
    assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "deferred"
    assert list(pending.unpublished_fills) == ["recon-ex-1-c0.4"]
    canceled = replace(snapshot, status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6)

    await pending.fill_lock.acquire()
    cancel_task = asyncio.create_task(
        executor._handle_cancel_result(_confirmed_cancel(order, "kraken"), canceled, "kraken")
    )
    await asyncio.sleep(0)
    fill_task = asyncio.create_task(
        executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
    )
    await asyncio.sleep(0)
    pending.fill_lock.release()
    await cancel_task
    await fill_task

    assert [fill.trade_id for fill in ledger] == ["recon-ex-1-c0.4"]
    assert order.client_order_id not in executor.pending_orders
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
async def test_execution_kept_when_tracking_keeps_changing() -> None:
    """Keep a frame whose tracking changes every time it reaches the fill lock.

    Given: An execution whose holder is replaced each time it acquires the fill lock,
    When: The executor processes it,
    Then: After the bounded attempts it is kept for recovery with a critical alert,
        never dropped, and nothing publishes.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live")
    executor, _, published, _ = _kraken_fee_executor(order)
    attempts = AsyncMock(return_value=False)
    executor._apply_under_current_holder = attempts
    frame = _kraken_fee_stream(order)
    with (
        patch.object(base_module.logger, "error") as error,
        patch.object(base_module.logger, "critical") as critical,
    ):
        await executor._process_execution(frame)

    assert attempts.await_count == base_module._FILL_LOCK_RESOLVE_ATTEMPTS
    assert "unresolved fill" in critical.call_args.args[0]
    assert not any("dropped" in entry.args[0] for entry in error.call_args_list)
    assert executor._unresolved_fill_frames == {"ex-1": [frame]}
    published.assert_not_awaited()


@pytest.mark.asyncio
async def test_unblock_replays_before_a_waiting_live_fill() -> None:
    """Prove outside the fill lock, then hold it from the re-check through the replay.

    Given: A restart blocked by an unreadable executions plane over an unpublished F1,
    When: The read heals and a live F2 arrives during the locked re-check of the proof,
    Then: The pass itself replays F1 before F2 runs, and each fill books once.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, "walutomat", repo, [False], ledger)
    await original._process_execution(_venue_fill(order, "walutomat", "F1", 0.4, 0.4))
    repo.get_fill_venue_events_for_order_identity.return_value = _durable_fill_rows(recorded)
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    executor, live_rows = _fresh_ledger_executor(order, "walutomat", repo, [], ledger)
    db_order = _make_db_order(instrument="EUR-PLN", exchange="walutomat", size=2.0)
    await executor._recover_single_order(
        db_order, {"ex-1": _venue_snapshot(order, 0.4)}, "walutomat"
    )
    pending = executor.pending_orders[order.client_order_id]
    assert pending.recovery_blocked is not None
    publishers: list[asyncio.Task[object] | None] = []
    deliver = cast(AsyncMock, executor._publish_execution).side_effect

    async def traced(topic: str, fill: ExecutionData) -> bool:
        """Note which task published the fill."""
        publishers.append(asyncio.current_task())
        return cast(bool, await deliver(topic, fill))

    executor._publish_execution = AsyncMock(side_effect=traced)
    live: list[asyncio.Task[None]] = []

    async def heal(order_public_id: str, as_of: datetime, **kwargs: bool) -> list[ExecutionRow]:
        """Return a readable executions plane; a live F2 queues on the lock during the re-check."""
        reads.append(executor.pending_orders[order.client_order_id].fill_lock.locked())
        if len(reads) == 2:
            live_fill = _venue_fill(order, "walutomat", "F2", 0.3, 0.7)
            live.append(asyncio.create_task(executor._process_execution(live_fill)))
            await asyncio.sleep(0)
        return []

    reads: list[bool] = []
    repo.get_executions_for_order.side_effect = heal
    recon = asyncio.create_task(
        executor._reconcile_fill_gap("walutomat", "ex-1", pending, _venue_snapshot(order, 0.7))
    )
    await recon
    await live[0]

    assert reads == [False, True]
    assert pending.recovery_blocked is None
    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    assert publishers[0] is recon
    _assert_booked_once(ledger, _durable_fill_rows(recorded, live_rows), 0.7)


@pytest.mark.asyncio
async def test_futures_redelivery_after_cache_eviction_is_not_republished() -> None:
    """Keep published fill IDs for the life of the order, beyond the bounded cache.

    Given: A Kraken Futures delta-only fill that published once,
    When: The exec-id cache evicts it and the venue redelivers the same fill,
    Then: The redelivery publishes nothing.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, _, recorded = _ledger_executor(order, "kraken_futures", repo, [], ledger)
    fill = _venue_fill(order, "kraken_futures", "F1", 0.4, 0.4)
    await executor._process_execution(fill)
    executor._seen_exec_ids.clear()
    await executor._process_execution(fill)

    assert [entry.trade_id for entry in ledger] == ["F1"]
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
async def test_adoption_blocks_on_order_row_published_total() -> None:
    """Keep the order row's published total through ghost adoption.

    Given: A legacy F1 row of 0.4 without an execution, and an active order row recording
        0.4 filled because a corrective published it and then lost its execution insert,
    When: Reconciliation adopts the order from the venue,
    Then: The order is adopted blocked and F1 is not replayed under its own ID.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    row = _fill_row(0.4, 0.4, "F1", fee=0.04)
    row["fee_asset"] = "PLN"
    rows = cast(list[VenueEventRow], [row])
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = []
    repo.get_order_identity_for_client_order_id.return_value = (
        1,
        "pub-c1",
        "ex-1",
        0.4,
        "partially_filled",
        None,
    )
    ledger: list[ExecutionData] = []
    executor, _ = _fresh_ledger_executor(order, "walutomat", repo, [], ledger)
    snapshot = _venue_snapshot(order, 0.4)
    command = _durable_command(material={"instrument": "EUR-PLN", "quantity": 2.0})

    await executor._adopt_dispatched_snapshot(
        command, order, snapshot, order.client_order_id, "walutomat"
    )

    pending = executor.pending_orders[order.client_order_id]
    assert pending.published_total_record == pytest.approx(0.4)
    assert pending.recovery_blocked is not None
    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot) == "deferred"
    assert ledger == []
    _assert_fill_invariants(ledger, rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "walutomat"])
async def test_unreadable_fill_rows_block_until_both_planes_read(exchange: OrderExchange) -> None:
    """Block a restart whose durable fill rows cannot be read, whatever the venue reports.

    Given: F1 published 0.4 with its execution, and a restart whose venue_events read fails
        while the venue snapshot is stale at zero,
    When: Reconciliation sees 0.4 while the read still fails, then both reads succeed,
    Then: Nothing more publishes, and only the durable proof lifts the block.
    """
    instrument = "EUR-PLN" if exchange == "walutomat" else "BTC-EUR"
    order = make_order(exchange=exchange, instrument=instrument, mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, exchange, repo, [], ledger)
    await original._process_execution(_blocked_fill(order, exchange, "F1", 0.4, 0.4))
    rows = _durable_fill_rows(recorded)
    repo.get_fill_venue_events_for_order_identity.side_effect = SQLAlchemyError(
        "fill rows unreadable"
    )
    repo.get_executions_for_order.return_value = [
        entry.kwargs for entry in repo.insert_execution.await_args_list
    ]
    executor, _ = _fresh_ledger_executor(order, exchange, repo, [], ledger)
    db_order = _make_db_order(instrument=instrument, exchange=exchange, size=2.0, filled_size=0.4)
    with patch.object(base_module.logger, "critical") as critical:
        await executor._recover_single_order(
            db_order, {"ex-1": _venue_snapshot(order, 0.0)}, exchange
        )
    pending = executor.pending_orders[order.client_order_id]
    assert pending.recovery_blocked is not None
    assert "Fill recovery BLOCKED" in critical.call_args.args[0]

    snapshot = _venue_snapshot(order, 0.4)
    assert await executor._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "deferred"
    assert [fill.trade_id for fill in ledger] == ["F1"]

    repo.get_fill_venue_events_for_order_identity.side_effect = None
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    assert await executor._reconcile_fill_gap(exchange, "ex-1", pending, snapshot) == "no_gap"
    assert pending.recovery_blocked is None
    assert [fill.trade_id for fill in ledger] == ["F1"]
    _assert_fill_invariants(ledger, rows)


def _held_cancel_executor(
    order: OrderRequestData, ledger: list[ExecutionData], outcomes: list[bool] | None = None
) -> tuple[MergedDummyExecutor, base_module.PendingOrderState, AsyncMock]:
    """Track a Kraken order whose terminal writes succeed and whose events are captured."""
    repo = AsyncMock(spec=SQLAlchemyRepository)
    executor, pending, recorded = _ledger_executor(order, "kraken", repo, outcomes or [], ledger)
    executor._record_or_hold_order_terminal = AsyncMock(return_value=order.instrument)
    executor._publish_cancel_event = AsyncMock(return_value=None)
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    return executor, pending, recorded


def _canceled_frame(order: OrderRequestData, cum: float | None) -> ExecutionUpdate:
    """Build a stream cancel frame that may carry the venue's filled cumulative."""
    return replace(
        _kraken_fee_stream(order),
        exec_type="canceled",
        exec_id=None,
        order_status=ExchangeOrderStatusEnum.CANCELED,
        cum_qty=cum,
        last_qty=None,
        fees=None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal", ["stale_read", "stream"])
async def test_held_cancel_survives_every_terminal_path(terminal: str) -> None:
    """Hold the terminal of a cancel that reported fills nobody booked, on every path.

    Given: A confirmed cancel that reports 0.4 filled while nothing is booked,
    When: A stale cancelled read reporting 0, or a stream cancel, arrives before the booking,
    Then: Tracking stays and nothing terminal publishes until reconciliation books 0.4 once.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    ledger: list[ExecutionData] = []
    executor, pending, recorded = _held_cancel_executor(order, ledger)
    canceled = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )
    client = cast(AsyncMock, executor.exchange_client)

    await executor._handle_cancel_result(_confirmed_cancel(order, "kraken"), canceled, "kraken")
    if terminal == "stale_read":
        client.get_order = AsyncMock(return_value=replace(canceled, filled=0.0))
        await executor._reconcile_disappeared_order("kraken", "ex-1", pending)
    else:
        await executor._process_execution(_canceled_frame(order, None))

    assert executor.pending_orders[order.client_order_id] is pending
    cast(AsyncMock, executor._publish_cancel_event).assert_not_awaited()
    cast(AsyncMock, executor._publish_stream_terminal_event).assert_not_awaited()
    assert ledger == []

    client.get_order = AsyncMock(return_value=canceled)
    await executor._reconcile_disappeared_order("kraken", "ex-1", pending)
    assert [(fill.trade_id, fill.last_size) for fill in ledger] == [
        ("recon-ex-1-c0.4", pytest.approx(0.4))
    ]
    cast(AsyncMock, executor._publish_stream_terminal_event).assert_awaited_once()
    assert order.client_order_id not in executor.pending_orders
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
@pytest.mark.parametrize("hold", ["blocked", "queued", "unbooked"])
async def test_held_rest_cancel_publishes_no_cancelled(hold: str) -> None:
    """Publish no CANCELLED while a confirmed cancel holds tracking for its fills.

    Given: A blocked recovery, a queued unpublished fill, or a cancel reporting unbooked fill,
    When: The venue confirms the cancel,
    Then: Tracking stays and no CANCELLED event goes out ahead of the fills.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    ledger: list[ExecutionData] = []
    executor, pending, _ = _held_cancel_executor(order, ledger, [False, False])
    reported = 0.0
    if hold == "blocked":
        pending.recovery_blocked = "the executions read failed"
    elif hold == "queued":
        await executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
        assert list(pending.unpublished_fills) == ["F1"]
    else:
        reported = 0.4
    canceled = replace(
        _venue_snapshot(order, reported), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )

    await executor._handle_cancel_result(_confirmed_cancel(order, "kraken"), canceled, "kraken")

    assert executor.pending_orders[order.client_order_id] is pending
    assert pending.cancel_event_held
    cast(AsyncMock, executor._publish_cancel_event).assert_not_awaited()
    assert ledger == []


@pytest.mark.asyncio
async def test_stream_cancel_with_unbooked_cumulative_is_held() -> None:
    """Hold a stream cancel whose cumulative exceeds what was booked.

    Given: A tracked Kraken order with nothing booked,
    When: A stream cancel frame reports 0.4 filled ahead of the trade frame,
    Then: The terminal is held and tracking stays, so reconciliation can book the fill.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    ledger: list[ExecutionData] = []
    executor, pending, _ = _held_cancel_executor(order, ledger)

    await executor._process_execution(_canceled_frame(order, 0.4))

    assert executor.pending_orders[order.client_order_id] is pending
    assert pending.cancel_reported_filled == pytest.approx(0.4)
    assert pending.stream_terminal_pending is not None
    cast(AsyncMock, executor._record_or_hold_order_terminal).assert_not_awaited()
    cast(AsyncMock, executor._publish_stream_terminal_event).assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_terminal_records_booked_cumulative() -> None:
    """Write the booked cumulative on a confirmed cancel's order_terminal row.

    Given: A tracked Kraken order with 0.4 booked,
    When: The venue confirms a cancel that reports 0.4 filled,
    Then: The order_terminal params carry cum_fill_size 0.4.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    ledger: list[ExecutionData] = []
    executor, pending, _ = _held_cancel_executor(order, ledger)
    await executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
    canceled = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )

    await executor._handle_cancel_result(_confirmed_cancel(order, "kraken"), canceled, "kraken")

    record_terminal = cast(AsyncMock, executor._record_or_hold_order_terminal)
    assert record_terminal.await_args is not None
    params = record_terminal.await_args.args[1]
    assert params["cum_fill_size"] == pytest.approx(0.4)
    cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once()
    assert order.client_order_id not in executor.pending_orders
    assert base_module.ExchangeExecutorService._order_terminal_params(
        base_module._OrderTerminalSpec(
            exchange_name="kraken",
            instrument="BTC-EUR",
            exchange_order_id="ex-1",
            client_order_id="c1",
            status="canceled",
            proven_cum=None,
        )
    ) == {
        "event_type": "order_terminal",
        "exchange_name": "kraken",
        "instrument": "BTC-EUR",
        "exchange_order_id": "ex-1",
        "client_order_id": "c1",
        "status": "canceled",
        "cum_fill_size": None,
    }


@pytest.mark.asyncio
async def test_native_futures_unbooked_cancel_escalates_once() -> None:
    """Escalate a native Futures cancel whose reported fill no corrective can book.

    Given: A confirmed Kraken Futures cancel reporting 0.4 filled while nothing is booked,
    When: Native reconciliation retries the terminal twice, then the fill is booked,
    Then: One critical escalation keeps the order tracked, and CANCELLED publishes once after.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, pending, _ = _ledger_executor(order, "kraken_futures", repo, [], ledger)
    executor._record_or_hold_order_terminal = AsyncMock(return_value=order.instrument)
    publish_cancel = AsyncMock(return_value=None)
    executor._publish_cancel_event = publish_cancel
    canceled = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CANCELED, remaining=1.6
    )
    cancel = _confirmed_cancel(order, "kraken_futures")
    await executor._handle_cancel_result(cancel, canceled, "kraken_futures")
    publish_cancel.assert_not_awaited()

    with patch.object(base_module.logger, "critical") as critical:
        await executor._retry_native_confirmed_terminals("kraken_futures")
        await executor._retry_native_confirmed_terminals("kraken_futures")
    assert critical.call_count == 1
    assert "cannot book" in critical.call_args.args[0]
    assert executor.pending_orders[order.client_order_id] is pending
    publish_cancel.assert_not_awaited()

    await executor._process_execution(_venue_fill(order, "kraken_futures", "F1", 0.4, 0.4))
    await executor._retry_native_confirmed_terminals("kraken_futures")
    publish_cancel.assert_awaited_once()
    assert publish_cancel.await_args is not None
    assert publish_cancel.await_args.args[1] == OrderEventEnum.CANCELLED
    assert order.client_order_id not in executor.pending_orders
    assert [fill.trade_id for fill in ledger] == ["F1"]


@pytest.mark.asyncio
async def test_fill_left_without_holder_is_kept_for_recovery() -> None:
    """Keep a fill whose tracking ended while it waited, instead of the orphan buffer.

    Given: A tracked Kraken order with nothing booked and F1 waiting on the fill lock,
    When: Tracking ends before F1 acquires the lock,
    Then: F1 is kept with a critical alert, and reconciliation books it once the
        order is tracked again.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, pending, recorded = _ledger_executor(order, "kraken", repo, [], ledger)
    await pending.fill_lock.acquire()
    waiting = asyncio.create_task(
        executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
    )
    await asyncio.sleep(0)
    executor._forget_pending_order(order.client_order_id)
    executor.client_by_exchange.pop("ex-1")
    with patch.object(base_module.logger, "critical") as critical:
        pending.fill_lock.release()
        await waiting

    assert executor.orphaned_executions == {}
    assert ledger == []
    assert "unresolved fill" in critical.call_args.args[0]
    assert "unresolved fill frames: 1" in executor._heartbeat_warning_reasons(0.0, 0.0, {})
    await executor._retry_pending_reconciliation_work()
    assert ledger == []

    tracked = base_module.PendingOrderState(
        request=order, exchange_order_id="ex-1", order_public_id="pub-c1", oneshot=False
    )
    executor.pending_orders[order.client_order_id] = tracked
    executor.client_by_exchange["ex-1"] = order.client_order_id
    await executor._retry_pending_reconciliation_work()
    await executor._retry_pending_reconciliation_work()

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert executor._unresolved_fill_frames == {}
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
async def test_delta_only_retained_frame_waits_for_operator() -> None:
    """Never replay a retained delta-only frame, since no cumulative proves its coverage.

    Given: A retained Kraken Futures delta-only fill and its order tracked again,
    When: Reconciliation retries retained frames,
    Then: The frame stays retained and nothing publishes.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, _, _ = _ledger_executor(order, "kraken_futures", repo, [], ledger)
    frame = _venue_fill(order, "kraken_futures", "F1", 0.4, 0.4)
    with patch.object(base_module.logger, "critical"):
        executor._retain_unresolved_fill(frame, "kraken_futures", "a test")
        executor._retain_unresolved_fill(frame, "kraken_futures", "a test")

    await executor._retry_pending_reconciliation_work()

    assert executor._unresolved_fill_frames == {"ex-1": [frame]}
    assert ledger == []


@pytest.mark.asyncio
async def test_redelivered_fill_while_blocked_is_not_recorded_again() -> None:
    """Record a redelivered delta-only fill once while recovery is blocked.

    Given: A Kraken Futures F1 that recorded and published 0.4, and a restart blocked by an
        unreadable executions plane,
    When: The venue redelivers F1 while blocked and the executions read then heals,
    Then: No second F1 row is written and the proven prefix stays at 0.4.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    original, _, recorded = _ledger_executor(order, "kraken_futures", repo, [], ledger)
    fill = _venue_fill(order, "kraken_futures", "F1", 0.4, 0.4)
    await original._process_execution(fill)
    rows = _durable_fill_rows(recorded)
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    executor, live_rows = _fresh_ledger_executor(order, "kraken_futures", repo, [], ledger)
    db_order = _make_db_order(instrument="BTC-USD", exchange="kraken_futures", size=2.0)
    await executor._recover_single_order(
        db_order, {"ex-1": _venue_snapshot(order, 0.4)}, "kraken_futures"
    )
    pending = executor.pending_orders[order.client_order_id]
    assert pending.recovery_blocked is not None

    await executor._process_execution(fill)

    assert _durable_fill_rows(live_rows) == []
    repo.get_executions_for_order.side_effect = None
    repo.get_executions_for_order.return_value = [
        entry.kwargs for entry in repo.insert_execution.await_args_list
    ]
    snapshot = _venue_snapshot(order, 0.4)
    assert (
        await executor._reconcile_fill_gap("kraken_futures", "ex-1", pending, snapshot) == "no_gap"
    )
    assert pending.recovery_blocked is None
    assert pending.last_seen_cum_qty == pytest.approx(0.4)
    assert [entry.trade_id for entry in ledger] == ["F1"]


def test_published_prefix_dedupes_exec_ids_first_row_wins() -> None:
    """Advance the proven prefix through each exec id's first row only.

    Given: F1 at 0.4 and a redelivered F1 row with a fabricated cumulative of 0.8,
    When: Recovery computes the published prefix,
    Then: The prefix stops at 0.4.
    """
    rows = cast(list[VenueEventRow], [_fill_row(0.4, 0.4, "F1"), _fill_row(0.8, 0.4, "F1")])
    assert MergedDummyExecutor._published_fill_prefix(rows, {"F1"}) == pytest.approx(0.4)
    assert MergedDummyExecutor._durable_fill_max(rows) == pytest.approx(0.4)
    idless = cast(list[VenueEventRow], [_fill_row(0.4, 0.4, None), _fill_row(0.8, 0.4, None)])
    assert MergedDummyExecutor._durable_fill_max(idless) == pytest.approx(0.8)


@pytest.mark.asyncio
async def test_delta_only_fill_behind_blocked_corrective_is_kept_not_recorded() -> None:
    """Refuse an additive cumulative for a delta-only fill while a corrective may cover it.

    Given: A restart blocked by an unreadable executions plane over a recon corrective row of 0.4,
    When: The real delta-only fill F1 of 0.4 arrives while blocked and the read then heals,
    Then: F1 is kept with a critical alert, never recorded, and never published.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    corrective = _fill_row(0.4, 0.4, "recon-ex-1-c0.4")
    rows = cast(list[VenueEventRow], [corrective])
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    ledger: list[ExecutionData] = []
    executor, live_rows = _fresh_ledger_executor(order, "kraken_futures", repo, [], ledger)
    db_order = _make_db_order(instrument="BTC-USD", exchange="kraken_futures", size=2.0)
    await executor._recover_single_order(
        db_order, {"ex-1": _venue_snapshot(order, 0.4)}, "kraken_futures"
    )
    pending = executor.pending_orders[order.client_order_id]

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(_venue_fill(order, "kraken_futures", "F1", 0.4, 0.4))
    assert "unresolved fill" in critical.call_args.args[0]
    assert _durable_fill_rows(live_rows) == []

    repo.get_executions_for_order.side_effect = None
    repo.get_executions_for_order.return_value = [
        {"exec_id": "recon-ex-1-c0.4", "size": 0.4, "fee": 0.0, "fee_asset": ""}
    ]
    snapshot = _venue_snapshot(order, 0.4)
    assert await executor._reconcile_fill_gap("kraken_futures", "ex-1", pending, snapshot) == (
        "deferred"
    )
    await executor._retry_pending_reconciliation_work()
    assert ledger == []
    assert list(executor._unresolved_fill_frames) == ["ex-1"]


@pytest.mark.asyncio
async def test_fill_recorded_while_fill_rows_unread_is_kept() -> None:
    """Keep a live fill instead of recording it against an unread durable watermark.

    Given: A restart blocked because the venue_events read failed,
    When: A live Kraken fill arrives, then both planes read and the block lifts,
    Then: The fill is not recorded while blocked and books once on the next pass.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.side_effect = SQLAlchemyError(
        "fill rows unreadable"
    )
    repo.get_executions_for_order.return_value = []
    ledger: list[ExecutionData] = []
    executor, live_rows = _fresh_ledger_executor(order, "kraken", repo, [], ledger)
    db_order = _make_db_order(instrument="BTC-EUR", exchange="kraken", size=2.0)
    await executor._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.0)}, "kraken")
    pending = executor.pending_orders[order.client_order_id]

    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
    assert _durable_fill_rows(live_rows) == []

    repo.get_fill_venue_events_for_order_identity.side_effect = None
    repo.get_fill_venue_events_for_order_identity.return_value = []
    assert (
        await executor._reconcile_fill_gap("kraken", "ex-1", pending, _venue_snapshot(order, 0.0))
        == "no_gap"
    )
    await executor._retry_pending_reconciliation_work()

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert executor._unresolved_fill_frames == {}
    _assert_fill_invariants(ledger, _durable_fill_rows(live_rows))


@pytest.mark.asyncio
async def test_recovery_proof_reads_outside_the_fill_lock() -> None:
    """Read the durable planes for a blocked order without holding its fill lock.

    Given: A blocked Walutomat order whose executions read is slow,
    When: Reconciliation retries the proof,
    Then: The fill lock stays free during the read, and a read past the timeout defers.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = []
    ledger: list[ExecutionData] = []
    executor, pending, _ = _ledger_executor(order, "walutomat", repo, [], ledger)
    executor.repository = repo
    pending.recovery_blocked = "the executions read failed"
    observed: list[bool] = []
    release = asyncio.Event()

    async def slow(order_public_id: str, as_of: datetime, **kwargs: bool) -> list[ExecutionRow]:
        """Record whether the fill lock is held, then wait until released."""
        observed.append(pending.fill_lock.locked())
        await release.wait()
        return []

    repo.get_executions_for_order.side_effect = slow
    snapshot = _venue_snapshot(order, 0.0)
    with patch.object(base_module, "_RECOVERY_PROOF_READ_TIMEOUT_S", 0.01):
        result = await asyncio.wait_for(
            executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot), 2.0
        )
    assert result == "deferred"
    assert observed == [False]
    assert pending.recovery_blocked is not None
    release.set()

    assert await executor._reconcile_fill_gap("walutomat", "ex-1", pending, snapshot) == "no_gap"
    assert observed == [False, False, True]
    assert pending.recovery_blocked is None


@pytest.mark.asyncio
async def test_recovery_proof_that_fails_its_locked_recheck_stays_blocked() -> None:
    """Keep the block when the proof passes without the lock but fails under it.

    Given: A blocked Walutomat order whose executions read succeeds once, then fails,
    When: Reconciliation retries the proof,
    Then: The locked re-check fails, the order stays blocked and nothing publishes.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = []
    repo.get_executions_for_order.side_effect = [[], SQLAlchemyError("executions unreadable")]
    ledger: list[ExecutionData] = []
    executor, pending, _ = _ledger_executor(order, "walutomat", repo, [], ledger)
    executor.repository = repo
    pending.recovery_blocked = "the executions read failed"

    with patch.object(base_module.logger, "error") as error:
        result = await executor._reconcile_fill_gap(
            "walutomat", "ex-1", pending, _venue_snapshot(order, 0.4)
        )

    assert result == "deferred"
    assert "re-checked under the fill lock" in error.call_args.args[0]
    assert pending.recovery_blocked is not None
    assert ledger == []


@pytest.mark.asyncio
@pytest.mark.parametrize("unqueued", ["idless", "non_advancing"])
async def test_published_fee_matches_durable_fee_after_unqueued_rows(unqueued: str) -> None:
    """Count an absorbed or non-advancing row's fee as shown on both fee planes.

    Given: A restart over an id-less absorbed row, or a non-advancing row behind a published F1,
    When: The next Walutomat poll carries the cumulative fee,
    Then: The published fee equals the fee written to its durable row.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    if unqueued == "idless":
        rows = [_fill_row(0.4, 0.4, None, fee=0.4)]
        execs: list[dict[str, object]] = []
    else:
        rows = [_fill_row(0.4, 0.4, "F1", fee=0.4), _fill_row(0.4, 0.1, "F1x", fee=0.1)]
        execs = [{"exec_id": "F1", "size": 0.4, "fee": 0.4, "fee_asset": "PLN"}]
    for row in rows:
        row["fee_asset"] = "PLN"
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = execs
    ledger: list[ExecutionData] = []
    executor, live_rows = _fresh_ledger_executor(order, "walutomat", repo, [], ledger)
    db_order = _make_db_order(instrument="EUR-PLN", exchange="walutomat", size=2.0)
    await executor._recover_single_order(
        db_order, {"ex-1": _venue_snapshot(order, 0.4)}, "walutomat"
    )
    pending = executor.pending_orders[order.client_order_id]
    assert pending.recovery_blocked is None

    await executor._process_execution(_venue_fill(order, "walutomat", "W2", 0.3, 0.7))

    assert [fill.trade_id for fill in ledger] == ["W2"]
    _assert_fill_invariants(ledger, _durable_fill_rows(live_rows))
    assert pending.last_published_fee == pending.last_recorded_fee


@pytest.mark.asyncio
async def test_recovery_reads_executions_clock_free(tmp_path: Path) -> None:
    """Prove a published fill whose rows are stamped ahead of the local clock.

    Given: A real SQLite repository with an order and its F1 execution stamped an hour
        ahead of the recovering process's clock,
    When: Recovery reads both durable planes,
    Then: F1 is proven published and the order is not blocked.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", side="sell")
    executor, pending, _, _ = _kraken_fee_executor(order)
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'skew.db'}")
    executor.repository = repository
    del executor._record_venue_event
    client = KrakenExchangeClient(repository=repository)
    client.set_tracker(executor._tracker)
    executor.exchange_client = client
    executor.wallet_public_id = _INTENT_WALLET
    executor._recovered_oneshot = AsyncMock(return_value=False)
    instrument_id = "00000000-0000-7000-8000-000000000591"
    ahead = datetime.now(UTC) + timedelta(hours=1)
    try:
        await repository.create_all()
        await seed_instrument(repository, instrument_id, order.instrument, None)
        _, public_id = await repository.insert_order(
            instrument_public_id=instrument_id,
            wallet_public_id=_INTENT_WALLET,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
            created_at=ahead,
            side="sell",
            order_type="limit",
            price=100.0,
            size=1.0,
            status="open",
            session_id="s1",
            sequence_id=1,
            timestamp=ahead,
        )
        pending.order_public_id = public_id
        await executor._process_execution(replace(_kraken_fee_stream(order), timestamp=ahead))
        executor._seen_exec_ids.clear()
        seeds = await executor._read_recovery_watermarks(
            order.client_order_id,
            public_id,
            OrderIdentityScope(
                exchange="kraken",
                instrument=order.instrument,
                mode=order.mode,
                wallet_public_id=executor.wallet_public_id,
                exchange_order_id="ex-1",
            ),
            0.4,
        )
    finally:
        await repository.engine.dispose()
    assert seeds is not None
    assert seeds.blocked_reason is None
    assert seeds.last_seen_cum_qty == pytest.approx(0.4)
    assert seeds.published_exec_ids == {"ws-fee"}


@pytest.mark.asyncio
async def test_adoption_finds_clock_skewed_order_and_blocks_on_published_total(
    tmp_path: Path,
) -> None:
    """Preserve an active order's published total during ghost adoption under clock skew.

    Given: A real SQLite repository with an active order row stamped an hour ahead of local
        clock carrying filled_size=0.4, an unpublished F1 venue event, and zero executions,
    When: Ghost adoption repairs the order identity and seeds watermarks,
    Then: Adoption reuses the existing order row instead of creating a duplicate, keeps
        published_total_record=0.4, and blocks fill recovery.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'adopt_skew.db'}")
    ledger: list[ExecutionData] = []
    executor, _ = _fresh_ledger_executor(order, "kraken", repository, [], ledger)
    del executor._record_venue_event
    client = KrakenExchangeClient(repository=repository)
    client.set_tracker(executor._tracker)
    executor.exchange_client = client
    executor.wallet_public_id = _INTENT_WALLET
    instrument_id = "00000000-0000-7000-8000-000000000592"
    ahead = datetime.now(UTC) + timedelta(hours=1)
    try:
        await repository.create_all()
        await seed_instrument(repository, instrument_id, order.instrument, None)
        oid, public_id = await repository.insert_order(
            instrument_public_id=instrument_id,
            wallet_public_id=_INTENT_WALLET,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
            created_at=ahead,
            side="buy",
            order_type="limit",
            price=100.0,
            size=2.0,
            status="open",
            session_id="s1",
            sequence_id=1,
            timestamp=ahead,
        )
        oid = await repository.update_order(
            order_id=oid,
            status="partially_filled",
            updated_at=ahead,
            session_id="s1",
            sequence_id=2,
            timestamp=ahead,
            filled_size=0.4,
            average_price=100.0,
        )
        await executor._record_venue_event(
            {
                "event_type": "fill_observed",
                "exchange_name": "kraken",
                "instrument": order.instrument,
                "exchange_order_id": "ex-1",
                "client_order_id": order.client_order_id,
                "side": "buy",
                "status": "partially_filled",
                "fill_price": 100.0,
                "fill_size": 0.4,
                "cum_fill_size": 0.4,
                "fee": 0.04,
                "fee_asset": "EUR",
                "exec_id": "F1",
                "venue_timestamp": ahead,
            }
        )
        snapshot = _venue_snapshot(order, 0.4)
        command = _durable_command(material={"instrument": "BTC-EUR", "quantity": 2.0})
        await executor._adopt_dispatched_snapshot(
            command, order, snapshot, order.client_order_id, "kraken"
        )
    finally:
        await repository.engine.dispose()

    pending = executor.pending_orders[order.client_order_id]
    assert pending.db_order_id == oid
    assert pending.order_public_id == public_id
    assert pending.published_total_record == pytest.approx(0.4)
    assert pending.recovery_blocked is not None
    assert ledger == []


@pytest.mark.asyncio
async def test_unblock_partial_replay_failure_defers_against_lagging_snapshot() -> None:
    """Defer reconciliation when unblock replay fails on F2 while venue snapshot lags.

    Given: A blocked order with two unpublished fills F1 (0.4) and F2 (0.7),
    When: Recovery unblocks and F1 publishes while F2 fails against a lagging snapshot of 0.4,
    Then: Reconciliation returns deferred rather than no_gap, and the next pass replays F2
        even when the snapshot still lags at 0.4.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    rows = cast(list[VenueEventRow], [_fill_row(0.4, 0.4, "F1"), _fill_row(0.7, 0.3, "F2")])
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = []
    ledger: list[ExecutionData] = []
    executor, _ = _fresh_ledger_executor(order, "kraken", repo, [True, False, True], ledger)
    pending = base_module.PendingOrderState(
        request=order,
        db_order_id=1,
        exchange_order_id="ex-1",
        order_public_id="pub-c1",
        oneshot=False,
        recovery_blocked="the executions read failed",
    )
    executor.pending_orders[order.client_order_id] = pending
    executor.client_by_exchange["ex-1"] = order.client_order_id
    lagging = _venue_snapshot(order, 0.4)

    first = await executor._reconcile_fill_gap("kraken", "ex-1", pending, lagging)
    assert first == "deferred"
    assert pending.recovery_blocked is None
    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert list(pending.unpublished_fills) == ["F2"]

    second = await executor._reconcile_fill_gap("kraken", "ex-1", pending, lagging)
    assert second == "emitted"
    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    assert pending.unpublished_fills == {}


@pytest.mark.asyncio
async def test_disappeared_order_completed_during_unblock_emits_no_synthetic_terminal() -> None:
    """Do not emit a synthetic terminal after unblock replay completes a disappeared order.

    Given: A blocked order whose unpublished fill F1 completes the full quantity 0.4,
    When: Disappeared-order reconciliation reads a CLOSED snapshot and unblock replays F1,
    Then: F1 completes and pops tracking and no redundant synthetic terminal is emitted.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=0.4)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    rows = cast(list[VenueEventRow], [_fill_row(0.4, 0.4, "F1")])
    repo.get_fill_venue_events_for_order_identity.return_value = rows
    repo.get_executions_for_order.return_value = []
    ledger: list[ExecutionData] = []
    executor, _ = _fresh_ledger_executor(order, "kraken", repo, [], ledger)
    pending = base_module.PendingOrderState(
        request=order,
        db_order_id=1,
        exchange_order_id="ex-1",
        order_public_id="pub-c1",
        oneshot=False,
        recovery_blocked="the executions read failed",
    )
    executor.pending_orders[order.client_order_id] = pending
    executor.client_by_exchange["ex-1"] = order.client_order_id
    closed = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CLOSED, remaining=0.0
    )
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=closed)
    emit_terminal = AsyncMock()
    executor._emit_disappeared_terminal = emit_terminal

    await executor._reconcile_disappeared_order("kraken", "ex-1", pending)

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert order.client_order_id not in executor.pending_orders
    emit_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_unread_plane_unblock_drains_retained_fill_before_corrective_or_close() -> None:
    """Drain retained cumulative fills upon unblock before reconciliation emits a corrective.

    Given: A restart blocked by unreadable venue_events, during which a live completing fill
        F1 (0.4, fee 0.04 EUR) arrives and is kept in _unresolved_fill_frames,
    When: venue_events heals on a cycle where the venue already reports the order CLOSED at 0.4,
    Then: F1 books once under its native ID and fee, no recon corrective runs, and
        _unresolved_fill_frames empties cleanly so the heartbeat does not stay degraded.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=0.4)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.side_effect = SQLAlchemyError(
        "fill rows unreadable"
    )
    repo.get_executions_for_order.return_value = []
    ledger: list[ExecutionData] = []
    executor, live_rows = _fresh_ledger_executor(order, "kraken", repo, [], ledger)
    db_order = _make_db_order(instrument="BTC-EUR", exchange="kraken", size=0.4)
    db_order["id"] = 1
    await executor._recover_single_order(db_order, {"ex-1": _venue_snapshot(order, 0.0)}, "kraken")
    pending = executor.pending_orders[order.client_order_id]

    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(_blocked_fill(order, "kraken", "F1", 0.4, 0.4))
    assert list(executor._unresolved_fill_frames) == ["ex-1"]

    repo.get_fill_venue_events_for_order_identity.side_effect = None
    repo.get_fill_venue_events_for_order_identity.return_value = []
    closed = replace(
        _venue_snapshot(order, 0.4), status=ExchangeOrderStatusEnum.CLOSED, remaining=0.0
    )
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=closed)
    emit_terminal = AsyncMock()
    executor._emit_disappeared_terminal = emit_terminal

    await executor._reconcile_disappeared_order("kraken", "ex-1", pending)

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert executor._unresolved_fill_frames == {}
    assert order.client_order_id not in executor.pending_orders
    emit_terminal.assert_not_awaited()
    _assert_fill_invariants(ledger, _durable_fill_rows(live_rows))


@pytest.mark.asyncio
async def test_delta_only_fill_behind_blocked_idless_row_is_kept_not_recorded() -> None:
    """Retain a delta-only fill arriving while blocked behind an id-less durable fill row.

    Given: A restart blocked by an unreadable executions plane over an id-less durable row,
    When: A delta-only fill arrives while blocked,
    Then: The fill is kept as an unresolved frame instead of synthesizing an additive cumulative.
    """
    order = make_order(exchange="kraken_futures", instrument="BTC-USD", mode="live", quantity=2.0)
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_fill_venue_events_for_order_identity.return_value = cast(
        list[VenueEventRow], [_fill_row(0.4, 0.4, None)]
    )
    repo.get_executions_for_order.side_effect = SQLAlchemyError("executions unreadable")
    ledger: list[ExecutionData] = []
    executor, live_rows = _fresh_ledger_executor(order, "kraken_futures", repo, [], ledger)
    db_order = _make_db_order(instrument="BTC-USD", exchange="kraken_futures", size=2.0)
    await executor._recover_single_order(
        db_order, {"ex-1": _venue_snapshot(order, 0.4)}, "kraken_futures"
    )

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(_venue_fill(order, "kraken_futures", "F1", 0.4, 0.4))
    assert "unresolved fill" in critical.call_args.args[0]
    assert _durable_fill_rows(live_rows) == []
    assert list(executor._unresolved_fill_frames) == ["ex-1"]


def test_unproven_publication_uses_relative_tolerance_for_high_unit_orders() -> None:
    """Accept float64 ULP noise on high-unit orders in _unproven_publication.

    Given: A 1e8-unit fill whose execution size differs from its durable row by one float64 ULP
        (above absolute 1e-9, well below 1e-9 relative tolerance),
    When: _unproven_publication evaluates the pair,
    Then: It does not falsely block the order.
    """
    rows = cast(list[VenueEventRow], [_fill_row(1e8, 1e8, "F1")])
    execs = cast(list[ExecutionRow], [{"exec_id": "F1", "size": math.nextafter(1e8, math.inf)}])
    assert MergedDummyExecutor._unproven_publication(execs, rows) is None


@pytest.mark.asyncio
async def test_kraken_stream_c_heals_failed_a_and_queued_b_with_all_fees() -> None:
    """Book A, queued B, and live stream C in order with all three fees when publish heals.

    Given: Kraken fill A failed to publish and fill B arrived while A's replay still failed,
    When: Publication heals and live stream fill C arrives before reconciliation runs,
    Then: A, B, and C publish in order with their exact fees and durable invariants hold.
    """
    order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", side="sell", quantity=2.0
    )
    repo = AsyncMock(spec=SQLAlchemyRepository)
    ledger: list[ExecutionData] = []
    executor, pending, recorded = _ledger_executor(order, "kraken", repo, [False, False], ledger)
    fill_a = replace(
        _kraken_fee_stream(order),
        exec_id="A",
        last_qty=0.4,
        cum_qty=0.4,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.4)],
    )
    fill_b = replace(
        fill_a,
        exec_id="B",
        last_qty=0.3,
        cum_qty=0.7,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.3)],
    )
    fill_c = replace(
        fill_a,
        exec_id="C",
        last_qty=0.5,
        cum_qty=1.2,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.5)],
    )

    await executor._process_execution(fill_a)
    await executor._process_execution(fill_b)
    assert list(pending.unpublished_fills) == ["A", "B"]
    assert ledger == []

    await executor._process_execution(fill_c)

    assert [(fill.trade_id, fill.last_size, fill.fee, fill.fee_asset) for fill in ledger] == [
        ("A", pytest.approx(0.4), pytest.approx(0.4), "EUR"),
        ("B", pytest.approx(0.3), pytest.approx(0.3), "EUR"),
        ("C", pytest.approx(0.5), pytest.approx(0.5), "EUR"),
    ]
    assert pending.unpublished_fills == pending.unpublished_fees == {}
    _assert_fill_invariants(ledger, _durable_fill_rows(recorded))


@pytest.mark.asyncio
@pytest.mark.parametrize("increment", [0.0, 5e-13])
async def test_seed_skips_missing_or_nonadvancing_durable_fills(increment: float) -> None:
    """Seed and replay each increasing cumulative once.

    Given: A row without cumulative quantity and a repeated durable cumulative under another ID,
    When: Recovery seeds and republishes the tail,
    Then: Only the advancing rows enter the queue and both publish once.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live")
    executor, pending, published, _ = _kraken_fee_executor(order)
    rows = [
        {**_fill_row(0.1, 0.1, "missing-cumulative"), "cum_fill_size": None},
        _fill_row(0.4, 0.4, "first"),
        _fill_row(0.4 + increment, 0.4, "alias"),
        _fill_row(0.8, 0.4, "next"),
    ]
    pending.last_recorded_cum_qty = 0.8
    executor._seed_unpublished_fills(pending, rows)
    assert list(pending.unpublished_fills) == list(pending.unpublished_fees) == ["first", "next"]
    await executor._republish_recovery_fill_rows(rows, "ex-1", pending, "kraken")
    assert [c.args[1].trade_id for c in published.await_args_list] == ["first", "next"]
    assert pending.unpublished_fills == pending.unpublished_fees == {}


@pytest.mark.asyncio
async def test_replay_retires_fill_covered_by_published_cumulative() -> None:
    """Retire a queued row covered by the current published cumulative.

    Given: The published watermark already covers a queued execution under another ID,
    When: Reconciliation retries that row,
    Then: Replay finishes without publishing or increasing the fee again.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live")
    executor, pending, published, _ = _kraken_fee_executor(order)
    published.return_value = False
    await executor._process_execution(replace(_kraken_fee_stream(order), exec_id="alias"))
    published.reset_mock()
    pending.last_seen_cum_qty = 0.4
    pending.last_published_fee = {"EUR": 0.4}
    assert await executor._replay_before_correction(pending, "ex-1")
    assert pending.unpublished_fills == pending.unpublished_fees == {}
    assert pending.last_published_fee == {"EUR": 0.4}
    published.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("fee", [0.0, 1e-12, -5e-13])
async def test_walutomat_recovery_preserves_recorded_fee_currency(fee: float) -> None:
    """Republish the fee exactly as stored by a cumulative-fee venue.

    Given: A Walutomat trade has a zero or tiny cumulative fee in PLN,
    When: Publication fails and startup replays its durable row,
    Then: Its recovered amount and currency match the original row exactly.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live")
    executor, _, published, recorded = _kraken_fee_executor(order)
    executor._get_exchange_name = MagicMock(return_value="walutomat")
    published.return_value = False
    await executor._process_execution(
        replace(_kraken_fee_stream(order), cum_fee=fee, cum_fee_currency="PLN")
    )
    row = recorded.await_args_list[0].args[0]
    assert (row["fee"], row["fee_asset"]) == (fee, "PLN")
    restarted, pending, replayed, rewrites = _kraken_fee_executor(order)
    restarted._get_exchange_name = MagicMock(return_value="walutomat")
    pending.last_recorded_cum_qty = 0.4
    await restarted._republish_recovery_fill_rows([row], "ex-1", pending, "walutomat")
    replayed.assert_awaited_once()
    fill = cast(ExecutionData, replayed.await_args_list[0].args[1])
    assert (fill.fee, fill.fee_asset) == (row["fee"], row["fee_asset"])
    rewrites.assert_not_awaited()


@pytest.mark.asyncio
async def test_walutomat_recovery_stops_at_failed_publish() -> None:
    """Preserve each recorded commission across a failed recovery publish.

    Given: Two Walutomat fills with separate commissions,
    When: The first recovery publish fails and recovery retries,
    Then: Each trade publishes in order with its own quantity and commission.
    """
    order = make_order(exchange="walutomat", instrument="EUR-PLN", mode="live")
    executor, pending, published, recorded = _kraken_fee_executor(order)
    executor._get_exchange_name = MagicMock(return_value="walutomat")
    rows = [_fill_row(0.4, 0.4, "first", fee=0.25), _fill_row(0.8, 0.4, "next", fee=0.5)]
    for row in rows:
        row["fee_asset"] = "PLN"
    pending.last_recorded_cum_qty = 0.8
    pending.last_recorded_fee = {"PLN": 0.75}
    published.side_effect = [False, True, True]
    await executor._republish_recovery_fill_rows(rows, "ex-1", pending, "walutomat")
    published.assert_awaited_once()
    assert pending.last_seen_cum_qty == 0.0
    await executor._republish_recovery_fill_rows(rows, "ex-1", pending, "walutomat")
    fills = [cast(ExecutionData, c.args[1]) for c in published.await_args_list[1:]]
    assert [(f.trade_id, f.last_size, f.fee) for f in fills] == [
        ("first", 0.4, 0.25),
        ("next", 0.4, 0.5),
    ]
    assert pending.last_published_fee == pending.last_recorded_fee
    recorded.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["reconciliation", "restart"])
async def test_replay_stops_after_fill_removes_order(route: str) -> None:
    """Stop recovery at a terminal fill even when the stale holder still has rows.

    Given: Two recorded rows and an order completed by the first,
    When: Reconciliation or startup recovery replays its prefix,
    Then: The later row is never dispatched or buffered as an orphan.
    """
    order = make_order(exchange="kraken", instrument="BTC-EUR", mode="live", quantity=0.4)
    executor, pending, published, _ = _kraken_fee_executor(order)
    rows = [_fill_row(0.4, 0.4, "terminal"), _fill_row(0.8, 0.4, "later")]
    executor._seed_unpublished_fills(pending, rows)
    if route == "restart":
        await executor._republish_recovery_fill_rows(rows, "ex-1", pending, "kraken")
    else:
        snapshot = replace(_kraken_fee_snapshot(order), filled=0.8)
        assert await executor._reconcile_fill_gap("kraken", "ex-1", pending, snapshot) == "emitted"
    assert order.client_order_id not in executor.pending_orders
    assert list(pending.unpublished_fills) == ["later"]
    assert executor.orphaned_executions == {}
    published.assert_awaited_once()


async def _restart_kraken_fee_executor(
    executor: MergedDummyExecutor,
    order: OrderRequestData,
    booked_fee: float,
    asset: str,
    payload: str | None,
) -> tuple[MergedDummyExecutor, base_module.PendingOrderState]:
    """Restore both fee planes from the first partial fill's persisted shape."""
    repo = AsyncMock(spec=SQLAlchemyRepository)
    row = _fill_row(0.4, 0.4, "ws-fee", fee=booked_fee)
    row.update(fee_asset=asset, payload_json=payload)
    repo.get_fill_venue_events_for_order_identity.return_value = [row]
    repo.get_executions_for_order.return_value = [
        {"size": 0.4, "exec_id": "ws-fee", "fee": booked_fee, "fee_asset": asset}
    ]
    restarted = MergedDummyExecutor(wallet_public_id=executor.wallet_public_id)
    restarted.running = True
    restarted._publish_execution = executor._publish_execution
    restarted._record_venue_event = executor._record_venue_event
    restarted._recovered_oneshot = AsyncMock(return_value=False)
    restarted.repository = repo
    db_order = _make_db_order()
    db_order.update(instrument=order.instrument, side=order.side, size=1.0)
    seeds = await restarted._read_recovery_watermarks(
        order.client_order_id,
        db_order["public_id"],
        OrderIdentityScope(
            exchange="kraken",
            instrument=order.instrument,
            mode=order.mode,
            wallet_public_id=restarted.wallet_public_id,
            exchange_order_id="ex-1",
        ),
    )
    pending, _ = restarted._register_recovered_pending(db_order, "ex-1", None, seeds, "kraken")
    return restarted, pending


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("side", "strategy_id"),
    [
        ("buy", "engine-buy"),
        ("sell", "engine-sell"),
        ("buy", "manual"),
        ("sell", "manual"),
        ("sell", "take_profit"),
    ],
)
@pytest.mark.parametrize("flow", ["stream", "rest", "gap", "restart"])
@pytest.mark.parametrize("quote", ["EUR", "USD", "GBP"])
async def test_kraken_spot_fees_stay_native(
    side: str, strategy_id: str, flow: str, quote: str
) -> None:
    """Book a spot fee exactly once across each fill source.

    Given: A Kraken buy or sell initiated by the engine, owner, or plan,
    When: Stream, REST, or both provide fills, with optional restart,
    Then: The stored and published commissions total one unit of the quote asset.
    """
    order = make_order(
        exchange="kraken",
        instrument=f"BTC-{quote}",
        mode="live",
        side=side,
        strategy_id=strategy_id,
    )
    executor, pending, published, recorded = _kraken_fee_executor(order)
    if flow != "rest":
        await executor._process_execution(_kraken_fee_stream(order, final=flow == "stream"))
    if flow == "restart":
        first = cast(ExecutionData, published.await_args_list[0].args[1])
        payload = cast(RecordVenueEventParams, recorded.await_args_list[0].args[0])["payload_json"]
        executor, pending = await _restart_kraken_fee_executor(
            executor, order, first.fee, first.fee_asset, payload
        )
    if flow != "stream":
        assert (
            await executor._reconcile_fill_gap(
                "kraken", "ex-1", pending, _kraken_fee_snapshot(order)
            )
            == "emitted"
        )

    expected = [(1.0, quote)] if flow in {"stream", "rest"} else [(0.4, quote), (0.6, quote)]
    fills = [cast(ExecutionData, entry.args[1]) for entry in published.await_args_list]
    rows = [cast(RecordVenueEventParams, entry.args[0]) for entry in recorded.await_args_list]
    assert [(fill.fee, fill.fee_asset) for fill in fills] == expected
    assert [(row["fee"], row["fee_asset"]) for row in rows] == expected
    assert pending.last_published_fee == pending.last_recorded_fee == {quote: 1.0}
    engine = TradingEngineService(
        order.instrument, MagicMock(spec=MessagePublisher), exchange="kraken"
    )
    if side == "sell":
        engine.position_qty = 1.0
        engine.portfolio.update_fill(order.instrument, "buy", 1.0, 100.0, 0.0)
    cash_before = engine.portfolio.cash
    for fill in fills:
        assert engine.apply_fill(fill)
    expected_position, expected_cash_delta = (1.0, -101.0) if side == "buy" else (0.0, 99.0)
    assert (
        engine.position_qty
        == engine.portfolio.positions[order.instrument].quantity
        == expected_position
    )
    assert engine.portfolio.cash - cash_before == pytest.approx(expected_cash_delta)


@pytest.mark.parametrize(
    ("exchange", "oneshot", "fee", "asset"),
    [
        ("kraken", True, 0.4, "EUR"),
        ("kraken", None, 0.4, "EUR"),
        ("kraken", False, 0.4, "EUR"),
        ("kraken_futures", False, 0.44, "USD"),
    ],
)
def test_every_kraken_spot_fill_books_the_fee_as_charged(
    exchange: OrderExchange, oneshot: bool | None, fee: float, asset: str
) -> None:
    """Book the EUR fee of a spot fill, whoever sent the order.

    Given: A one-shot, unclassified or ordinary spot fill, or a futures fill,
    When: The fill contains native and USD equivalent fees,
    Then: A spot fill uses the native fee, a futures fill the USD equivalent.
    """
    executor = MergedDummyExecutor()
    order = make_order(
        exchange=exchange, instrument="BTC-EUR", side="sell", strategy_id="engine-sell"
    )
    executor.pending_orders[order.client_order_id] = base_module.PendingOrderState(
        request=order, oneshot=oneshot
    )

    _, fill = executor._build_execution_data(_kraken_fee_stream(order), "ex-1", order, exchange)

    assert fill.fee == pytest.approx(fee)
    assert fill.fee_asset == asset


def test_spot_fill_of_an_untracked_order_keeps_the_usd_equivalent() -> None:
    """An order the executor no longer tracks is outside the quote-fee rule.

    Given: A Kraken spot fill whose order has no pending state,
    When: The fill contains native and USD equivalent fees,
    Then: The USD equivalent is booked.
    """
    executor = MergedDummyExecutor()
    order = make_order(exchange="kraken", instrument="BTC-EUR", side="sell")

    _, fill = executor._build_execution_data(_kraken_fee_stream(order), "ex-1", order, "kraken")

    assert fill.fee == pytest.approx(0.44)
    assert fill.fee_asset == "USD"


class TestStableReconExecIds:
    """Stable synthetic exec ids and the extracted terminal helper."""

    def _pending(self, quantity: float = 2.0) -> tuple[Any, Any, Any]:
        """Build executor + tracked pending order mapped to ex-stable."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=quantity)
        pending = base_module.PendingOrderState(request=order)
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-stable"] = order.client_order_id
        ex._publish_execution = AsyncMock()
        ex._record_venue_event = AsyncMock()
        return ex, order, pending

    @staticmethod
    def _snapshot(filled: float, price: float | None = 100.0) -> SimpleNamespace:
        """Venue order snapshot with the given cumulative."""
        return SimpleNamespace(
            id="ex-stable",
            status=ExchangeOrderStatusEnum.OPEN,
            filled=filled,
            price=price,
            average_price=price,
        )

    @pytest.mark.asyncio
    async def test_same_gap_reuses_the_same_exec_id(self) -> None:
        """Re-emitting an identical gap produces an identical exec id.

        Given: The same (order, venue cumulative) gap emitted twice —
            publish failed, recon retries, or a restart recomputed it,
        When: _reconcile_fill_gap builds the correctives,
        Then: Both carry the same deterministic id, so the engine and
            every replay consumer dedupe instead of double-applying.
        """
        ex, order, pending = self._pending()
        ex._publish_execution = AsyncMock(side_effect=[RuntimeError("zmq down"), None])
        del ex._publish_execution
        ex.msg_publisher = SimpleNamespace(
            send=AsyncMock(side_effect=[RuntimeError("zmq down"), None])
        )
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(0.5))
        assert pending.last_seen_cum_qty == 0.0
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(0.5))
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert sent[0].trade_id == sent[1].trade_id
        assert sent[0].trade_id == "recon-ex-stable-c0.5"

    @pytest.mark.asyncio
    async def test_advanced_cum_changes_the_exec_id(self) -> None:
        """A gap at a new venue cumulative gets a distinct id."""
        ex, order, pending = self._pending(quantity=3.0)
        del ex._publish_execution
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(0.5))
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(1.0))
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert sent[0].trade_id == "recon-ex-stable-c0.5"
        assert sent[1].trade_id == "recon-ex-stable-c1.0"

    @pytest.mark.asyncio
    async def test_published_corrective_redelivery_drops_via_lru(self) -> None:
        """A successfully published corrective's re-emission is LRU-dropped."""
        ex, order, pending = self._pending(quantity=3.0)
        del ex._publish_execution
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(0.5))
        assert "recon-ex-stable-c0.5" in ex._seen_exec_ids
        pending.last_seen_cum_qty = 0.0
        await ex._reconcile_fill_gap("kraken", "ex-stable", pending, self._snapshot(0.5))
        assert ex.msg_publisher.send.await_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "exec_type"),
        [
            (ExchangeOrderStatusEnum.CLOSED, "filled"),
            (ExchangeOrderStatusEnum.EXPIRED, "expired"),
            (ExchangeOrderStatusEnum.CANCELED, "canceled"),
        ],
    )
    async def test_emit_disappeared_terminal_status_mapping(
        self, status: ExchangeOrderStatusEnum, exec_type: str
    ) -> None:
        """The extracted helper maps venue terminals to ExecTypes 1:1."""
        ex, order, pending = self._pending()
        captured: list[Any] = []
        ex._process_execution = AsyncMock(side_effect=lambda e: captured.append(e))
        snapshot = SimpleNamespace(
            id="ex-stable",
            status=status,
            amount=0.0,
            filled=0.0,
            remaining=0.0,
            price=None,
            average_price=None,
        )
        await ex._emit_disappeared_terminal("kraken", "ex-stable", pending, snapshot)
        assert captured[0].exec_type == exec_type
        assert captured[0].order_status == status


def _fill_row(
    cum: float,
    size: float,
    exec_id: str | None,
    price: float = 100.0,
    fee: float | None = None,
) -> dict[str, Any]:
    """Build a minimal VenueEventRow-shaped dict for recovery tests."""
    return {
        "id": 1,
        "event_type": "fill_observed",
        "client_order_id": "c1",
        "exchange_order_id": "ex-1",
        "cum_fill_size": cum,
        "fill_size": size,
        "fill_price": price,
        "fee": fee,
        "fee_asset": "USD" if fee is not None else None,
        "exec_id": exec_id,
        "venue_timestamp": datetime(2024, 1, 1, tzinfo=UTC),
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
    }


@pytest.mark.parametrize(
    ("execs", "blocked"),
    [
        ([("F1", 0.4), ("F2", 0.3)], False),
        ([("F2", 0.3)], False),
        ([("F1", 0.4), ("-t", 0.0)], False),
        ([("F2", 0.7)], True),
        ([(None, 0.3)], True),
        ([("recon-ex-1-c0.7", 0.3)], True),
        ([("F1", 0.4), ("F1", 0.4)], True),
    ],
)
def test_unproven_publication_names_absorbed_quantity(
    execs: list[tuple[str | None, float]], blocked: bool
) -> None:
    """Prove publication only by the fill row that carries the same exec id.

    Given: Two durable fills and executions that match them, absorb them, or carry no ID,
    When: Recovery checks the published plane,
    Then: Only quantity published under another ID, or twice, blocks the order.
    """
    rows = cast(list[VenueEventRow], [_fill_row(0.4, 0.4, "F1"), _fill_row(0.7, 0.3, "F2")])
    stored = [cast(ExecutionRow, {"exec_id": exec_id, "size": size}) for exec_id, size in execs]
    reason = MergedDummyExecutor._unproven_publication(stored, rows)
    assert (reason is not None) is blocked


def _recovery_sent_fills(ex: Any) -> list[Any]:
    """Sent recovery emissions EXCLUDING the adopted ACCEPTED republish (#155).

    Startup recovery republishes one adoption-shaped ACCEPTED (OrderData,
    reason="adopted") per venue-verified-open recovered order BEFORE any
    fill emission; the watermark-seeding assertions below pin the FILL
    plane only, so they filter that frame out.
    """
    return [
        c.args[1]
        for c in ex.msg_publisher.send.await_args_list
        if not isinstance(c.args[1], OrderData)
    ]


class TestRecoveryWatermarkSeeding:
    """Dual-watermark seeding and downtime healing at recovery."""

    def _executor(
        self,
        fill_rows: list[dict[str, Any]],
        execs: list[tuple[str | None, float]],
        snap_filled: float = 0.0,
        snap_status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
        db_order: dict[str, Any] | None = None,
    ) -> Any:
        """Build an executor wired for one-order recovery scenarios."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        mock_client = AsyncMock()
        mock_client.get_order_fill_summary = AsyncMock(return_value=None)
        mock_client.supports_fill_summary = False
        order = db_order or _make_db_order()
        order.setdefault("id", 1)
        order_size = float(order.get("size", 1.0))
        snap = SimpleNamespace(
            id="ex-1",
            amount=order_size,
            filled=snap_filled,
            remaining=max(0.0, order_size - snap_filled),
            price=100.0,
            average_price=None,
            status=snap_status,
        )
        if snap_status == ExchangeOrderStatusEnum.OPEN:
            mock_client.get_orders = AsyncMock(return_value=[snap])
        else:
            mock_client.get_orders = AsyncMock(return_value=[])
            mock_client.get_order = AsyncMock(return_value=snap)
        ex.exchange_client = mock_client
        repo = AsyncMock(spec=SQLAlchemyRepository)
        repo.get_active_orders_for_recovery = AsyncMock(return_value=[order])
        repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=fill_rows)
        repo.get_executions_for_order = AsyncMock(
            return_value=[{"exec_id": exec_id, "size": size} for exec_id, size in execs]
        )
        ex.repository = repo
        ex._record_venue_event = AsyncMock()
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        return ex

    @pytest.mark.asyncio
    async def test_executions_ahead_of_rows_clamps_to_durable(self) -> None:
        """The published seed can never exceed the durable plane.

        Given: Executions summing past the durable max (pre-dual-watermark
            history anomaly),
        When: Recovery seeds the watermarks,
        Then: Both clamp to durable_max and nothing is republished.
        """
        ex = self._executor(
            fill_rows=[_fill_row(0.5, 0.5, "f1")],
            execs=[("f1", 0.5), ("ahead", 0.5)],
            snap_filled=0.5,
        )
        await ex._recover_pending_orders("kraken")
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(0.5)
        assert pending.last_recorded_cum_qty == pytest.approx(0.5)
        assert _recovery_sent_fills(ex) == []

    @pytest.mark.asyncio
    async def test_recorded_tail_republished_under_original_ids(self) -> None:
        """Recorded-but-unpublished rows republish with original exec ids.

        Given: Three durable rows (cums 0.3, 0.7, 1.0) while executions
            prove only 0.3 was published,
        When: Recovery runs,
        Then: Exactly the two tail rows republish ascending under their
            ORIGINAL exec ids with row price/fee, the published watermark
            telescopes to the durable max, and the already-published
            row's exec id is pre-warmed into the LRU.
        """
        rows = [
            _fill_row(0.3, 0.3, "f1"),
            _fill_row(0.7, 0.4, "f2", price=101.0, fee=0.2),
            _fill_row(1.0, 0.3, "f3", price=102.0),
        ]
        ex = self._executor(
            fill_rows=rows, execs=[("f1", 0.3)], snap_filled=1.0, db_order=_make_db_order(size=2.0)
        )
        await ex._recover_pending_orders("kraken")
        sent = _recovery_sent_fills(ex)
        assert [f.trade_id for f in sent] == ["f2", "f3"]
        assert [f.size for f in sent] == [pytest.approx(0.7), pytest.approx(1.0)]
        assert sent[0].last_price == pytest.approx(101.0)
        assert sent[0].fee == pytest.approx(0.2)
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(1.0)
        assert "f1" in ex._seen_exec_ids
        assert "f2" in ex._seen_exec_ids

    @pytest.mark.asyncio
    async def test_venue_ahead_of_durable_emits_stable_gap_corrective(self) -> None:
        """The venue-ahead-of-durable remainder becomes one corrective.

        Given: Durable rows up to 0.5 (all published) while the venue
            reports filled=1.0,
        When: Recovery runs,
        Then: One corrective sized 0.5 with the stable recon id covers
            exactly the quantity present in NO durable row — never the
            quantity a pre-crash row already carries.
        """
        ex = self._executor(
            fill_rows=[_fill_row(0.5, 0.5, "f1")],
            execs=[("f1", 0.5)],
            snap_filled=1.0,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        sent = _recovery_sent_fills(ex)
        assert len(sent) == 1
        assert sent[0].trade_id == "recon-ex-1-c1.0"
        assert sent[0].last_size == pytest.approx(0.5)
        assert ex.pending_orders["c1"].last_seen_cum_qty == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_double_restart_is_idempotent(self) -> None:
        """A second recovery over healed state emits nothing.

        Given: DB state that already includes the first recovery's
            corrective row and execution,
        When: Recovery runs again,
        Then: Seeds equal the venue cumulative and zero emissions occur.
        """
        rows = [_fill_row(0.5, 0.5, "f1"), _fill_row(1.0, 0.5, "recon-ex-1-c1.0")]
        ex = self._executor(
            fill_rows=rows,
            execs=[("f1", 0.5), ("recon-ex-1-c1.0", 0.5)],
            snap_filled=1.0,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        assert _recovery_sent_fills(ex) == []
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(1.0)
        assert pending.last_recorded_cum_qty == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_terminal_with_downtime_fills_heals_then_projects(self) -> None:
        """A canceled-while-down partial fill is delivered before terminal.

        Given: Venue reports CANCELED with filled=0.5, durable plane empty,
        When: Recovery runs,
        Then: The gap corrective publishes first, then the canceled
            terminal flows through the pipeline — publishing the
            stream-terminal ``cancelled`` event (PnL Phase 1) so the
            engine guard releases — and the order is not left pending.
        """
        ex = self._executor(
            fill_rows=[],
            execs=[],
            snap_filled=0.5,
            snap_status=ExchangeOrderStatusEnum.CANCELED,
        )
        ex._publish_cancel_event = AsyncMock()
        await ex._recover_pending_orders("kraken")
        sent = _recovery_sent_fills(ex)
        assert len(sent) == 2
        assert sent[0].trade_id == "recon-ex-1-c0.5"
        assert sent[0].last_size == pytest.approx(0.5)
        assert sent[1].event == "cancelled"
        assert "c1" not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_db_order_pk_threads_into_pending(self) -> None:
        """The real integer PK reaches db_order_id for status updates."""
        db_order = _make_db_order()
        db_order["id"] = 4242
        ex = self._executor(fill_rows=[], execs=[], db_order=db_order)
        await ex._recover_pending_orders("kraken")
        assert ex.pending_orders["c1"].db_order_id == 4242

    @pytest.mark.asyncio
    async def test_venue_events_unreadable_blocks_the_order(self) -> None:
        """An unreadable durable plane blocks the order instead of seeding from the venue.

        Given: get_fill_venue_events_for_order raises and the venue reports 0.7,
        When: Recovery runs,
        Then: The order stays tracked with fill recovery blocked, its
            watermarks do not adopt the venue snapshot, and nothing publishes.
        """
        ex = self._executor(fill_rows=[], execs=[], snap_filled=0.7)
        ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
            side_effect=RuntimeError("db down")
        )
        await ex._recover_pending_orders("kraken")
        pending = ex.pending_orders["c1"]
        assert pending.recovery_blocked is not None
        assert pending.last_seen_cum_qty == pytest.approx(0.0)
        assert _recovery_sent_fills(ex) == []

    @pytest.mark.asyncio
    async def test_executions_unreadable_blocks_the_order(self) -> None:
        """An unreadable published plane publishes nothing and blocks the order.

        Given: Durable rows to 0.5, executions read raises, venue at 1.0,
        When: Recovery runs,
        Then: Neither the durable tail nor a corrective publishes, since
            either could repeat a fill already published, and the order
            stays tracked and blocked with its proven seed at 0.0.
        """
        ex = self._executor(
            fill_rows=[_fill_row(0.5, 0.5, "f1")],
            execs=[],
            snap_filled=1.0,
            db_order=_make_db_order(size=2.0),
        )
        ex.repository.get_executions_for_order = AsyncMock(side_effect=RuntimeError("db down"))
        await ex._recover_pending_orders("kraken")
        assert _recovery_sent_fills(ex) == []
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(0.0)
        assert pending.recovery_blocked is not None

    @pytest.mark.asyncio
    async def test_idless_rows_count_as_shown_and_never_republish(self) -> None:
        """Id-less durable fills are never republished, only counted.

        Given: Walutomat-style id-less rows including an ABSORBED
            partition (rows 0.5 then 0.3 to cum 0.8 — a live engine may
            have applied the same total as a single 0.8 frame, so no
            identity key can correlate the partitions),
        When: Recovery runs with venue at the same cumulative,
        Then: Nothing publishes (neither republish nor corrective), the
            committed seed counts the id-less cumulative as shown, and a
            loud warning records the residual (an engine that missed the
            publish heals at its next checkpoint replay).
        """
        rows = [
            _fill_row(0.5, 0.5, None, price=4.32),
            _fill_row(0.8, 0.3, None, price=4.32),
        ]
        ex = self._executor(
            fill_rows=rows,
            execs=[],
            snap_filled=0.8,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        assert _recovery_sent_fills(ex) == []
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(0.8)
        assert pending.last_recorded_cum_qty == pytest.approx(0.8)

    @pytest.mark.asyncio
    async def test_legacy_execution_without_id_blocks_republish(self) -> None:
        """A legacy execution without an exec id cannot prove what published.

        Given: An execution without an ID, an id-less row at cum 0.6 and
            an ID-bearing row at cum 0.8,
        When: Recovery runs with the venue at 0.8,
        Then: Nothing publishes and the order stays blocked.
        """
        rows = [
            _fill_row(0.6, 0.1, None, price=4.32),
            _fill_row(0.8, 0.2, "f-big"),
        ]
        ex = self._executor(
            fill_rows=rows,
            execs=[(None, 0.5)],
            snap_filled=0.8,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        assert _recovery_sent_fills(ex) == []
        assert ex.pending_orders["c1"].recovery_blocked is not None

    @pytest.mark.asyncio
    async def test_idless_shown_applies_before_idbearing_republish(self) -> None:
        """Id-less quantities are shown BEFORE id-bearing rows republish.

        Given: An id-less row at cum 0.5 (its publish reached a live
            engine) followed by an id-bearing recon row at cum 0.8 whose
            publish failed, with no executions evidence,
        When: Recovery republishes the id-bearing row,
        Then: Its cum-anchored delta is 0.3 — counting the id-less span
            as shown only AFTER the republish would anchor the delta at
            0.0 and re-absorb the already-applied 0.5 into a 0.8 frame,
            double-applying it on the live engine.
        """
        rows = [
            _fill_row(0.5, 0.5, None, price=4.32),
            _fill_row(0.8, 0.3, "recon-ex-1-c0.8", price=4.32),
        ]
        ex = self._executor(
            fill_rows=rows,
            execs=[],
            snap_filled=0.8,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        sent = _recovery_sent_fills(ex)
        assert [f.trade_id for f in sent] == ["recon-ex-1-c0.8"]
        assert sent[0].last_size == pytest.approx(0.3)
        assert sent[0].size == pytest.approx(0.8)
        assert ex.pending_orders["c1"].last_seen_cum_qty == pytest.approx(0.8)

    @pytest.mark.asyncio
    async def test_idless_shown_seed_still_emits_true_venue_gap(self) -> None:
        """A never-recorded remainder above id-less rows still heals.

        Given: Id-less rows to cum 0.5 and the venue at 0.8 (the 0.3
            remainder exists in NO durable row, so no engine anywhere can
            have applied it),
        When: Recovery runs,
        Then: Exactly the 0.3 corrective emits with the stable id.
        """
        ex = self._executor(
            fill_rows=[_fill_row(0.5, 0.5, None, price=4.32)],
            execs=[],
            snap_filled=0.8,
            db_order=_make_db_order(size=2.0),
        )
        await ex._recover_pending_orders("kraken")
        sent = _recovery_sent_fills(ex)
        assert len(sent) == 1
        assert sent[0].trade_id == "recon-ex-1-c0.8"
        assert sent[0].last_size == pytest.approx(0.3)

    @pytest.mark.asyncio
    async def test_durable_write_failure_continues_to_next_order(self) -> None:
        """A failing corrective write never aborts the recovery sweep.

        Given: Two recovering orders where the first's venue-event write
            raises during its gap corrective,
        When: Recovery runs,
        Then: The first order stays seeded with watermarks unmoved and
            the second order is still recovered.
        """
        first = _make_db_order()
        second = _make_db_order(client_order_id="c2", exchange_order_id="ex-2")
        ex = self._executor(fill_rows=[], execs=[], snap_filled=0.5)
        snap1 = SimpleNamespace(
            id="ex-1", filled=0.5, price=100.0, status=ExchangeOrderStatusEnum.OPEN
        )
        snap2 = SimpleNamespace(
            id="ex-2", filled=0.0, price=100.0, status=ExchangeOrderStatusEnum.OPEN
        )
        ex.exchange_client.get_orders = AsyncMock(return_value=[snap1, snap2])
        ex.repository.get_active_orders_for_recovery = AsyncMock(return_value=[first, second])
        ex._record_venue_event = AsyncMock(side_effect=RuntimeError("db down"))
        await ex._recover_pending_orders("kraken")
        assert ex.pending_orders["c1"].last_seen_cum_qty == pytest.approx(0.0)
        assert "c2" in ex.pending_orders
        assert _recovery_sent_fills(ex) == []

    @pytest.mark.asyncio
    async def test_null_cum_rows_are_skipped_everywhere(self) -> None:
        """Defensive null-cum rows neither seed nor republish."""
        rows = [
            _fill_row(0.5, 0.5, "f1"),
            {**_fill_row(0.0, 0.0, "weird"), "cum_fill_size": None},
        ]
        ex = self._executor(fill_rows=rows, execs=[("f1", 0.5)], snap_filled=0.5)
        await ex._recover_pending_orders("kraken")
        pending = ex.pending_orders["c1"]
        assert pending.last_recorded_cum_qty == pytest.approx(0.5)
        assert _recovery_sent_fills(ex) == []

    @pytest.mark.asyncio
    async def test_terminal_full_fill_pops_before_terminal_emission(self) -> None:
        """A gap corrective that completes the order makes terminal a no-op.

        Given: A CLOSED order whose gap corrective covers the full size
            (the pipeline pops it as FILLED),
        When: The terminal step runs,
        Then: There is no pending entry left to emit against and recovery
            finishes cleanly.
        """
        ex = self._executor(
            fill_rows=[],
            execs=[],
            snap_filled=1.0,
            snap_status=ExchangeOrderStatusEnum.CLOSED,
        )
        await ex._recover_pending_orders("kraken")
        assert "c1" not in ex.pending_orders
        sent = _recovery_sent_fills(ex)
        assert [f.trade_id for f in sent] == ["recon-ex-1-c1.0"]

    @pytest.mark.asyncio
    async def test_non_sqla_repo_with_unreadable_executions_seeds_zero(self) -> None:
        """A non-SQLA repo whose executions read fails seeds (0, 0)."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        mock_client = AsyncMock()
        snap = SimpleNamespace(
            id="ex-1", filled=0.0, price=None, status=ExchangeOrderStatusEnum.OPEN
        )
        mock_client.get_orders = AsyncMock(return_value=[snap])
        ex.exchange_client = mock_client
        repo = AsyncMock()
        repo.get_active_orders_for_recovery = AsyncMock(return_value=[_make_db_order()])
        repo.get_executions_for_order = AsyncMock(side_effect=RuntimeError("backend"))
        ex.repository = repo
        await ex._recover_pending_orders("kraken")
        pending = ex.pending_orders["c1"]
        assert pending.last_seen_cum_qty == pytest.approx(0.0)
        assert pending.last_recorded_cum_qty == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_start_sets_running_before_recovery(self) -> None:
        """Recovery emissions are publishable: running precedes recovery."""
        ex: Any = MergedDummyExecutor()
        observed: list[bool] = []

        async def observe(exchange_name: str) -> None:
            observed.append(ex.running)
            raise asyncio.CancelledError()

        ex._recover_pending_orders = AsyncMock(side_effect=observe)
        ex._initialize_settings = AsyncMock()
        ex._resolve_credentials = AsyncMock()
        ex._setup_zmq_sockets = MagicMock()
        client = AsyncMock()
        client.set_tracker = MagicMock()
        client.supports_websocket_executions = False
        ex._create_exchange_client = MagicMock(return_value=client)
        with contextlib.suppress(asyncio.CancelledError):
            await ex.start()
        assert observed == [True]


class TestStatusOnlyTerminalDelta:
    """Codex P0-3 round-1 regressions: terminal deltas and id collisions."""

    @pytest.mark.asyncio
    async def test_terminal_for_filled_order_publishes_zero_delta(self) -> None:
        """A status-only terminal never reverses an applied position.

        Given: An order whose 1.0 fill was already published (committed
            cumulative 1.0) and a synthetic status-only 'filled' terminal,
        When: The terminal flows through the pipeline,
        Then: The published frame carries size=1.0 and last_size=0.0 —
            resolving status frames to cumulative 0.0 used to emit a
            NEGATIVE 1.0 delta that a delta-applying engine would book as
            a position reversal.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=1.0)
        pending = base_module.PendingOrderState(
            request=order, last_seen_cum_qty=1.0, last_recorded_cum_qty=1.0
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-term"] = order.client_order_id
        ex._record_venue_event = AsyncMock()
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        terminal = SimpleNamespace(
            order_id="ex-term",
            exec_type="filled",
            exec_id=None,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            cum_qty=None,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=None,
            last_price=None,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )
        await ex._process_execution(terminal)
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert len(sent) == 1
        assert sent[0].last_size == pytest.approx(0.0)
        assert sent[0].size == pytest.approx(1.0)
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_unexpected_per_order_error_never_aborts_sweep(self) -> None:
        """One order's unexpected recovery error skips it, not the sweep.

        Given: Two DB-active orders where the first's recovery raises an
            unexpected error,
        When: _recover_pending_orders runs,
        Then: The error is logged, the first order is skipped, and the
            second order is still recovered.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        mock_client = AsyncMock()
        snap = SimpleNamespace(
            id="ex-2", filled=0.0, price=None, status=ExchangeOrderStatusEnum.OPEN
        )
        mock_client.get_orders = AsyncMock(return_value=[snap])
        ex.exchange_client = mock_client
        repo = AsyncMock()
        repo.get_active_orders_for_recovery = AsyncMock(
            return_value=[
                _make_db_order(),
                _make_db_order(client_order_id="c2", exchange_order_id="ex-2"),
            ]
        )
        repo.get_executions_for_order = AsyncMock(return_value=[])
        ex.repository = repo
        original = ex._recover_single_order

        async def explode_first(db_order: Any, *args: Any, **kwargs: Any) -> bool:
            if db_order["client_order_id"] == "c1":
                raise RuntimeError("unexpected")
            return cast(bool, await original(db_order, *args, **kwargs))

        ex._recover_single_order = explode_first
        await ex._recover_pending_orders("kraken")
        assert "c1" not in ex.pending_orders
        assert "c2" in ex.pending_orders

    @pytest.mark.asyncio
    async def test_near_cum_gaps_get_distinct_exec_ids(self) -> None:
        """Floats that .12g would collapse stay distinct under repr.

        Given: Two advancing venue cumulatives differing only past the
            12th significant digit,
        When: _reconcile_fill_gap emits correctives for both,
        Then: The deterministic ids differ, so the second gap is NOT
            swallowed by the exec-id LRU as a duplicate of the first.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=200001.0)
        pending = base_module.PendingOrderState(request=order)
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-big"] = order.client_order_id
        ex._record_venue_event = AsyncMock()
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        snap1 = SimpleNamespace(
            id="ex-big",
            filled=100000.00000004,
            price=100.0,
            average_price=None,
            status=ExchangeOrderStatusEnum.OPEN,
        )
        snap2 = SimpleNamespace(
            id="ex-big",
            filled=100000.00000008,
            price=100.0,
            average_price=None,
            status=ExchangeOrderStatusEnum.OPEN,
        )
        await ex._reconcile_fill_gap("kraken", "ex-big", pending, snap1)
        await ex._reconcile_fill_gap("kraken", "ex-big", pending, snap2)
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert len(sent) == 2
        assert sent[0].trade_id != sent[1].trade_id


class TestSupervisedLoop:
    """Generic loop supervisor: respawn, backoff, escalation, hooks."""

    def _executor(self) -> Any:
        """Build a running executor with a recording jitter sleep."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._sleep_with_jitter = AsyncMock()
        return ex

    @pytest.mark.asyncio
    async def test_respawns_on_exception_and_clean_return(self) -> None:
        """Both death shapes respawn; cancellation propagates.

        Given: An attempt that raises, then returns cleanly, then is
            cancelled,
        When: The supervisor runs,
        Then: Two respawns with doubled backoff are recorded and the
            cancellation re-raises.
        """
        ex = self._executor()
        attempt = AsyncMock(side_effect=[RuntimeError("died"), None, asyncio.CancelledError()])
        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_loop("order_handler", attempt)
        assert attempt.await_count == 3
        sleeps = [c.args[0] for c in ex._sleep_with_jitter.await_args_list]
        assert sleeps == [1.0, 2.0]
        assert ex._task_restarts["order_handler"] == 2

    @pytest.mark.asyncio
    async def test_exit_silently_when_stopped(self) -> None:
        """A death observed after running cleared is shutdown, not a death."""
        ex = self._executor()

        async def stop_and_raise() -> None:
            ex.running = False
            raise RuntimeError("socket closed by stop")

        attempt = AsyncMock(side_effect=stop_and_raise)
        await ex._supervise_loop("order_handler", attempt)
        ex._sleep_with_jitter.assert_not_awaited()
        assert ex._task_restarts == {}

    @pytest.mark.asyncio
    async def test_clean_return_after_stop_exits(self) -> None:
        """A clean return after running cleared exits without respawn."""
        ex = self._executor()

        async def stop_and_return() -> None:
            ex.running = False

        attempt = AsyncMock(side_effect=stop_and_return)
        await ex._supervise_loop("heartbeat", attempt)
        ex._sleep_with_jitter.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_pre_respawn_runs_only_after_a_death(self) -> None:
        """The pre-respawn hook never runs before the first attempt.

        Given: An attempt that dies once then is cancelled,
        When: The supervisor re-enters,
        Then: pre_respawn ran exactly once — before attempt 2, not 1.
        """
        ex = self._executor()
        order: list[str] = []

        async def dying() -> None:
            order.append("attempt")
            if len([o for o in order if o == "attempt"]) >= 2:
                raise asyncio.CancelledError()
            raise RuntimeError("died")

        def hook() -> None:
            order.append("hook")

        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_loop("order_handler", dying, pre_respawn=hook)
        assert order == ["attempt", "hook", "attempt"]

    @pytest.mark.asyncio
    async def test_healthy_runtime_resets_backoff_and_streak(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A long-lived run resets both backoff and the death streak."""
        ex = self._executor()
        clock = iter([0.0, 1.0, 10.0, 11.0, 20.0, 321.0])
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
        sleeps: list[float] = []

        async def record(delay: float) -> None:
            sleeps.append(delay)
            if len(sleeps) >= 3:
                ex.running = False

        ex._sleep_with_jitter = AsyncMock(side_effect=record)
        attempt = AsyncMock(side_effect=RuntimeError("down"))
        await ex._supervise_loop("reconciliation", attempt)
        assert sleeps == [1.0, 2.0, 1.0]

    @pytest.mark.asyncio
    async def test_death_streak_past_ceiling_escalates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A streak older than the ceiling raises ExecutorTaskDeadError.

        Given: Deaths whose streak start sits more than the escalation
            ceiling in the past,
        When: The next death is handled,
        Then: ExecutorTaskDeadError carries the task label — in-process
            respawn has proven insufficient, the launcher must rebuild.
        """
        ex = self._executor()
        clock = iter([0.0, 1.0, 1490.0, 1502.0])
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
        attempt = AsyncMock(side_effect=RuntimeError("down"))
        with pytest.raises(base_module.ExecutorTaskDeadError, match="order_handler"):
            await ex._supervise_loop("order_handler", attempt)
        assert attempt.await_count == 2

    def test_ceiling_exceeds_launcher_total_reset(self) -> None:
        """INVARIANT: escalation always presents as long-healthy uptime.

        Given: the executor escalation ceiling and the launcher's
            total-reset uptime threshold,
        When: compared,
        Then: ceiling > threshold — a ceiling-driven service death always
            resets the launcher's restart budget, so escalation yields an
            unbounded slow retry cadence, never a permanent park.
        """
        assert base_module._TASK_DEATH_ESCALATION_CEILING_S > launcher_module._TOTAL_RESET_UPTIME_S


class TestOrderSubscriberRebuild:
    """Pre-respawn SUB rebuild for the order handler."""

    def test_rebuild_closes_old_and_resubscribes(self) -> None:
        """The poisoned subscriber is closed and a fresh one connected.

        Given: An executor with a live context and a poisoned subscriber,
        When: _rebuild_order_subscriber runs,
        Then: The old socket gets LINGER 0 + close, and the new SUB is
            connected to the broker with all three subscriptions.
        """
        ex: Any = MergedDummyExecutor()
        ex.settings = SimpleNamespace(zmq_broker_xpub="tcp://x:1")
        old = MagicMock()
        ex.subscriber = old
        raw = MagicMock()
        ex.context = MagicMock()
        ex.context.socket = MagicMock(return_value=raw)
        ex._rebuild_order_subscriber()
        old.setsockopt.assert_called_once_with(zmq.LINGER, 0)
        old.close.assert_called_once()
        raw.connect.assert_called_once_with("tcp://x:1")
        assert ex.subscriber is not old
        subscribed = [c.args[1] for c in raw.setsockopt_string.call_args_list]
        assert subscribed == [
            order_commands_prefix("kraken"),
            "system.symbol_aliases",
            "system.settings",
        ]

    def test_rebuild_survives_close_failure(self) -> None:
        """A failing close never blocks the fresh subscriber."""
        ex: Any = MergedDummyExecutor()
        ex.settings = SimpleNamespace(zmq_broker_xpub="tcp://x:1")
        old = MagicMock()
        old.setsockopt = MagicMock(side_effect=RuntimeError("already dead"))
        ex.subscriber = old
        ex.context = MagicMock()
        ex._rebuild_order_subscriber()
        assert ex.subscriber is not old

    def test_rebuild_without_existing_subscriber(self) -> None:
        """A missing subscriber just builds a fresh one."""
        ex: Any = MergedDummyExecutor()
        ex.settings = SimpleNamespace(zmq_broker_xpub="tcp://x:1")
        ex.subscriber = None
        ex.context = MagicMock()
        ex._rebuild_order_subscriber()
        assert ex.subscriber is not None


class TestReconCycleTimeout:
    """Bounded reconciliation cycles release the lock on wedge."""

    @pytest.mark.asyncio
    async def test_wedged_cycle_times_out_and_releases_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung venue call no longer holds _recon_lock forever.

        Given: A cycle body that never returns,
        When: _reconcile_with_exchange runs with a tiny timeout,
        Then: TimeoutError propagates and the lock is free afterwards —
            unblocking both the periodic loop and the stream supervisor's
            post-reconnect heal.
        """
        ex: Any = MergedDummyExecutor()
        monkeypatch.setattr(base_module, "_RECON_CYCLE_TIMEOUT_S", 0.01)

        async def wedge() -> None:
            await asyncio.Event().wait()

        ex._reconcile_with_exchange_unlocked = AsyncMock(side_effect=wedge)
        with pytest.raises(TimeoutError):
            await ex._reconcile_with_exchange()
        assert ex._recon_lock.locked() is False

    @pytest.mark.asyncio
    async def test_handler_logs_wedge_and_continues(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The periodic handler logs the wedge and keeps cycling."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        calls = 0

        async def recon() -> bool:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError()
            ex.running = False
            return True

        ex._reconcile_with_exchange = AsyncMock(side_effect=recon)

        async def fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=fake_sleep, timeout=asyncio.timeout)
        )
        await ex._reconciliation_handler()
        assert calls == 2
        assert ex._venue_recon_failure_count == 0
        assert ex._last_venue_recon_error == ""

    @pytest.mark.asyncio
    async def test_handler_counts_consecutive_venue_failures(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The periodic handler exposes consecutive venue recon failures."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        calls = 0

        async def recon() -> None:
            nonlocal calls
            calls += 1
            if calls == 3:
                ex.running = False
            raise RuntimeError("venue down")

        ex._reconcile_with_exchange = AsyncMock(side_effect=recon)

        async def fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=fake_sleep, timeout=asyncio.timeout)
        )
        await ex._reconciliation_handler()
        assert calls == 3
        assert ex._venue_recon_failure_count == 3
        assert ex._last_venue_recon_error == "venue down"

    @pytest.mark.asyncio
    async def test_handler_counts_only_consecutive_answered_cycles(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a failed or unanswered cycle restarts the recovery streak.

        Given: A venue that answers twice, fails, answers, is unavailable
            without raising and answers again,
        When: The periodic handler runs those cycles,
        Then: The streak restarts after each gap.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        outcomes: list[bool | None] = [True, True, None, True, False, True]
        seen: list[tuple[int, int]] = []

        async def recon() -> bool:
            """Record the counters so far, then apply the scripted outcome."""
            outcome = outcomes[len(seen)]
            seen.append((ex._venue_recon_success_streak, ex._venue_recon_failure_count))
            ex.running = len(seen) < len(outcomes)
            if outcome is None:
                raise RuntimeError("venue down")
            return outcome

        ex._reconcile_with_exchange = AsyncMock(side_effect=recon)
        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=AsyncMock(), timeout=asyncio.timeout)
        )
        await ex._reconciliation_handler()
        assert seen == [(0, 0), (1, 0), (2, 0), (0, 1), (1, 0), (0, 0)]
        assert ex._venue_recon_success_streak == 1


class TestStartSiblingContainment:
    """start() never orphans sibling tasks on a crash."""

    @pytest.mark.asyncio
    async def test_crashing_supervisor_cancels_siblings_and_stops(self) -> None:
        """One supervisor's death tears the whole service down cleanly.

        Given: A start() whose execution-stream supervisor raises while
            the other supervisors run forever,
        When: The gather propagates the error,
        Then: Siblings observe cancellation (no orphans outliving the
            exchange client), the crash-path stop() runs (running False),
            and the original error propagates out of start().
        """
        ex: Any = MergedDummyExecutor()
        cancelled: list[str] = []

        async def forever(label: str) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append(label)
                raise

        async def fake_supervise(
            task_label: str,
            attempt: Callable[[], Awaitable[None]],
            pre_respawn: Callable[[], None] | None = None,
        ) -> None:
            await forever(task_label)

        async def boom() -> None:
            await asyncio.sleep(0)
            raise RuntimeError("stream supervisor died for good")

        ex._initialize_settings = AsyncMock()
        ex._resolve_credentials = AsyncMock()
        ex._setup_zmq_sockets = MagicMock()
        ex._recover_pending_orders = AsyncMock()
        ex._supervise_loop = fake_supervise
        ex._supervise_execution_stream = boom
        ex.stop = AsyncMock(side_effect=lambda: setattr(ex, "running", False))
        client = AsyncMock()
        client.set_tracker = MagicMock()
        client.supports_websocket_executions = True
        ex._create_exchange_client = MagicMock(return_value=client)
        with pytest.raises(RuntimeError, match="died for good"):
            await ex.start()
        assert sorted(cancelled) == ["heartbeat", "order_handler", "reconciliation"]
        ex.stop.assert_awaited_once()


class _TypedStartFailureExecutor(ExchangeExecutorService[ExchangeClientBase]):
    """Typed executor stub with real ZMQ socket setup and no-op DB/credential init."""

    def __init__(self, client: ExchangeClientBase) -> None:
        """Initialize the executor with a concrete typed exchange client."""
        super().__init__()
        self._client = client

    def _create_exchange_client(self) -> ExchangeClientBase:
        """Return the configured exchange client."""
        return self._client

    def _get_exchange_name(self) -> OrderExchange:
        """Return the kraken exchange identifier."""
        return "kraken"

    async def _initialize_settings(self) -> None:
        """Install an isolated mock repository without touching DB or settings ZMQ."""
        self.repository = MagicMock(spec=Repository)

    async def _resolve_credentials(self, exchange_name: OrderExchange) -> None:
        """Skip credential decryption during ZMQ lifecycle tests."""
        return None


class TestZmqReleaseOnFailedStartAndStop:
    """ZMQ sockets and context are always released on failed start and stop."""

    @staticmethod
    def _build_client(*, enter_error: Exception | None = None) -> MagicMock:
        """Construct a typed ExchangeClientBase mock for startup/teardown scenarios."""
        client = MagicMock(spec=ExchangeClientBase)
        client.supports_websocket_executions = False
        client.balance_capability = CapabilityStatus.UNSUPPORTED
        client.position_capability = CapabilityStatus.UNSUPPORTED
        client.set_tracker = MagicMock()
        client.get_orders = AsyncMock(return_value=[])
        client.disconnect = AsyncMock()
        client.__aexit__ = AsyncMock(return_value=False)
        if enter_error is not None:
            client.__aenter__ = AsyncMock(side_effect=enter_error)
        else:
            client.__aenter__ = AsyncMock(return_value=client)
        return client

    @staticmethod
    def _attach_real_zmq(
        executor: ExchangeExecutorService[ExchangeClientBase],
    ) -> tuple[zmq.asyncio.Context, ValidatedSubscriber, ValidatedPublisher]:
        """Populate an executor with a real ZMQ context, sockets, and MessagePublisher."""
        ctx = zmq.asyncio.Context()
        sub = ValidatedSubscriber(ctx.socket(zmq.SUB))
        pub = ValidatedPublisher(ctx.socket(zmq.PUB))
        executor.context = ctx
        executor.subscriber = sub
        executor.publisher = pub
        executor.msg_publisher = MessagePublisher(pub, SequenceTracker())
        return ctx, sub, pub

    @staticmethod
    def _capture_zmq_snapshot(
        executor: ExchangeExecutorService[ExchangeClientBase],
        captured: list[
            tuple[
                zmq.asyncio.Context,
                ValidatedSubscriber,
                ValidatedPublisher,
                MessagePublisher,
            ]
        ],
    ) -> None:
        """Record live ZMQ handles created by _setup_zmq_sockets before a simulated failure."""
        assert executor.context is not None
        assert executor.subscriber is not None
        assert executor.publisher is not None
        assert executor.msg_publisher is not None
        assert not executor.context.closed
        assert not executor.subscriber._socket.closed
        assert not executor.publisher._socket.closed
        captured.append(
            (
                executor.context,
                executor.subscriber,
                executor.publisher,
                executor.msg_publisher,
            )
        )

    @staticmethod
    def _assert_released(
        executor: ExchangeExecutorService[ExchangeClientBase],
        ctx: zmq.asyncio.Context,
        sub: ValidatedSubscriber,
        pub: ValidatedPublisher,
    ) -> None:
        """Assert sockets are closed, context is terminated, and executor refs are cleared."""
        assert executor.running is False
        assert sub._socket.closed is True
        assert pub._socket.closed is True
        assert ctx.closed is True
        assert executor.subscriber is None
        assert executor.publisher is None
        assert executor.msg_publisher is None
        assert executor.context is None

    @pytest.mark.asyncio
    async def test_stop_releases_zmq_resources_when_not_running(self) -> None:
        """stop() releases ZMQ resources even when running is False and is idempotent.

        Given: A non-running executor holding a real ZMQ context, subscriber,
            publisher, and message publisher,
        When: stop() is called twice,
        Then: The first stop() closes both sockets, terminates the context,
            and clears all four attributes to None, and the second stop() is
            a no-op.
        """
        executor = _TypedStartFailureExecutor(self._build_client())
        ctx, sub, pub = self._attach_real_zmq(executor)
        assert executor.running is False

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_release_destroys_context_with_unclosed_extra_socket(self) -> None:
        """Releasing never blocks on a socket the executor did not track.

        Given: A non-running executor whose real ZMQ context also owns an extra
            socket that no executor attribute references,
        When: stop() releases the ZMQ resources,
        Then: The context is destroyed with linger 0, the stray socket is closed
            with it, and every executor reference is cleared without blocking.
        """
        executor = _TypedStartFailureExecutor(self._build_client())
        ctx, sub, pub = self._attach_real_zmq(executor)
        stray = ctx.socket(zmq.SUB)

        await asyncio.wait_for(executor.stop(), timeout=5.0)

        assert stray.closed is True
        self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_failed_start_on_client_enter_releases_zmq_and_stop_is_idempotent(
        self,
    ) -> None:
        """A connect failure before running becomes True releases ZMQ resources cleanly.

        Given: An executor whose real _setup_zmq_sockets creates a context,
            subscriber, publisher, and message publisher before
            exchange_client.__aenter__ raises ConnectionError,
        When: start() fails and stop() is called twice,
        Then: The subscriber and publisher are closed, the context is
            terminated, all ZMQ attributes are None with running False, and
            a repeated stop() is a no-op.
        """
        client = self._build_client()
        executor = _TypedStartFailureExecutor(client)
        captured: list[
            tuple[
                zmq.asyncio.Context,
                ValidatedSubscriber,
                ValidatedPublisher,
                MessagePublisher,
            ]
        ] = []

        async def _failing_enter() -> ExchangeClientBase:
            self._capture_zmq_snapshot(executor, captured)
            raise ConnectionError("egress proxy unreachable")

        client.__aenter__ = AsyncMock(side_effect=_failing_enter)

        with pytest.raises(ConnectionError, match="egress proxy unreachable"):
            await executor.start()

        assert len(captured) == 1
        ctx, sub, pub, _msg_pub = captured[0]
        self._assert_released(executor, ctx, sub, pub)

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)
        client.disconnect.assert_awaited_once()

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_failed_start_on_prepare_source_releases_zmq_and_stop_is_idempotent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failure in _prepare_connected_execution_source releases ZMQ resources.

        Given: An executor whose client context entry succeeds with real ZMQ
            sockets and context, and whose _prepare_connected_execution_source
            raises RuntimeError before running becomes True,
        When: start() fails and stop() is called twice,
        Then: The client context unwinds, sockets are closed, the context is
            terminated, all four ZMQ attributes are None, and the second
            stop() is a no-op.
        """
        client = self._build_client()
        executor = _TypedStartFailureExecutor(client)
        captured: list[
            tuple[
                zmq.asyncio.Context,
                ValidatedSubscriber,
                ValidatedPublisher,
                MessagePublisher,
            ]
        ] = []

        async def _failing_prepare(_exchange_name: OrderExchange) -> None:
            self._capture_zmq_snapshot(executor, captured)
            raise RuntimeError("private source check failed")

        monkeypatch.setattr(executor, "_prepare_connected_execution_source", _failing_prepare)

        with pytest.raises(RuntimeError, match="private source check failed"):
            await executor.start()

        assert len(captured) == 1
        ctx, sub, pub, _msg_pub = captured[0]
        client.__aexit__.assert_awaited_once()
        self._assert_released(executor, ctx, sub, pub)

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)

        await executor.stop()
        self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_three_failed_start_stop_cycles_terminate_all_contexts(self) -> None:
        """Repeated failed start/stop cycles never leave an unterminated ZMQ context.

        Given: An executor whose exchange_client.__aenter__ raises on three
            consecutive start() attempts,
        When: Three failed start() / stop() cycles execute sequentially,
        Then: Three distinct contexts were created and every cycle's context
            is terminated and sockets closed, leaving no live context.
        """
        client = self._build_client()
        executor = _TypedStartFailureExecutor(client)
        captured: list[
            tuple[
                zmq.asyncio.Context,
                ValidatedSubscriber,
                ValidatedPublisher,
                MessagePublisher,
            ]
        ] = []

        async def _failing_enter() -> ExchangeClientBase:
            self._capture_zmq_snapshot(executor, captured)
            raise ConnectionError("connect retry failed")

        client.__aenter__ = AsyncMock(side_effect=_failing_enter)

        for _ in range(3):
            with pytest.raises(ConnectionError, match="connect retry failed"):
                await executor.start()
            await executor.stop()

        assert len(captured) == 3
        assert len({id(entry[0]) for entry in captured}) == 3
        for ctx, sub, pub, _msg_pub in captured:
            self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_failed_start_then_stop_allows_clean_restart(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A later start() after failed-start cleanup recreates ZMQ resources cleanly.

        Given: An executor whose first start() fails during connect and is
            followed by stop(),
        When: A second start() succeeds and stop() tears it down,
        Then: The second start() recreates fresh ZMQ sockets and context and
            both cycles' contexts end terminated.
        """
        client = self._build_client()
        executor = _TypedStartFailureExecutor(client)
        captured: list[
            tuple[
                zmq.asyncio.Context,
                ValidatedSubscriber,
                ValidatedPublisher,
                MessagePublisher,
            ]
        ] = []
        attempts = 0

        async def _connect_once() -> ExchangeClientBase:
            nonlocal attempts
            attempts += 1
            self._capture_zmq_snapshot(executor, captured)
            if attempts == 1:
                raise ConnectionError("transient connect failure")
            return client

        client.__aenter__ = AsyncMock(side_effect=_connect_once)
        monkeypatch.setattr(
            executor,
            "_prepare_connected_execution_source",
            AsyncMock(return_value=None),
        )
        monkeypatch.setattr(executor, "_supervise_loop", AsyncMock(return_value=None))

        with pytest.raises(ConnectionError, match="transient connect failure"):
            await executor.start()
        await executor.stop()

        await executor.start()
        assert executor.running is True
        await executor.stop()

        assert len(captured) == 2
        assert captured[0][0] is not captured[1][0]
        for ctx, sub, pub, _msg_pub in captured:
            self._assert_released(executor, ctx, sub, pub)

    @pytest.mark.asyncio
    async def test_running_stop_logs_stopped_and_releases_zmq_resources(self) -> None:
        """Normal stop on a running executor still logs stopped and releases ZMQ.

        Given: A running executor holding a real ZMQ context, subscriber,
            publisher, and message publisher,
        When: stop() is called and then called a second time,
        Then: The first stop() clears running, logs the stopped message once,
            closes sockets, terminates the context, and clears all four ZMQ
            attributes, while the second stop() is a silent no-op.
        """
        executor = _TypedStartFailureExecutor(self._build_client())
        ctx, sub, pub = self._attach_real_zmq(executor)
        executor.running = True
        messages: list[str] = []
        sink_id = logger.add(lambda msg: messages.append(str(msg)), level="INFO")
        try:
            await executor.stop()
            await executor.stop()
        finally:
            logger.remove(sink_id)

        assert sum("ExchangeExecutorService[kraken] stopped" in m for m in messages) == 1
        self._assert_released(executor, ctx, sub, pub)


class TestLoopResidualBranches:
    """Containment branches that stay inside the supervised loops."""

    @pytest.mark.asyncio
    async def test_routing_failure_is_contained_per_frame(self) -> None:
        """A frame whose ROUTING raises is logged, not a loop death.

        Given: A consumed, decodable frame whose _route_message raises,
        When: The order handler processes it,
        Then: The error is logged and the loop continues to the next
            frame — post-recv processing failures are poison containment
            on an already-consumed frame, unlike transport errors.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        frames = iter([("orders.commands.kraken.BTC-USD.submit", b"{}")])

        async def recv() -> tuple[str, bytes]:
            try:
                return next(frames)
            except StopIteration:
                ex.running = False
                raise RuntimeError("drained") from None

        ex.subscriber = SimpleNamespace(
            recv_multipart=AsyncMock(side_effect=recv), has_pending=lambda: False
        )
        ex._route_message = AsyncMock(side_effect=RuntimeError("router broke"))
        with pytest.raises(RuntimeError, match="drained"):
            await ex._order_handler()
        ex._route_message.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_heartbeat_breaks_when_stopped_during_sleep(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stop during the heartbeat sleep exits before publishing."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.settings = SimpleNamespace(
            zmq_heartbeat_interval_ms=1,
            zmq_broker_xsub="xsub",
            zmq_broker_xpub="xpub",
        )
        ex._publish_heartbeat = AsyncMock()

        async def stopping_sleep(_delay: float) -> None:
            ex.running = False

        monkeypatch.setattr(
            base_module,
            "asyncio",
            SimpleNamespace(sleep=stopping_sleep, timeout=asyncio.timeout),
        )
        await ex._heartbeat_loop()
        ex._publish_heartbeat.assert_not_awaited()


class TestAmbiguousVerificationFairness:
    """Per-cycle cap + rotation over parked ambiguous orders."""

    @pytest.mark.asyncio
    async def test_tail_orders_are_reached_across_cycles(self) -> None:
        """Every parked entry is attempted within ceil(N/cap) cycles.

        Given: Five parked ambiguous orders (cap is 3) whose verification
            consumes the whole per-cycle budget,
        When: Two recon cycles run,
        Then: All five entries were attempted exactly once — a fixed
            iteration order would burn the budget on the same prefix
            every cycle and starve the tail forever.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = AsyncMock()
        ex.exchange_client.get_orders = AsyncMock(return_value=[])
        ex.exchange_client.get_balance = AsyncMock(return_value={})
        for i in range(5):
            order = make_order(client_order_id=f"amb-{i}")
            ex.pending_orders[f"amb-{i}"] = base_module.PendingOrderState(
                request=order, submit_ambiguous=True
            )
        attempted: list[str] = []

        async def verify(entry: Any) -> None:
            attempted.append(entry.request.client_order_id)

        ex._resolve_ambiguous_pending = AsyncMock(side_effect=verify)
        await ex._reconcile_with_exchange()
        assert attempted == ["amb-0", "amb-1", "amb-2"]
        await ex._reconcile_with_exchange()
        assert attempted == ["amb-0", "amb-1", "amb-2", "amb-3", "amb-4", "amb-0"]

    @pytest.mark.asyncio
    async def test_resolved_entries_drop_out_of_rotation(self) -> None:
        """Entries that gained an exchange id or vanished are skipped."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = AsyncMock()
        ex.exchange_client.get_orders = AsyncMock(return_value=[])
        ex.exchange_client.get_balance = AsyncMock(return_value={})
        for i in range(2):
            order = make_order(client_order_id=f"amb-{i}")
            ex.pending_orders[f"amb-{i}"] = base_module.PendingOrderState(
                request=order, submit_ambiguous=True
            )
        attempted: list[str] = []

        async def verify_and_resolve(entry: Any) -> None:
            attempted.append(entry.request.client_order_id)
            entry.exchange_order_id = "ex-found"
            ex.pending_orders.pop("amb-1", None)

        ex._resolve_ambiguous_pending = AsyncMock(side_effect=verify_and_resolve)
        await ex._reconcile_with_exchange()
        assert attempted == ["amb-0"]


class TestTerminalSectionsCancelSafety:
    """Terminal emissions pop tracking LAST — cancel/crash safe."""

    @pytest.mark.asyncio
    async def test_verified_absent_keeps_entry_until_terminal_persisted(self) -> None:
        """A cut-short absent-rejection leaves the entry parked for retry.

        Given: A parked ambiguous order whose second authoritative
            absence triggers the REJECTED terminal, with the durable
            write raising (modelling a recon-cycle timeout or DB fault
            cutting the section),
        When: The verification round runs,
        Then: The entry is STILL parked — the pop happens only after the
            terminal publish and durable write both completed, so the
            next cycle retries instead of losing the rejection forever.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = AsyncMock()
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        _given_durable_intent(ex, _durable_command("amb-cut"))
        order = make_order(
            client_order_id="amb-cut",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        pending = base_module.PendingOrderState(request=order, submit_ambiguous=True)
        ex.pending_orders["amb-cut"] = pending
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock(side_effect=RuntimeError("cut mid-write"))
        with (
            patch.object(base_module.asyncio, "sleep", new=AsyncMock()),
            pytest.raises(RuntimeError, match="cut mid-write"),
        ):
            await ex._verify_ambiguous_submit(order, pending, None)
        assert "amb-cut" in ex.pending_orders

    @pytest.mark.asyncio
    async def test_verified_absent_failed_publish_keeps_entry_parked(self) -> None:
        """A swallowed REJECTED publish failure never pops the entry.

        Given: Two authoritative absences but _publish_order_status
            reports False (ZMQ send failed — the engine did NOT receive
            the rejection and its UNKNOWN guard stays held),
        When: The verification round runs,
        Then: No durable rejection is written and the entry stays parked
            — popping here would strand the engine guard forever, since
            UNKNOWN disables the in-flight timeout release.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = AsyncMock()
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        _given_durable_intent(ex, _durable_command("amb-pubfail"))
        order = make_order(
            client_order_id="amb-pubfail",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        pending = base_module.PendingOrderState(request=order, submit_ambiguous=True)
        ex.pending_orders["amb-pubfail"] = pending
        ex._publish_order_status = AsyncMock(return_value=False)
        ex._record_venue_event = AsyncMock()
        with patch.object(base_module.asyncio, "sleep", new=AsyncMock()):
            resolved = await ex._verify_ambiguous_submit(order, pending, None)
        assert resolved is False
        assert "amb-pubfail" in ex.pending_orders
        ex._record_venue_event.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cancellation_keeps_entry_until_terminal_persisted(self) -> None:
        """A cut-short cancel terminal leaves tracking intact for re-heal.

        Given: A cancel execution whose durable order_terminal write
            raises mid-section,
        When: _handle_cancellation runs,
        Then: pending_orders and client_by_exchange still track the order
            — recon's disappeared-path re-detects and re-emits the
            terminal instead of the order vanishing untracked with no
            durable terminal row.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(quantity=2.0)
        ex.pending_orders[order.client_order_id] = base_module.PendingOrderState(request=order)
        ex.client_by_exchange["ex-1"] = order.client_order_id
        ex._record_order_terminal_once = AsyncMock(side_effect=RuntimeError("cut mid-write"))
        cancel = SimpleNamespace(
            order_id="ex-1",
            exec_type="canceled",
            exec_id=None,
            order_status=None,
            cum_qty=None,
            average_price=None,
            fee_usd_equiv=None,
            fees=None,
            last_qty=None,
            last_price=None,
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            side=SimpleNamespace(value="buy"),
            trade_id=None,
            liquidity_ind=None,
        )
        await ex._process_execution(cancel)
        assert order.client_order_id in ex.pending_orders
        assert "ex-1" in ex.client_by_exchange
        ex._record_order_terminal_once = AsyncMock(return_value=True)
        await ex._process_execution(cancel)
        assert order.client_order_id not in ex.pending_orders
        assert "ex-1" not in ex.client_by_exchange


class TestHonestHeartbeatStatus:
    """Honest status derivation from supervised-loop seams."""

    def _executor(self, recon_age: float = 0.0, now: float = 10_000.0) -> Any:
        """Build an executor with a seeded recon clock at the given age."""
        ex: Any = MergedDummyExecutor()
        ex._task_last_pass["reconciliation"] = now - recon_age
        return ex, now

    def test_healthy_baseline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Fresh seams report HEALTHY with recon-age lag."""
        ex, now = self._executor(recon_age=42.0)
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        status, lag_ms, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.HEALTHY
        assert lag_ms == 42_000
        assert reasons == []

    def test_streak_age_maps_to_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An active death streak past the threshold is ERROR."""
        ex, now = self._executor()
        ex._task_streak_started["order_handler"] = now - 601.0
        ex._task_last_death["order_handler"] = now - 30.0
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        status, _lag, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.ERROR
        assert any("death streak" in r for r in reasons)

    def test_recon_age_boundaries(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """299/301/899/901s recon ages map HEALTHY/WARNING/WARNING/ERROR."""
        expectations = [
            (299.0, base_module.HealthStatusEnum.HEALTHY),
            (301.0, base_module.HealthStatusEnum.WARNING),
            (899.0, base_module.HealthStatusEnum.WARNING),
            (901.0, base_module.HealthStatusEnum.ERROR),
        ]
        for age, expected in expectations:
            ex, now = self._executor(recon_age=age)
            monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda now=now: now))
            status, _lag, _reasons = ex._compute_heartbeat_status()
            assert status is expected, age

    def test_never_passing_recon_seeded_at_start_ages_out(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The start() seed means a never-succeeding recon still alarms."""
        ex: Any = MergedDummyExecutor()
        ex._task_last_pass["reconciliation"] = 0.0
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: 1000.0))
        status, lag_ms, _reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.ERROR
        assert lag_ms == 1_000_000

    def test_self_healed_streak_never_pages(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A streak whose loop self-healed goes stale, not ERROR.

        Given: A streak started 700s ago whose LAST death was 400s ago —
            the supervisors clear their dicts only at the next death, so
            the entry lingers while the respawned loop runs fine,
        When: Status is computed,
        Then: HEALTHY — without the freshness filter this aged into a
            false ERROR page at the 600s streak threshold.
        """
        ex, now = self._executor()
        ex._task_streak_started["order_handler"] = now - 700.0
        ex._task_last_death["order_handler"] = now - 400.0
        ex._task_deaths_in_streak["order_handler"] = 3
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.HEALTHY
        assert reasons == []

    def test_two_deaths_in_streak_warn(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two deaths in one active streak WARN; one death stays HEALTHY."""
        ex, now = self._executor()
        ex._task_streak_started["heartbeat"] = now - 5.0
        ex._task_last_death["heartbeat"] = now - 5.0
        ex._task_deaths_in_streak["heartbeat"] = 1
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        status, _l, _r = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.HEALTHY
        ex._task_deaths_in_streak["heartbeat"] = 2
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.WARNING
        assert any("2 deaths" in r for r in reasons)

    def test_inflight_command_ages_to_warning_then_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A command wedged inside processing surfaces via in-flight age.

        Given: An order command in flight for 150s, then 700s — it never
            dies (no supervisor signal) and never stamps progress,
        When: Status is computed,
        Then: WARNING then ERROR — the only visible symptom of a wedge
            inside the venue-call path.
        """
        ex, now = self._executor()
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        ex._order_inflight_started = now - 150.0
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.WARNING
        assert any("in flight" in r for r in reasons)
        ex._order_inflight_started = now - 700.0
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.ERROR
        assert any("in flight" in r for r in reasons)

    def test_backlogs_warn(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Unhealed accept events and parked UNKNOWNs map to WARNING."""
        ex, now = self._executor()
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        ex._unhealed_accept_events["c1"] = cast(Any, {"event_type": "order_accepted"})
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.WARNING
        assert any("unhealed" in r for r in reasons)
        ex._unhealed_accept_events.clear()
        order = make_order(client_order_id="amb-hb")
        ex.pending_orders["amb-hb"] = base_module.PendingOrderState(
            request=order, submit_ambiguous=True
        )
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.WARNING
        assert any("parked ambiguous" in r for r in reasons)

    def test_error_precedence_over_warning(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """ERROR conditions suppress WARNING reason scanning."""
        ex, now = self._executor(recon_age=901.0)
        ex._unhealed_accept_events["c1"] = cast(Any, {"event_type": "order_accepted"})
        monkeypatch.setattr(base_module, "time", SimpleNamespace(monotonic=lambda: now))
        status, _l, reasons = ex._compute_heartbeat_status()
        assert status is base_module.HealthStatusEnum.ERROR
        assert all("unhealed" not in r for r in reasons)

    @pytest.mark.asyncio
    async def test_tick_publishes_honest_frame_with_forensics(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One heartbeat tick carries derived status, lag and meta."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.settings = SimpleNamespace(
            zmq_heartbeat_interval_ms=1,
            zmq_broker_xsub="xsub",
            zmq_broker_xpub="xpub",
        )
        ex._task_last_pass["reconciliation"] = 0.0
        ex._task_restarts["order_handler"] = 3
        ex._venue_recon_failure_count = 3
        ex._last_venue_recon_error = "venue down"
        captured: list[Any] = []

        async def capture(topic: str, message: Any) -> None:
            captured.append(message)
            ex.running = False

        ex._publish_heartbeat = AsyncMock(side_effect=capture)
        monkeypatch.setattr(
            base_module,
            "time",
            SimpleNamespace(monotonic=lambda: 1000.0),
        )

        async def one_sleep(_d: float) -> None:
            return None

        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=one_sleep, timeout=asyncio.timeout)
        )
        await ex._heartbeat_loop()
        frame = captured[0]
        assert frame.status is base_module.HealthStatusEnum.ERROR
        assert frame.lag_ms == 1_000_000
        assert frame.meta["task_restarts"] == {"order_handler": 3}
        assert frame.meta["status_reasons"]
        assert frame.meta["running"] is True
        assert frame.meta["venue_recon_failure_count"] == 3
        assert frame.meta["venue_rest_reachable"] is False
        assert frame.meta["venue_health_halt_recommended"] is True
        assert frame.meta["venue_health_recovered"] is False
        ex._venue_recon_failure_count = 0
        for streak, recovered in ((1, False), (2, True)):
            ex.running = True
            ex._venue_recon_success_streak = streak
            await ex._heartbeat_loop()
            assert captured[-1].meta["venue_health_recovered"] is recovered
        assert frame.meta["last_venue_recon_error"] == "venue down"

    @pytest.mark.asyncio
    async def test_crashing_status_computation_degrades_not_kills(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A raising computation publishes WARNING and the loop survives."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.settings = SimpleNamespace(
            zmq_heartbeat_interval_ms=1,
            zmq_broker_xsub="xsub",
            zmq_broker_xpub="xpub",
        )
        ex._compute_heartbeat_status = MagicMock(side_effect=RuntimeError("boom"))
        captured: list[Any] = []

        async def capture(topic: str, message: Any) -> None:
            captured.append(message)
            if len(captured) >= 2:
                ex.running = False

        ex._publish_heartbeat = AsyncMock(side_effect=capture)

        async def fast_sleep(_d: float) -> None:
            return None

        monkeypatch.setattr(
            base_module, "asyncio", SimpleNamespace(sleep=fast_sleep, timeout=asyncio.timeout)
        )
        await ex._heartbeat_loop()
        assert len(captured) == 2
        assert all(f.status is base_module.HealthStatusEnum.WARNING for f in captured)
        assert all(
            any("status_computation_failed" in r for r in f.meta["status_reasons"])
            for f in captured
        )

    @pytest.mark.asyncio
    async def test_supervisor_death_populates_health_seams(self) -> None:
        """Loop deaths stamp last-death, streak and per-streak counts."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._sleep_with_jitter = AsyncMock()
        attempt = AsyncMock(
            side_effect=[RuntimeError("d1"), RuntimeError("d2"), asyncio.CancelledError()]
        )
        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_loop("order_handler", attempt)
        assert "order_handler" in ex._task_last_death
        assert "order_handler" in ex._task_streak_started
        assert ex._task_deaths_in_streak["order_handler"] == 2

    @pytest.mark.asyncio
    async def test_stream_supervisor_death_populates_health_seams(self) -> None:
        """Fill-stream deaths stamp the execution_stream label."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.exchange_client = MagicMock()
        ex.exchange_client.supports_websocket_executions = True
        ex._sleep_with_jitter = AsyncMock()
        ex._post_reconnect_reconcile = AsyncMock()
        ex._execution_handler = AsyncMock(
            side_effect=[ConnectionError("ws"), asyncio.CancelledError()]
        )
        with pytest.raises(asyncio.CancelledError):
            await ex._supervise_execution_stream()
        assert ex._task_deaths_in_streak["execution_stream"] == 1
        assert "execution_stream" in ex._task_streak_started


class TestCoreToWireOrderRequest:
    """Core->wire translation at the venue boundary (#156)."""

    def _order(self, **overrides: Any) -> OrderRequestData:
        base: dict[str, Any] = {
            "strategy_id": "test_strategy",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.1,
            "client_order_id": "cid-stop-1",
        }
        base.update(overrides)
        return OrderRequestData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            **base,
        )

    def test_market_and_limit_map_identically(self) -> None:
        """The coinciding vocabulary values translate one-to-one.

        Given: CORE market and limit requests,
        When: translated to the wire contract,
        Then: the wire enum matches and no trigger is set.
        """
        market = base_module._exchange_order_request_from_core(self._order(), "wallet-1")
        assert market.type is ExchangeOrderTypeEnum.MARKET
        assert market.stop_price is None
        assert market.wallet_public_id == "wallet-1"
        limit = base_module._exchange_order_request_from_core(
            self._order(order_type="limit", price=50000.0), "wallet-1"
        )
        assert limit.type is ExchangeOrderTypeEnum.LIMIT
        assert limit.price == 50000.0

    def test_execution_modifiers_reach_the_wire_contract(self) -> None:
        """All three modifiers must survive the core-to-wire translation.

        Given: a CORE request carrying leverage, reduce_only and post_only,
        When: translated to the venue wire contract,
        Then: all three appear on the wire request.

        ``post_only`` is the one that was silently dropped here. Every venue
        client was already able to send it — Kraken spot as ``postOnly`` over
        ccxt and ``oflags=post`` natively, Kraken futures by converting the
        order type ``lmt`` to ``post`` — but this translation never copied it,
        so a caller asking for maker-only placement got an order that could
        take liquidity and pay the taker fee it was trying to avoid. The
        omission was invisible because the flag still reached the execution
        plan's JSON params, which nothing downstream reads.
        """
        wire = base_module._exchange_order_request_from_core(
            self._order(
                order_type="limit", price=50000.0, leverage=3, reduce_only=True, post_only=True
            ),
            "wallet-1",
        )
        assert wire.leverage == 3
        assert wire.reduce_only is True
        assert wire.post_only is True

    def test_modifiers_default_to_inert_on_the_wire(self) -> None:
        """A request that asks for nothing must not assert anything.

        Given: a CORE request with no modifiers set,
        When: translated to the wire contract,
        Then: leverage is absent and both booleans are false, so the venue
            receives a plain order rather than an implicit constraint.
        """
        wire = base_module._exchange_order_request_from_core(self._order(), "wallet-1")
        assert wire.leverage is None
        assert wire.reduce_only is False
        assert wire.post_only is False

    def test_stop_types_map_to_wire_and_thread_trigger(self) -> None:
        """Stop types translate to wire values WITH the trigger (#156).

        Given: CORE stop and stop_limit requests carrying stop_price,
        When: translated,
        Then: the wire enum is stop-loss / stop-loss-limit and
            stop_price reaches the venue contract.
        """
        stop = base_module._exchange_order_request_from_core(
            self._order(order_type="stop", stop_price=48000.0), "wallet-1"
        )
        assert stop.type is ExchangeOrderTypeEnum.STOP_LOSS
        assert stop.stop_price == 48000.0
        assert stop.price is None
        stop_limit = base_module._exchange_order_request_from_core(
            self._order(order_type="stop_limit", price=47900.0, stop_price=48000.0),
            "wallet-1",
        )
        assert stop_limit.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT
        assert stop_limit.stop_price == 48000.0
        assert stop_limit.price == 47900.0

    def test_unknown_core_type_raises_vocabulary_error(self) -> None:
        """A wire value smuggled into the durable plane is rejected.

        Given: a corrupted request whose order_type bypassed schema
            validation (model_copy skips pydantic),
        When: translated,
        Then: a descriptive vocabulary ValueError is raised pre-send.
        """
        corrupt = self._order().model_copy(update={"order_type": "stop-loss"})
        with pytest.raises(ValueError, match="no exchange wire mapping"):
            base_module._exchange_order_request_from_core(corrupt, "wallet-1")

    def test_stop_without_trigger_raises_pre_send(self) -> None:
        """A stop-typed request without stop_price never reaches a venue.

        Given: a stop request whose trigger is missing (redispatched
            legacy frame),
        When: translated,
        Then: a descriptive ValueError is raised pre-send.
        """
        stop_order_without_trigger = self._order(order_type="stop")

        with pytest.raises(ValueError, match="without stop_price"):
            base_module._exchange_order_request_from_core(stop_order_without_trigger, "wallet-1")

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_execute_live_order_sends_wire_request(
        self, mock_get_settings: MagicMock
    ) -> None:
        """The submit path hands the venue client the translated request.

        Given: a stop_limit order with a trigger,
        When: _execute_live_order runs,
        Then: create_order receives wire type stop-loss-limit with both
            the trigger and the limit leg.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        mock_exchange_client = AsyncMock()
        result = MagicMock()
        result.id = "OID-1"
        result.db_order_id = None
        result.db_order_public_id = None
        mock_exchange_client.create_order = AsyncMock(return_value=result)
        service_any.exchange_client = mock_exchange_client
        _given_durable_intent(
            service_any,
            _durable_command(
                "cid-stop-1",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "stop_limit",
                    "quantity": 0.1,
                    "price": 47900.0,
                    "stop_price": 48000.0,
                },
            ),
        )
        order = self._order(
            order_type="stop_limit",
            price=47900.0,
            stop_price=48000.0,
            wallet_public_id=_INTENT_WALLET,
        )
        returned = await service_any._execute_live_order(order)
        assert returned == "OID-1"
        sent = mock_exchange_client.create_order.call_args[0][0]
        assert sent.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT
        assert sent.stop_price == 48000.0
        assert sent.price == 47900.0
        assert sent.client_order_id == "cid-stop-1"
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_order_stop_without_trigger_definitively_rejects(
        self, mock_get_settings: MagicMock
    ) -> None:
        """The defensive gate routes to the definitive-reject branch.

        Given: a stop order without stop_price reaching _process_order,
        When: processed,
        Then: REJECTED is published with a durable order_rejected event
            and the venue client is never called.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7601"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.paper_initial_cash_usd = 10000.0
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        mock_get_settings.return_value = mock_settings
        service = KrakenOrderExecutor()
        service_any = cast(Any, service)
        service_any.running = True
        _enable_live_trading(service_any)
        service_any._is_duplicate_submit = AsyncMock(return_value=False)
        service_any._reject_if_stale = AsyncMock(return_value=False)
        mock_exchange_client = AsyncMock()
        service_any.exchange_client = mock_exchange_client
        statuses: list[str] = []

        async def track_status(order: Any, status: str, *, reason: str | None = None) -> bool:
            statuses.append(status)
            return True

        recorded: list[dict[str, Any]] = []

        async def track_event(params: dict[str, Any]) -> None:
            recorded.append(params)

        service_any._publish_order_status = track_status
        service_any._record_venue_event = track_event
        _given_durable_intent(
            service_any,
            _durable_command(
                "cid-stop-1",
                material={
                    "strategy_id": "test_strategy",
                    "order_type": "stop",
                    "quantity": 0.1,
                    "price": None,
                },
            ),
        )
        order = self._order(order_type="stop", wallet_public_id=_INTENT_WALLET)
        await service_any._process_order(order)
        mock_exchange_client.create_order.assert_not_called()
        assert "rejected" in statuses
        assert recorded
        assert recorded[0]["event_type"] == "order_rejected"
        assert "without stop_price" in recorded[0]["error"]
        assert order.client_order_id not in service_any.pending_orders
        cast(
            MagicMock, service_any.repository
        ).require_consistent_trade_command_material.assert_awaited()


@pytest.mark.asyncio
class TestAdoptedAcceptedMarker:
    """Adoption-shaped ACCEPTED publishes carry the re-arm reason (#155)."""

    def _executor_for_adopt(self) -> tuple[Any, Any, Any]:
        """Executor + order + pending wired for a direct _adopt_found_order call."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._record_venue_event = AsyncMock()
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._try_process_orphaned = MagicMock()
        ex._flush_orphaned_inline = AsyncMock()
        ex._reconcile_disappeared_order = AsyncMock()
        order = make_order()
        pending = base_module.PendingOrderState(request=order)
        ex.pending_orders[order.client_order_id] = pending
        return ex, order, pending

    async def test_live_adoption_publishes_adopted_reason(self) -> None:
        """A live snapshot adoption marks the ACCEPTED for engine re-arm.

        Given: a venue snapshot in a LIVE status,
        When: _adopt_found_order runs,
        Then: the ACCEPTED publish carries reason="adopted".
        """
        ex, order, _pending = self._executor_for_adopt()
        snapshot = SimpleNamespace(
            id="ex-adopt-1", status=ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
        )
        await ex._adopt_found_order(order, ex.pending_orders[order.client_order_id], snapshot)
        kwargs = ex._publish_order_status.await_args.kwargs
        assert kwargs.get("reason") == "adopted"

    async def test_terminal_adoption_publishes_plain_accepted(self) -> None:
        """A terminal snapshot adoption must NOT carry the re-arm marker.

        Given: a venue snapshot already CANCELED,
        When: _adopt_found_order runs,
        Then: the ACCEPTED publish is reason-less — marking it would
            re-arm an engine for a dead order with no clearing publish
            behind it.
        """
        ex, order, _pending = self._executor_for_adopt()
        snapshot = SimpleNamespace(
            id="ex-adopt-2", status=ExchangeOrderStatusEnum.CANCELED, symbol="BTC-USD"
        )
        await ex._adopt_found_order(order, ex.pending_orders[order.client_order_id], snapshot)
        kwargs = ex._publish_order_status.await_args.kwargs
        assert kwargs.get("reason") is None

    async def test_ordinary_submit_finalize_stays_reasonless(self) -> None:
        """The normal submit acceptance keeps the historical shape.

        Given: an ordinary (non-adoption) accepted submit,
        When: _finalize_accepted_submit runs without the adopted flag,
        Then: the publish carries reason=None and no retry flag parks.
        """
        ex, order, pending = self._executor_for_adopt()
        await ex._finalize_accepted_submit(order, "ex-norm-1")
        kwargs = ex._publish_order_status.await_args.kwargs
        assert kwargs.get("reason") is None
        assert pending.adopted_accept_publish_pending is False

    async def test_failed_adopted_publish_parks_retry_flag(self) -> None:
        """A failed adopted ACCEPTED publish parks for the recon loop.

        Given: a live adoption whose publish returns False,
        When: _adopt_found_order runs,
        Then: adopted_accept_publish_pending is set on the entry.
        """
        ex, order, pending = self._executor_for_adopt()
        ex._publish_order_status = AsyncMock(return_value=False)
        snapshot = SimpleNamespace(
            id="ex-adopt-3", status=ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
        )
        await ex._adopt_found_order(order, pending, snapshot)
        assert pending.adopted_accept_publish_pending is True

    async def test_failed_adopted_publish_after_pending_pop_is_safe(self) -> None:
        """A missing pending entry cannot park a retry flag.

        Given: an adopted finalize whose publish fails after the pending
            entry has already been popped by fill handling,
        When: _finalize_accepted_submit runs,
        Then: the executor records acceptance and exits without raising.
        """
        ex, order, _pending = self._executor_for_adopt()
        ex._publish_order_status = AsyncMock(return_value=False)
        ex.pending_orders.pop(order.client_order_id)
        await ex._finalize_accepted_submit(order, "ex-adopt-popped", adopted=True)
        ex._publish_order_status.assert_awaited_once()
        assert order.client_order_id not in ex.pending_orders

    async def test_retry_clears_flag_on_success_and_stops(self) -> None:
        """The recon retry lands the publish ONCE and stops.

        Given: an entry parked with adopted_accept_publish_pending,
        When: the retry sweep runs twice with a healthy publisher,
        Then: the first pass publishes with reason="adopted" and clears
            the flag; the second pass publishes NOTHING (no periodic
            refresh that would starve the engine's timeout valve).
        """
        ex, order, pending = self._executor_for_adopt()
        pending.adopted_accept_publish_pending = True
        pending.exchange_order_id = "ex-adopt-4"
        await ex._retry_adopted_accept_publish(order.client_order_id)
        kwargs = ex._publish_order_status.await_args.kwargs
        assert kwargs.get("reason") == "adopted"
        assert pending.adopted_accept_publish_pending is False
        ex._publish_order_status.reset_mock()
        await ex._retry_adopted_accept_publish(order.client_order_id)
        ex._publish_order_status.assert_not_awaited()

    async def test_retry_keeps_flag_on_repeat_failure(self) -> None:
        """A still-failing publish keeps the entry parked.

        Given: a parked entry and a publisher that keeps failing,
        When: the retry sweep runs,
        Then: the flag survives for the next cycle.
        """
        ex, order, pending = self._executor_for_adopt()
        ex._publish_order_status = AsyncMock(return_value=False)
        pending.adopted_accept_publish_pending = True
        await ex._retry_adopted_accept_publish(order.client_order_id)
        assert pending.adopted_accept_publish_pending is True

    async def test_retry_for_missing_entry_is_noop(self) -> None:
        """A popped entry makes the retry a safe no-op.

        Given: a cid with no pending entry,
        When: the retry runs,
        Then: nothing publishes and nothing raises.
        """
        ex, _order, _pending = self._executor_for_adopt()
        await ex._retry_adopted_accept_publish("gone-cid")
        ex._publish_order_status.assert_not_awaited()


@pytest.mark.asyncio
class TestRecoveryAdoptedRepublish:
    """Startup recovery republishes the re-arm signal for open orders (#155)."""

    def _recovery_executor(
        self,
        snap_status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
        *,
        unverifiable: bool = False,
        send_fails: bool = False,
    ) -> Any:
        """Executor wired for a one-order recovery with no fill history."""
        ex: Any = MergedDummyExecutor()
        ex.running = True
        mock_client = AsyncMock()
        mock_client.get_order_fill_summary = AsyncMock(return_value=None)
        mock_client.supports_fill_summary = False
        snap = SimpleNamespace(
            id="ex-1",
            amount=1.0,
            filled=0.0,
            remaining=1.0,
            price=100.0,
            status=snap_status,
        )
        if unverifiable:
            mock_client.get_orders = AsyncMock(return_value=[])
            mock_client.get_order = AsyncMock(side_effect=RuntimeError("venue down"))
        elif snap_status == ExchangeOrderStatusEnum.OPEN:
            mock_client.get_orders = AsyncMock(return_value=[snap])
        else:
            mock_client.get_orders = AsyncMock(return_value=[])
            mock_client.get_order = AsyncMock(return_value=snap)
        ex.exchange_client = mock_client
        repo = AsyncMock(spec=SQLAlchemyRepository)
        repo.get_active_orders_for_recovery = AsyncMock(return_value=[_make_db_order()])
        repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
        repo.get_executions_for_order = AsyncMock(return_value=[])
        ex.repository = repo
        ex._record_venue_event = AsyncMock()
        send = AsyncMock(side_effect=RuntimeError("publisher down")) if send_fails else AsyncMock()
        ex.msg_publisher = SimpleNamespace(send=send)
        return ex

    async def test_open_recovered_order_republishes_adopted_accepted(self) -> None:
        """The crash-recovery path: recovery itself is the republisher.

        Given: a DB-active order venue-verified OPEN at startup (the
            real _recover_pending_orders sequence — recovery re-inserts
            the pending entry BEFORE the ghost sweep, which then skips
            it, so no other path would ever republish),
        When: recovery runs,
        Then: exactly one adoption-shaped ACCEPTED publishes
            (OrderData, reason="adopted") and no retry flag parks.
        """
        ex = self._recovery_executor()
        await ex._recover_pending_orders("kraken")
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        accepted = [p for p in sent if isinstance(p, OrderData)]
        assert len(accepted) == 1
        assert accepted[0].reason == "adopted"
        assert accepted[0].status == "accepted"
        assert ex.pending_orders["c1"].adopted_accept_publish_pending is False

    async def test_unverifiable_recovered_order_stays_silent(self) -> None:
        """No re-arm signal for an order the venue could not confirm.

        Given: a DB-active order whose venue verification failed,
        When: recovery runs,
        Then: NO adopted ACCEPTED publishes — re-arming a possibly-dead
            order's guard would block honest emission.
        """
        ex = self._recovery_executor(unverifiable=True)
        await ex._recover_pending_orders("kraken")
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert [p for p in sent if isinstance(p, OrderData)] == []

    async def test_verified_recovery_classification_requires_snapshot(self) -> None:
        """Verified recovery states must carry the venue snapshot.

        Given: A recovery classification that claims venue verification,
        When: The venue snapshot is missing,
        Then: Recovery raises a RuntimeError instead of relying on assert.
        """
        ex = self._recovery_executor()
        with pytest.raises(RuntimeError, match="venue snapshot"):
            await ex._finish_recovered_order("c1", "ex-1", None, "open", "kraken")

    async def test_terminal_recovered_order_stays_silent(self) -> None:
        """No re-arm signal for an order that went terminal in downtime.

        Given: a DB-active order the venue reports CANCELED,
        When: recovery runs,
        Then: NO adopted ACCEPTED publishes.
        """
        ex = self._recovery_executor(snap_status=ExchangeOrderStatusEnum.CANCELED)
        await ex._recover_pending_orders("kraken")
        sent = [c.args[1] for c in ex.msg_publisher.send.await_args_list]
        assert [p for p in sent if isinstance(p, OrderData)] == []

    async def test_failed_recovery_republish_parks_retry_flag(self) -> None:
        """A failed recovery republish parks for the recon loop.

        Given: an OPEN recovered order with a dead publisher,
        When: recovery runs,
        Then: the entry parks adopted_accept_publish_pending so the
            recon cycle keeps retrying the re-arm signal.
        """
        ex = self._recovery_executor(send_fails=True)
        await ex._recover_pending_orders("kraken")
        assert ex.pending_orders["c1"].adopted_accept_publish_pending is True


@pytest.mark.asyncio
async def test_retry_sweep_routes_parked_adopted_publishes() -> None:
    """The recon retry sweep picks up parked adopted publishes (#155).

    Given: one entry parked with adopted_accept_publish_pending among
        ordinary entries,
    When: _retry_pending_reconciliation_work runs,
    Then: exactly the parked entry's publish retries (reason="adopted")
        and the flag clears.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex._publish_order_status = AsyncMock(return_value=True)
    parked = make_order(client_order_id="parked-1")
    ordinary = make_order(client_order_id="ordinary-1")
    parked_entry = base_module.PendingOrderState(request=parked, exchange_order_id="ex-p1")
    parked_entry.adopted_accept_publish_pending = True
    ex.pending_orders["parked-1"] = parked_entry
    ex.pending_orders["ordinary-1"] = base_module.PendingOrderState(request=ordinary)
    await ex._retry_pending_reconciliation_work()
    ex._publish_order_status.assert_awaited_once()
    assert ex._publish_order_status.await_args.kwargs.get("reason") == "adopted"
    assert parked_entry.adopted_accept_publish_pending is False


class TestStreamTerminalPublication:
    """Stream-sourced terminal events reach the bus (PnL Phase 1)."""

    @staticmethod
    def _cancel_execution(exec_type: str, order_id: str) -> ExecutionUpdate:
        """Build a stream terminal ExecutionUpdate frame.

        Args:
            exec_type: Venue terminal vocabulary (canceled/expired).
            order_id: Exchange-assigned order id for the frame.

        Returns:
            The terminal execution frame.
        """
        status = (
            ExchangeOrderStatusEnum.CANCELED
            if exec_type == "canceled"
            else ExchangeOrderStatusEnum.EXPIRED
        )
        return ExecutionUpdate(
            order_id=order_id,
            exec_type=exec_type,
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=status,
            timestamp=datetime.now(UTC),
        )

    @pytest.mark.asyncio
    async def test_stream_cancel_publishes_cancelled_event(self) -> None:
        """A venue-stream cancel publishes an OrderEventData terminal.

        Given: a tracked pending order and a wired bus publisher,
        When: a ``canceled`` execution frame is handled,
        Then: an ``OrderEventData`` with the ``cancelled`` suffix and
            the pending request's wallet attribution is published, and
            the correlation maps are dropped.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(client_order_id="stream-cxl-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=11, order_public_id="pub-11"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-stream-1"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        result = await ex._handle_cancellation(
            self._cancel_execution("canceled", "ex-stream-1"),
            "ex-stream-1",
            order.client_order_id,
            "kraken",
        )
        assert result is True
        ex.msg_publisher.send.assert_awaited_once()
        topic, payload = ex.msg_publisher.send.call_args.args
        assert topic.endswith(".cancelled")
        assert payload.event == "cancelled"
        assert payload.client_order_id == order.client_order_id
        assert payload.wallet_public_id == order.wallet_public_id
        assert order.client_order_id not in ex.pending_orders
        assert "ex-stream-1" not in ex.client_by_exchange

    @pytest.mark.asyncio
    async def test_stream_expiry_publishes_expired_event(self) -> None:
        """A venue-stream expiry publishes the ``expired`` suffix.

        Given: a tracked pending order and a wired bus publisher,
        When: an ``expired`` execution frame is handled,
        Then: the published event carries the ``expired`` suffix (the
            cancel-command publisher cannot express it).
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        order = make_order(client_order_id="stream-exp-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=12, order_public_id="pub-12"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-stream-2"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        await ex._handle_cancellation(
            self._cancel_execution("expired", "ex-stream-2"),
            "ex-stream-2",
            order.client_order_id,
            "kraken",
        )
        _, payload = ex.msg_publisher.send.call_args.args
        assert payload.event == "expired"

    @pytest.mark.asyncio
    async def test_publish_failure_still_cleans_correlation(self) -> None:
        """A failed terminal publish degrades to the lazy-valve status quo.

        Given: a bus publisher whose ``send`` raises,
        When: a stream cancel is handled,
        Then: the handler still returns True and drops correlation —
            liveness falls back to the 60s in-flight valve, never a
            leaked pending entry.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        ex.msg_publisher.send = AsyncMock(side_effect=RuntimeError("broker down"))
        order = make_order(client_order_id="stream-fail-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=13, order_public_id="pub-13"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-stream-3"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        result = await ex._handle_cancellation(
            self._cancel_execution("canceled", "ex-stream-3"),
            "ex-stream-3",
            order.client_order_id,
            "kraken",
        )
        assert result is True
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_missing_publisher_warns_and_cleans(self) -> None:
        """An unwired publisher never blocks terminal cleanup.

        Given: no bus publisher on the executor,
        When: a stream cancel is handled,
        Then: the handler warns, returns True, and drops correlation.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = None
        order = make_order(client_order_id="stream-nopub-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=14, order_public_id="pub-14"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-stream-4"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        result = await ex._handle_cancellation(
            self._cancel_execution("canceled", "ex-stream-4"),
            "ex-stream-4",
            order.client_order_id,
            "kraken",
        )
        assert result is True
        assert order.client_order_id not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_untracked_terminal_publishes_with_empty_attribution(self) -> None:
        """A terminal for an untracked cid still publishes (recon path).

        Given: NO pending entry for the cid (a reconciliation-synthetic
            terminal after a restart can arrive uncorrelated),
        When: the stream cancel is handled,
        Then: the event publishes with empty wallet attribution so the
            engine intent-clear still fires on the cid.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex.msg_publisher = AsyncMock()
        ex.exchange_client = AsyncMock()
        result = await ex._handle_cancellation(
            self._cancel_execution("canceled", "ex-stream-5"),
            "ex-stream-5",
            "untracked-cid-1",
            "kraken",
        )
        assert result is True
        _, payload = ex.msg_publisher.send.call_args.args
        assert payload.client_order_id == "untracked-cid-1"
        assert payload.wallet_public_id == ""


def _durable_fill_row(
    fill_size: float, *, exec_id: str | None, trade_id: str | None
) -> dict[str, Any]:
    """Build a minimal fill_observed row for dedup-driven tests.

    Args:
        fill_size: Additive delta recorded on the row.
        exec_id: Venue execution identity (dedup key).
        trade_id: Venue trade identity (alternate dedup key).

    Returns:
        Row dict shaped like VenueEventRow for the canonical dedup.
    """
    return {
        "event_type": "fill_observed",
        "client_order_id": "cum-2",
        "fill_size": fill_size,
        "fill_price": 100.0,
        "exec_id": exec_id,
        "trade_id": trade_id,
    }


class TestResolvePersistedCumulative:
    """Venue-true cumulative resolution for the order-row fill write."""

    @staticmethod
    def _frame(cum_qty: float | None) -> ExecutionUpdate:
        """Build a fill frame with or without a venue cumulative.

        Args:
            cum_qty: Venue cumulative (None models delta-only venues).

        Returns:
            The execution frame.
        """
        return ExecutionUpdate(
            order_id="ex-cum",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime.now(UTC),
            cum_qty=cum_qty,
            last_qty=0.5,
            last_price=100.0,
        )

    @staticmethod
    def _fill(size: float) -> Any:
        """Build a minimal fill payload carrying a cumulative size.

        Args:
            size: Published-anchored cumulative.

        Returns:
            A stand-in object exposing ``size``.
        """
        return SimpleNamespace(size=size)

    @pytest.mark.asyncio
    async def test_cum_carrying_frame_uses_venue_cumulative(self) -> None:
        """A venue cumulative persists verbatim without a DB read.

        Given: a frame carrying ``cum_qty``,
        When: the persisted cumulative resolves,
        Then: ``fill.size`` returns and the durable sum is never read.
        """
        ex: Any = MergedDummyExecutor()
        ex.repository = AsyncMock()
        pending = base_module.PendingOrderState(request=make_order(client_order_id="cum-1"))
        resolved = await ex._resolve_persisted_cumulative(
            self._frame(cum_qty=0.5), self._fill(0.5), "cum-1", pending
        )
        assert resolved == 0.5
        ex.repository.get_fill_venue_events_for_order_identity.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_delta_only_frame_uses_higher_additive_truth(self) -> None:
        """Delta-only frames recover the durable additive cumulative.

        Given: a delta-only frame whose published-anchored ``fill.size``
            reads 0.5 while the durable plane holds two DISTINCT 0.5
            fills plus a redelivered duplicate (same exec id) and a
            trade-id-only redelivery — canonical dedup keeps exactly
            two rows,
        When: the persisted cumulative resolves,
        Then: the durable additive truth (1.0) wins and duplicates
            never double-count.
        """
        ex: Any = MergedDummyExecutor()
        ex.repository = AsyncMock()
        rows = [
            _durable_fill_row(0.5, exec_id="ex-a", trade_id="t-1"),
            _durable_fill_row(0.5, exec_id="ex-a", trade_id="t-1"),
            _durable_fill_row(0.5, exec_id=None, trade_id="t-1"),
            _durable_fill_row(0.5, exec_id="ex-b", trade_id="t-2"),
        ]
        ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(return_value=rows)
        pending = base_module.PendingOrderState(request=make_order(client_order_id="cum-2"))
        resolved = await ex._resolve_persisted_cumulative(
            self._frame(cum_qty=None), self._fill(0.5), "cum-2", pending
        )
        assert resolved == 1.0

    @pytest.mark.asyncio
    async def test_delta_only_frame_falls_back_on_repo_error(self) -> None:
        """A durable-plane read failure degrades to the fabricated value.

        Given: a delta-only frame and a repository raising on the
            additive-sum read,
        When: the persisted cumulative resolves,
        Then: the published-anchored ``fill.size`` returns (never an
            exception on the fill path).
        """
        ex: Any = MergedDummyExecutor()
        ex.repository = AsyncMock()
        ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
            side_effect=RuntimeError("db down")
        )
        pending = base_module.PendingOrderState(request=make_order(client_order_id="cum-3"))
        resolved = await ex._resolve_persisted_cumulative(
            self._frame(cum_qty=None), self._fill(0.5), "cum-3", pending
        )
        assert resolved == 0.5

    @pytest.mark.asyncio
    async def test_delta_only_frame_without_repository_uses_fill_size(self) -> None:
        """A repo-less executor persists the fabricated cumulative.

        Given: a delta-only frame and no repository wired,
        When: the persisted cumulative resolves,
        Then: ``fill.size`` returns.
        """
        ex: Any = MergedDummyExecutor()
        ex.repository = None
        pending = base_module.PendingOrderState(request=make_order(client_order_id="cum-4"))
        resolved = await ex._resolve_persisted_cumulative(
            self._frame(cum_qty=None), self._fill(0.5), "cum-4", pending
        )
        assert resolved == 0.5


class TestStreamTerminalOrdering:
    """Durable write → bus publish → correlation pop invariant."""

    @pytest.mark.asyncio
    async def test_durable_write_precedes_publish_precedes_pop(self) -> None:
        """The three terminal steps run in replay-safe order.

        Given: a tracked stream cancel with instrumented durable-write
            and publish hooks,
        When: ``_handle_cancellation`` runs,
        Then: the durable ``order_terminal`` write lands BEFORE the bus
            publish, and the correlation maps still hold the order at
            publish time (pop happens last).
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        order = make_order(client_order_id="order-cxl-1")
        pending = base_module.PendingOrderState(
            request=order, db_order_id=21, order_public_id="pub-21"
        )
        ex.pending_orders[order.client_order_id] = pending
        ex.client_by_exchange["ex-order-1"] = order.client_order_id
        ex.exchange_client = AsyncMock()
        call_log: list[str] = []

        async def _record(_payload: Any) -> bool:
            call_log.append("durable")
            return True

        async def _send(_topic: str, _payload: Any) -> None:
            call_log.append("publish")
            assert order.client_order_id in ex.pending_orders

        ex._record_order_terminal_once = AsyncMock(side_effect=_record)
        ex.msg_publisher = AsyncMock()
        ex.msg_publisher.send = AsyncMock(side_effect=_send)
        execution = ExecutionUpdate(
            order_id="ex-order-1",
            exec_type="canceled",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            timestamp=datetime.now(UTC),
        )
        result = await ex._handle_cancellation(
            execution, "ex-order-1", order.client_order_id, "kraken"
        )
        assert result is True
        assert call_log == ["durable", "publish"]
        assert order.client_order_id not in ex.pending_orders


class TestReplayOriginGuard:
    """Pre-venue rejection of replay-origin commands (PnL Phase 1 S4)."""

    @pytest.mark.asyncio
    async def test_replay_origin_rejected_before_venue(self) -> None:
        """A replay-origin submit rejects with a durable trail.

        Given: an order request stamped ``origin='replay'`` with a
            replay window,
        When: the guard runs,
        Then: it consumes the frame, publishes REJECTED with the
            ``replay_origin`` reason, and records the durable
            ``order_rejected`` event carrying the window.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        order = make_order(client_order_id="replay-1")
        replayed = order.model_copy(
            update={
                "origin": "replay",
                "replay_window_start": datetime(2026, 7, 1, tzinfo=UTC),
                "replay_window_end": datetime(2026, 7, 2, tzinfo=UTC),
            }
        )
        consumed = await ex._reject_if_replay_origin(replayed)
        assert consumed is True
        ex._publish_order_status.assert_awaited_once()
        assert ex._publish_order_status.call_args.kwargs["reason"] == "replay_origin"
        recorded = ex._record_venue_event.call_args.args[0]
        assert recorded["event_type"] == "order_rejected"
        assert "replay-origin" in recorded["error"]
        assert "2026-07-01" in recorded["error"]

    @pytest.mark.asyncio
    async def test_live_origin_passes(self) -> None:
        """A live-origin submit passes the guard untouched.

        Given: a default (live) order request,
        When: the guard runs,
        Then: it returns False and neither publishes nor records.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._publish_order_status = AsyncMock()
        ex._record_venue_event = AsyncMock()
        consumed = await ex._reject_if_replay_origin(make_order(client_order_id="live-1"))
        assert consumed is False
        ex._publish_order_status.assert_not_awaited()
        ex._record_venue_event.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_replay_publish_failure_consumes_without_record(self) -> None:
        """A failed REJECTED publish never writes the terminal row first.

        Given: a replay-origin submit whose REJECTED publish fails,
        When: the guard runs,
        Then: the frame is still consumed but NO durable
            ``order_rejected`` is recorded — a terminal row before a
            confirmed publish would exempt the command from the
            dispatched-verification sweep while the engine guard is
            held.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._publish_order_status = AsyncMock(return_value=False)
        ex._record_venue_event = AsyncMock()
        order = make_order(client_order_id="replay-2")
        replayed = order.model_copy(update={"origin": "replay"})
        consumed = await ex._reject_if_replay_origin(replayed)
        assert consumed is True
        ex._record_venue_event.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_process_order_runs_replay_guard_after_duplicate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The guard sits between the duplicate and stale gates.

        Given: a replay-origin submit whose duplicate gate passes,
        When: ``_process_order`` runs,
        Then: the replay guard consumes it BEFORE the stale gate or
            any venue call, and no pending entry is registered.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        ex._is_duplicate_submit = AsyncMock(return_value=False)
        ex._reject_if_stale = AsyncMock(return_value=False)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._execute_live_order = AsyncMock()
        _given_durable_intent(ex, _durable_command("replay-3", material={"origin": "replay"}))
        order = make_order(
            client_order_id="replay-3",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        replayed = order.model_copy(update={"origin": "replay"})
        await ex._process_order(replayed)
        ex._reject_if_stale.assert_not_awaited()
        ex._execute_live_order.assert_not_awaited()
        assert "replay-3" not in ex.pending_orders
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


class TestVenueDuplicateIdRejectionDisposition:
    """Disposition of an UNCLASSIFIED venue error on a real Kraken submit.

    HISTORY (#93 characterized, #100 changed it). This class was born as
    a characterization and said so: NOT AN ENDORSEMENT, pinning present
    behaviour so a follow-up task provably changed it. The superseded
    test was ``test_venue_exchange_error_currently_publishes_rejected``
    and it asserted, for a submit failing with a bare
    ``ccxt.ExchangeError``, that ``statuses == ["submitted", "rejected"]``
    and that a durable ``order_rejected`` row carrying the venue text was
    written. Both assertions are now INVERTED below, deliberately and
    visibly: for that input the executor must publish no REJECTED and
    write no ``order_rejected`` row until venue truth says it may.

    Why the old disposition was wrong. A Kraken refusal of a duplicate
    ``cl_ord_id`` is the STRONGEST possible evidence the order EXISTS,
    yet it arrives as a plain ``ExchangeError`` rather than a
    ``NetworkError``, so the unfixed submit path let it fall into the
    generic reject handler. That publish releases the engine's in-flight
    intent so it may re-emit a replacement while the original is live,
    and the durable row is a member of ``_ORDER_RESOLVING_EVENT_TYPES``,
    permanently exempting the command from the unresolved-dispatched
    sweep — destroying the backstop for a resting order. Recon's
    ``_resurrect_falsely_rejected`` only rescues such an order if it
    eventually FILLS; a resting limit order that never fills would stay
    falsely REJECTED forever.

    The reachability window is real and PRE-EXISTING: the outbox can
    publish the same ``client_order_id`` twice, ``_is_duplicate_submit``
    is only a cheap first barrier and admits a residual window, and
    Kraken's ``cl_ord_id`` dedupe covers only OPEN orders — while manual
    orders support limit and stop, so resting Kraken orders under a
    client id genuinely exist.

    These tests deliberately run the REAL ``KrakenExchangeClient``
    classification underneath the REAL executor disposition, because the
    fix is the seam between them: the client decides only whether the
    failure is proven, and the executor owns verification, adoption and
    publishing. A test that mocked ``_execute_live_order`` (as the
    superseded one did) could not tell the two apart.
    """

    def _bare_venue_error(self) -> ccxt.ExchangeError:
        """Build the exact ExchangeError type ccxt raises when unclassified."""
        return ccxt.ExchangeError('kraken {"error":["EOrder:Order already exists"]}')

    def _executor(self, monkeypatch: pytest.MonkeyPatch, venue_error: BaseException) -> Any:
        """Build a live executor whose real Kraken client fails with venue_error.

        The patched ``asyncio.sleep`` is kept on the executor as
        ``verify_sleeps`` so the tests can read the verification
        SCHEDULE, not merely the lookup count.
        """
        ex: Any = MergedDummyExecutor()
        ex.running = True
        _enable_live_trading(ex)
        ex._publish_order_status = AsyncMock(return_value=True)
        ex._record_venue_event = AsyncMock()
        ex._reconcile_disappeared_order = AsyncMock()
        client = KrakenExchangeClient(api_key="test_key", api_secret="test_secret", sandbox=False)
        ccxt_client = MagicMock()
        ccxt_client.price_to_precision = MagicMock(side_effect=lambda _symbol, price: str(price))
        ccxt_client.amount_to_precision = MagicMock(side_effect=lambda _symbol, amount: str(amount))
        ccxt_client.create_order.side_effect = venue_error
        client._ccxt_client = ccxt_client
        client.find_order_by_client_id = AsyncMock()
        ex.exchange_client = client
        monkeypatch.setattr(base_module, "is_tradeable", lambda _sym, _exch: True)
        sleeps = AsyncMock()
        monkeypatch.setattr(base_module.asyncio, "sleep", sleeps)
        ex.verify_sleeps = sleeps
        return ex

    @staticmethod
    def _recorded_event_types(ex: Any) -> list[str]:
        """List the durable venue-event types the executor wrote."""
        return [c.args[0]["event_type"] for c in ex._record_venue_event.await_args_list]

    @staticmethod
    def _slept_delays(ex: Any) -> list[float]:
        """List the delays the verification round actually waited."""
        return [c.args[0] for c in ex.verify_sleeps.await_args_list]

    @pytest.mark.asyncio
    async def test_bare_venue_error_with_order_resting_adopts_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A resting order behind an unclassified error is adopted, not rejected.

        Given: The Kraken submit failing with a bare ExchangeError while
            the order the collision refers to is OPEN on the venue,
        When: _process_order runs,
        Then: SUBMITTED then ACCEPTED are published — the ACCEPTED
            carrying the ``adopted`` re-arm reason — the venue id is
            correlated, NO rejection of any kind is emitted, and the
            single lookup that settled it waited ZERO seconds.

        This is the assertion that inverts #93: the superseded test
        demanded REJECTED plus a durable order_rejected row for exactly
        this input.

        The zero-delay assertion is not a micro-optimisation pin. This
        verification runs INLINE on ``_order_handler``, the one
        sequential loop that serves submits AND cancels, so any delay
        here is a delay on a queued cancel for an unrelated live order.
        The response-lost schedule's leading 2s buys time for the venue
        to materialize an order whose response was lost — neither half
        of which applies to a synchronous refusal from a healthy venue
        colliding with an order that has been resting since an earlier
        outbox delivery. Restoring a leading delay would tax the common
        case for a rationale that does not cover it.
        """
        ex = self._executor(monkeypatch, self._bare_venue_error())
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-dup-1", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        _given_durable_intent(ex, _durable_command("dup-cl-ord-id"))
        order = make_order(
            client_order_id="dup-cl-ord-id",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "accepted"]
        assert ex._publish_order_status.await_args.kwargs.get("reason") == "adopted"
        assert self._recorded_event_types(ex) == ["order_accepted"]
        assert ex.client_by_exchange["ex-dup-1"] == "dup-cl-ord-id"
        pending = ex.pending_orders["dup-cl-ord-id"]
        assert pending.submit_ambiguous is False
        assert pending.exchange_order_id == "ex-dup-1"
        assert self._slept_delays(ex) == [0.0]
        assert ex.exchange_client.find_order_by_client_id.await_count == 1
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_lost_response_still_waits_before_its_first_lookup(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The delayed schedule survives for the failure shape that needs it.

        Given: The Kraken submit failing with a NetworkError — the send
            may have landed and the response was lost — with the order
            found on the venue,
        When: _process_order runs,
        Then: The first lookup is taken only after the 2s response-lost
            delay, not immediately.

        This is the boundary test for the schedule split. A lost
        response may have created an order microseconds ago, and
        Kraken's open/closed listings lag the write, so an immediate
        ``None`` here could become half of a false rejection. Collapsing
        both callers onto the fast schedule would trade a real safety
        margin for latency that only the venue-answered case can spare.
        """
        ex = self._executor(monkeypatch, ccxt.NetworkError("connection reset after send"))
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            return_value=SimpleNamespace(
                id="ex-lost-1", status=base_module.ExchangeOrderStatusEnum.OPEN, symbol="BTC-USD"
            )
        )
        _given_durable_intent(ex, _durable_command("lost-cl-ord-id"))
        order = make_order(
            client_order_id="lost-cl-ord-id",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        assert self._slept_delays(ex) == [2.0]
        assert ex.pending_orders["lost-cl-ord-id"].exchange_order_id == "ex-lost-1"
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_bare_venue_error_rejects_only_after_two_absences(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Rejection returns only once venue truth proves the order absent.

        Given: The Kraken submit failing with a bare ExchangeError
            carrying a REAL unmapped Kraken refusal, and the venue
            answering authoritative-absent twice in a row,
        When: _process_order runs,
        Then: REJECTED is published and a durable order_rejected row is
            written — sourced from verified absence, which leads the
            reason string — and that row ALSO carries the venue's own
            words, and the pending entry is popped.

        The rejection is not removed by this change, only made earned.

        The venue-text assertion closes a real hole rather than
        decorating the row. When verification resolves INLINE no
        ``order_submit_unknown`` row is ever written, so this
        ``order_rejected`` row is the ONLY durable place the venue's
        reason can land; without it the reason survives only in
        transient logs. That matters most for the case this whole path
        exists to handle safely: an unmapped but perfectly genuine
        refusal. ccxt 4.5.68 classifies none of ``EOrder:Insufficient
        margin``, ``EOrder:Cannot open position`` or ``EOrder:Margin
        allowance exceeded``, so all of them arrive here as bare
        ``ExchangeError`` and all of them are things an operator reading
        a REJECTED at 2 AM needs to see without grepping logs. Pinning
        only the absence clause — as the first revision of this test did
        — cements that gap.
        """
        ex = self._executor(monkeypatch, self._bare_venue_error())
        ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
        _given_durable_intent(ex, _durable_command("dup-cl-ord-id"))
        order = make_order(
            client_order_id="dup-cl-ord-id",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "rejected"]
        assert ex.exchange_client.find_order_by_client_id.await_count == 2
        assert self._slept_delays(ex) == [0.0, 2.0]
        event = ex._record_venue_event.await_args_list[-1].args[0]
        assert event["event_type"] == "order_rejected"
        assert event["client_order_id"] == "dup-cl-ord-id"
        assert "venue verified order absent" in event["error"]
        assert "EOrder:Order already exists" in event["error"]
        assert len(event["error"]) <= 512
        assert "dup-cl-ord-id" not in ex.pending_orders
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    async def test_bare_venue_error_with_unresolvable_lookup_parks_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An inconclusive verification parks UNKNOWN and writes no rejection.

        Given: The Kraken submit failing with a bare ExchangeError and
            every verification lookup raising,
        When: _process_order runs,
        Then: UNKNOWN is published, an order_submit_unknown row is
            written, NO order_rejected row exists, and the pending entry
            stays parked with submit_ambiguous set.

        A lone order_submit_unknown does not resolve the command, so the
        unresolved-dispatched sweep still owns it — the backstop the old
        durable rejection destroyed.
        """
        ex = self._executor(monkeypatch, self._bare_venue_error())
        ex.exchange_client.find_order_by_client_id = AsyncMock(
            side_effect=ccxt.NetworkError("venue unreachable")
        )
        _given_durable_intent(ex, _durable_command("dup-cl-ord-id"))
        order = make_order(
            client_order_id="dup-cl-ord-id",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "unknown"]
        assert self._recorded_event_types(ex) == ["order_submit_unknown"]
        assert ex.pending_orders["dup-cl-ord-id"].submit_ambiguous is True
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "definitive_error",
        [
            ccxt.InvalidOrder("EOrder:Invalid price"),
            ccxt.InsufficientFunds("EOrder:Insufficient funds"),
        ],
    )
    async def test_classified_venue_error_still_rejects_directly(
        self, monkeypatch: pytest.MonkeyPatch, definitive_error: ccxt.ExchangeError
    ) -> None:
        """A classified venue refusal keeps the immediate rejection path.

        Given: The Kraken submit failing with a TYPED ExchangeError
            subclass — venue truth that no order was placed,
        When: _process_order runs,
        Then: SUBMITTED then REJECTED are published, a durable
            order_rejected row carries the venue text, the pending entry
            is popped, and the client-id lookup is never invoked.

        This is the boundary test for the exact-type check. Relaxing
        ``type(e) is ccxt.ExchangeError`` to ``isinstance`` would capture
        both of these subclasses, replacing an immediate correct
        rejection with a blocking verification round.
        """
        ex = self._executor(monkeypatch, definitive_error)
        _given_durable_intent(ex, _durable_command("dup-cl-ord-id"))
        order = make_order(
            client_order_id="dup-cl-ord-id",
            wallet_public_id=_INTENT_WALLET,
            exchange="kraken",
            mode="live",
        )
        await ex._process_order(order)
        statuses = settled_statuses(ex)
        assert statuses == ["submitted", "rejected"]
        event = ex._record_venue_event.await_args_list[-1].args[0]
        assert event["event_type"] == "order_rejected"
        assert event["client_order_id"] == "dup-cl-ord-id"
        assert str(definitive_error) in event["error"]
        assert "dup-cl-ord-id" not in ex.pending_orders
        ex.exchange_client.find_order_by_client_id.assert_not_awaited()
        cast(MagicMock, ex.repository).require_consistent_trade_command_material.assert_awaited()


_CANCEL_CID = "cid-cancel"


def _cancel_request(
    instrument: str = "BTC-USD", *, exchange: OrderExchange = "kraken"
) -> OrderCancelData:
    """Build the confirmed-cancel request for the target order ``cid-cancel``.

    Args:
        instrument: Instrument the cancel message carries.
        exchange: Venue targeted by the request.

    Returns:
        A cancel request carrying the target's client order id.
    """
    return OrderCancelData(
        public_id="cancel-request",
        timestamp=datetime.now(UTC),
        session_id="cancel-test",
        sequence_id=1,
        exchange=exchange,
        exchange_order_id="ex-cancel",
        instrument=instrument,
        client_order_id=_CANCEL_CID,
    )


def _cancel_executor(
    *, tracked: bool, exchange: str = "kraken", live: bool = False
) -> tuple[Any, Any]:
    """Build an executor whose venue confirms every cancel.

    Args:
        tracked: Whether the target order is tracked in ``pending_orders``.
        exchange: Exchange name the executor reports.
        live: Use a tracked live order and exercise the real cancel publisher.

    Returns:
        The executor and its repository double.
    """
    ex: Any = MergedDummyExecutor()
    ex.running = True
    ex._get_exchange_name = lambda: exchange
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.insert_order_terminal_once = AsyncMock(return_value=True)
    repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
    repo.has_venue_event = AsyncMock(return_value=False)
    ex.repository = repo
    ex.exchange_client = MagicMock()
    ex.exchange_client.cancel_order = AsyncMock(
        return_value=SimpleNamespace(
            status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0
        )
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=6)
    if live:
        ex.msg_publisher = AsyncMock()
    else:
        ex._publish_cancel_event = AsyncMock()
    if tracked:
        order = make_order(
            client_order_id=_CANCEL_CID, exchange=exchange, mode="paper", instrument="BTC-USD"
        )
        order.strategy_tag = "scalp"
        holder = base_module.PendingOrderState(request=order, db_order_id=5)
        if live:
            holder.request.mode = "live"
            holder.exchange_order_id = "ex-cancel"
            holder.oneshot = False
        ex.pending_orders[_CANCEL_CID] = holder
        ex.client_by_exchange["ex-cancel"] = _CANCEL_CID
    return ex, repo


def _published_events(ex: Any) -> list[str]:
    """Return the cancel events the executor published, in order.

    Args:
        ex: Executor whose cancel publisher is a mock.

    Returns:
        The published event names.
    """
    return [call.args[1] for call in ex._publish_cancel_event.await_args_list]


def _stream_cancellation() -> SimpleNamespace:
    """Build the venue stream's cancellation of the target order ``cid-cancel``.

    Returns:
        An execution update with ``exec_type`` canceled for ``ex-cancel``.
    """
    return SimpleNamespace(
        order_id="ex-cancel",
        exec_type="canceled",
        exec_id=None,
        order_status=None,
        cum_qty=None,
        average_price=None,
        fee_usd_equiv=None,
        fees=None,
        last_qty=None,
        last_price=None,
        timestamp=datetime(2026, 11, 11, tzinfo=UTC),
        side=SimpleNamespace(value="buy"),
        trade_id=None,
        liquidity_ind=None,
        symbol="BTC-USD",
    )


def _paper_create_command(shard_key: str) -> TradeCommandInsertRow:
    """Build the accepted create command of the paper order ``cid-cancel``.

    Args:
        shard_key: Shard of the order, as its venue events carry it.

    Returns:
        The insert row, created five minutes ago.
    """
    created_at = datetime.now(UTC) - timedelta(minutes=5)
    return {
        "command_type": "create",
        "shard_key": shard_key,
        "exchange": "paper",
        "instrument": "BTC-USD",
        "mode": "paper",
        "strategy_id": "scalp",
        "client_order_id": _CANCEL_CID,
        "venue_client_id": _CANCEL_CID,
        "side": "buy",
        "order_type": "limit",
        "quantity": 1.0,
        "price": 50000.0,
        "status": "accepted",
        "created_at": created_at,
        "correlation_id": "corr-g1-replay",
        "session_id": "00000000-0000-7000-8000-0000000000a1",
        "sequence_id": 1,
        "timestamp": created_at,
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
    }


class TestConfirmedCancelTerminal:
    """Item G1: a venue-confirmed cancel records its order terminal once."""

    @pytest.mark.asyncio
    async def test_tracked_cancel_records_terminal_before_row_removal_and_publish(self) -> None:
        """Record the terminal under fill_lock before the row update, removal and publish.

        Given: a tracked order and a venue that confirms the cancel,
        When: the requested cancel is processed,
        Then: one canceled order_terminal in the tracked request's shard is
            recorded while the order is still tracked, then the order row is
            updated, the entries are removed, and CANCELLED is published.
        """
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        steps: list[str] = []

        async def record(_row: VenueEventInsertRow) -> bool:
            """Log the record step and check the order is still tracked."""
            steps.append("terminal")
            assert _CANCEL_CID in ex.pending_orders
            return True

        async def update_row(*, db_order_id: int, status: ExchangeOrderStatusEnum) -> int:
            """Log the order-row step and check correlation is still available."""
            steps.append("row")
            assert db_order_id == 5
            assert status is ExchangeOrderStatusEnum.CANCELED
            assert _CANCEL_CID in ex.pending_orders
            assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
            return 6

        async def publish(
            _cancel: OrderCancelData, _event: OrderEventEnum, **_evidence: object
        ) -> None:
            """Log the publish step and check the entries are gone."""
            steps.append("publish")
            assert _CANCEL_CID not in ex.pending_orders
            assert "ex-cancel" not in ex.client_by_exchange

        repo.insert_order_terminal_once = AsyncMock(side_effect=record)
        ex.exchange_client._log_order_update_to_db = AsyncMock(side_effect=update_row)
        ex._publish_cancel_event = AsyncMock(side_effect=publish)

        await ex._process_cancel(_cancel_request())

        assert steps == ["terminal", "row", "publish"]
        row = repo.insert_order_terminal_once.call_args.args[0]
        assert (row["event_type"], row["status"], row["client_order_id"]) == (
            "order_terminal",
            "canceled",
            _CANCEL_CID,
        )
        assert row["shard_key"] == "paper.BTC-USD.paper.scalp"
        repo.get_active_create_command_by_client_order_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_untracked_cancel_takes_metadata_from_the_create_command(self) -> None:
        """Use the durable command's shard when the order is no longer tracked.

        Given: an untracked order whose create command carries a paper shard
            with a strategy tag,
        When: the venue confirms the requested cancel,
        Then: the terminal is recorded in that command's shard and instrument.
        """
        ex, repo = _cancel_executor(tracked=False, exchange="paper")
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.ETH-USD.paper.swing", "status": "accepted"}
        )

        await ex._process_cancel(_cancel_request(instrument="BTC-USD"))

        row = repo.insert_order_terminal_once.call_args.args[0]
        assert (row["shard_key"], row["instrument"]) == ("paper.ETH-USD.paper.swing", "ETH-USD")
        repo.get_active_create_command_by_client_order_id.assert_awaited_once_with(
            _CANCEL_CID, "paper"
        )
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]

    @pytest.mark.asyncio
    async def test_untracked_cancel_without_command_records_untagged_with_warning(self) -> None:
        """Record without a tag, and warn, when no create or submit command exists.

        Given: an untracked order without any create or submit command,
        When: the venue confirms the requested cancel,
        Then: the terminal carries the cancel's instrument and no tag, and a
            warning names the order.
        """
        ex, repo = _cancel_executor(tracked=False, exchange="paper")
        with patch.object(base_module.logger, "warning") as warning:
            await ex._process_cancel(_cancel_request(instrument="SOL-USD"))

        row = repo.insert_order_terminal_once.call_args.args[0]
        assert row["shard_key"] == "paper.SOL-USD.paper"
        assert any(_CANCEL_CID in call.args[0] for call in warning.call_args_list)

    @pytest.mark.asyncio
    async def test_untracked_cancel_hold_warns_with_g3c_repair_hint(self) -> None:
        """Warn operators and publish CANCELLED when an untracked cancel is held.

        Given: an untracked order whose command lookup raises,
        When: the venue confirms the requested cancel,
        Then: the terminal waits in the retry map without metadata, a critical
            log names both order ids, a warning points to G3-C repair, and
            only CANCELLED is published.
        """
        ex, repo = _cancel_executor(tracked=False)
        ex.client_by_exchange["ex-cancel"] = _CANCEL_CID
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            side_effect=RuntimeError("multiple active create/submit commands")
        )
        with (
            patch.object(base_module.logger, "critical") as critical,
            patch.object(base_module.logger, "warning") as warning,
        ):
            await ex._process_cancel(_cancel_request())
            await ex._process_cancel(_cancel_request())

        held = ex._unrecorded_order_terminals[_CANCEL_CID]
        assert "strategy_tag" not in held
        assert held["exchange_order_id"] == "ex-cancel"
        assert any(
            _CANCEL_CID in call.args[0] and "ex-cancel" in call.args[0]
            for call in critical.call_args_list
        )
        warning.assert_called_once()
        assert "snapper repair-cancel-targets" in warning.call_args.args[0]
        assert _CANCEL_CID in warning.call_args.args[0]
        assert ex.requested_cancel_terminal_held_count == 1
        assert ex.unrecorded_order_terminal_drop_count == 0
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}
        repo.insert_order_terminal_once.assert_not_awaited()
        assert _published_events(ex) == [OrderEventEnum.CANCELLED, OrderEventEnum.CANCELLED]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("episode_end", ["insert", "probe", "forget", "stop"])
    async def test_requested_cancel_hold_warns_again_after_episode_ends(
        self, episode_end: Literal["insert", "probe", "forget", "stop"]
    ) -> None:
        """Count a later hold again after recording, forgetting, or restarting the order."""
        ex, repo = _cancel_executor(tracked=True)
        repo.insert_order_terminal_once = AsyncMock(side_effect=RuntimeError("write unavailable"))
        holder = ex.pending_orders[_CANCEL_CID]
        ex.exchange_client.disconnect = AsyncMock()

        with patch.object(base_module.logger, "warning") as warning:
            await ex._process_cancel(_cancel_request())
            assert ex.requested_cancel_terminal_held_count == 1
            if episode_end == "forget":
                ex._forget_pending_order(_CANCEL_CID)
                ex.pending_orders[_CANCEL_CID] = holder
            elif episode_end == "stop":
                await ex.stop()
                ex.running = True
            else:
                repo.has_venue_event.return_value = episode_end == "probe"
                repo.insert_order_terminal_once.side_effect = None
                repo.insert_order_terminal_once.return_value = True
                await ex._retry_unrecorded_order_terminals()
                assert ex._unrecorded_order_terminals == {}
                repo.insert_order_terminal_once.side_effect = RuntimeError("write unavailable")
            await ex._process_cancel(_cancel_request())

        assert ex.requested_cancel_terminal_held_count == 2
        hold_warnings = [
            entry.args[0]
            for entry in warning.call_args_list
            if "Requested cancel order_terminal held" in entry.args[0]
        ]
        assert len(hold_warnings) == 2

    @pytest.mark.asyncio
    async def test_requested_cancel_hold_counter_is_in_heartbeat(self) -> None:
        """Expose a held-request count without incrementing the dropped-terminal count."""
        ex, repo = _cancel_executor(tracked=True)
        repo.insert_order_terminal_once = AsyncMock(side_effect=RuntimeError("write unavailable"))
        await ex._process_cancel(_cancel_request())
        ex.settings = SimpleNamespace(
            zmq_heartbeat_interval_ms=1,
            zmq_broker_xsub="xsub",
            zmq_broker_xpub="xpub",
        )

        async def stop_after_heartbeat(_topic: str, _message: HeartbeatData) -> None:
            """Exit the heartbeat loop after its first send."""
            ex.running = False

        heartbeat = AsyncMock(side_effect=stop_after_heartbeat)
        ex._publish_heartbeat = heartbeat
        with patch.object(base_module.asyncio, "sleep", new=AsyncMock()):
            await ex._heartbeat_loop()

        heartbeat.assert_awaited_once()
        published_call = heartbeat.await_args
        assert published_call is not None
        message = published_call.args[1]
        assert isinstance(message, HeartbeatData)
        assert message.meta["requested_cancel_terminal_held_count"] == 1
        assert message.meta["unrecorded_order_terminal_drop_count"] == 0

    @pytest.mark.asyncio
    async def test_insert_failing_before_commit_is_inserted_by_the_retry(self) -> None:
        """Insert a held terminal on the next reconciliation retry.

        Given: a tracked order whose first record-once insert raises,
        When: the cancel is confirmed and then the retry runs,
        Then: CANCELLED is published once and never REJECTED, the retry probes,
            inserts with the known metadata, and drops the entry.
        """
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        repo.insert_order_terminal_once = AsyncMock(side_effect=[RuntimeError("deadlock"), True])

        await ex._process_cancel(_cancel_request())
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        await ex._retry_unrecorded_order_terminals()

        assert _published_events(ex) == [OrderEventEnum.CANCELLED]
        repo.has_venue_event.assert_awaited_once_with(_CANCEL_CID, "order_terminal")
        assert repo.insert_order_terminal_once.await_count == 2
        retried = repo.insert_order_terminal_once.await_args_list[1].args[0]
        assert retried["shard_key"] == "paper.BTC-USD.paper.scalp"
        assert ex._unrecorded_order_terminals == {}

    @pytest.mark.asyncio
    async def test_cancel_removal_allows_a_new_drop_episode_for_the_same_cid(self) -> None:
        """Allow a fresh WARN and metric after a confirmed cancel forgets the order."""
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        order = ex.pending_orders[_CANCEL_CID].request
        order.instrument = ""
        params: RecordVenueEventParams = {
            "event_type": "order_terminal",
            "exchange_name": "paper",
            "instrument": "",
            "exchange_order_id": "ex-cancel",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
        }

        with (
            patch.object(base_module.logger, "critical"),
            patch.object(base_module.logger, "warning") as warning,
        ):
            ex._hold_unrecorded_order_terminal(_CANCEL_CID, params, "paper")
            await ex._retry_unrecorded_order_terminals()
            assert _CANCEL_CID in ex._unrecorded_order_terminal_dropped_cids
            assert ex.unrecorded_order_terminal_drop_count == 1

            await ex._process_cancel(_cancel_request(instrument=""))
            assert _CANCEL_CID in ex.pending_orders
            assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
            assert _CANCEL_CID in ex._unrecorded_order_terminal_dropped_cids
            assert _CANCEL_CID in ex._unrecorded_order_terminals
            assert _published_events(ex) == [OrderEventEnum.CANCELLED]
            ex.exchange_client._log_order_update_to_db.assert_not_awaited()
            repo.insert_order_terminal_once.assert_not_awaited()
            await ex._retry_unrecorded_order_terminals()
            assert ex.unrecorded_order_terminal_drop_count == 1

            order.instrument = "BTC-USD"
            await ex._process_cancel(_cancel_request())
            assert _CANCEL_CID not in ex.pending_orders
            assert _CANCEL_CID not in ex._unrecorded_order_terminal_dropped_cids
            assert _CANCEL_CID not in ex._unrecorded_order_terminals

            order.instrument = ""
            ex.pending_orders[_CANCEL_CID] = base_module.PendingOrderState(request=order)
            ex._hold_unrecorded_order_terminal(_CANCEL_CID, params, "paper")
            await ex._retry_unrecorded_order_terminals()

        drop_warnings = [
            entry.args[0]
            for entry in warning.call_args_list
            if "Order terminal without order_terminal evidence" in entry.args[0]
        ]
        assert len(drop_warnings) == 2
        assert ex.unrecorded_order_terminal_drop_count == 2
        assert _CANCEL_CID in ex._unrecorded_order_terminal_dropped_cids

    @pytest.mark.asyncio
    async def test_insert_failing_after_commit_is_found_by_the_retry_probe(self) -> None:
        """Drop a held terminal whose ambiguous insert had in fact committed.

        Given: a confirmed cancel whose insert raised after committing,
        When: the retry runs and the probe finds the terminal,
        Then: the entry is dropped without a second insert.
        """
        ex, repo = _cancel_executor(tracked=True)
        repo.insert_order_terminal_once = AsyncMock(side_effect=RuntimeError("ack lost"))
        await ex._process_cancel(_cancel_request())
        repo.has_venue_event = AsyncMock(return_value=True)

        await ex._retry_unrecorded_order_terminals()

        assert repo.insert_order_terminal_once.await_count == 1
        assert ex._unrecorded_order_terminals == {}

    @pytest.mark.asyncio
    async def test_retry_drops_at_the_probe_even_when_lineage_keeps_raising(self) -> None:
        """Trust a terminal another executor recorded, before any lineage lookup.

        Given: a held terminal without metadata whose command lookup keeps
            raising, and a terminal row recorded by another executor,
        When: the retry runs,
        Then: the entry is dropped at the probe and no lookup or insert runs.
        """
        ex, repo = _cancel_executor(tracked=False)
        ex._unrecorded_order_terminals[_CANCEL_CID] = {
            "event_type": "order_terminal",
            "exchange_name": "kraken",
            "instrument": "BTC-USD",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
        }
        repo.has_venue_event = AsyncMock(return_value=True)
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            side_effect=RuntimeError("lineage broken")
        )

        await ex._retry_unrecorded_order_terminals()

        assert ex._unrecorded_order_terminals == {}
        repo.get_active_create_command_by_client_order_id.assert_not_awaited()
        repo.insert_order_terminal_once.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retry_resolves_missing_metadata_and_keeps_failures(self) -> None:
        """Resolve a held terminal's metadata from the command, and keep it on failure.

        Given: a held terminal without metadata and a failing first insert,
        When: the retry runs twice,
        Then: each attempt resolves the tag from the durable command, the
            first failure keeps the entry, and the second insert drops it.
        """
        ex, repo = _cancel_executor(tracked=False, exchange="paper")
        ex._unrecorded_order_terminals[_CANCEL_CID] = {
            "event_type": "order_terminal",
            "exchange_name": "paper",
            "instrument": "BTC-USD",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
        }
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "cancelled"}
        )
        repo.insert_order_terminal_once = AsyncMock(side_effect=[RuntimeError("busy"), False])

        await ex._retry_unrecorded_order_terminals()
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        assert "strategy_tag" not in ex._unrecorded_order_terminals[_CANCEL_CID]
        await ex._retry_unrecorded_order_terminals()

        assert ex._unrecorded_order_terminals == {}
        row = repo.insert_order_terminal_once.await_args_list[1].args[0]
        assert row["shard_key"] == "paper.BTC-USD.paper.scalp"

    @pytest.mark.asyncio
    async def test_retry_never_takes_the_fill_lock(self) -> None:
        """Run the retry while the order's fill_lock is held elsewhere.

        Given: a tracked order whose fill_lock is held by another section, and
            a held terminal for it,
        When: the retry runs,
        Then: it completes without waiting for the lock.
        """
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        ex._unrecorded_order_terminals[_CANCEL_CID] = {
            "event_type": "order_terminal",
            "exchange_name": "paper",
            "instrument": "BTC-USD",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
            "strategy_tag": "scalp",
        }
        holder = ex.pending_orders[_CANCEL_CID]
        async with holder.fill_lock:
            await asyncio.wait_for(ex._retry_unrecorded_order_terminals(), timeout=1.0)

        assert ex._unrecorded_order_terminals == {}
        repo.insert_order_terminal_once.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_kraken_futures_cycle_runs_the_retry_before_its_early_return(self) -> None:
        """Retry held terminals even on the Kraken Futures reconciliation path.

        Given: a Kraken Futures client, whose cycle returns after native
            inventory recovery, and one held terminal,
        When: one reconciliation cycle runs,
        Then: the held terminal is recorded and the native recovery still runs.
        """
        ex, repo = _cancel_executor(tracked=False)
        ex.exchange_client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        ex._recover_native_inventory_orders = AsyncMock()
        ex._unrecorded_order_terminals[_CANCEL_CID] = {
            "event_type": "order_terminal",
            "exchange_name": "kraken",
            "instrument": "BTC-USD",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
            "strategy_tag": None,
        }

        await ex._reconcile_with_exchange_unlocked()

        assert ex._unrecorded_order_terminals == {}
        repo.insert_order_terminal_once.assert_awaited_once()
        ex._recover_native_inventory_orders.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("terminal_held", [True, False], ids=["held", "row-update"])
    async def test_kraken_futures_retries_confirmed_cancel_before_native_inventory(
        self, terminal_held: bool
    ) -> None:
        """Retry confirmed Futures cancels with one diagnostic per hold episode."""
        ex, repo = _cancel_executor(tracked=True, exchange="kraken_futures")
        client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        client.repository = repo
        client._tracker = ex._tracker
        client.cancel_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0
            )
        )
        client._log_order_update_to_db = AsyncMock(return_value=6)
        ex.exchange_client = client
        ex._recover_native_inventory_orders = AsyncMock()
        if terminal_held:
            retry_error = RuntimeError("terminal write unavailable")
            repo.insert_order_terminal_once = AsyncMock(
                side_effect=[retry_error] * 7 + [True, False]
            )
        else:
            client._log_order_update_to_db.side_effect = [None] * 4 + [6]

        holder = ex.pending_orders[_CANCEL_CID]
        ex.pending_orders["unrelated"] = base_module.PendingOrderState(
            request=make_order(client_order_id="unrelated")
        )
        with (
            patch.object(base_module.logger, "critical") as critical,
            patch.object(base_module.logger, "warning") as warning,
        ):
            await ex._process_cancel(_cancel_request(exchange="kraken_futures"))
            if terminal_held:
                critical.assert_called_once()
                warning.assert_called_once()
                assert f"confirmed terminal of {_CANCEL_CID}" in critical.call_args_list[0].args[0]
                assert "snapper repair-cancel-targets" in warning.call_args_list[0].args[0]

            for _ in range(3):
                await ex._reconcile_with_exchange()

            assert ex.pending_orders[_CANCEL_CID] is holder
            assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
            assert (_CANCEL_CID in ex._unrecorded_order_terminals) is terminal_held
            if terminal_held:
                client._log_order_update_to_db.assert_not_awaited()
                assert repo.insert_order_terminal_once.await_count == 7
                critical.assert_called_once()
                warning.assert_called_once()

            await ex._reconcile_with_exchange()

        assert ex.requested_cancel_terminal_held_count == int(terminal_held)
        cancel_warnings = [
            entry.args[0] for entry in warning.call_args_list if _CANCEL_CID in entry.args[0]
        ]
        assert len(cancel_warnings) == int(terminal_held)
        assert list(ex.pending_orders) == ["unrelated"]
        assert ex.client_by_exchange == {}
        assert ex._unrecorded_order_terminals == {}
        assert ex._recover_native_inventory_orders.await_count == 4
        client.cancel_order.assert_awaited_once_with("ex-cancel", "BTC-USD", expected_amount=1.0)
        client._log_order_update_to_db.assert_awaited_with(
            db_order_id=5, status=ExchangeOrderStatusEnum.CANCELED
        )
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]

    @pytest.mark.asyncio
    async def test_kraken_futures_unresolvable_requested_cancel_drop_logs_once(self) -> None:
        """Report the first incomplete-identifiers drop within a held cancel episode."""
        ex, repo = _cancel_executor(tracked=True, exchange="kraken_futures")
        ex.exchange_client = MagicMock(
            spec=base_module.KrakenFuturesExchangeClient,
            cancel_order=ex.exchange_client.cancel_order,
        )
        ex._recover_native_inventory_orders = AsyncMock()
        ex.pending_orders[_CANCEL_CID].request.instrument = ""

        with (
            patch.object(base_module.logger, "critical") as critical,
            patch.object(base_module.logger, "warning") as warning,
        ):
            await ex._process_cancel(_cancel_request(instrument="", exchange="kraken_futures"))
            critical.assert_called_once()
            warning.assert_called_once()
            assert "Requested cancel order_terminal held" in warning.call_args_list[0].args[0]
            assert _CANCEL_CID in ex._requested_cancel_terminal_held_cids
            critical.reset_mock()
            warning.reset_mock()

            for _ in range(3):
                await ex._reconcile_with_exchange()

        critical.assert_called_once()
        drop_critical = critical.call_args_list[0].args[0]
        assert f"Dropped requested cancel order_terminal for {_CANCEL_CID}" in drop_critical
        assert "incomplete terminal identifiers" in drop_critical
        cancel_warnings = [
            entry.args[0] for entry in warning.call_args_list if "G3-C" in entry.args[0]
        ]
        assert len(cancel_warnings) == 1
        assert (
            f"Order terminal without order_terminal evidence for {_CANCEL_CID}"
            in cancel_warnings[0]
        )
        assert "reason=incomplete terminal identifiers" in cancel_warnings[0]
        assert (
            ex.requested_cancel_terminal_held_count == ex.unrecorded_order_terminal_drop_count == 1
        )
        assert _CANCEL_CID in ex._requested_cancel_terminal_held_cids
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        assert _CANCEL_CID in ex.pending_orders
        assert repo.has_venue_event.await_count == 3
        repo.insert_order_terminal_once.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_native_recon_skips_unwired_requested_cancel_projection(self) -> None:
        """Keep a blocked Futures order tracked without reattempting terminal projection."""
        ex, repo = _cancel_executor(tracked=True, exchange="kraken_futures")
        holder = ex.pending_orders[_CANCEL_CID]
        client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        client.repository = None
        client._tracker = ex._tracker
        client.cancel_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0
            )
        )
        ex.exchange_client = client
        ex._recover_native_inventory_orders = AsyncMock()

        with patch.object(base_module.logger, "error") as error:
            await ex._process_cancel(_cancel_request(exchange="kraken_futures"))
            await ex._reconcile_with_exchange()
            await ex._reconcile_with_exchange()

        error.assert_called_once()
        assert _CANCEL_CID in error.call_args.args[0]
        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        repo.insert_order_terminal_once.assert_awaited_once()
        client._log_order_update_to_db.assert_not_awaited()
        assert ex._recover_native_inventory_orders.await_count == 2
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]

    def test_retry_map_is_bounded_and_reported_in_health(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Drop the oldest held terminal at the bound and report the size.

        Given: a retry map bounded at two entries,
        When: three different terminals are held,
        Then: the oldest is dropped with a critical log and the health reasons
            and details report two unrecorded terminals.
        """
        monkeypatch.setattr(base_module, "_UNRECORDED_ORDER_TERMINAL_LIMIT", 2)
        ex, _ = _cancel_executor(tracked=False)
        with patch.object(base_module.logger, "critical") as critical:
            for cid in ("cid-a", "cid-b", "cid-c"):
                ex._hold_unrecorded_order_terminal(
                    cid, {"event_type": "order_terminal", "client_order_id": cid}, "kraken"
                )

        assert list(ex._unrecorded_order_terminals) == ["cid-b", "cid-c"]
        assert any(
            "dropped the oldest entry for cid-a" in c.args[0] for c in critical.call_args_list
        )
        assert "unrecorded order terminals: 2" in ex._heartbeat_warning_reasons(0.0, 0.0, {})

    @pytest.mark.asyncio
    async def test_retry_skips_an_entry_evicted_while_an_earlier_one_was_awaited(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Skip a held terminal that concurrent enqueues evicted mid-retry.

        Given: a full retry map of two held terminals, and two confirmed
            cancels whose terminals are held while the first entry's probe is
            awaited, which evicts both original entries,
        When: the retry runs,
        Then: it finishes the first entry, skips the evicted second without
            raising, and keeps the two new entries for the next cycle.
        """
        monkeypatch.setattr(base_module, "_UNRECORDED_ORDER_TERMINAL_LIMIT", 2)
        ex, repo = _cancel_executor(tracked=False)

        def held(client_order_id: str) -> RecordVenueEventParams:
            """Build one held terminal that already carries its metadata."""
            return {
                "event_type": "order_terminal",
                "exchange_name": "kraken",
                "instrument": "BTC-USD",
                "client_order_id": client_order_id,
                "status": "canceled",
                "strategy_tag": None,
            }

        for cid in ("cid-a", "cid-b"):
            ex._unrecorded_order_terminals[cid] = held(cid)

        async def probe(identity: GuardKey, _event_type: str) -> bool:
            """Hold two more terminals, as concurrent confirmed cancels would."""
            if identity.client_order_id == "cid-a":
                for cid in ("cid-c", "cid-d"):
                    ex._hold_unrecorded_order_terminal(cid, held(cid), "kraken")
            return False

        repo.has_venue_event = AsyncMock(side_effect=probe)

        await ex._retry_unrecorded_order_terminals()

        assert [call.args[0] for call in repo.has_venue_event.await_args_list] == [
            GuardKey(ex.wallet_public_id, "kraken", "cid-a")
        ]
        repo.insert_order_terminal_once.assert_awaited_once()
        assert list(ex._unrecorded_order_terminals) == ["cid-c", "cid-d"]

    @pytest.mark.asyncio
    async def test_venue_refusal_and_venue_error_publish_rejected_without_terminal(self) -> None:
        """Keep a refused or failed venue cancel as today.

        Given: a venue that answers a cancel with an open order, and then one
            whose cancel call raises,
        When: both requested cancels are processed,
        Then: each publishes REJECTED and no terminal is recorded.
        """
        ex, repo = _cancel_executor(tracked=True)
        ex.exchange_client.cancel_order = AsyncMock(
            return_value=SimpleNamespace(status=ExchangeOrderStatusEnum.OPEN)
        )
        await ex._process_cancel(_cancel_request())
        ex.exchange_client.cancel_order = AsyncMock(side_effect=RuntimeError("venue down"))
        await ex._process_cancel(_cancel_request())

        assert _published_events(ex) == [OrderEventEnum.REJECTED, OrderEventEnum.REJECTED]
        repo.insert_order_terminal_once.assert_not_awaited()
        assert _CANCEL_CID in ex.pending_orders

    @pytest.mark.asyncio
    async def test_failed_row_update_is_logged_and_the_publish_continues(self) -> None:
        """Publish CANCELLED even when the order-row projection fails.

        Given: a tracked order whose order-row update raises,
        When: the venue confirms the requested cancel,
        Then: the terminal is recorded, tracking remains, the error is logged,
            and only CANCELLED is published.
        """
        ex, repo = _cancel_executor(tracked=True)
        ex.exchange_client._log_order_update_to_db = AsyncMock(side_effect=RuntimeError("db"))
        with patch.object(base_module.logger, "exception") as exception:
            await ex._process_cancel(_cancel_request())

        repo.insert_order_terminal_once.assert_awaited_once()
        exception.assert_called_once()
        assert _CANCEL_CID in ex.pending_orders
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("during_row_update", [False, True], ids=["insert", "row-update"])
    async def test_requested_cancel_propagates_cancellation(self, during_row_update: bool) -> None:
        """Propagate task cancellation without losing tracking or publishing a result."""
        ex, repo = _cancel_executor(tracked=True)
        cancelled = AsyncMock(side_effect=asyncio.CancelledError)
        if during_row_update:
            ex.exchange_client._log_order_update_to_db = cancelled
        else:
            repo.insert_order_terminal_once = cancelled

        with pytest.raises(asyncio.CancelledError):
            await ex._process_cancel(_cancel_request())

        cancelled.assert_awaited_once()
        assert _CANCEL_CID in ex.pending_orders
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert ex._unrecorded_order_terminals == {}
        assert _published_events(ex) == []

    @pytest.mark.asyncio
    async def test_stream_terminal_waiting_on_the_lock_writes_no_second_row(self) -> None:
        """Write one terminal when the stream and the requested cancel race.

        Given: a tracked paper order, a record-once repository whose first
            insert is held, and a stream cancellation for the same order that
            waits on the order's fill_lock,
        When: the requested cancel removes the holder and the stream resumes,
        Then: the stream path resolves its tag from the durable command and
            finds the row, so exactly one terminal exists.
        """
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "accepted"}
        )
        rows: list[VenueEventInsertRow] = []
        entered = asyncio.Event()
        release = asyncio.Event()

        async def record_once(row: VenueEventInsertRow) -> bool:
            """Store the first terminal of the order, holding the first call."""
            if not entered.is_set():
                entered.set()
                await release.wait()
            if any(r["client_order_id"] == row["client_order_id"] for r in rows):
                return False
            rows.append(row)
            return True

        repo.insert_order_terminal_once = AsyncMock(side_effect=record_once)
        ex._publish_stream_terminal_event = AsyncMock()
        requested = asyncio.create_task(ex._process_cancel(_cancel_request()))
        await entered.wait()
        stream = asyncio.create_task(ex._process_execution(_stream_cancellation()))
        await asyncio.sleep(0.01)
        release.set()
        await asyncio.gather(requested, stream)

        assert len(rows) == 1
        assert repo.insert_order_terminal_once.await_count == 2
        stream_row = repo.insert_order_terminal_once.await_args_list[1].args[0]
        assert stream_row["shard_key"] == "paper.BTC-USD.paper.scalp"
        repo.get_active_create_command_by_client_order_id.assert_awaited_once_with(
            _CANCEL_CID, "paper"
        )

    @pytest.mark.asyncio
    async def test_stream_terminal_first_holds_the_requested_cancel_to_one_row(self) -> None:
        """Write one terminal when the stream terminal writes first.

        Given: a tracked paper order, a record-once repository whose first
            insert is held, and a stream cancellation writing that first insert
            under the order's fill_lock,
        When: the venue confirms the requested cancel while the stream holds
            the lock, and the stream then finishes,
        Then: the requested cancel waits for the lock, finds the holder gone,
            resolves its tag from the durable command and finds the stream's
            row, so exactly one terminal exists, the order row is updated once,
            CANCELLED is published, and nothing waits for the retry.
        """
        ex, repo = _cancel_executor(tracked=True, exchange="paper")
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "accepted"}
        )
        rows: list[VenueEventInsertRow] = []
        entered = asyncio.Event()
        release = asyncio.Event()
        confirmed = asyncio.Event()

        async def record_once(row: VenueEventInsertRow) -> bool:
            """Store the first terminal of the order, holding the first call."""
            if not entered.is_set():
                entered.set()
                await release.wait()
            if any(r["client_order_id"] == row["client_order_id"] for r in rows):
                return False
            rows.append(row)
            return True

        async def confirm(_exchange_order_id: str, _instrument: str) -> SimpleNamespace:
            """Confirm the cancel at the venue and signal the confirmation."""
            confirmed.set()
            return SimpleNamespace(status=ExchangeOrderStatusEnum.CANCELED, amount=0.0, filled=0.0)

        repo.insert_order_terminal_once = AsyncMock(side_effect=record_once)
        ex.exchange_client.cancel_order = AsyncMock(side_effect=confirm)
        ex._publish_stream_terminal_event = AsyncMock()
        stream = asyncio.create_task(ex._process_execution(_stream_cancellation()))
        await entered.wait()
        requested = asyncio.create_task(ex._process_cancel(_cancel_request()))
        await confirmed.wait()
        await asyncio.sleep(0.01)
        assert not requested.done()
        release.set()
        await asyncio.gather(stream, requested)

        assert [(row["status"], row["shard_key"]) for row in rows] == [
            ("canceled", "paper.BTC-USD.paper.scalp")
        ]
        assert repo.insert_order_terminal_once.await_count == 2
        requested_row = repo.insert_order_terminal_once.await_args_list[1].args[0]
        assert requested_row["shard_key"] == "paper.BTC-USD.paper.scalp"
        repo.get_active_create_command_by_client_order_id.assert_awaited_once_with(
            _CANCEL_CID, "paper"
        )
        ex.exchange_client._log_order_update_to_db.assert_awaited_once()
        ex._publish_stream_terminal_event.assert_awaited_once()
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]
        assert ex._unrecorded_order_terminals == {}
        assert _CANCEL_CID not in ex.pending_orders

    @pytest.mark.asyncio
    async def test_terminal_without_identifiers_is_not_written(self) -> None:
        """Skip a terminal whose identifiers are incomplete.

        Given: terminal params without an instrument,
        When: the record-once write is asked to record them,
        Then: nothing reaches the repository and the call answers False.
        """
        ex, repo = _cancel_executor(tracked=False)

        recorded = await ex._record_order_terminal_once(
            {"event_type": "order_terminal", "exchange_name": "kraken"}
        )

        assert recorded is False
        repo.insert_order_terminal_once.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_replay_and_fold_of_the_terminal_g1_stored(self, tmp_path: Path) -> None:
        """Rebuild the order and fold its create command from the row G1 stored.

        Given: a tracked paper order with its accepted create command and its
            order_accepted event in a SQLite repository,
        When: the venue confirms the requested cancel, the order's shard is
            replayed from scratch from the stored venue events as gap recovery
            does, and one reconciliation cycle runs,
        Then: exactly one order_terminal was stored, in the order's own shard;
            the replayed command is terminal and no longer in flight; and the
            fold moves the create command to cancelled at that row's
            observation time.
        """
        ex, _ = _cancel_executor(tracked=True, exchange="paper")
        ex.wallet_public_id = _INTENT_WALLET
        ex.pending_orders[_CANCEL_CID].request.wallet_public_id = _INTENT_WALLET
        repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'g1_replay.db'}")
        await repository.create_all()
        ex.repository = repository
        try:
            accepted = ex._venue_event_row(
                {
                    "event_type": "order_accepted",
                    "exchange_name": "paper",
                    "instrument": "BTC-USD",
                    "exchange_order_id": "ex-cancel",
                    "client_order_id": _CANCEL_CID,
                    "strategy_tag": "scalp",
                }
            )
            assert accepted is not None
            shard_key = accepted["shard_key"]
            await repository.insert_venue_event(accepted)
            command = _paper_create_command(shard_key)
            command["wallet_public_id"] = _INTENT_WALLET
            await repository.insert_trade_command(command)

            cancel = _cancel_request(exchange="paper")
            cancel.wallet_public_id = _INTENT_WALLET
            await ex._process_cancel(cancel)

            events = await repository.get_venue_events_after(shard_key, 0)
            service = TradeService()
            service.reset_shard(shard_key)
            for event in service.dedup_fill_events(events):
                service.apply_venue_event(event)
            await ReconciliationLoop(
                exchange_name="paper",
                repository=repository,
                trade_service=MagicMock(spec=TradeService),
            )._reconcile_cycle()
            create = await repository.get_active_create_command_by_client_order_id(
                _CANCEL_CID, "paper"
            )
        finally:
            await repository.engine.dispose()

        terminals = [event for event in events if event["event_type"] == "order_terminal"]
        assert [(row["status"], row["shard_key"]) for row in terminals] == [("canceled", shard_key)]
        assert terminals[0].get("wallet_public_id") == _INTENT_WALLET
        state = service.get_command_state(shard_key)
        assert (state.status, state.in_flight) == ("canceled", False)
        assert create is not None
        assert (create["status"], create["terminal_at"]) == (
            "cancelled",
            terminals[0]["received_at"],
        )
        assert _published_events(ex) == [OrderEventEnum.CANCELLED]


def _stream_evidence_executor(
    *,
    exchange: OrderExchange = "paper",
    tracked: bool = True,
    db_order_id: int | None = 5,
) -> tuple[MergedDummyExecutor, AsyncMock, MagicMock]:
    """Build a typed executor fixture for stream cancellation durability tests.

    Args:
        exchange: Executor exchange name.
        tracked: Whether the target order is tracked in ``pending_orders``.
        db_order_id: Order row PK carried on ``PendingOrderState``.

    Returns:
        Tuple of (executor, mock_repository, mock_exchange_client).
    """
    ex = MergedDummyExecutor()
    ex.running = True
    ex._get_exchange_name = lambda: exchange
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.insert_order_terminal_once = AsyncMock(return_value=True)
    repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
    repo.has_venue_event = AsyncMock(return_value=False)
    repo.get_unresolved_dispatched_commands = AsyncMock(return_value=[])
    ex.repository = repo
    client = MagicMock()
    client._log_order_update_to_db = AsyncMock(return_value=6)
    client.disconnect = AsyncMock()
    client.get_orders = AsyncMock(return_value=[])
    client.get_balance = AsyncMock(return_value={})
    client.get_order = AsyncMock(
        return_value=ExchangeOrderSnapshot(
            id="ex-cancel",
            client_order_id=_CANCEL_CID,
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            status=ExchangeOrderStatusEnum.CANCELED,
            amount=1.0,
            filled=0.0,
            remaining=1.0,
            price=50000.0,
            timestamp=1700000000.0,
        )
    )
    ex.exchange_client = client
    msg_publisher = AsyncMock()
    msg_publisher.send = AsyncMock()
    ex.msg_publisher = msg_publisher
    if tracked:
        order = make_order(
            client_order_id=_CANCEL_CID,
            exchange=exchange,
            mode="paper" if exchange == "paper" else "live",
            instrument="BTC-USD",
        )
        order.strategy_tag = "scalp"
        ex.pending_orders[_CANCEL_CID] = base_module.PendingOrderState(
            request=order,
            db_order_id=db_order_id,
            order_public_id="ord-pub-1",
            exchange_order_id="ex-cancel",
        )
        ex.client_by_exchange["ex-cancel"] = _CANCEL_CID
    return ex, repo, client


def _stream_execution_update(
    exec_type: Literal["canceled", "expired"] = "canceled",
    *,
    symbol: str = "BTC-USD",
) -> ExecutionUpdate:
    """Build a typed ``ExecutionUpdate`` for cancellation or expiry tests.

    Args:
        exec_type: Venue execution type (``canceled`` or ``expired``).
        symbol: Instrument symbol carried on the frame.

    Returns:
        Typed ``ExecutionUpdate`` instance.
    """
    order_status = (
        ExchangeOrderStatusEnum.CANCELED
        if exec_type == "canceled"
        else ExchangeOrderStatusEnum.EXPIRED
    )
    return ExecutionUpdate(
        order_id="ex-cancel",
        exec_type=exec_type,
        symbol=symbol,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=order_status,
        timestamp=datetime(2026, 11, 11, tzinfo=UTC),
    )


async def _seed_open_order_and_commands(
    repository: SQLAlchemyRepository,
    wallet_pid: str,
    now: datetime,
    exchange: OrderExchange = "paper",
) -> tuple[int, str, str]:
    """Seed an open Order, accepted create, dispatched cancel, and order_accepted event.

    Args:
        repository: Target SQLite repository.
        wallet_pid: Wallet public id owning the order and commands.
        now: Base UTC timestamp for seeded rows.
        exchange: Venue for the order and command history.

    Returns:
        Tuple of (db_order_id, order_public_id, shard_key).
    """
    mode: Literal["paper", "live"] = "paper" if exchange == "paper" else "live"
    async with repository.session() as s:
        sym = Symbol(
            native_symbol="BTC-USD",
            base="BTC",
            quote="USD",
            asset_type="crypto",
            created_at=now,
            timestamp=now,
            session_id="s-conv",
            sequence_id=1,
        )
        s.add(sym)
        await s.commit()
        await s.refresh(sym)
        sym_pid = sym.public_id

    _, inst_pid = await repository.ensure_instrument(
        symbol_public_id=sym_pid,
        exchange=exchange,
        session_id="s-conv",
        sequence_id=2,
        timestamp=now,
    )
    db_order_id, order_public_id = await repository.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=wallet_pid,
        client_order_id=_CANCEL_CID,
        exchange_order_id="ex-cancel",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        mode=mode,
        session_id="s-conv",
        sequence_id=3,
        timestamp=now,
    )
    probe = MergedDummyExecutor()
    probe.wallet_public_id = wallet_pid
    accepted = probe._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": exchange,
            "instrument": "BTC-USD",
            "exchange_order_id": "ex-cancel",
            "client_order_id": _CANCEL_CID,
            "strategy_tag": "scalp",
        }
    )
    assert accepted is not None
    shard_key = accepted["shard_key"]
    await repository.insert_venue_event(accepted)
    create_cmd = _paper_create_command(shard_key)
    create_cmd["wallet_public_id"] = wallet_pid
    create_cmd["exchange"] = exchange
    create_cmd["mode"] = mode
    await repository.insert_trade_command(create_cmd)
    cancel_time = now + timedelta(seconds=1)
    cancel_cmd: TradeCommandInsertRow = {
        "command_type": "cancel",
        "shard_key": shard_key,
        "exchange": exchange,
        "instrument": "BTC-USD",
        "mode": mode,
        "strategy_id": "scalp",
        "client_order_id": _CANCEL_CID,
        "venue_client_id": _CANCEL_CID,
        "exchange_order_id": "ex-cancel",
        "side": "buy",
        "order_type": "limit",
        "quantity": 1.0,
        "price": 50000.0,
        "status": "dispatched",
        "created_at": cancel_time,
        "correlation_id": "corr-conv-cxl",
        "session_id": "s-conv",
        "sequence_id": 4,
        "timestamp": cancel_time,
        "wallet_public_id": wallet_pid,
    }
    await repository.insert_trade_command(cancel_cmd)
    return db_order_id, order_public_id, shard_key


def _build_paper_executor_for_repo(
    repository: SQLAlchemyRepository,
    wallet_pid: str,
) -> tuple[MergedDummyExecutor, PaperExchangeClient]:
    """Build a paper-scoped executor backed by a real repository and client.

    Args:
        repository: SQLAlchemy repository for durable order and event writes.
        wallet_pid: Wallet public id owning the executor instance.

    Returns:
        Tuple of (executor, paper_exchange_client).
    """
    executor = MergedDummyExecutor()
    executor.running = True
    executor._get_exchange_name = lambda: "paper"
    executor.wallet_public_id = wallet_pid
    executor.repository = repository
    executor.msg_publisher = AsyncMock()
    executor.msg_publisher.send = AsyncMock()
    client = PaperExchangeClient(repository=repository, fill_delay=0.1, initial_balance=10000.0)
    client.set_tracker(executor._tracker)
    executor.exchange_client = client
    return executor, client


_REQUESTED_CANCEL_WALLET = "00000000-0000-7000-8000-000000000001"


def _stub_cancelled_paper_order(client: PaperExchangeClient) -> None:
    """Report a confirmed cancel and a disappeared order without a fill gap."""
    snapshot = ExchangeOrderSnapshot(
        id="ex-cancel",
        client_order_id=_CANCEL_CID,
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.CANCELED,
        amount=1.0,
        filled=0.0,
        remaining=1.0,
        price=50000.0,
        timestamp=datetime.now(UTC).timestamp(),
    )
    client.cancel_order = AsyncMock(return_value=snapshot)
    client.get_order = AsyncMock(return_value=snapshot)
    client.get_orders = AsyncMock(return_value=[])
    client.get_balance = AsyncMock(return_value={})


@pytest.fixture
async def requested_cancel_book(
    tmp_path: Path,
) -> AsyncIterator[tuple[SQLAlchemyRepository, MergedDummyExecutor, str]]:
    """Provide a tracked paper order with durable rows and a confirmed venue cancel."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'requested_cancel.db'}")
    await repository.create_all()
    try:
        db_order_id, order_public_id, shard_key = await _seed_open_order_and_commands(
            repository, _REQUESTED_CANCEL_WALLET, datetime.now(UTC) - timedelta(minutes=5)
        )
        ex, client = _build_paper_executor_for_repo(repository, _REQUESTED_CANCEL_WALLET)
        _stub_cancelled_paper_order(client)
        order = make_order(client_order_id=_CANCEL_CID, wallet_public_id=_REQUESTED_CANCEL_WALLET)
        order.strategy_tag = "scalp"
        ex.pending_orders[_CANCEL_CID] = base_module.PendingOrderState(
            request=order,
            db_order_id=db_order_id,
            order_public_id=order_public_id,
            exchange_order_id="ex-cancel",
        )
        ex.client_by_exchange["ex-cancel"] = _CANCEL_CID
        yield repository, ex, shard_key
    finally:
        await repository.engine.dispose()


async def _assert_requested_cancel_durable_state(
    repository: SQLAlchemyRepository, shard_key: str, *, terminal: bool
) -> None:
    """Check the actual order row and its durable terminal evidence independently."""
    orders = await repository.get_orders(
        limit=10,
        offset=0,
        as_of=datetime.now(UTC),
        wallet_public_ids=[_REQUESTED_CANCEL_WALLET],
    )
    assert [(order["client_order_id"], order["status"]) for order in orders] == [
        (_CANCEL_CID, "canceled" if terminal else "open")
    ]
    events = await repository.get_venue_events_after(shard_key, 0)
    terminal_rows = [event for event in events if event["event_type"] == "order_terminal"]
    if terminal:
        assert [(row["client_order_id"], row["status"]) for row in terminal_rows] == [
            (_CANCEL_CID, "canceled")
        ]
    else:
        assert terminal_rows == []


class TestRequestedCancelEvidenceFirst:
    """Requested cancels preserve durable recovery and release the engine guard."""

    @pytest.mark.asyncio
    async def test_held_requested_cancel_keeps_active_row_for_restart_recovery(
        self, requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str]
    ) -> None:
        """Recover a held requested cancel from its still-active row after shutdown."""
        repository, ex, shard_key = requested_cancel_book
        holder = ex.pending_orders[_CANCEL_CID]
        with patch.object(
            repository, "insert_order_terminal_once", side_effect=RuntimeError("transient write")
        ):
            await ex._process_cancel(_cancel_request(exchange="paper"))

        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        await _assert_requested_cancel_durable_state(repository, shard_key, terminal=False)
        active = await repository.get_active_orders_for_recovery(
            "paper", datetime.now(UTC), _REQUESTED_CANCEL_WALLET
        )
        assert [row["client_order_id"] for row in active] == [_CANCEL_CID]

        await ex.stop()
        assert ex._unrecorded_order_terminals == {}
        restarted, client = _build_paper_executor_for_repo(repository, _REQUESTED_CANCEL_WALLET)
        _stub_cancelled_paper_order(client)

        await restarted._recover_pending_orders("paper")

        client.get_order.assert_awaited_once_with("ex-cancel", symbol="BTC-USD")
        assert restarted.pending_orders == {}
        assert restarted.client_by_exchange == {}
        await _assert_requested_cancel_durable_state(repository, shard_key, terminal=True)

    @pytest.mark.asyncio
    async def test_held_requested_cancel_reconciles_once_and_duplicate_cancelled_is_harmless(
        self, requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str]
    ) -> None:
        """Release the guard on confirmation and preserve newer intent on the recon terminal."""
        repository, ex, shard_key = requested_cancel_book
        with patch("snapper.application.engine.trader.get_repository", return_value=repository):
            trader = TraderCoordinator()
        assert ex.msg_publisher is not None
        engine = TradingEngineService("BTC-USD", ex.msg_publisher, strategy_tag="scalp")
        trader.engines[shard_key] = engine
        assert engine.rearm_pending_intent(_CANCEL_CID)
        publish = AsyncMock(wraps=trader._handle_order_event)
        ex.msg_publisher.send = publish

        with (
            patch.object(
                repository,
                "insert_order_terminal_once",
                side_effect=RuntimeError("trial write failed"),
            ),
            patch.object(base_module.logger, "warning") as warning,
        ):
            await ex._process_cancel(_cancel_request(exchange="paper"))

        publish.assert_awaited_once()
        assert not engine.order_in_flight
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        assert any(
            "snapper repair-cancel-targets" in entry.args[0] for entry in warning.call_args_list
        )
        assert engine.rearm_pending_intent("newer-order")

        with patch.object(
            repository, "insert_order_terminal_once", wraps=repository.insert_order_terminal_once
        ) as insert:
            await ex._reconcile_with_exchange()

        assert insert.await_count == 2
        assert ex._unrecorded_order_terminals == {}
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}
        publish.assert_awaited_once()
        for publication in publish.await_args_list:
            topic, payload = publication.args
            assert topic == "orders.events.paper.BTC-USD.cancelled"
            assert isinstance(payload, OrderEventData)
            assert (payload.client_order_id, payload.event) == (
                _CANCEL_CID,
                OrderEventEnum.CANCELLED,
            )
        assert engine.pending_client_order_id == "newer-order"
        assert engine.order_in_flight
        await _assert_requested_cancel_durable_state(repository, shard_key, terminal=True)

    @pytest.mark.asyncio
    async def test_requested_cancel_with_failed_row_update_reconciles_from_durable_terminal(
        self, requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str]
    ) -> None:
        """Keep an active order tracked when a real SQL projection returns no new row."""
        repository, ex, shard_key = requested_cancel_book
        holder = ex.pending_orders[_CANCEL_CID]
        assert ex.msg_publisher is not None
        with patch.object(
            repository, "update_order", side_effect=SQLAlchemyError("db unavailable")
        ):
            await ex._process_cancel(_cancel_request(exchange="paper"))

        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert ex._unrecorded_order_terminals == {}
        assert await repository.has_venue_event(_CANCEL_CID, "order_terminal")
        active = await repository.get_active_orders_for_recovery(
            "paper", datetime.now(UTC), _REQUESTED_CANCEL_WALLET
        )
        assert [(row["client_order_id"], row["status"]) for row in active] == [
            (_CANCEL_CID, "open")
        ]
        ex.msg_publisher.send.assert_awaited_once()

        await ex._reconcile_with_exchange()

        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}
        await _assert_requested_cancel_durable_state(repository, shard_key, terminal=True)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("missing_dependency", ["repository", "_tracker"])
    async def test_blocked_cancel_reconciles_three_times_without_repeating_logs_or_publish(
        self,
        requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str],
        missing_dependency: Literal["repository", "_tracker"],
    ) -> None:
        """Re-enter the stream handler while skipping the blocked write and duplicate effects."""
        repository, ex, _ = requested_cancel_book
        holder = ex.pending_orders[_CANCEL_CID]
        client = ex.exchange_client
        assert client is not None and ex.msg_publisher is not None
        setattr(client, missing_dependency, None)
        publish = cast(AsyncMock, ex.msg_publisher.send)

        with (
            patch.object(base_module.logger, "warning") as warning,
            patch.object(base_module.logger, "error") as error,
            patch.object(base_module.logger, "critical") as critical,
            patch.object(
                client, "_log_order_update_to_db", wraps=client._log_order_update_to_db
            ) as project,
            patch.object(
                repository,
                "insert_order_terminal_once",
                wraps=repository.insert_order_terminal_once,
            ) as record,
            patch.object(
                ex, "_publish_stream_terminal_event", wraps=ex._publish_stream_terminal_event
            ) as stream_terminal,
        ):
            await ex._process_cancel(_cancel_request(exchange="paper"))
            publish.assert_awaited_once()
            for _ in range(3):
                await ex._reconcile_with_exchange()

        error.assert_called_once()
        assert _CANCEL_CID in error.call_args.args[0]
        assert "ex-cancel" in error.call_args.args[0]
        warning.assert_not_called()
        critical.assert_not_called()
        project.assert_not_awaited()
        assert record.await_count == 4
        assert client.get_order.await_args_list == [call("ex-cancel", "BTC-USD")] * 3
        stream_terminal.assert_not_awaited()
        publish.assert_awaited_once()
        assert holder.terminal_published
        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert await repository.has_venue_event(_CANCEL_CID, "order_terminal")
        active = await repository.get_active_orders_for_recovery(
            "paper", datetime.now(UTC), _REQUESTED_CANCEL_WALLET
        )
        assert [(row["client_order_id"], row["status"]) for row in active] == [
            (_CANCEL_CID, "open")
        ]


class TestStreamCancellationEvidenceFirst:
    """Durable-evidence-first ordering and retry holding for ``_handle_cancellation``."""

    @pytest.mark.asyncio
    async def test_blocked_cancel_reconciles_trailing_fill_once_without_terminal_row_write(
        self, requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str]
    ) -> None:
        """Publish a venue-reported trailing fill with an unwired client repository."""
        _, ex, _ = requested_cancel_book
        holder = ex.pending_orders[_CANCEL_CID]
        client = ex.exchange_client
        assert client is not None and ex.msg_publisher is not None
        client.repository = None
        publish = cast(AsyncMock, ex.msg_publisher.send)
        snapshot = cast(ExchangeOrderSnapshot, cast(AsyncMock, client.get_order).return_value)
        snapshot.filled = 0.4
        snapshot.remaining = 0.6
        snapshot.fee = 1.25
        snapshot.fee_currency = "USD"

        with patch.object(
            client, "_log_order_update_to_db", wraps=client._log_order_update_to_db
        ) as project:
            await ex._process_execution(_stream_execution_update())
            assert holder.terminal_row_projection == "blocked"
            publish.assert_awaited_once()
            await ex._reconcile_with_exchange()
            await ex._reconcile_with_exchange()

        project.assert_awaited_once_with(
            db_order_id=holder.db_order_id,
            status=ExchangeOrderStatusEnum.OPEN,
            filled_size=0.4,
            average_price=None,
        )
        assert publish.await_count == 2
        topic, fill = publish.await_args_list[1].args
        assert topic == "orders.events.paper.BTC-USD.executed"
        assert isinstance(fill, ExecutionData)
        assert (fill.trade_id, fill.client_order_id) == ("recon-ex-cancel-c0.4", _CANCEL_CID)
        assert (fill.last_size, fill.fee, fill.fee_asset) == (0.4, 1.25, "USD")
        assert holder.last_seen_cum_qty == 0.4
        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID

    @pytest.mark.asyncio
    async def test_records_order_terminal_before_order_update_and_publish(self) -> None:
        """Record ``order_terminal`` before ``_log_order_update_to_db``, publish, and pop.

        Given: a tracked order with a DB row ID, SQL repository, and bus publisher,
        When: ``_handle_cancellation`` processes a ``canceled`` frame,
        Then: ``insert_order_terminal_once`` commits before ``_log_order_update_to_db``,
            which precedes the bus publish, and correlation maps are cleared last.
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        steps: list[str] = []

        async def record_terminal(_row: VenueEventInsertRow) -> bool:
            """Record step order while correlation maps are still intact."""
            steps.append("record")
            assert _CANCEL_CID in ex.pending_orders
            return True

        async def update_order_row(*, db_order_id: int, status: ExchangeOrderStatusEnum) -> int:
            """Record order-row update step after terminal evidence."""
            assert db_order_id == 5
            assert status is ExchangeOrderStatusEnum.CANCELED
            steps.append("order_update")
            return 6

        async def publish_bus(_topic: str, _payload: object) -> None:
            """Model a dedup marker set during publish before correlation maps are dropped."""
            assert _CANCEL_CID in ex.pending_orders
            ex._unrecorded_order_terminal_dropped_cids.add(_CANCEL_CID)
            steps.append("publish")

        repo.insert_order_terminal_once = AsyncMock(side_effect=record_terminal)
        client._log_order_update_to_db = AsyncMock(side_effect=update_order_row)
        assert ex.msg_publisher is not None
        ex.msg_publisher.send = AsyncMock(side_effect=publish_bus)

        result = await ex._handle_cancellation(
            _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
        )

        assert result is True
        assert steps == ["record", "order_update", "publish"]
        assert _CANCEL_CID not in ex.pending_orders
        assert _CANCEL_CID not in ex._unrecorded_order_terminal_dropped_cids
        assert "ex-cancel" not in ex.client_by_exchange

        non_cancel = ExecutionUpdate(
            order_id="ex-other",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=datetime(2026, 11, 11, tzinfo=UTC),
        )
        assert await ex._handle_cancellation(non_cancel, "ex-other", "cid-other", "paper") is False

    @pytest.mark.asyncio
    async def test_metadata_lookup_failure_holds_and_skips_downstream_then_retries(self) -> None:
        """Hold without ``strategy_tag`` when metadata fails, then retry cleanly.

        Given: a tracked order whose ``_order_terminal_metadata`` lookup raises,
        When: ``_handle_cancellation`` runs and then ``_retry_unrecorded_order_terminals`` runs,
        Then: the terminal is held without ``strategy_tag``, Order update and bus
            publish are skipped, correlation maps remain intact, and the retry
            resolves metadata from the durable command and writes ``order_terminal``.
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        original_lookup = ex._order_terminal_metadata
        ex._order_terminal_metadata = AsyncMock(side_effect=RuntimeError("ambiguous command"))

        result = await ex._handle_cancellation(
            _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
        )

        assert result is True
        held = ex._unrecorded_order_terminals[_CANCEL_CID]
        assert "strategy_tag" not in held
        assert held["event_type"] == "order_terminal"
        assert held["instrument"] == "BTC-USD"
        assert held["exchange_order_id"] == "ex-cancel"
        assert held["status"] == "canceled"
        repo.insert_order_terminal_once.assert_not_awaited()
        client._log_order_update_to_db.assert_not_awaited()
        assert ex.msg_publisher is not None
        ex.msg_publisher.send.assert_not_awaited()
        assert _CANCEL_CID in ex.pending_orders
        assert "ex-cancel" in ex.client_by_exchange

        ex._order_terminal_metadata = original_lookup
        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "accepted"}
        )

        await ex._retry_unrecorded_order_terminals()

        assert ex._unrecorded_order_terminals == {}
        repo.insert_order_terminal_once.assert_awaited_once()
        written = repo.insert_order_terminal_once.await_args.args[0]
        assert written["shard_key"] == "paper.BTC-USD.paper.scalp"
        assert written["status"] == "canceled"

    @pytest.mark.asyncio
    async def test_record_failure_holds_skips_order_update_and_converges_on_recon(self) -> None:
        """Hold on write failure without updating Order row, then converge on recon.

        Given: a tracked order whose first ``insert_order_terminal_once`` raises,
        When: ``_handle_cancellation`` runs and then a reconciliation cycle runs,
        Then: while held the Order row is NOT updated, no bus event publishes,
            and correlation maps remain; on the recon cycle the retry records
            ``order_terminal``, disappeared-order recon re-runs ``_handle_cancellation``,
            updates the Order row to ``CANCELED``, publishes, and clears maps.
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        recorded_rows: list[VenueEventInsertRow] = []

        async def flaky_insert(row: VenueEventInsertRow) -> bool:
            """Fail first insert, then insert once idempotently."""
            if not recorded_rows and repo.insert_order_terminal_once.await_count == 1:
                raise RuntimeError("transient db error")
            if any(r["client_order_id"] == row["client_order_id"] for r in recorded_rows):
                return False
            recorded_rows.append(row)
            return True

        repo.insert_order_terminal_once = AsyncMock(side_effect=flaky_insert)

        result = await ex._handle_cancellation(
            _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
        )

        assert result is True
        held = ex._unrecorded_order_terminals[_CANCEL_CID]
        assert held["strategy_tag"] == "scalp"
        assert held["status"] == "canceled"
        client._log_order_update_to_db.assert_not_awaited()
        assert ex.msg_publisher is not None
        ex.msg_publisher.send.assert_not_awaited()
        assert _CANCEL_CID in ex.pending_orders
        assert "ex-cancel" in ex.client_by_exchange

        await ex._reconcile_with_exchange_unlocked()

        assert ex._unrecorded_order_terminals == {}
        assert len(recorded_rows) == 1
        assert recorded_rows[0]["status"] == "canceled"
        assert recorded_rows[0]["shard_key"] == "paper.BTC-USD.paper.scalp"
        client._log_order_update_to_db.assert_awaited_once_with(
            db_order_id=5, status=ExchangeOrderStatusEnum.CANCELED
        )
        ex.msg_publisher.send.assert_awaited_once()
        assert _CANCEL_CID not in ex.pending_orders
        assert "ex-cancel" not in ex.client_by_exchange

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [SQLAlchemyError, RuntimeError], ids=["none", "raised"])
    async def test_failed_stream_row_update_retries_without_republishing_terminal(
        self,
        requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str],
        error: type[Exception],
    ) -> None:
        """Publish after durable evidence despite the row failure, then retry only projection."""
        repository, ex, shard_key = requested_cancel_book
        holder = ex.pending_orders[_CANCEL_CID]
        with patch("snapper.application.engine.trader.get_repository", return_value=repository):
            trader = TraderCoordinator()
        assert ex.msg_publisher is not None
        engine = TradingEngineService("BTC-USD", ex.msg_publisher, strategy_tag="scalp")
        trader.engines[shard_key] = engine
        assert engine.rearm_pending_intent(_CANCEL_CID)
        publish = AsyncMock(wraps=trader._handle_order_event)
        ex.msg_publisher.send = publish

        with patch.object(repository, "update_order", side_effect=error("write unavailable")):
            assert await ex._handle_cancellation(
                _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
            )

        assert ex.pending_orders[_CANCEL_CID] is holder
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        assert await repository.has_venue_event(_CANCEL_CID, "order_terminal")
        active = await repository.get_active_orders_for_recovery(
            "paper", datetime.now(UTC), _REQUESTED_CANCEL_WALLET
        )
        assert [(row["client_order_id"], row["status"]) for row in active] == [
            (_CANCEL_CID, "open")
        ]
        publish.assert_awaited_once()
        assert not engine.order_in_flight
        assert engine.rearm_pending_intent("newer-order")

        await ex._reconcile_with_exchange()

        publish.assert_awaited_once()
        assert engine.pending_client_order_id == "newer-order"
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}
        await _assert_requested_cancel_durable_state(repository, shard_key, terminal=True)

    @pytest.mark.asyncio
    async def test_failed_stream_projection_and_publish_are_retried_on_recon(self) -> None:
        """A failed send leaves the terminal eligible for notification on the row retry."""
        ex, _, client = _stream_evidence_executor()
        client._log_order_update_to_db = AsyncMock(side_effect=[None, 6])
        assert ex.msg_publisher is not None
        publish = AsyncMock(side_effect=[RuntimeError("publisher unavailable"), None])
        ex.msg_publisher.send = publish

        assert await ex._handle_cancellation(
            _stream_execution_update(), "ex-cancel", _CANCEL_CID, "paper"
        )
        assert _CANCEL_CID in ex.pending_orders
        publish.assert_awaited_once()

        await ex._reconcile_with_exchange()

        assert publish.await_count == 2
        assert client._log_order_update_to_db.await_count == 2
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_stream_terminal_publish_cancelled_after_row_commit_reenters_safely(
        self, requested_cancel_book: tuple[SQLAlchemyRepository, MergedDummyExecutor, str]
    ) -> None:
        """An interrupted stream publish propagates without applying the row update twice."""
        repository, ex, shard_key = requested_cancel_book
        assert ex.msg_publisher is not None
        publish = AsyncMock(side_effect=[asyncio.CancelledError(), None])
        ex.msg_publisher.send = publish

        with patch.object(repository, "update_order", wraps=repository.update_order) as project:
            with pytest.raises(asyncio.CancelledError):
                await ex._handle_cancellation(
                    _stream_execution_update(), "ex-cancel", _CANCEL_CID, "paper"
                )
            project.assert_awaited_once()
            assert _CANCEL_CID in ex.pending_orders
            assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
            await _assert_requested_cancel_durable_state(repository, shard_key, terminal=True)

            await ex._reconcile_with_exchange()

        project.assert_awaited_once()
        assert publish.await_count == 2
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_native_stream_terminal_retries_row_without_duplicate_publish(self) -> None:
        """Retry stream-confirmed expiry before inventory without re-querying the order."""
        ex, repo, _ = _stream_evidence_executor(exchange="kraken_futures")
        client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        client.repository = repo
        client._tracker = ex._tracker
        client._log_order_update_to_db = AsyncMock(side_effect=[None, 6])
        ex.exchange_client = client
        ex._recover_native_inventory_orders = AsyncMock()
        assert ex.msg_publisher is not None

        assert await ex._handle_cancellation(
            _stream_execution_update("expired"), "ex-cancel", _CANCEL_CID, "kraken_futures"
        )
        assert _CANCEL_CID in ex.pending_orders
        assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
        ex.msg_publisher.send.assert_awaited_once()

        await ex._reconcile_with_exchange()

        assert client._log_order_update_to_db.await_args_list == [
            call(db_order_id=5, status=ExchangeOrderStatusEnum.EXPIRED),
            call(db_order_id=5, status=ExchangeOrderStatusEnum.EXPIRED),
        ]
        client.get_order.assert_not_awaited()
        ex.msg_publisher.send.assert_awaited_once()
        ex._recover_native_inventory_orders.assert_awaited_once()
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_native_cancel_replay_preserves_partial_fill_and_fee(self) -> None:
        """A native cancel replay retries the row without booking the prior partial again."""
        ex = KrakenFuturesOrderExecutor()
        ex.running = True
        order = make_order(client_order_id=_CANCEL_CID, exchange="kraken_futures", mode="live")
        ex.pending_orders[_CANCEL_CID] = base_module.PendingOrderState(
            request=order, db_order_id=5, order_public_id="ord-pub-1", exchange_order_id="ex-cancel"
        )
        ex.client_by_exchange["ex-cancel"] = _CANCEL_CID
        repo = AsyncMock(spec=SQLAlchemyRepository)
        repo.get_fill_venue_events_for_order_identity.return_value = []
        repo.insert_order_terminal_once.side_effect = [True, False, False, False]
        ex.repository = repo
        client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        client.repository = repo
        client._tracker = ex._tracker
        client._log_order_update_to_db.side_effect = [6, None, None, None, 7]
        ex.exchange_client = client
        publisher = MagicMock(spec=MessagePublisher)
        publish = cast(AsyncMock, publisher.send)
        ex.msg_publisher = publisher

        partial = ExecutionUpdate(
            order_id="ex-cancel",
            exec_type="trade",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.PARTIALLY_FILLED,
            timestamp=datetime(2026, 11, 11, tzinfo=UTC),
            exec_id="native-partial-fill",
            last_qty=0.4,
            last_price=50_000.0,
            fee_usd_equiv=1.25,
        )
        terminal = _stream_execution_update()
        terminal.cum_qty = 0.4
        terminal.fees = [ExecutionFeeBreakdown(asset="USD", quantity=1.25)]
        await ex._process_execution(partial)
        await ex._process_execution(terminal)

        assert ex.pending_orders[_CANCEL_CID].stream_terminal_pending is terminal
        with patch.object(
            ex, "_recover_native_inventory_orders", new_callable=AsyncMock
        ) as inventory:
            for _ in range(2):
                await ex._reconcile_with_exchange()
                assert ex.pending_orders[_CANCEL_CID].stream_terminal_pending is terminal
                assert ex.client_by_exchange["ex-cancel"] == _CANCEL_CID
            await ex._reconcile_with_exchange()

        fill_projection, *terminal_projections = client._log_order_update_to_db.await_args_list
        assert fill_projection == call(
            db_order_id=5, status=ExchangeOrderStatusEnum.OPEN, filled_size=0.4, average_price=None
        )
        assert (
            terminal_projections
            == [call(db_order_id=6, status=ExchangeOrderStatusEnum.CANCELED)] * 4
        )
        repo.insert_venue_event.assert_awaited_once()
        fill_insert = repo.insert_venue_event.await_args
        assert fill_insert is not None
        fill_row = cast(VenueEventInsertRow, fill_insert.args[0])
        assert (fill_row["event_type"], fill_row["fill_size"]) == ("fill_observed", 0.4)
        assert (fill_row["fee"], fill_row["fee_asset"]) == (1.25, "USD")
        client._log_execution_to_db.assert_awaited_once_with(
            order_public_id="ord-pub-1",
            execution=partial,
            wallet_public_id="",
            operator_public_id=None,
            delta_size=0.4,
            delta_price=50_000.0,
            fee=1.25,
            fee_asset="USD",
            status=FillStatusEnum.PARTIAL,
        )
        assert publish.await_count == 2
        fill_publish, terminal_publish = publish.await_args_list
        fill, event = fill_publish.args[1], terminal_publish.args[1]
        assert isinstance(fill, ExecutionData)
        assert (fill.last_size, fill.fee, fill.fee_asset) == (0.4, 1.25, "USD")
        assert isinstance(event, OrderEventData) and event.event == OrderEventEnum.CANCELLED
        assert terminal_publish.args[0] == "orders.events.kraken_futures.BTC-USD.cancelled"
        assert inventory.await_count == 3
        assert ex.pending_orders == {}
        assert ex.client_by_exchange == {}

    @pytest.mark.asyncio
    async def test_expired_record_failure_holds_expired_status_and_retries(self) -> None:
        """Hold ``expired`` terminals with their exact status and record on retry.

        Given: a tracked order receiving an ``expired`` execution whose insert fails,
        When: ``_handle_cancellation`` runs and then ``_retry_unrecorded_order_terminals`` runs,
        Then: ``Order`` row is not updated to ``EXPIRED`` while held, and the retry
            writes ``order_terminal`` with status ``expired``.
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        repo.insert_order_terminal_once = AsyncMock(side_effect=[RuntimeError("db down"), True])

        result = await ex._handle_cancellation(
            _stream_execution_update("expired"), "ex-cancel", _CANCEL_CID, "paper"
        )

        assert result is True
        assert ex._unrecorded_order_terminals[_CANCEL_CID]["status"] == "expired"
        client._log_order_update_to_db.assert_not_awaited()

        await ex._retry_unrecorded_order_terminals()

        assert ex._unrecorded_order_terminals == {}
        row = repo.insert_order_terminal_once.await_args_list[1].args[0]
        assert row["status"] == "expired"

    @pytest.mark.asyncio
    async def test_cancelled_error_propagates_and_is_never_held(self) -> None:
        """Propagate ``asyncio.CancelledError`` from metadata or record without holding.

        Given: tracked orders where ``_order_terminal_metadata`` or
            ``_record_order_terminal_once`` raises ``asyncio.CancelledError``,
        When: ``_handle_cancellation`` runs,
        Then: ``CancelledError`` propagates, nothing is held in
            ``_unrecorded_order_terminals``, and no downstream update or pop runs.
        """
        ex_meta, _, client_meta = _stream_evidence_executor(exchange="paper", tracked=True)
        ex_meta._order_terminal_metadata = AsyncMock(side_effect=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await ex_meta._handle_cancellation(
                _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
            )

        assert ex_meta._unrecorded_order_terminals == {}
        client_meta._log_order_update_to_db.assert_not_awaited()
        assert ex_meta.msg_publisher is not None
        ex_meta.msg_publisher.send.assert_not_awaited()
        assert _CANCEL_CID in ex_meta.pending_orders
        assert "ex-cancel" in ex_meta.client_by_exchange

        ex_rec, _, client_rec = _stream_evidence_executor(exchange="paper", tracked=True)
        ex_rec._record_order_terminal_once = AsyncMock(side_effect=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await ex_rec._handle_cancellation(
                _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
            )

        assert ex_rec._unrecorded_order_terminals == {}
        client_rec._log_order_update_to_db.assert_not_awaited()
        assert ex_rec.msg_publisher is not None
        ex_rec.msg_publisher.send.assert_not_awaited()
        assert _CANCEL_CID in ex_rec.pending_orders
        assert "ex-cancel" in ex_rec.client_by_exchange

    @pytest.mark.asyncio
    async def test_eviction_and_drop_paths_emit_warn_metric_and_heartbeat_counter(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Emit WARN log + drop counter on eviction, incomplete-id drop, and shutdown drop.

        Given: an executor with retry map limit 2 and a SQL repository,
        When: (1) a third hold evicts the oldest entry, (2) retry drops an entry
            with incomplete identifiers, and (3) ``stop()`` drops a remaining entry,
        Then: each drop increments ``unrecorded_order_terminal_drop_count``, emits
            a WARN log referencing ``Order terminal without order_terminal evidence``
            and G3-C ``snapper repair-cancel-targets``, and heartbeat ``meta`` exposes
            the counter; an already-recorded ``False`` return does NOT increment it.
        """
        monkeypatch.setattr(base_module, "_UNRECORDED_ORDER_TERMINAL_LIMIT", 2)
        ex, repo, _ = _stream_evidence_executor(exchange="kraken", tracked=False)
        with (
            patch.object(base_module.logger, "warning") as warning_mock,
            patch.object(base_module.logger, "critical"),
        ):
            for cid in ("cid-1", "cid-2", "cid-3"):
                ex._hold_unrecorded_order_terminal(
                    cid,
                    {
                        "event_type": "order_terminal",
                        "exchange_name": "kraken",
                        "instrument": "BTC-USD",
                        "exchange_order_id": f"ex-{cid}",
                        "client_order_id": cid,
                        "status": "canceled",
                    },
                    "kraken",
                )

            assert ex.unrecorded_order_terminal_drop_count == 1
            assert any(
                "Order terminal without order_terminal evidence" in call.args[0]
                and "cid-1" in call.args[0]
                and "G3-C" in call.args[0]
                and "snapper repair-cancel-targets" in call.args[0]
                for call in warning_mock.call_args_list
            )

            ex._unrecorded_order_terminals.clear()
            ex._unrecorded_order_terminals["cid-already"] = {
                "event_type": "order_terminal",
                "exchange_name": "kraken",
                "instrument": "BTC-USD",
                "client_order_id": "cid-already",
                "status": "canceled",
                "strategy_tag": None,
            }
            repo.insert_order_terminal_once = AsyncMock(return_value=False)
            await ex._retry_unrecorded_order_terminals()
            assert ex.unrecorded_order_terminal_drop_count == 1

            ex._unrecorded_order_terminals["cid-bad"] = {
                "event_type": "order_terminal",
                "exchange_name": "kraken",
                "exchange_order_id": "ex-bad",
                "client_order_id": "cid-bad",
                "status": "canceled",
                "strategy_tag": None,
            }
            await ex._retry_unrecorded_order_terminals()
            assert ex.unrecorded_order_terminal_drop_count == 2
            assert any("cid-bad" in call.args[0] for call in warning_mock.call_args_list)

            ex._unrecorded_order_terminals["cid-stop"] = {
                "event_type": "order_terminal",
                "exchange_name": "kraken",
                "instrument": "BTC-USD",
                "exchange_order_id": "ex-stop",
                "client_order_id": "cid-stop",
                "status": "canceled",
            }
            await ex.stop()
            assert ex._unrecorded_order_terminals == {}
            assert ex.unrecorded_order_terminal_drop_count == 3
            assert any("cid-stop" in call.args[0] for call in warning_mock.call_args_list)

        ex.running = True
        ex.settings = SimpleNamespace(
            zmq_heartbeat_interval_ms=1,
            zmq_broker_xsub="xsub",
            zmq_broker_xpub="xpub",
        )
        captured_frames: list[HeartbeatData] = []

        async def capture_hb(_topic: str, message: HeartbeatData) -> None:
            """Capture one heartbeat frame and stop loop."""
            captured_frames.append(message)
            ex.running = False

        ex._publish_heartbeat = AsyncMock(side_effect=capture_hb)

        async def fast_sleep(_delay: float) -> None:
            """Yield without waiting during heartbeat loop test."""
            return None

        monkeypatch.setattr(
            base_module,
            "asyncio",
            SimpleNamespace(sleep=fast_sleep, timeout=asyncio.timeout),
        )
        await ex._heartbeat_loop()
        assert len(captured_frames) == 1
        assert captured_frames[0].meta["unrecorded_order_terminal_drop_count"] == 3

    @pytest.mark.asyncio
    async def test_crash_after_order_terminal_before_order_update_converges_end_to_end(
        self, tmp_path: Path
    ) -> None:
        """Converge fold, G2 cancel retirement, and recovery if Order update crashes.

        Given: an active Order, accepted create command, dispatched cancel command,
            and ``order_accepted`` event in SQLite where ``_handle_cancellation``
            commits ``order_terminal`` and then fails before updating the Order row,
        When: ``ReconciliationLoop`` runs a cycle and a restarted executor runs
            ``_recover_pending_orders``,
        Then: fold + G2 advance both commands from ``order_terminal`` even while
            the Order row is still ``open``, and recovery re-enters
            ``_handle_cancellation`` idempotently (no second terminal row),
            updates the Order row to ``canceled``, publishes the stream terminal,
            and leaves zero active orders for recovery.
        """
        repository = SQLAlchemyRepository(
            f"sqlite+aiosqlite:///{tmp_path / 'cancel_evidence_first.db'}"
        )
        await repository.create_all()
        try:
            now = datetime.now(UTC) - timedelta(minutes=5)
            wallet_pid = "00000000-0000-7000-8000-000000000001"
            db_order_id, order_public_id, shard_key = await _seed_open_order_and_commands(
                repository, wallet_pid, now
            )

            ex1, client1 = _build_paper_executor_for_repo(repository, wallet_pid)
            client1._log_order_update_to_db = AsyncMock(side_effect=asyncio.CancelledError())
            order = make_order(
                client_order_id=_CANCEL_CID,
                exchange="paper",
                mode="paper",
                instrument="BTC-USD",
                wallet_public_id=wallet_pid,
            )
            order.strategy_tag = "scalp"
            ex1.pending_orders[_CANCEL_CID] = base_module.PendingOrderState(
                request=order,
                db_order_id=db_order_id,
                order_public_id=order_public_id,
                exchange_order_id="ex-cancel",
            )
            ex1.client_by_exchange["ex-cancel"] = _CANCEL_CID

            with pytest.raises(asyncio.CancelledError):
                await ex1._handle_cancellation(
                    _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
                )

            assert ex1.msg_publisher is not None
            ex1.msg_publisher.send.assert_not_awaited()
            assert _CANCEL_CID in ex1.pending_orders
            events_mid = await repository.get_venue_events_after(shard_key, 0)
            terminals_mid = [e for e in events_mid if e["event_type"] == "order_terminal"]
            assert len(terminals_mid) == 1
            active_orders_mid = await repository.get_active_orders_for_recovery(
                exchange="paper", as_of=datetime.now(UTC), wallet_public_id=wallet_pid
            )
            assert len(active_orders_mid) == 1
            assert active_orders_mid[0]["status"] == "open"

            await ReconciliationLoop(
                exchange_name="paper",
                repository=repository,
                trade_service=MagicMock(spec=TradeService),
            )._reconcile_cycle()

            folded_create = await repository.get_active_create_command_by_client_order_id(
                _CANCEL_CID, "paper"
            )
            assert folded_create is not None
            assert folded_create["status"] == "cancelled"
            assert (
                await repository.get_active_commands_for_exchange("paper", as_of=datetime.now(UTC))
                == []
            )

            ex2, client2 = _build_paper_executor_for_repo(repository, wallet_pid)
            pub2 = AsyncMock()
            pub2.send = AsyncMock()
            ex2.msg_publisher = pub2
            client2.get_orders = AsyncMock(return_value=[])
            client2.get_order = AsyncMock(
                return_value=ExchangeOrderSnapshot(
                    id="ex-cancel",
                    client_order_id=_CANCEL_CID,
                    symbol="BTC-USD",
                    side=OrderSideEnum.BUY,
                    type=ExchangeOrderTypeEnum.LIMIT,
                    status=ExchangeOrderStatusEnum.CANCELED,
                    amount=1.0,
                    filled=0.0,
                    remaining=1.0,
                    price=50000.0,
                    timestamp=now.timestamp(),
                )
            )
            ex2.exchange_client = client2

            await ex2._recover_pending_orders("paper")

            events_after = await repository.get_venue_events_after(shard_key, 0)
            terminals_after = [e for e in events_after if e["event_type"] == "order_terminal"]
            assert len(terminals_after) == 1
            active_orders_after = await repository.get_active_orders_for_recovery(
                exchange="paper", as_of=datetime.now(UTC), wallet_public_id=wallet_pid
            )
            assert active_orders_after == []
            assert ex2.pending_orders == {}
            assert ex2.client_by_exchange == {}
            pub2.send.assert_awaited_once()
        finally:
            await repository.engine.dispose()

    @pytest.mark.asyncio
    async def test_empty_instrument_on_sql_repo_holds_skips_order_update_and_warns_when_unresolvable(
        self,
    ) -> None:
        """Hold when empty instrument yields None row; warn once retry cannot resolve.

        Given: a tracked order with an empty instrument on a ``SQLAlchemyRepository``
            where no durable create command is initially resolvable,
        When: ``_handle_cancellation`` runs and then ``_retry_unrecorded_order_terminals``
            runs once while unresolvable, and a second case later resolves from
            a durable create command,
        Then: ``_handle_cancellation`` does not record or update the ``Order`` row,
            holds the entry without ``strategy_tag``, increments the WARN drop metric
            on an unresolvable retry, and heals cleanly when the retry finds a
            create command.
        """
        ex_drop, repo_drop, client_drop = _stream_evidence_executor(exchange="paper", tracked=True)
        ex_drop.pending_orders[_CANCEL_CID].request.instrument = ""

        with (
            patch.object(base_module.logger, "error"),
            patch.object(base_module.logger, "critical"),
            patch.object(base_module.logger, "warning") as warning_mock,
        ):
            result = await ex_drop._handle_cancellation(
                _stream_execution_update("canceled", symbol=""),
                "ex-cancel",
                _CANCEL_CID,
                "paper",
            )

            assert result is True
            repo_drop.insert_order_terminal_once.assert_not_awaited()
            client_drop._log_order_update_to_db.assert_not_awaited()
            assert ex_drop.msg_publisher is not None
            ex_drop.msg_publisher.send.assert_not_awaited()
            assert _CANCEL_CID in ex_drop.pending_orders
            assert "ex-cancel" in ex_drop.client_by_exchange
            held = ex_drop._unrecorded_order_terminals[_CANCEL_CID]
            assert "strategy_tag" not in held
            assert ex_drop.unrecorded_order_terminal_drop_count == 0

            await ex_drop._retry_unrecorded_order_terminals()

        assert ex_drop._unrecorded_order_terminals == {}
        assert ex_drop.unrecorded_order_terminal_drop_count == 1
        assert any(
            "Order terminal without order_terminal evidence" in call.args[0]
            and _CANCEL_CID in call.args[0]
            and "G3-C" in call.args[0]
            and "snapper repair-cancel-targets" in call.args[0]
            for call in warning_mock.call_args_list
        )

        ex_heal, repo_heal, client_heal = _stream_evidence_executor(exchange="paper", tracked=True)
        ex_heal.pending_orders[_CANCEL_CID].request.instrument = ""
        with (
            patch.object(base_module.logger, "error"),
            patch.object(base_module.logger, "critical"),
        ):
            await ex_heal._handle_cancellation(
                _stream_execution_update("canceled", symbol=""),
                "ex-cancel",
                _CANCEL_CID,
                "paper",
            )
        assert _CANCEL_CID in ex_heal._unrecorded_order_terminals
        client_heal._log_order_update_to_db.assert_not_awaited()

        repo_heal.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "accepted"}
        )
        await ex_heal._retry_unrecorded_order_terminals()

        assert ex_heal._unrecorded_order_terminals == {}
        assert ex_heal.unrecorded_order_terminal_drop_count == 0
        repo_heal.insert_order_terminal_once.assert_awaited_once()
        healed_row = repo_heal.insert_order_terminal_once.await_args.args[0]
        assert healed_row["instrument"] == "BTC-USD"
        assert healed_row["shard_key"] == "paper.BTC-USD.paper.scalp"

    @pytest.mark.asyncio
    async def test_existing_terminal_false_return_still_updates_order_and_clears_maps(
        self,
    ) -> None:
        """Proceed when SQL ``insert_order_terminal_once`` returns ``False`` for existing row.

        Given: a tracked order with complete identifiers on a ``SQLAlchemyRepository``
            whose ``insert_order_terminal_once`` returns ``False`` because durable
            ``order_terminal`` evidence already exists,
        When: ``_handle_cancellation`` handles a ``canceled`` frame,
        Then: nothing is held or flagged as dropped, the ``Order`` row updates to
            ``CANCELED``, the stream terminal publishes, and tracking maps clear.
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        repo.insert_order_terminal_once = AsyncMock(return_value=False)

        result = await ex._handle_cancellation(
            _stream_execution_update("canceled"), "ex-cancel", _CANCEL_CID, "paper"
        )

        assert result is True
        repo.insert_order_terminal_once.assert_awaited_once()
        assert ex._unrecorded_order_terminals == {}
        assert ex.unrecorded_order_terminal_drop_count == 0
        client._log_order_update_to_db.assert_awaited_once_with(
            db_order_id=5, status=ExchangeOrderStatusEnum.CANCELED
        )
        assert ex.msg_publisher is not None
        ex.msg_publisher.send.assert_awaited_once()
        assert _CANCEL_CID not in ex.pending_orders
        assert "ex-cancel" not in ex.client_by_exchange

    @pytest.mark.asyncio
    async def test_record_venue_event_with_empty_instrument_still_records_row(self) -> None:
        """Keep shared ``_record_venue_event`` accepting empty-string instruments as on master.

        Given: an executor wired to a ``SQLAlchemyRepository`` and a non-terminal
            ``fill_observed`` event whose ``instrument`` is ``""``,
        When: ``_record_venue_event`` is called,
        Then: ``_venue_event_row`` still builds the row (None-only validation) and
            ``insert_venue_event`` is awaited once.
        """
        ex, repo, _ = _stream_evidence_executor(exchange="kraken", tracked=False)
        repo.insert_venue_event = AsyncMock(return_value=1)

        await ex._record_venue_event(
            {
                "event_type": "fill_observed",
                "exchange_name": "kraken",
                "instrument": "",
                "client_order_id": _CANCEL_CID,
            }
        )

        repo.insert_venue_event.assert_awaited_once()
        written_row = repo.insert_venue_event.await_args.args[0]
        assert written_row["event_type"] == "fill_observed"
        assert written_row["instrument"] == ""
        assert written_row["shard_key"] == "kraken..live"

    @pytest.mark.asyncio
    async def test_permanent_unresolvable_loop_warns_and_counts_once_per_episode(self) -> None:
        """Deduplicate WARN and drop counter per cid per episode while keeping tracking intact.

        Given: a tracked order with permanently empty instrument across 3
            reconciliation cycles,
        When: ``_handle_cancellation`` holds and ``_reconcile_with_exchange_unlocked``
            runs 3 cycles, then retry resolves cleanly for that cid, and a new
            unresolvable failure happens for the same cid,
        Then: the 3 stuck recon cycles emit exactly one G3-C WARN and
            ``drop_count == 1`` while keeping the order tracked; healing clears
            the episode set so a new failure for the same cid WARNs and counts
            again (``drop_count == 2``).
        """
        ex, repo, client = _stream_evidence_executor(exchange="paper", tracked=True)
        ex.pending_orders[_CANCEL_CID].request.instrument = ""
        client.get_order = AsyncMock(
            return_value=ExchangeOrderSnapshot(
                id="ex-cancel",
                client_order_id=_CANCEL_CID,
                symbol="",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                status=ExchangeOrderStatusEnum.CANCELED,
                amount=1.0,
                filled=0.0,
                remaining=1.0,
                price=50000.0,
                timestamp=1700000000.0,
            )
        )

        with (
            patch.object(base_module.logger, "critical"),
            patch.object(base_module.logger, "warning") as warning_mock,
        ):
            await ex._handle_cancellation(
                _stream_execution_update("canceled", symbol=""),
                "ex-cancel",
                _CANCEL_CID,
                "paper",
            )
            for _ in range(3):
                await ex._reconcile_with_exchange_unlocked()

        episode_one_warns = [
            call.args[0]
            for call in warning_mock.call_args_list
            if "Order terminal without order_terminal evidence" in call.args[0]
        ]
        assert len(episode_one_warns) == 1
        assert ex.unrecorded_order_terminal_drop_count == 1
        assert _CANCEL_CID in ex._unrecorded_order_terminal_dropped_cids
        assert _CANCEL_CID in ex.pending_orders
        assert "ex-cancel" in ex.client_by_exchange
        assert _CANCEL_CID in ex._unrecorded_order_terminals
        client._log_order_update_to_db.assert_not_awaited()

        repo.get_active_create_command_by_client_order_id = AsyncMock(
            return_value={"shard_key": "paper.BTC-USD.paper.scalp", "status": "accepted"}
        )
        await ex._retry_unrecorded_order_terminals()

        assert _CANCEL_CID not in ex._unrecorded_order_terminal_dropped_cids
        assert ex.unrecorded_order_terminal_drop_count == 1
        repo.insert_order_terminal_once.assert_awaited_once()

        repo.get_active_create_command_by_client_order_id = AsyncMock(return_value=None)
        ex._unrecorded_order_terminals[_CANCEL_CID] = {
            "event_type": "order_terminal",
            "exchange_name": "paper",
            "instrument": "",
            "exchange_order_id": "ex-cancel",
            "client_order_id": _CANCEL_CID,
            "status": "canceled",
        }
        with (
            patch.object(base_module.logger, "critical"),
            patch.object(base_module.logger, "warning") as warning_mock_ep2,
        ):
            await ex._retry_unrecorded_order_terminals()

        episode_two_warns = [
            call.args[0]
            for call in warning_mock_ep2.call_args_list
            if "Order terminal without order_terminal evidence" in call.args[0]
        ]
        assert len(episode_two_warns) == 1
        assert ex.unrecorded_order_terminal_drop_count == 2
        assert _CANCEL_CID in ex._unrecorded_order_terminal_dropped_cids

    @pytest.mark.asyncio
    async def test_eviction_and_stop_bound_episode_set_and_count_correctly(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep dropped-episode set bounded on eviction and cleared cleanly on stop.

        Given: a tracked order already dropped once in its current episode, an
            untracked order evicted from a bounded retry map, and another held
            entry pending at shutdown,
        When: tracked eviction occurs (without double-counting), untracked eviction
            occurs, and ``stop()`` runs,
        Then: ``drop_count`` counts each distinct episode once without leaving
            untracked orphans on eviction, and ``stop()`` counts only newly
            dropped entries and empties ``_unrecorded_order_terminal_dropped_cids``.
        """
        monkeypatch.setattr(base_module, "_UNRECORDED_ORDER_TERMINAL_LIMIT", 2)
        ex, _, _ = _stream_evidence_executor(exchange="kraken", tracked=True)
        ex.pending_orders[_CANCEL_CID].request.instrument = ""

        with (
            patch.object(base_module.logger, "critical"),
            patch.object(base_module.logger, "warning"),
        ):
            await ex._handle_cancellation(
                _stream_execution_update("canceled", symbol=""),
                "ex-cancel",
                _CANCEL_CID,
                "kraken",
            )
            await ex._retry_unrecorded_order_terminals()
            assert ex.unrecorded_order_terminal_drop_count == 1
            assert ex._unrecorded_order_terminal_dropped_cids == {_CANCEL_CID}

            await ex._handle_cancellation(
                _stream_execution_update("canceled", symbol=""),
                "ex-cancel",
                _CANCEL_CID,
                "kraken",
            )
            for cid in ("cid-untracked-1", "cid-untracked-2"):
                ex._hold_unrecorded_order_terminal(
                    cid,
                    {
                        "event_type": "order_terminal",
                        "exchange_name": "kraken",
                        "instrument": "BTC-USD",
                        "client_order_id": cid,
                        "status": "canceled",
                    },
                    "kraken",
                )

            assert ex.unrecorded_order_terminal_drop_count == 1
            assert ex._unrecorded_order_terminal_dropped_cids == {_CANCEL_CID}

            ex._hold_unrecorded_order_terminal(
                "cid-untracked-3",
                {
                    "event_type": "order_terminal",
                    "exchange_name": "kraken",
                    "instrument": "BTC-USD",
                    "client_order_id": "cid-untracked-3",
                    "status": "canceled",
                },
                "kraken",
            )
            assert ex.unrecorded_order_terminal_drop_count == 2
            assert ex._unrecorded_order_terminal_dropped_cids == {_CANCEL_CID}

            await ex.stop()

        assert ex.unrecorded_order_terminal_drop_count == 4
        assert ex._unrecorded_order_terminals == {}
        assert ex._unrecorded_order_terminal_dropped_cids == set()

        await ex._handle_cancellation(
            _stream_execution_update("canceled", symbol="BTC-USD"),
            "ex-cancel",
            _CANCEL_CID,
            "kraken",
        )
        assert ex._unrecorded_order_terminal_dropped_cids == set()


def _report_cancel_fill(client: MagicMock, filled: float) -> None:
    """Make the venue confirm the cancel with a proven final quantity."""
    client.cancel_order.return_value = SimpleNamespace(
        status=ExchangeOrderStatusEnum.CANCELED,
        amount=1.0,
        filled=filled,
        remaining=1.0 - filled,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("ambiguous", [False, True])
async def test_partial_cancel_preserves_order_for_fill_reconciliation(ambiguous: bool) -> None:
    """Verify reconciliation can book a missing REST cancel fill.

    Given: A tracked live order whose cancel result reports a partial fill,
    When: REST confirms it directly or through an ambiguous-cancel read-back,
    Then: The active row and correlation survive for reconciliation to book the fill.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    pending = ex.pending_orders[_CANCEL_CID]
    snapshot = ExchangeOrderSnapshot(
        id="ex-cancel",
        client_order_id=_CANCEL_CID,
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=100.0,
        status=ExchangeOrderStatusEnum.CANCELED,
        filled=0.5,
        remaining=0.5,
        timestamp=datetime.now(UTC).timestamp(),
        fee=0.01,
        fee_currency="USD",
    )
    ex.exchange_client.cancel_order.return_value = snapshot
    if ambiguous:
        ex.exchange_client.cancel_order.side_effect = AmbiguousOrderCancelError("unknown")
    ex.exchange_client.get_order = AsyncMock(return_value=snapshot)
    cancel = _cancel_request(exchange="kraken")
    await ex._process_cancel(cancel)
    ex.msg_publisher.send.assert_not_awaited()
    repo.insert_order_terminal_once.assert_not_awaited()
    assert ex.pending_orders[_CANCEL_CID] is pending
    await ex._reconcile_tracked_orders("kraken", {})
    fill, terminal = [entry.args[1] for entry in ex.msg_publisher.send.await_args_list]
    assert isinstance(fill, ExecutionData) and fill.last_size == 0.5
    assert isinstance(terminal, OrderEventData)
    assert terminal.cumulative_filled_quantity == 0.5
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    assert not ex.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "oneshot", "expected"),
    [("live", False, 0.5), ("live", True, None), ("paper", False, None)],
)
async def test_stream_expiry_states_quantity_only_for_live_non_journaled_orders(
    mode: str, oneshot: bool, expected: float | None
) -> None:
    """Verify expiry can carry live fill evidence without changing the other paths.

    Given: A stream expiry whose reported partial fill is already booked,
    When: A normal live, journaled one-shot, or paper order expires,
    Then: Every order closes and only the normal live one states its quantity.
    """
    ex, _repo = _cancel_executor(tracked=True, exchange="paper" if mode == "paper" else "kraken")
    ex.msg_publisher = AsyncMock()
    holder = ex.pending_orders[_CANCEL_CID]
    holder.request = holder.request.model_copy(update={"mode": mode})
    holder.oneshot = oneshot
    holder.last_seen_cum_qty = 0.5
    execution = _stream_execution_update("expired")
    execution.cum_qty = 0.5
    await ex._process_execution(execution)
    topic, terminal = ex.msg_publisher.send.await_args.args
    assert topic.endswith(".expired")
    assert terminal.cumulative_filled_quantity == expected
    assert ("cumulative_filled_quantity" in terminal.publish_to(topic).decode()) == (
        expected is not None
    )
    assert not ex.pending_orders


@pytest.mark.asyncio
async def test_retry_preserves_quantity_when_terminal_already_exists() -> None:
    """Retry a failed quantity write even if another source recorded the terminal.

    Given: A live stream reports a partial fill and its durable write fails,
    When: A weaker terminal already exists at retry time,
    Then: The writer still receives the cumulative for comparison.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    repo.insert_order_terminal_once.side_effect = [OSError("offline"), False]
    repo.has_venue_event.return_value = True
    ex.pending_orders[_CANCEL_CID].last_seen_cum_qty = 0.5
    stream = _stream_execution_update()
    stream.cum_qty = 0.5
    await ex._process_execution(stream)
    await ex._retry_unrecorded_order_terminals()
    assert repo.insert_order_terminal_once.await_count == 2
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    assert not ex._unrecorded_order_terminals


@pytest.mark.asyncio
async def test_weaker_cancel_keeps_the_known_terminal_quantity() -> None:
    """Keep a proven final quantity when a later cancel reply states less.

    Given: A booked stream terminal of 0.5 whose publish failed,
    When: The requested cancel returns without quantities,
    Then: The durable terminal and the published event both state 0.5.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    ex.msg_publisher.send.side_effect = [OSError("offline"), None]
    ex.exchange_client._log_order_update_to_db.return_value = None
    ex.pending_orders[_CANCEL_CID].last_seen_cum_qty = 0.5
    stream = _stream_execution_update()
    stream.cum_qty = 0.5
    await ex._process_execution(stream)
    await ex._process_cancel(_cancel_request())
    assert ex.msg_publisher.send.await_args.args[1].cumulative_filled_quantity == 0.5
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("booked", "reported", "covered"),
    [
        (5000.2 + 5000.4, 10000.6, True),
        (10000.6 - 1e-8, 10000.6, False),
        (100000000.0 - 1e-8, 100000000.0, False),
        (0.0, 1e-13, False),
        (1.0, 1.0 + 5e-13, False),
    ],
)
async def test_terminal_quantity_and_corrections_agree(
    booked: float, reported: float, covered: bool
) -> None:
    """Check all cumulative comparisons at the same boundaries.

    Given: A float sum, a real lot gap or a small positive fill,
    When: The executor checks terminal coverage, duplicates and correction,
    Then: Only roundoff counts as already published.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    holder.last_seen_cum_qty = booked
    update = _stream_execution_update()
    update.exec_type = "trade"
    update.cum_qty = reported
    update.last_qty = reported - booked
    snapshot = SimpleNamespace(filled=reported, price=100.0)
    holder.cancel_reported_filled = reported
    assert ex._cancel_fill_unbooked(holder, "kraken") is not covered
    assert ex._is_duplicate_fill(update, _CANCEL_CID) is covered
    assert ex._corrective_committed(holder, snapshot) is covered
    if covered:
        assert await ex._reconcile_fill_gap("kraken", "ex-cancel", holder, snapshot) == "no_gap"


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["cancel", "expiry"])
async def test_recovered_oneshot_terminal_projects_partial_fill(source: str) -> None:
    """Classify a journaled order even when no fill was seen after restart.

    Given: An unclassified recovered one-shot order and a partial fill,
    When: A cancel or expiry arrives before the first post-restart trade,
    Then: The journal sees a terminal partial fill immediately.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    holder.recovered = True
    holder.oneshot = None
    holder.last_seen_cum_qty = 0.5
    with patch.object(base_module, "is_oneshot_client", return_value=True):
        if source == "cancel":
            _report_cancel_fill(ex.exchange_client, 0.5)
            await ex._process_cancel(_cancel_request())
        else:
            stream = _stream_execution_update("expired")
            stream.cum_qty = 0.5
            await ex._process_execution(stream)
    assert _CANCEL_CID not in ex.pending_orders
    status = ex.exchange_client._log_order_update_to_db.await_args.kwargs["status"]
    assert _order_verdict(Order(status=status, filled_size=0.5), Decimal(1)) == "partial-fill"
    assert ex.msg_publisher.send.await_args.args[1].cumulative_filled_quantity is None


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["cancel", "expiry"])
async def test_late_stream_fill_finishes_terminal_once(source: str) -> None:
    """Finish a retained terminal after reviewing the last partial.

    Given: A confirmed cancel or expiry reporting two missing trades,
    When: Two stream trades complete that cumulative,
    Then: The successor row closes after a final check without duplicate publication.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    if source == "cancel":
        _report_cancel_fill(ex.exchange_client, 0.5)
        await ex._process_cancel(_cancel_request())
    else:
        terminal = _stream_execution_update("expired")
        terminal.cum_qty = 0.5
        await ex._process_execution(terminal)
    trade = _stream_execution_update()
    trade.exec_type = "trade"
    trade.order_status = ExchangeOrderStatusEnum.OPEN
    trade.last_price = 100.0
    trade.last_qty = trade.cum_qty = 0.25
    await ex._process_execution(trade)
    assert ex.pending_orders[_CANCEL_CID] is holder
    trade.cum_qty = 0.5
    await ex._process_execution(trade)
    _terminal_poll_client(ex.exchange_client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert _CANCEL_CID not in ex.pending_orders
    assert "ex-cancel" not in ex.client_by_exchange
    expected = (
        ExchangeOrderStatusEnum.CANCELED if source == "cancel" else ExchangeOrderStatusEnum.EXPIRED
    )
    ex.exchange_client._log_order_update_to_db.assert_awaited_with(db_order_id=6, status=expected)
    assert [type(c.args[1]) for c in ex.msg_publisher.send.await_args_list] == [
        ExecutionData,
        ExecutionData,
        OrderEventData,
    ]


@pytest.mark.asyncio
async def test_untracked_cancel_still_publishes_positive_quantity() -> None:
    """Forward live evidence even if the executor no longer has the order.

    Given: A cancel confirmed for an untracked order,
    When: The response supplies a cumulative fill,
    Then: The engine and the durable terminal receive that quantity.
    """
    ex, repo = _cancel_executor(tracked=False)
    _report_cancel_fill(ex.exchange_client, 0.5)
    await ex._process_cancel(_cancel_request())
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    assert ex._publish_cancel_event.await_args.kwargs["cumulative_filled_quantity"] == 0.5


def _retained_restart_executor(exchange: OrderExchange, scenario: str) -> MergedDummyExecutor:
    """Build a live executor recovering mixed terminal evidence for a single order."""
    booked = scenario == "covered"
    order = _make_db_order(exchange=exchange)
    order["id"] = 5
    ex = TestRecoveryWatermarkSeeding()._executor(
        [_fill_row(0.5, 0.5, "old")] if booked else [],
        [("old", 0.5)] if booked else [],
        snap_status=ExchangeOrderStatusEnum.CANCELED,
        db_order=order,
    )
    ex._recovered_oneshot = AsyncMock(return_value=False)
    ex._get_exchange_name = lambda: exchange
    client = ex.exchange_client
    if exchange == "kraken_futures":
        client = MagicMock(spec=base_module.KrakenFuturesExchangeClient)
        client.get_order_fills = AsyncMock(return_value=None)
        ex.exchange_client = client
        ex._current_native_inventory = AsyncMock(
            return_value=base_module.CurrentFuturesInventoryRead(None, None, "offline")
        )
    client.repository = ex.repository
    client._tracker = ex._tracker
    client._log_order_update_to_db = AsyncMock(return_value=6)
    client.get_order = AsyncMock(side_effect=OSError("purged"))
    if scenario in ("regressed", "raised"):
        client.get_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED,
                filled=0.75 if scenario == "raised" else 0.0,
                amount=0.0,
                remaining=0.0,
            )
        )
    terminal = {
        "client_order_id": "c1",
        "exchange_order_id": "",
        "shard_key": f"{exchange}.BTC-USD.live",
        "wallet_public_id": "",
        "event_type": "order_terminal",
        "status": "expired",
        "cum_fill_size": 0.25,
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
    }
    ex.repository.get_order_lifecycle_events.return_value = [
        terminal,
        {
            **terminal,
            "event_type": "order_terminal_quantity",
            "cum_fill_size": 0.5,
            "exchange_order_id": "ex-1",
        },
        {**terminal, "wallet_public_id": "foreign", "cum_fill_size": 9.0},
        {**terminal, "exchange_order_id": "wrong", "cum_fill_size": 8.0},
        {**terminal, "shard_key": "other", "cum_fill_size": 7.0},
    ]
    ex.repository.get_active_create_command_by_client_order_id.return_value = None
    return cast(MergedDummyExecutor, ex)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["watermarks", "replay"])
async def test_retained_restart_rechecks_identity_after_await(phase: str) -> None:
    """Leave a successor intact if it arrives during native recovery.

    Given: A confirmed terminal awaiting a database read or fill replay,
    When: Another path registers a replacement before recovery resumes,
    Then: The old row cannot replace, close or publish against the new holder.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    successor = base_module.PendingOrderState(request=make_order(client_order_id="c1"))
    method = (
        "_read_recovery_watermarks" if phase == "watermarks" else "_republish_recovery_fill_rows"
    )
    with patch.object(ex, method, new_callable=AsyncMock) as suspended:
        suspended.side_effect = lambda *_, **__: ex.pending_orders.update({"c1": successor})
        await ex._recover_pending_orders("kraken_futures")
    assert ex.pending_orders["c1"] is successor
    assert successor.stream_terminal_pending is None
    assert ex.msg_publisher is not None
    assert ex.msg_publisher is not None
    cast(AsyncMock, ex.msg_publisher.send).assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures", "walutomat"])
@pytest.mark.parametrize("scenario", ["unavailable", "regressed", "covered", "late", "raised"])
async def test_retained_restart_uses_scoped_terminal_evidence(
    exchange: OrderExchange, scenario: str
) -> None:
    """Recover a confirmed terminal separately from ordinary inventory.

    Given: A weaker REST confirmation and a higher stream target on an active row,
    When: Recovery sees an unavailable or regressed snapshot, a booked or late fill,
    Then: The order closes after review or at the first deadline, retaining its original status.
    """
    ex = _retained_restart_executor(exchange, scenario)
    await ex._recover_pending_orders(exchange)
    if scenario == "covered":
        assert not ex.pending_orders and not ex.client_by_exchange
        client = cast(MagicMock, ex.exchange_client)
        assert client._log_order_update_to_db.await_args.kwargs["status"] == (
            ExchangeOrderStatusEnum.EXPIRED
        )
        return
    pending = ex.pending_orders["c1"]
    assert pending.cancel_reported_filled == (0.75 if scenario == "raised" else 0.5)
    assert ex.client_by_exchange == {"ex-1": "c1"}
    if scenario == "late":
        await ex._process_execution(_review_trade(0.5, "ex-1"))
        assert pending.last_seen_cum_qty == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize("rest_first", [False, True])
@pytest.mark.parametrize("booked", [0.0, 0.25])
async def test_weak_terminal_cannot_orphan_stronger_report(rest_first: bool, booked: float) -> None:
    """Keep live correlation when the first terminal implies no missing fills.

    Given: The first source reports zero, no quantity or only what was already booked,
    When: The other source reports a larger cumulative followed by the missing trade,
    Then: The order stays active until that trade and the correct delta publishes.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    holder.recovered = booked > 0
    holder.last_seen_cum_qty = holder.last_recorded_cum_qty = booked
    stream = _stream_execution_update()
    stream.cum_qty = 0.5 if rest_first else booked or None
    _report_cancel_fill(ex.exchange_client, booked if rest_first else 0.5)
    if rest_first:
        ex.exchange_client.cancel_order.return_value.amount = 0.0
    if rest_first:
        await ex._process_cancel(_cancel_request())
        await ex._process_execution(stream)
    else:
        await ex._process_execution(stream)
        await ex._process_cancel(_cancel_request())
    assert ex.pending_orders[_CANCEL_CID] is holder
    assert holder.cancel_reported_filled == 0.5
    fill = _stream_execution_update()
    fill.exec_type = "trade"
    fill.order_status = ExchangeOrderStatusEnum.OPEN
    fill.last_price = 100.0
    fill.cum_qty = 0.5
    fill.last_qty = 0.5 - booked
    await ex._process_execution(fill)
    assert ex.msg_publisher.send.await_args.args[1].last_size == 0.5 - booked
    _terminal_poll_client(ex.exchange_client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert _CANCEL_CID not in ex.pending_orders
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    assert ex.msg_publisher.send.await_args.args[1].cumulative_filled_quantity == 0.5


@pytest.mark.asyncio
async def test_native_terminal_retry_keeps_covered_quantity() -> None:
    """Preserve a covered cumulative on retry without a retry-map entry.

    Given: The requested cancel reports a booked partial and its insert fails,
    When: Native reconciliation retries the confirmed cancel,
    Then: The durable writer receives the quantity and no duplicate is published.
    """
    ex, repo = _cancel_executor(tracked=True, live=True, exchange="kraken_futures")
    ex.pending_orders[_CANCEL_CID].last_seen_cum_qty = 0.5
    repo.insert_order_terminal_once.side_effect = [OSError("offline"), True]
    _report_cancel_fill(ex.exchange_client, 0.5)
    await ex._process_cancel(_cancel_request(exchange="kraken_futures"))
    ex._unrecorded_order_terminals.clear()
    await ex._retry_native_confirmed_terminals("kraken_futures")
    assert repo.insert_order_terminal_once.await_count == 2
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    ex.msg_publisher.send.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_late_fill_after_an_unproven_cancel_is_booked(exchange: OrderExchange) -> None:
    """Book the last trade when the cancel reply did not state a quantity.

    Given: A live order whose cancel reply carries no quantities,
    When: The trade that beat the cancel arrives, then the stream reports the final quantity,
    Then: CANCELLED is sent at once, the trade books, and the order closes with that quantity.
    """
    ex, repo = _cancel_executor(tracked=True, live=True, exchange=exchange)
    await ex._process_cancel(_cancel_request(exchange=exchange))
    ex.msg_publisher.send.assert_awaited_once()
    assert ex.pending_orders[_CANCEL_CID].awaiting_terminal_review()
    trade = _stream_execution_update()
    trade.exec_type = "trade"
    trade.order_status = ExchangeOrderStatusEnum.OPEN
    trade.last_price = 100.0
    trade.last_qty = trade.cum_qty = 0.5
    await ex._process_execution(trade)
    assert ex.msg_publisher.send.await_args.args[1].last_size == 0.5
    final = _stream_execution_update()
    final.cum_qty = 0.5
    await ex._process_execution(final)
    assert ex.msg_publisher.send.await_args.args[1].cumulative_filled_quantity == 0.5
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5
    assert not ex.pending_orders and not ex.client_by_exchange and not ex.orphaned_executions


async def _retry_terminals(ex: Any, exchange: OrderExchange) -> None:
    """Run the terminal half of one reconciliation cycle."""
    if exchange == "kraken_futures":
        await ex._retry_native_confirmed_terminals(exchange)
    else:
        await ex._reconcile_tracked_orders(exchange, {})


@pytest.mark.asyncio
@pytest.mark.parametrize("native", [False, True])
async def test_weak_terminal_correlation_expires_without_second_report(native: bool) -> None:
    """Retain a weak confirmation through a bounded reconciliation interval.

    Given: A live order cancelled without a reported fill,
    When: No stronger confirmation follows and every venue read fails,
    Then: Correlation survives the race but is released with one terminal publication,
        after the interval for Futures and after the fill timeout for spot.
    """
    exchange: OrderExchange = "kraken_futures" if native else "kraken"
    ex, _repo = _cancel_executor(tracked=True, live=True, exchange=exchange)
    ex.exchange_client.cancel_order.return_value.filled = 0.0
    ex.exchange_client.get_order = AsyncMock(side_effect=OSError("purged"))
    with patch.object(base_module, "time", wraps=time_module) as clock:
        clock.monotonic.return_value = 100.0
        await ex._process_cancel(_cancel_request(exchange=exchange))
        assert _CANCEL_CID in ex.pending_orders
        clock.monotonic.return_value = 101.0
        await _retry_terminals(ex, exchange)
        assert _CANCEL_CID in ex.pending_orders
        clock.monotonic.return_value = 161.0
        await _retry_terminals(ex, exchange)
        assert (_CANCEL_CID in ex.pending_orders) is not native
        clock.monotonic.return_value = 521.0
        await _retry_terminals(ex, exchange)
    assert not ex.pending_orders
    assert not ex.client_by_exchange
    ex.msg_publisher.send.assert_awaited_once()


def _review_trade(cumulative: float, venue_id: str = "ex-cancel") -> ExecutionUpdate:
    """Build a distinct quarter-unit trade with a cumulative watermark."""
    trade = _stream_execution_update()
    trade.order_id = venue_id
    trade.exec_type = "trade"
    trade.exec_id = f"fill-{cumulative}"
    trade.order_status = ExchangeOrderStatusEnum.PARTIALLY_FILLED
    trade.last_price = 100.0
    trade.last_qty = 0.25
    trade.cum_qty = cumulative
    return trade


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed", [10, 61])
async def test_terminal_review_reads_venue_before_projection(elapsed: int) -> None:
    """A missing stream correction can still be found during the review interval.

    Given: A zero-fill REST confirmation and a missed half-unit execution,
    When: The next reconciliation runs before or after the interval expires,
    Then: The executor reads the order before closing it and publishes the missing fill.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True, exchange="kraken")
    client = ex.exchange_client
    client.cancel_order.return_value.filled = 0.0
    client.get_order = AsyncMock(
        return_value=ExchangeOrderSnapshot(
            id="ex-cancel",
            client_order_id=_CANCEL_CID,
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=100.0,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=0.5,
            remaining=0.5,
            timestamp=1.0,
            fee=0.01,
            fee_currency="USD",
        )
    )
    with patch.object(base_module, "time", wraps=time_module) as clock:
        clock.monotonic.return_value = 100.0
        await ex._process_cancel(_cancel_request(exchange="kraken"))
        clock.monotonic.return_value += elapsed
        await ex._reconcile_tracked_orders("kraken", {})
    if elapsed < 60:
        client.get_order.assert_not_awaited()
        assert _CANCEL_CID in ex.pending_orders
        return
    client.get_order.assert_awaited_once_with("ex-cancel", "BTC-USD")
    messages = [entry.args[1] for entry in ex.msg_publisher.send.await_args_list]
    assert [event.last_size for event in messages if isinstance(event, ExecutionData)] == [0.5]
    assert messages[-1].cumulative_filled_quantity == 0.5


@pytest.mark.asyncio
async def test_native_tick_racing_stream_fill_never_replays_startup() -> None:
    """A live reconciliation must not resurrect the snapshot of a just-closed order.

    Given: Native startup has restored a terminal gap,
    When: A fill settles while the periodic inventory read is returning a stale active row,
    Then: No second lifecycle lookup, registration or replay occurs.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    await ex._recover_pending_orders("kraken_futures")
    cancel = _cancel_request(exchange="kraken_futures").model_copy(
        update={"client_order_id": "c1", "exchange_order_id": "ex-1"}
    )
    cast(MagicMock, ex.exchange_client).cancel_order = AsyncMock(
        return_value=SimpleNamespace(
            status=ExchangeOrderStatusEnum.CANCELED, filled=0.5, amount=0.0, remaining=0.0
        )
    )
    await ex._process_cancel(cancel)
    confirmation = _stream_execution_update("expired")
    confirmation.order_id = "ex-1"
    confirmation.cum_qty = 0.5
    await ex._process_execution(confirmation)
    repo = cast(AsyncMock, ex.repository)
    stale: list[OrderRow] = repo.get_active_orders_for_recovery.return_value
    entered = asyncio.Event()
    release = asyncio.Event()

    async def delayed_read(**_kwargs: object) -> list[OrderRow]:
        """Pause the active snapshot until the final trade arrives."""
        entered.set()
        await release.wait()
        return stale

    repo.get_active_orders_for_recovery.side_effect = delayed_read
    tick = asyncio.create_task(ex._reconcile_with_exchange())
    await entered.wait()
    await ex._process_execution(_review_trade(0.25, "ex-1"))
    await ex._process_execution(_review_trade(0.5, "ex-1"))
    release.set()
    await tick
    await ex._retry_native_confirmed_terminals("kraken_futures")
    repo.get_order_lifecycle_events.assert_awaited_once_with(["c1"])
    assert "c1" not in ex.pending_orders
    assert "ex-1" not in ex.client_by_exchange


async def _restart_terminal_trader(
    repository: SQLAlchemyRepository,
) -> tuple[TraderCoordinator, TradingEngineService]:
    """Recover a fresh coordinator and its dispatched live wallet from SQLite."""
    with patch("snapper.application.engine.trader.get_repository", return_value=repository):
        trader = TraderCoordinator()
    engine = TradingEngineService(
        "BTC-USD", MagicMock(), exchange="kraken", wallet_public_id=_REQUESTED_CANCEL_WALLET
    )
    key = trader._build_engine_key("BTC-USD", "kraken", "live", _REQUESTED_CANCEL_WALLET)
    trader.engines[key] = engine
    trader._project_paired_execution_leg_terminal = AsyncMock()
    trader._sync_fill_to_trade_service = AsyncMock()
    await trader._recover_active_orders(datetime.now(UTC))
    return trader, engine


async def _restart_terminal_executor(
    repository: SQLAlchemyRepository, trader: TraderCoordinator
) -> MergedDummyExecutor:
    """Recover the live order and deliver its published frames to the trader."""
    ex = MergedDummyExecutor()
    ex.running = True
    ex.wallet_public_id = _REQUESTED_CANCEL_WALLET
    ex.repository = repository
    client = PaperExchangeClient(repository=repository, fill_delay=0.1, initial_balance=10000.0)
    client.set_tracker(ex._tracker)
    client.get_orders = AsyncMock(return_value=[])
    client.get_order = AsyncMock(side_effect=OSError("purged"))
    ex.exchange_client = client

    async def deliver(topic: str, message: ExecutionData | OrderEventData) -> None:
        """Serialize through the same schema and topic dispatcher as the broker."""
        await trader._dispatch_order_event(topic, message.publish_to(topic))

    ex.msg_publisher = AsyncMock(send=AsyncMock(side_effect=deliver))
    await ex._recover_pending_orders("kraken")
    return ex


@pytest.mark.asyncio
async def test_journaled_order_is_not_reviewed() -> None:
    """Leave one-shot orders to their journal.

    Given: A live one-shot order whose cancel reply carries no quantities,
    When: The cancel is processed,
    Then: The order closes at once, because the journal reads the venue itself.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    ex.pending_orders[_CANCEL_CID].oneshot = True
    await ex._process_cancel(_cancel_request())
    assert not ex.pending_orders
    ex.msg_publisher.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_review_without_a_terminal_keeps_the_order_tracked() -> None:
    """Close nothing when no confirmed terminal exists.

    Given: A due review on an order with neither a confirmed cancel nor a stream terminal,
    When: The review is finished,
    Then: The order stays tracked and nothing is recorded.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    holder.terminal_review_at = 0.0
    await ex._finish_due_review(holder, "kraken")
    assert ex.pending_orders[_CANCEL_CID] is holder
    repo.insert_order_terminal_once.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_confirmation_closes_a_booked_expiry_as_expired() -> None:
    """Let a cancel reply finish an expiry that was waiting for its fill.

    Given: A held stream expiry whose trade has since been booked,
    When: The requested cancel returns with the same proven quantity,
    Then: The order closes once, as expired, with that quantity.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    expiry = _stream_execution_update("expired")
    expiry.cum_qty = 0.25
    await ex._process_execution(expiry)
    await ex._process_execution(_review_trade(0.25))
    _report_cancel_fill(ex.exchange_client, 0.25)
    await ex._process_cancel(_cancel_request())
    assert not ex.pending_orders
    row = repo.insert_order_terminal_once.await_args.args[0]
    assert (row["status"], row["cum_fill_size"]) == ("expired", 0.25)
    event = ex.msg_publisher.send.await_args.args[1]
    assert (event.event, event.cumulative_filled_quantity) == ("expired", 0.25)


@pytest.mark.asyncio
@pytest.mark.parametrize("reopened", [8, None])
async def test_stronger_stream_terminal_after_cleanup_resumes_tracking(
    reopened: int | None,
) -> None:
    """Track an order again when a waiting terminal proves more was filled.

    Given: A stream terminal of 0.5 waiting on the lock while the order closes with 0.25,
    When: The lock is released and the missing trade then arrives,
    Then: The order is tracked until that trade books, even if reopening its row failed.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    client = ex.exchange_client
    await ex._process_execution(_review_trade(0.25))
    terminal = _stream_execution_update()
    terminal.cum_qty = 0.5
    async with holder.fill_lock:
        task = asyncio.create_task(ex._process_execution(terminal))
        await asyncio.sleep(0)
        assert not task.done()
        assert await ex._project_terminal_order_row(
            holder, ExchangeOrderStatusEnum.CANCELED, "ex-cancel", "kraken"
        )
        ex._forget_pending_order(_CANCEL_CID)
        ex.client_by_exchange.clear()
        client._log_order_update_to_db.side_effect = [reopened, 9, 10]
    await task
    assert ex.pending_orders[_CANCEL_CID] is holder
    assert client._log_order_update_to_db.await_args.kwargs["status"] == (
        ExchangeOrderStatusEnum.OPEN
    )
    await ex._process_execution(_review_trade(0.5))
    _terminal_poll_client(client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert holder.last_seen_cum_qty == 0.5
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.5


@pytest.mark.asyncio
async def test_stronger_unproven_cancel_resumes_without_a_terminal_row() -> None:
    """Resume a retired order on a larger fill whose total is not proven.

    Given: A retired order that never closed its row and has no venue id,
    When: A cancel reply reports more fill but contradictory quantities,
    Then: Tracking resumes, nothing is reopened and no terminal is recorded.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders.pop(_CANCEL_CID)
    ex.client_by_exchange.clear()
    holder.exchange_order_id = ""
    ex._retired_pending[_CANCEL_CID] = holder
    ex.exchange_client.cancel_order.return_value.filled = 0.5
    cancel = _cancel_request().model_copy(update={"exchange_order_id": ""})
    await ex._process_cancel(cancel)
    assert ex.pending_orders[_CANCEL_CID] is holder
    assert holder.cancel_event_held
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()
    repo.insert_order_terminal_once.assert_not_awaited()


@pytest.mark.asyncio
async def test_concurrent_cancels_pin_the_order_until_the_last_returns() -> None:
    """Count overlapping cancels of one order and release an unnamed one.

    Given: Two cancels of the same order and one cancel without any order id,
    When: They return one after another,
    Then: The pin survives the first return and goes with the second.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    reply = ex.exchange_client.cancel_order.return_value
    gates = [asyncio.Event(), asyncio.Event()]
    waiting = iter(gates)

    async def slow(*_args: object, **_kwargs: object) -> object:
        """Hold each venue reply until its gate opens."""
        await next(waiting).wait()
        return reply

    ex.exchange_client.cancel_order = AsyncMock(side_effect=slow)
    tasks = [asyncio.create_task(ex._process_cancel(_cancel_request())) for _ in gates]
    await asyncio.sleep(0)
    assert ex._in_flight_cancel_cids == {_CANCEL_CID: 2}
    gates[0].set()
    await tasks[0]
    assert ex._in_flight_cancel_cids == {_CANCEL_CID: 1}
    gates[1].set()
    await tasks[1]
    assert ex._in_flight_cancel_cids == {}
    ex.exchange_client.cancel_order = AsyncMock(return_value=reply)
    unnamed = _cancel_request().model_copy(
        update={"client_order_id": "", "exchange_order_id": "unknown"}
    )
    await ex._process_cancel(unnamed)
    assert ex._in_flight_cancel_cids == {}


def test_retired_orders_with_a_cancel_in_flight_are_not_evicted() -> None:
    """Keep every retired order a running cancel can still need.

    Given: A full set of retired orders that all have a cancel in flight,
    When: One more order retires,
    Then: None is evicted.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    holder.confirmed_requested_cancel = _cancel_request()
    with patch.object(base_module, "_RETIRED_PENDING_MAX", 0):
        ex._in_flight_cancel_cids[_CANCEL_CID] = 1
        ex._retire_pending(holder)
        assert _CANCEL_CID in ex._retired_pending


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("status", "open", "invalid durable terminal status"),
        ("cum_fill_size", -1.0, "invalid durable terminal cum_fill_size"),
        ("cum_fill_size", float("nan"), "invalid durable terminal cum_fill_size"),
    ],
)
def test_invalid_durable_terminal_is_refused(field: str, value: str | float, message: str) -> None:
    """Refuse to restore from a terminal row that cannot be true.

    Given: A durable terminal with an impossible status or quantity,
    When: Its fields are validated for recovery,
    Then: ValueError names the bad field.
    """
    row = cast(VenueEventRow, {"status": "canceled", "cum_fill_size": 0.5, field: value})
    with pytest.raises(ValueError, match=message):
        MergedDummyExecutor()._validated_terminal_restore_fields(row, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("successor", [False, True])
async def test_failed_open_order_recovery_removes_only_its_own_route(successor: bool) -> None:
    """Undo a failed recovery without touching an order that replaced it.

    Given: An open order whose recovery fails while its fills are replayed,
    When: The holder is still registered, or another one took its place,
    Then: Only the failed holder's route is removed and the error is raised.
    """
    ex = TestRecoveryWatermarkSeeding()._executor([], [])
    other = base_module.PendingOrderState(request=make_order(client_order_id="c1"))

    async def fail(*_args: object, **_kwargs: object) -> None:
        """Optionally replace the holder, then fail the replay."""
        if successor:
            ex.pending_orders["c1"] = other
        raise OSError("replay failed")

    ex._republish_recovery_fill_rows = fail
    with pytest.raises(OSError, match="replay failed"):
        await ex._recover_single_order(_make_db_order(), {}, "kraken")
    assert ex.pending_orders == ({"c1": other} if successor else {})


@pytest.mark.asyncio
async def test_recovery_keeps_an_order_registered_while_it_read_the_venue() -> None:
    """Keep the live holder when an order is registered during recovery.

    Given: A recovery that is reading the venue,
    When: The same order is registered by another path,
    Then: Recovery reports it as tracked and keeps that holder.
    """
    ex = TestRecoveryWatermarkSeeding()._executor([], [])
    live = base_module.PendingOrderState(request=make_order(client_order_id="c1"))

    async def register(*_args: object) -> tuple[None, str]:
        """Register the order while the venue is being read."""
        ex.pending_orders["c1"] = live
        return None, "unverifiable"

    ex._resolve_recovery_snapshot = register
    assert await ex._recover_single_order(_make_db_order(), {}, "kraken")
    assert ex.pending_orders == {"c1": live}


def test_unread_startup_snapshot_is_reported() -> None:
    """Warn while the startup scan has not been read once.

    Given: An executor whose startup read of active orders failed,
    When: Health reasons are collected,
    Then: They say that startup recovery is still pending.
    """
    ex = MergedDummyExecutor()
    ex._spot_restore_ids = None
    assert ex._recovery_warning_reasons() == ["order recovery retries pending: startup"]


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_restarted_review_closes_when_the_venue_cannot_answer(
    exchange: OrderExchange,
) -> None:
    """Close a restored review in the end even if every venue read fails.

    Given: A durable terminal without a quantity and an active order row,
    When: The executor restarts and the venue keeps refusing the order read,
    Then: Spot retries until the fill timeout. Futures waits until Kraken has answered twice
        that it doesn't know the end. Both then close the order as expired.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    repo = cast(AsyncMock, ex.repository)
    events = repo.get_order_lifecycle_events.return_value
    events[:] = [{**events[0], "cum_fill_size": None}]
    with patch.object(base_module, "time", wraps=time_module) as clock:
        clock.monotonic.return_value = 100.0
        await ex._recover_pending_orders(exchange)
        assert ex.pending_orders["c1"].cancel_proven_filled is None
        clock.monotonic.return_value = 159.0
        await _retry_terminals(ex, exchange)
        assert "c1" in ex.pending_orders
        clock.monotonic.return_value = 161.0
        await _retry_terminals(ex, exchange)
        assert "c1" in ex.pending_orders
        clock.monotonic.return_value = 521.0
        await _retry_terminals(ex, exchange)
        assert ("c1" in ex.pending_orders) is (exchange == "kraken_futures")
        client = cast(MagicMock, ex.exchange_client)
        client.get_order.side_effect = OrderNotFoundError("c1")
        client.get_order_fills = AsyncMock(return_value=KrakenFuturesOrderFills([]))
        for later in (522.0, 582.0):
            clock.monotonic.return_value = later
            await _retry_terminals(ex, exchange)
    assert not ex.pending_orders and not ex.client_by_exchange
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] is None


@pytest.mark.asyncio
async def test_restarted_futures_review_keeps_its_original_end() -> None:
    """Count the time before the restart as part of the review.

    Given: A Futures terminal without a quantity, recorded 100 seconds before the restart,
    When: Kraken answers afterwards that it doesn't know the end of the order,
    Then: The order stays tracked until six minutes after the record, and then closes.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    events = repo.get_order_lifecycle_events.return_value
    recorded_at = datetime.now(UTC) - timedelta(seconds=100)
    events[:] = [{**events[0], "cum_fill_size": None, "timestamp": recorded_at}]
    client = cast(MagicMock, ex.exchange_client)
    client.get_order.side_effect = OrderNotFoundError("c1")
    client.get_order_fills.return_value = KrakenFuturesOrderFills([])
    with patch.object(base_module, "time", wraps=time_module) as clock:
        clock.monotonic.return_value = 1000.0
        await ex._recover_pending_orders("kraken_futures")
        clock.monotonic.return_value = 1061.0
        await ex._retry_native_confirmed_terminals("kraken_futures")
        clock.monotonic.return_value = 1250.0
        await ex._retry_native_confirmed_terminals("kraken_futures")
        assert "c1" in ex.pending_orders
        clock.monotonic.return_value = 1261.0
        await ex._retry_native_confirmed_terminals("kraken_futures")
    assert not ex.pending_orders


def _inferred_end(filled: float) -> SimpleNamespace:
    """Build a read of a cancelled Futures order whose end follows only from its fills."""
    return SimpleNamespace(
        id="ex-1",
        status=ExchangeOrderStatusEnum.CANCELED,
        filled=filled,
        amount=2.0,
        remaining=2.0 - filled,
        final_fill_inferred=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("at_restore", [None, 0.5, 1.5])
async def test_stale_answers_after_a_restart_do_not_close_the_order(
    at_restore: float | None,
) -> None:
    """Ask Kraken again when the first answer comes after the end of the review.

    Given: An order restored 400 seconds after its cancel, with 0.5 booked and a lost
        report of 1.5. At the restore Kraken is offline, or shows 0.5 or 1.5,
    When: The next read shows only the old 0.5, and the later ones 1.5,
    Then: The old answer closes nothing, and the order is held for the missing 1.0.
    """
    ex = _retained_restart_executor("kraken_futures", "covered")
    events = cast(AsyncMock, ex.repository).get_order_lifecycle_events.return_value
    recorded_at = datetime.now(UTC) - timedelta(seconds=400)
    events[:] = [{**events[0], "cum_fill_size": None, "timestamp": recorded_at}]
    client = cast(MagicMock, ex.exchange_client)
    if at_restore is not None:
        client.get_order = AsyncMock(return_value=_inferred_end(at_restore))
    with patch.object(base_module, "time", wraps=time_module) as clock:
        clock.monotonic.return_value = 1000.0
        await ex._recover_pending_orders("kraken_futures")
        restored = ex.pending_orders["c1"]
        assert restored.last_seen_cum_qty == 0.5
        assert restored.cancel_reported_filled == (at_restore or 0.0)
        client.get_order = AsyncMock(return_value=_inferred_end(0.5))
        clock.monotonic.return_value = 1061.0
        await ex._retry_native_confirmed_terminals("kraken_futures")
        assert ex.pending_orders.get("c1") is restored
        client.get_order.return_value = _inferred_end(1.5)
        for later in (1120.0, 1183.0, 1800.0):
            clock.monotonic.return_value = later
            await ex._retry_native_confirmed_terminals("kraken_futures")
            assert ex.pending_orders.get("c1") is restored
    assert restored.cancel_reported_filled == 1.5
    assert restored.cancel_proven_filled is None


@pytest.mark.asyncio
async def test_restart_inside_review_window_still_books_the_late_fill(tmp_path: Path) -> None:
    """Keep the review across a restart of the executor and the trader.

    Given: A live cancel without quantities, so CANCELLED is out and the review is open,
    When: Both services restart and the trades arrive before the final stream terminal,
    Then: Both trades book, the order closes with 0.5 and the engine frees its guard.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'terminal-restart.db'}")
    await repo.create_all()
    try:
        opened_at = datetime.now(UTC) - timedelta(minutes=5)
        await _seed_open_order_and_commands(repo, _REQUESTED_CANCEL_WALLET, opened_at, "kraken")
        trader, engine = await _restart_terminal_trader(repo)
        assert engine.order_in_flight
        ex = await _restart_terminal_executor(repo, trader)
        cast(MagicMock, ex.exchange_client).cancel_order = AsyncMock(
            return_value=SimpleNamespace(
                status=ExchangeOrderStatusEnum.CANCELED, filled=0.0, amount=0.0, remaining=0.0
            )
        )
        await ex._process_cancel(_cancel_request())
        assert not engine.order_in_flight
        trader, engine = await _restart_terminal_trader(repo)
        ex = await _restart_terminal_executor(repo, trader)
        assert ex.pending_orders[_CANCEL_CID].awaiting_terminal_review()
        first = _review_trade(0.25)
        first.timestamp = opened_at + timedelta(minutes=1)
        second = _review_trade(0.5)
        second.timestamp = opened_at + timedelta(minutes=2)
        await ex._process_execution(first)
        terminal = _stream_execution_update()
        terminal.timestamp = opened_at + timedelta(minutes=3)
        terminal.cum_qty = 0.5
        await ex._process_execution(terminal)
        assert _CANCEL_CID in ex.pending_orders
        await ex._process_execution(second)
        _terminal_poll_client(cast(MagicMock, ex.exchange_client), 0.5, 100.0)
        await ex._reconcile_tracked_orders("kraken", {})
        assert not ex.pending_orders and not ex.orphaned_executions
        assert engine.order_in_flight
        with patch("snapper.application.engine.service.time", wraps=time_module) as clock:
            clock.monotonic.return_value = time_module.monotonic() + 61.0
            engine._check_in_flight_timeout()
        assert not engine.order_in_flight
        assert engine.booked_by_order[_CANCEL_CID] == Decimal("0.50")
        assert engine.position_qty == pytest.approx(0.5)
        orders = await repo.get_orders(limit=10, offset=0, as_of=datetime.now(UTC))
        assert [(row["status"], row["filled_size"]) for row in orders] == [("canceled", 0.5)]
        events = await repo.get_order_lifecycle_events([_CANCEL_CID])
        assert [
            row["cum_fill_size"] for row in events if row["event_type"] == "order_terminal_quantity"
        ] == [0.5]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures", "walutomat"])
@pytest.mark.parametrize(
    ("core", "wire"),
    [
        ("stop", ExchangeOrderTypeEnum.STOP_LOSS),
        ("stop_limit", ExchangeOrderTypeEnum.STOP_LOSS_LIMIT),
    ],
)
async def test_terminal_stop_recovery_maps_core_order_type(
    exchange: OrderExchange, core: str, wire: ExchangeOrderTypeEnum
) -> None:
    """Restore stopped orders with the correct wire vocabulary.

    Given: An active stop order with durable expiry and a missing fill,
    When: The executor restores its terminal and the gap times out,
    Then: The restored update carries the venue type and the row closes.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    repo = cast(AsyncMock, ex.repository)
    repo.get_active_orders_for_recovery.return_value[0]["order_type"] = core
    await ex._recover_pending_orders(exchange)
    pending = ex.pending_orders["c1"]
    assert pending.stream_terminal_pending is not None
    assert pending.stream_terminal_pending.order_type == wire
    assert pending.cancel_reported_filled == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken_futures", "kraken"])
async def test_terminal_invalid_row_does_not_strand_its_neighbor(exchange: OrderExchange) -> None:
    """Isolate failures preparing a terminal before installing its correlation.

    Given: Two active orders with confirmed terminals,
    When: The first terminal update cannot be constructed,
    Then: Only the second order is registered with a live recovery deadline.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    repo = cast(AsyncMock, ex.repository)
    bad = _make_db_order("bad", "ex-bad", exchange=exchange)
    bad["order_type"] = "unsupported"
    repo.get_active_orders_for_recovery.return_value.insert(0, bad)
    events = repo.get_order_lifecycle_events.return_value
    events.append({**events[0], "client_order_id": "bad", "exchange_order_id": "ex-bad"})

    await ex._recover_pending_orders(exchange)
    assert set(ex.pending_orders) == {"c1"}
    assert ex.client_by_exchange == {"ex-1": "c1"}
    assert ex.pending_orders["c1"].cancel_reported_filled == 0.5


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["cancel", "fill"])
async def test_terminal_waiter_successor_rejects_stale_work(source: str) -> None:
    """Keep stale frames and terminal quantities away from a replacement.

    Given: A higher REST confirmation or an unbooked trade waiting for the lock,
    When: A successor takes the client id before the waiter resumes,
    Then: No write, orphan or publication can affect the successor.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    ex.exchange_client.cancel_order.return_value.filled = 0.5
    async with holder.fill_lock:
        task = asyncio.create_task(
            ex._process_cancel(_cancel_request())
            if source == "cancel"
            else ex._process_execution(_review_trade(0.5))
        )
        await asyncio.sleep(0)
        assert not task.done()
        successor = base_module.PendingOrderState(request=holder.request, exchange_order_id="other")
        ex.pending_orders[_CANCEL_CID] = successor
    await task
    assert ex.pending_orders[_CANCEL_CID] is successor
    assert not ex.orphaned_executions
    repo.insert_order_terminal_once.assert_not_awaited()
    assert repo.insert_venue_event.await_count == int(source == "fill")
    assert ex.msg_publisher.send.await_count == int(source == "fill")


@pytest.mark.asyncio
async def test_review_projection_failure_survives_unavailable_snapshot() -> None:
    """Keep a confirmed projection retryable after the review interval.

    Given: A weak confirmation with no usable read-back,
    When: The first terminal database update fails and reconciliation repeats,
    Then: The original review remains due until the retry closes the row once.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    client = ex.exchange_client
    client.get_order = AsyncMock(side_effect=OSError("purged"))
    client._log_order_update_to_db.side_effect = [None, 6]
    await ex._process_cancel(_cancel_request())
    due = time_module.monotonic() - 361
    holder.terminal_review_at = due
    await ex._reconcile_tracked_orders("kraken", {})
    assert holder.terminal_review_at == due
    assert ex.pending_orders[_CANCEL_CID] is holder
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders and not ex.client_by_exchange
    assert holder.terminal_review_at is None
    assert client._log_order_update_to_db.await_count == 2
    ex.msg_publisher.send.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["active", "lifecycle", "watermarks", "replay"])
async def test_failed_native_startup_retries_only_active_failures(failure: str) -> None:
    """Retry a failed startup without rearming a completed terminal.

    Given: One retained Futures terminal and a transient recovery read or replay failure,
    When: The next inventory cycle succeeds and the original deadline passes,
    Then: The order recovers once and even a stale active snapshot cannot revive it.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    read = {
        "active": repo.get_active_orders_for_recovery,
        "lifecycle": repo.get_order_lifecycle_events,
        "watermarks": repo.get_fill_venue_events_for_order_identity,
        "replay": AsyncMock(return_value=None),
    }[failure]
    if failure == "replay":
        ex._republish_recovery_fill_rows = read
    read.side_effect = [OSError("temporary"), read.return_value]
    await ex._recover_pending_orders("kraken_futures")
    assert not ex.pending_orders and not ex.client_by_exchange
    await ex._reconcile_with_exchange()
    assert "c1" in ex.pending_orders
    assert ex.client_by_exchange == {"ex-1": "c1"}
    pending = ex.pending_orders["c1"]
    assert pending.cancel_reported_filled == 0.5
    read.side_effect = None
    await ex._reconcile_with_exchange()
    await ex._reconcile_with_exchange()
    assert ex.pending_orders == {"c1": pending}
    assert repo.get_order_lifecycle_events.await_count == (1 if failure == "active" else 2)


@pytest.mark.asyncio
async def test_failed_native_startup_excludes_disappeared_and_new_rows() -> None:
    """Retire a retry if its row disappears between cycles.

    Given: Two failed startup rows,
    When: One disappears, a new one appears, and later the old snapshot returns,
    Then: Only the still-active startup identity is retried.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    first = repo.get_active_orders_for_recovery.return_value[0]
    second = _make_db_order("gone", "ex-gone", exchange="kraken_futures")
    new = _make_db_order("new", "ex-new", exchange="kraken_futures")
    repo.get_active_orders_for_recovery.side_effect = [[first, second], [first, new], [second]]
    events = repo.get_order_lifecycle_events
    events.side_effect = [OSError("temporary"), OSError("temporary"), events.return_value]
    await ex._recover_pending_orders("kraken_futures")
    await ex._reconcile_with_exchange()
    await ex._reconcile_with_exchange()
    assert events.await_args_list == [call(["c1"]), call(["gone"]), call(["c1"])]
    assert set(ex.pending_orders) == {"c1"}


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_failed_terminal_replay_rolls_back_maps(exchange: OrderExchange) -> None:
    """Leave no incomplete holder if replay raises.

    Given: A confirmed terminal whose recorded fill cannot be replayed,
    When: Startup catches the error for this order,
    Then: Both correlation maps are empty and the row remains recoverable.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    ex._republish_recovery_fill_rows = AsyncMock(side_effect=OSError("replay"))
    await ex._recover_pending_orders(exchange)
    assert not ex.pending_orders
    assert not ex.client_by_exchange
    cast(AsyncMock, ex.exchange_client)._log_order_update_to_db.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_again", [False, True])
async def test_failed_native_startup_serializes_replay_with_stream(fail_again: bool) -> None:
    """Ensure a live fill cannot overtake the original recovered fill.

    Given: The lifecycle read failed at startup and a quarter unit needs replay,
    When: Another quarter arrives on the stream during the retry,
    Then: Replay and the terminal run under the same lock before the stream delta.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    client = cast(MagicMock, ex.exchange_client)
    client._log_execution_to_db = AsyncMock()
    read = repo.get_order_lifecycle_events
    read.side_effect = [OSError("startup"), read.return_value]
    repo.get_fill_venue_events_for_order_identity.return_value = [_fill_row(0.25, 0.25, "first")]
    await ex._recover_pending_orders("kraken_futures")
    entered = asyncio.Event()
    release = asyncio.Event()
    replay = ex._republish_recovery_fill_rows

    async def delayed(*args: Any, **kwargs: Any) -> None:
        """Pause while recovery owns the venue route."""
        entered.set()
        await release.wait()
        if fail_again:
            raise OSError("retry replay failed")
        await replay(*args, **kwargs)

    ex._republish_recovery_fill_rows = delayed
    tick = asyncio.create_task(ex._reconcile_with_exchange())
    await entered.wait()
    task = asyncio.create_task(ex._process_execution(_review_trade(0.5, "ex-1")))
    await asyncio.sleep(0)
    blocked = not task.done()
    release.set()
    await asyncio.gather(tick, task)
    assert blocked
    if fail_again:
        assert not ex.pending_orders and not ex.client_by_exchange
        assert "ex-1" in ex.orphaned_executions
        read.side_effect = None
        ex._republish_recovery_fill_rows = replay
        await ex._reconcile_with_exchange()
        assert not ex.orphaned_executions
    assert [
        fill.last_size for fill in _recovery_sent_fills(ex) if isinstance(fill, ExecutionData)
    ] == [0.25, 0.25]
    assert ex.pending_orders["c1"].last_seen_cum_qty == 0.5


@pytest.mark.asyncio
async def test_failed_native_startup_rollback_preserves_successor() -> None:
    """Never remove a new holder when a recovery retry fails.

    Given: A lifecycle read failure at startup,
    When: An independent registration supersedes the failed replay,
    Then: The next inventory pass leaves the new correlation intact.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    read = repo.get_order_lifecycle_events
    read.side_effect = [OSError("startup"), read.return_value]
    await ex._recover_pending_orders("kraken_futures")
    successor = base_module.PendingOrderState(
        request=make_order(client_order_id="c1"), exchange_order_id="ex-1"
    )

    async def replaced(*_args: object, **_kwargs: object) -> None:
        """Replace the holder during a failed replay."""
        ex.pending_orders["c1"] = successor
        raise OSError("replay failed")

    ex._republish_recovery_fill_rows = replaced
    await ex._reconcile_with_exchange()
    await ex._reconcile_with_exchange()
    assert ex.pending_orders.get("c1") is successor
    assert ex.client_by_exchange == {"ex-1": "c1"}
    assert read.await_count == 2


def _terminal_poll_client(client: MagicMock, filled: float, price: float | None) -> None:
    """Supply a cancelled snapshot and fail the separate fee and VWAP lookup."""
    client.get_order = AsyncMock(
        return_value=ExchangeOrderSnapshot(
            id="ex-cancel",
            client_order_id=_CANCEL_CID,
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET if price is None else ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=price,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=filled,
            remaining=1.0 - filled,
            timestamp=1.0,
        )
    )
    client.get_order_fill_summary = AsyncMock(side_effect=OSError("fee lookup unavailable"))


@pytest.mark.asyncio
@pytest.mark.parametrize("polled", [0.25, 0.5])
async def test_poll_keeps_first_terminal_expiry(polled: float) -> None:
    """Keep the stream's expiry when a later poll reports a cancel.

    Given: A held stream expiry whose fills are not booked yet,
    When: Reconciliation reads the order as cancelled and the trades then arrive,
    Then: One expired terminal is recorded and published with the highest quantity.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    expiry = _stream_execution_update("expired")
    expiry.cum_qty = 0.25
    await ex._process_execution(expiry)
    _terminal_poll_client(ex.exchange_client, polled, None)
    await ex._reconcile_tracked_orders("kraken", {})
    assert holder.stream_terminal_pending is expiry
    ex.msg_publisher.send.assert_not_awaited()
    await ex._process_execution(_review_trade(0.25))
    if polled > 0.25:
        await ex._process_execution(_review_trade(0.5))
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders
    assert repo.insert_order_terminal_once.await_args.args[0]["status"] == "expired"
    event = ex.msg_publisher.send.await_args.args[1]
    assert (event.event, event.cumulative_filled_quantity) == ("expired", polled)
    ex.exchange_client._log_order_update_to_db.assert_awaited_with(
        db_order_id=6, status=ExchangeOrderStatusEnum.EXPIRED
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures", "walutomat"])
@pytest.mark.parametrize(
    ("wire", "core"),
    [
        (ExchangeOrderTypeEnum.STOP_LOSS, "stop"),
        (ExchangeOrderTypeEnum.STOP_LOSS_LIMIT, "stop_limit"),
    ],
)
async def test_legacy_stop_terminal_restores_both_vocabularies(
    exchange: OrderExchange, wire: ExchangeOrderTypeEnum, core: str
) -> None:
    """Recover a legacy stop using each vocabulary at its own boundary.

    Given: A stored venue type and a confirmed partial expiry,
    When: Startup reconstructs the request and its terminal,
    Then: The request uses the core type and the execution uses the original venue type.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    repo = cast(AsyncMock, ex.repository)
    repo.get_active_orders_for_recovery.return_value[0]["order_type"] = wire.value
    await ex._recover_pending_orders(exchange)
    assert "c1" in ex.pending_orders
    pending = ex.pending_orders["c1"]
    assert pending.request.order_type == core
    assert pending.stream_terminal_pending is not None
    assert pending.stream_terminal_pending.order_type == wire
    assert pending.cancel_reported_filled == 0.5


@pytest.mark.asyncio
async def test_recovered_terminal_is_not_stream_confirmation() -> None:
    """Replaying the durable terminal cannot stand in for a live stream update.

    Given: A restored half-unit terminal with no post-restart stream confirmation,
    When: A REST cancellation repeats the quantity and the trades book,
    Then: The executor retains correlation for review.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    await ex._recover_pending_orders("kraken_futures")
    client = cast(MagicMock, ex.exchange_client)
    client._log_execution_to_db = AsyncMock()
    client.cancel_order = AsyncMock(
        return_value=SimpleNamespace(
            status=ExchangeOrderStatusEnum.CANCELED, filled=0.5, amount=0.0, remaining=0.0
        )
    )
    cancel = _cancel_request(exchange="kraken_futures").model_copy(
        update={"client_order_id": "c1", "exchange_order_id": "ex-1"}
    )
    await ex._process_cancel(cancel)
    await ex._process_execution(_review_trade(0.25, "ex-1"))
    await ex._process_execution(_review_trade(0.5, "ex-1"))
    assert "c1" in ex.pending_orders
    assert ex.pending_orders["c1"].stream_terminal_seen is False


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["expiry", "cancel"])
async def test_first_terminal_across_requested_cancel(first: str) -> None:
    """Let the first confirmed terminal decide the status.

    Given: An expiry and a requested cancel for one order, with different quantities,
    When: Both wait for the same fills and reconciliation then closes the order,
    Then: One terminal carries the first status and the higher quantity.
    """
    ex, repo = _cancel_executor(tracked=True, live=True)
    expiry = _stream_execution_update("expired")
    expiry.cum_qty = 0.25 if first == "expiry" else 0.5
    _report_cancel_fill(ex.exchange_client, 0.5 if first == "expiry" else 0.25)
    if first == "expiry":
        await ex._process_execution(expiry)
        await ex._process_cancel(_cancel_request())
        expected = ExchangeOrderStatusEnum.EXPIRED
    else:
        await ex._process_cancel(_cancel_request())
        await ex._process_execution(expiry)
        expected = ExchangeOrderStatusEnum.CANCELED
    await ex._process_execution(_review_trade(0.25))
    await ex._process_execution(_review_trade(0.5))
    _terminal_poll_client(ex.exchange_client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders
    repo.insert_order_terminal_once.assert_awaited_once()
    assert repo.insert_order_terminal_once.await_args.args[0]["status"] == expected.value
    event = ex.msg_publisher.send.await_args.args[1]
    assert event.cumulative_filled_quantity == 0.5
    assert event.event == ("expired" if first == "expiry" else "cancelled")
    ex.exchange_client._log_order_update_to_db.assert_awaited_with(db_order_id=6, status=expected)


async def _reconcile_once(ex: Any, exchange: OrderExchange) -> None:
    """Run the order part of one reconciliation cycle for either venue family."""
    if exchange == "kraken_futures":
        await ex._reconcile_with_exchange()
    else:
        await ex._reconcile_order_reads(ex.exchange_client, exchange)


def _fail_first(ex: Any, name: str, failures: int, *, skip: int = 0) -> None:
    """Make an executor coroutine method raise for a run of calls after ``skip`` calls."""
    original = getattr(ex, name)
    calls = {"count": 0}

    async def flaky(*args: object, **kwargs: object) -> object:
        """Raise until the configured failures are used up."""
        calls["count"] += 1
        if skip < calls["count"] <= skip + failures:
            raise OSError(f"{name} failed")
        return await original(*args, **kwargs)

    setattr(ex, name, flaky)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["lifecycle", "replay", "terminal"])
@pytest.mark.parametrize("outcome", ["restored", "successor", "settled"])
async def test_failed_spot_startup_retries_terminal_restore(failure: str, outcome: str) -> None:
    """Retry a rolled-back spot restore until its row settles or is tracked.

    Given: A spot terminal whose startup restore fails and rolls back,
    When: Reconciliation cannot read rows, fails again and then retries,
    Then: The row is restored once, or left to its successor or settlement.
    """
    ex = _retained_restart_executor("kraken", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    rows = repo.get_active_orders_for_recovery.return_value
    if failure == "lifecycle":
        events = repo.get_order_lifecycle_events
        events.side_effect = [OSError("startup"), OSError("again"), events.return_value]
    else:
        _fail_first(
            ex,
            "_republish_recovery_fill_rows" if failure == "replay" else "_handle_cancellation",
            2,
        )
    await ex._recover_pending_orders("kraken")
    assert not ex.pending_orders and not ex.client_by_exchange
    assert ex._recovery_warning_reasons() == ["order recovery retries pending: 1"]
    other = _make_db_order("other", "ex-other")
    last = [other] if outcome == "settled" else [*rows, other]
    repo.get_active_orders_for_recovery.side_effect = [OSError("db"), [*rows, other], last]
    with patch.object(base_module.logger, "warning") as warn:
        await _reconcile_once(ex, "kraken")
        await _reconcile_once(ex, "kraken")
    assert any("Recovery retry for order" in str(entry) for entry in warn.call_args_list)
    assert not ex.pending_orders and ex._spot_restore_ids == {"pub-c1"}
    successor = base_module.PendingOrderState(
        request=make_order(client_order_id="c1"), exchange_order_id="ex-1"
    )
    if outcome == "successor":
        ex.pending_orders["c1"] = successor
    await _reconcile_once(ex, "kraken")
    assert not ex._spot_restore_ids
    assert ex._recovery_warning_reasons() == []
    if outcome == "restored":
        pending = ex.pending_orders["c1"]
        assert pending.cancel_reported_filled == 0.5
        assert ex.client_by_exchange == {"ex-1": "c1"}
    elif outcome == "successor":
        assert ex.pending_orders["c1"] is successor
    else:
        assert not ex.pending_orders
    assert "other" not in ex.pending_orders
    ex._spot_restore_ids = {"pub-c1"}
    ex.repository = None
    await ex._retry_failed_spot_recoveries("kraken")
    assert ex._spot_restore_ids == {"pub-c1"}


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures", "walutomat"])
@pytest.mark.parametrize(("field", "value"), [("order_type", "trailing-stop"), ("side", "short")])
async def test_unrebuildable_terminal_restore_is_held_for_review(
    exchange: OrderExchange, field: str, value: str
) -> None:
    """Fail closed when a durable row cannot be rebuilt without inventing data.

    Given: A confirmed terminal on a row with a wire-only type or an unknown side,
    When: Startup restores it and reconciliation runs twice,
    Then: It is reported once for review, never retried and never rebuilt as market.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    ex._park_for_recovery_review = AsyncMock(return_value=True)
    repo = cast(AsyncMock, ex.repository)
    repo.get_active_orders_for_recovery.return_value[0][field] = value
    with patch.object(base_module.logger, "critical") as critical:
        await ex._recover_pending_orders(exchange)
        for _ in range(2):
            await _reconcile_once(ex, exchange)
        await ex._recover_pending_orders(exchange)
    assert not ex.pending_orders and not ex.client_by_exchange
    critical.assert_called_once()
    assert "needs operator review" in critical.call_args.args[0]
    assert repo.get_order_lifecycle_events.await_count == 2
    assert ex._recovery_warning_reasons() == ["order recovery needs review: 1"]
    reasons = ex._heartbeat_warning_reasons(0.0, 0.0, {})
    assert "order recovery needs review: 1" in reasons
    assert ex.msg_publisher is not None
    cast(AsyncMock, ex.msg_publisher.send).assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_native_retry_logs_one_warning_per_cycle() -> None:
    """Report a transient Futures restore failure without repeating its traceback.

    Given: A lifecycle read that keeps failing after startup,
    When: Two inventory cycles retry it,
    Then: Only the first failure logs a traceback and the heartbeat reports the retry.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    repo.get_order_lifecycle_events.side_effect = OSError("down")
    with (
        patch.object(base_module.logger, "opt") as opt,
        patch.object(base_module.logger, "warning") as warn,
    ):
        await ex._recover_pending_orders("kraken_futures")
        await ex._reconcile_with_exchange()
        await ex._reconcile_with_exchange()
    opt.return_value.error.assert_called_once()
    retries = [entry for entry in warn.call_args_list if "Recovery retry" in str(entry)]
    assert len(retries) == 2
    assert ex._recovery_warning_reasons() == ["order recovery retries pending: 1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_cancel_result_cannot_revive_failed_restore(exchange: OrderExchange) -> None:
    """Record a stronger REST confirmation without reviving a rolled-back holder.

    Given: A startup restore whose replay fails while a cancel result waits on its lock,
    When: The cancel result reports more than the restore had replayed,
    Then: It is recorded and published untracked, and the retry restores the route.
    """
    ex = _retained_restart_executor(exchange, "unavailable")
    repo = cast(AsyncMock, ex.repository)
    client = cast(MagicMock, ex.exchange_client)
    client.cancel_order = AsyncMock(
        return_value=SimpleNamespace(
            status=ExchangeOrderStatusEnum.CANCELED, filled=0.75, amount=1.0, remaining=0.25
        )
    )
    entered = asyncio.Event()
    release = asyncio.Event()
    replay = ex._republish_recovery_fill_rows

    async def delayed(*_args: object, lock_held: bool = False) -> None:
        """Fail the replay once the cancel result is waiting."""
        entered.set()
        await release.wait()
        raise OSError("replay failed")

    ex._republish_recovery_fill_rows = delayed
    startup = asyncio.create_task(ex._recover_pending_orders(exchange))
    await entered.wait()
    cancel = _cancel_request(exchange=exchange).model_copy(
        update={"client_order_id": "c1", "exchange_order_id": "ex-1"}
    )
    task = asyncio.create_task(ex._process_cancel(cancel))
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    await asyncio.gather(startup, task)
    assert not ex.pending_orders and not ex.client_by_exchange
    assert repo.insert_order_terminal_once.await_args.args[0]["cum_fill_size"] == 0.75
    assert ex.msg_publisher is not None
    sent = cast(AsyncMock, ex.msg_publisher.send).await_args
    assert sent is not None and sent.args[1].cumulative_filled_quantity == 0.75
    ex._republish_recovery_fill_rows = replay
    await _reconcile_once(ex, exchange)
    assert ex.pending_orders["c1"].cancel_reported_filled == 0.5


@pytest.mark.asyncio
async def test_failed_restore_forgets_replayed_exec_ids() -> None:
    """Let a retry republish the fill a failed restore had already sent.

    Given: A restore that republishes a quarter-unit row and then fails on its terminal,
    When: The next inventory cycle retries the restore,
    Then: The row is republished under its own id and counted, so no gap remains.
    """
    ex = _retained_restart_executor("kraken_futures", "unavailable")
    repo = cast(AsyncMock, ex.repository)
    cast(MagicMock, ex.exchange_client)._log_execution_to_db = AsyncMock()
    repo.get_fill_venue_events_for_order_identity.return_value = [_fill_row(0.25, 0.25, "first")]
    _fail_first(ex, "_handle_cancellation", 1, skip=1)
    await ex._recover_pending_orders("kraken_futures")
    assert not ex.pending_orders
    assert "first" not in ex._seen_exec_ids
    await ex._reconcile_with_exchange()
    pending = ex.pending_orders["c1"]
    assert pending.last_seen_cum_qty == 0.25
    assert "first" in ex._seen_exec_ids
    fills = [fill for fill in _recovery_sent_fills(ex) if isinstance(fill, ExecutionData)]
    assert [fill.trade_id for fill in fills] == ["first", "first"]


@pytest.mark.asyncio
async def test_recovery_replay_stops_after_completing_fill() -> None:
    """Skip covered rows once a replayed fill completes and forgets the order.

    Given: Two recorded rows for one completing fill,
    When: The first replay closes the order,
    Then: The second row is skipped instead of failing the restore.
    """
    ex = TestRecoveryWatermarkSeeding()._executor([], [])
    order = _make_db_order()
    rows = [_fill_row(1.0, 1.0, "done"), _fill_row(1.0, 1.0, "done")]
    pending, _ = ex._register_recovered_pending(
        order,
        "ex-1",
        None,
        base_module._RecoveryWatermarks(0.0, 0.0, rows, {}, set(), None),
        "kraken",
    )

    async def complete(*_args: object) -> None:
        """Close the order as a completing fill would."""
        ex.pending_orders.pop("c1")

    ex._apply_correlated_execution = AsyncMock(side_effect=complete)
    await ex._republish_recovery_fill_rows(rows, "ex-1", pending, "kraken")
    ex._apply_correlated_execution.assert_awaited_once()


@pytest.mark.asyncio
async def test_stronger_rest_result_after_cleanup_resumes_tracking() -> None:
    """Resume a closed order when the REST cancel result reports more.

    Given: A quarter-unit stream cancel whose trade booked and whose review closed,
    When: The requested cancel returns half a unit after cleanup,
    Then: The row reopens, the trailing trade books, and the row closes again.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    holder = ex.pending_orders[_CANCEL_CID]
    client = ex.exchange_client
    _terminal_poll_client(client, 0.25, 100.0)
    stream = _stream_execution_update()
    stream.cum_qty = 0.25
    await ex._process_execution(stream)
    await ex._process_execution(_review_trade(0.25))
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders and not ex.client_by_exchange
    _report_cancel_fill(client, 0.5)
    await ex._process_cancel(_cancel_request())
    assert ex.pending_orders.get(_CANCEL_CID) is holder
    assert ex.client_by_exchange == {"ex-cancel": _CANCEL_CID}
    assert _CANCEL_CID not in ex._retired_pending
    assert client._log_order_update_to_db.await_args.kwargs["status"] == (
        ExchangeOrderStatusEnum.OPEN
    )
    await ex._process_execution(_review_trade(0.5))
    _terminal_poll_client(client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders and not ex.orphaned_executions
    statuses = [entry.kwargs["status"] for entry in client._log_order_update_to_db.await_args_list]
    open_, cancelled = ExchangeOrderStatusEnum.OPEN, ExchangeOrderStatusEnum.CANCELED
    assert statuses == [open_, cancelled, open_, open_, cancelled]
    events = [entry.args[1] for entry in ex.msg_publisher.send.await_args_list]
    assert [event.last_size for event in events if isinstance(event, ExecutionData)] == [0.25, 0.25]
    targets = [
        event.cumulative_filled_quantity for event in events if isinstance(event, OrderEventData)
    ]
    assert targets == [0.25, 0.5]


@pytest.mark.asyncio
@pytest.mark.parametrize("filled", [0.25, None])
async def test_covered_rest_result_after_cleanup_stays_untracked(filled: float | None) -> None:
    """Keep a repeated REST confirmation on the untracked path after cleanup.

    Given: A requested cancel whose quarter-unit trade booked and closed the order,
    When: The same cancel result arrives again,
    Then: It is published without reinstalling the route.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    client = ex.exchange_client
    _report_cancel_fill(client, 0.25)
    _terminal_poll_client(client, 0.25, 100.0)
    stream = _stream_execution_update()
    stream.cum_qty = 0.25
    await ex._process_cancel(_cancel_request())
    await ex._process_execution(stream)
    await ex._process_execution(_review_trade(0.25))
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders
    assert _CANCEL_CID in ex._retired_pending
    sent = ex.msg_publisher.send.await_count
    _report_cancel_fill(client, filled or 0.0)
    if filled is None:
        client.cancel_order.return_value.amount = 0.0
    await ex._process_cancel(_cancel_request())
    assert not ex.pending_orders and not ex.client_by_exchange
    assert ex.msg_publisher.send.await_count == sent + 1


def test_retired_holders_are_bounded() -> None:
    """Keep only recent closed terminals and ignore holders without terminal evidence.

    Given: More closed live terminals than the bound, and orders without a terminal,
    When: They are retired,
    Then: Only the most recent terminals remain.
    """
    ex: Any = MergedDummyExecutor()
    terminal = _stream_execution_update()
    for index in range(base_module._RETIRED_PENDING_MAX + 2):
        order = make_order(client_order_id=f"o{index}", mode="live")
        holder = base_module.PendingOrderState(request=order, stream_terminal_pending=terminal)
        ex._retire_pending(holder)
    ex._retire_pending(holder)
    ex._retire_pending(
        base_module.PendingOrderState(request=make_order(client_order_id="x", mode="live"))
    )
    paper = make_order(client_order_id="p", mode="paper")
    ex._retire_pending(
        base_module.PendingOrderState(request=paper, stream_terminal_pending=terminal)
    )
    assert len(ex._retired_pending) == base_module._RETIRED_PENDING_MAX
    assert "o0" not in ex._retired_pending and "o1" not in ex._retired_pending
    assert next(reversed(ex._retired_pending)) == holder.request.client_order_id


@pytest.mark.asyncio
@pytest.mark.parametrize("polled", [False, True])
async def test_polled_cancel_frame_is_not_stream_confirmation(polled: bool) -> None:
    """Review a polled requested cancel even when two REST reads agree.

    Given: A requested quarter-unit cancel and a matching terminal frame,
    When: The quarter-unit trade books,
    Then: A private stream frame closes the order, but a polled frame waits for review.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True, exchange="walutomat")
    if polled:
        ex.PRIVATE_TERMINAL_STREAM = WalutomatOrderExecutor.PRIVATE_TERMINAL_STREAM
    holder = ex.pending_orders[_CANCEL_CID]
    _report_cancel_fill(ex.exchange_client, 0.25)
    _terminal_poll_client(ex.exchange_client, 0.25, 100.0)
    frame = _stream_execution_update()
    frame.cum_qty = 0.25
    await ex._process_cancel(_cancel_request(exchange="walutomat"))
    await ex._process_execution(frame)
    await ex._process_execution(_review_trade(0.25))
    assert holder.stream_terminal_seen is not polled
    await ex._reconcile_tracked_orders("walutomat", {})
    assert not ex.pending_orders


@pytest.fixture
async def resolution_repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a SQLite repository with the order-resolution schema."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'orr.db').as_posix()}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _live_db_order(client_order_id: str = "c1", mode: str = "live") -> OrderRow:
    """Build a recovered live order row of the intent wallet."""
    return cast(
        OrderRow,
        {
            **_make_db_order(client_order_id),
            "mode": mode,
            "wallet_public_id": _INTENT_WALLET,
            "leverage": None,
            "reduce_only": False,
            "operator_public_id": None,
            "plan_public_id": None,
        },
    )


@pytest.mark.asyncio
async def test_failed_recovery_parks_order_for_review(
    resolution_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An order whose restore fails blocks new exposure until an owner reset.

    Given: a live order whose recovery raises,
    When: startup recovery runs,
    Then: its guard is opened and held with kind recovery_review.
    """
    ex = MergedDummyExecutor()
    client = AsyncMock()
    client.get_orders = AsyncMock(return_value=[])
    ex.exchange_client = client
    ex.repository = resolution_repository
    monkeypatch.setattr(
        resolution_repository,
        "get_active_orders_for_recovery",
        AsyncMock(return_value=[_live_db_order()]),
    )
    monkeypatch.setattr(
        ex, "_recover_single_order", AsyncMock(side_effect=ValueError("unknown order type"))
    )
    await ex._recover_pending_orders("kraken")
    guards = await OrderResolutionStore(resolution_repository).list_open()
    assert [(g.key.client_order_id, g.hold_kind) for g in guards] == [("c1", "recovery_review")]


@pytest.mark.asyncio
async def test_native_recovery_persists_its_review_hold(
    resolution_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unresolved native recovery must survive another restart.

    Given: A durable Futures order whose submission context is unknown.
    When: Two successive executor instances park it during recovery.
    Then: One durable review hold survives, without assuming the venue order is terminal.
    """
    row = _live_db_order()
    row["exchange"] = "kraken_futures"
    row["instrument"] = "BTC-USD-PERP"
    monkeypatch.setattr(
        resolution_repository, "get_active_orders_for_recovery", AsyncMock(return_value=[row])
    )
    for _ in range(2):
        executor = KrakenFuturesOrderExecutor(wallet_public_id=_INTENT_WALLET)
        executor.repository = resolution_repository
        client = MagicMock(spec=KrakenFuturesExchangeClient)
        monkeypatch.setattr(
            executor,
            "_current_native_inventory",
            AsyncMock(return_value=base_module.CurrentFuturesInventoryRead(None, None, "unknown")),
        )
        assert not await executor._recover_native_inventory_orders(client, "kraken_futures")
        client.create_order.assert_not_awaited()
    [guard] = await OrderResolutionStore(resolution_repository).list_open()
    assert guard.key == GuardKey(_INTENT_WALLET, "kraken_futures", "c1")
    assert guard.hold_kind == "recovery_review"


@pytest.mark.asyncio
async def test_recovery_review_skips_and_survives_failures(
    resolution_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Parking is skipped without a SQL store or for paper, and a failed write is logged.

    Given: a mock repository, a paper order, and a store whose write fails,
    When: orders are parked,
    Then: nothing is written and the failure does not raise.
    """
    ex = MergedDummyExecutor()
    ex.repository = MagicMock()
    assert await ex._park_for_recovery_review(_live_db_order(), "x") is True
    ex.repository = resolution_repository
    assert await ex._park_for_recovery_review(_live_db_order(mode="paper"), "x") is True
    monkeypatch.setattr(
        OrderResolutionStore, "park_for_review", AsyncMock(side_effect=OSError("down"))
    )
    assert await ex._park_for_recovery_review(_live_db_order(), "x") is False
    assert await OrderResolutionStore(resolution_repository).list_open() == []


@pytest.mark.asyncio
async def test_refusal_before_send_is_recorded_for_live_orders(
    resolution_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pre-send refusals of live orders reach the guard store; others are skipped.

    Given: a guarded live order, a paper order and a failing store,
    When: refusals before send are recorded,
    Then: only the live order gets a refusal fact and a failure does not raise.
    """
    ex = MergedDummyExecutor()
    ex.repository = resolution_repository
    store = OrderResolutionStore(resolution_repository)
    await store.open_guard(
        {
            "wallet_public_id": _INTENT_WALLET,
            "exchange": "kraken",
            "client_order_id": "c1",
            "instrument": "BTC-USD",
            "side": "buy",
            "quantity": 1.0,
            "opened_at": datetime.now(UTC),
        }
    )
    live = make_order(exchange="kraken", mode="live", wallet_public_id=_INTENT_WALLET)
    await ex._record_refusal_before_send(make_order(mode="paper"), "x")
    await ex._record_refusal_before_send(live, "credential rotation")
    proof = await store.prove_and_release(
        GuardKey(_INTENT_WALLET, "kraken", "c1"), datetime.now(UTC)
    )
    assert proof.outcome == "released"
    monkeypatch.setattr(
        OrderResolutionStore, "refuse_before_send", AsyncMock(side_effect=OSError("down"))
    )
    await ex._record_refusal_before_send(live, "credential rotation")


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["material", "rotation", "held"])
async def test_only_decisive_presend_refusals_are_recorded(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Keep a missing material proof distinct from a credential decision.

    Given: a live order refused for unproven material, a rotated credential,
        or material that fails before dispatch,
    When: the order is processed,
    Then: only the credential decision is recorded as a pre-send refusal.
    """
    ex = MergedDummyExecutor()
    record = AsyncMock()
    monkeypatch.setattr(ex, "_publish_order_status", AsyncMock(return_value=True))
    monkeypatch.setattr(ex, "_record_refusal_before_send", record)
    errors = {
        "material": TradeCommandMaterialUnavailableError(None, "x"),
        "rotation": OneshotCredentialRotationError("rotated"),
    }
    if failure == "held":
        monkeypatch.setattr(
            ex, "_require_consistent_command_material", AsyncMock(side_effect=errors["material"])
        )
        assert await ex._refuse_inconsistent_command_material(make_order()) is True
    else:
        monkeypatch.setattr(ex, "_execute_live_order", AsyncMock(side_effect=errors[failure]))
        monkeypatch.setattr(ex, "_refuse_before_live_submit", AsyncMock(return_value=False))
        await ex._process_order(
            make_order(exchange="kraken", mode="live", wallet_public_id=_INTENT_WALLET)
        )
    assert record.await_count == int(failure == "rotation")


@pytest.mark.asyncio
@pytest.mark.parametrize("review_due", [True, False])
async def test_deferred_gap_keeps_tracking(review_due: bool) -> None:
    """Keep an order whose missing fill could not be booked yet.

    Given: A cancel without a quantity, and a venue read with an unbooked half unit,
    When: The fee lookup defers the booking and the venue repeats the cancel reply,
    Then: The order stays tracked, and the next read with a fee books the fill first.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    await ex._process_cancel(_cancel_request())
    holder = ex.pending_orders[_CANCEL_CID]
    holder.terminal_review_at = time_module.monotonic() - 1 if review_due else None
    _terminal_poll_client(ex.exchange_client, 0.5, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert ex._gap_fee_deferrals == {"ex-cancel": 1}
    await ex._process_cancel(_cancel_request())
    assert ex.pending_orders.get(_CANCEL_CID) is holder
    assert holder.last_seen_cum_qty == 0.0
    ex._gap_fee_deferrals["ex-cancel"] = 100
    await ex._reconcile_tracked_orders("kraken", {})
    assert holder.last_seen_cum_qty == 0.5
    assert not ex.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["open", "unproven"])
async def test_due_review_waits_for_a_final_venue_answer(answer: str) -> None:
    """Close nothing while the venue read is not final.

    Given: A due review after a cancel without a quantity,
    When: The venue still shows the order open, or marks its filled quantity unproven,
    Then: The order stays tracked and no fill is invented.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    await ex._process_cancel(_cancel_request())
    holder = ex.pending_orders[_CANCEL_CID]
    holder.terminal_review_at = time_module.monotonic() - 1
    _terminal_poll_client(ex.exchange_client, 0.5, 100.0)
    snapshot = ex.exchange_client.get_order.return_value
    if answer == "open":
        snapshot.status = ExchangeOrderStatusEnum.OPEN
    else:
        snapshot.filled_reported = False
    await ex._reconcile_tracked_orders("kraken", {})
    assert ex.pending_orders[_CANCEL_CID] is holder
    assert (holder.last_seen_cum_qty, holder.cancel_reported_filled) == (0.0, 0.0)


@pytest.mark.asyncio
async def test_due_review_retries_a_failed_venue_read() -> None:
    """Give one failed read another chance before the order is closed.

    Given: A due review after a cancel without a quantity,
    When: The first venue read fails and the next one proves that nothing filled,
    Then: The order stays tracked after the failure and closes after the proof.
    """
    ex, _repo = _cancel_executor(tracked=True, live=True)
    await ex._process_cancel(_cancel_request())
    ex.pending_orders[_CANCEL_CID].terminal_review_at = time_module.monotonic() - 1
    ex.exchange_client.get_order = AsyncMock(side_effect=OSError("rate limited"))
    await ex._reconcile_tracked_orders("kraken", {})
    assert _CANCEL_CID in ex.pending_orders
    _terminal_poll_client(ex.exchange_client, 0.0, 100.0)
    await ex._reconcile_tracked_orders("kraken", {})
    assert not ex.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["open", "unproven", "filled"])
async def test_native_due_review_respects_the_venue_answer(answer: str) -> None:
    """Keep a Futures order that the venue does not confirm as finished and booked.

    Given: A due Futures review after a cancel without a quantity,
    When: The venue shows the order open, or finished with more filled than is booked,
    Then: The review is postponed, or the terminal is held until the fill is booked.
        What an open order has filled counts as reported too.
    """
    ex, _repo = _cancel_executor(tracked=True, exchange="kraken_futures", live=True)
    await ex._process_cancel(_cancel_request(exchange="kraken_futures"))
    holder = ex.pending_orders[_CANCEL_CID]
    holder.terminal_review_at = time_module.monotonic() - 1
    client = MagicMock(spec=KrakenFuturesExchangeClient)
    _terminal_poll_client(client, 0.5, 100.0)
    snapshot = client.get_order.return_value
    snapshot.remaining = 0.0
    client.get_order_fills = AsyncMock(return_value=KrakenFuturesOrderFills([]))
    if answer == "open":
        snapshot.status = ExchangeOrderStatusEnum.OPEN
    elif answer == "filled":
        snapshot.status = ExchangeOrderStatusEnum.CLOSED
        snapshot.filled = 1.0
    ex.exchange_client = client
    await ex._retry_native_confirmed_terminals("kraken_futures")
    assert ex.pending_orders[_CANCEL_CID] is holder
    assert (holder.terminal_review_at > time_module.monotonic()) is (answer == "open")
    assert holder.cancel_reported_filled == {"open": 0.5, "unproven": 0.5, "filled": 1.0}[answer]
    assert holder.cancel_proven_filled == (1.0 if answer == "filled" else None)


def _blank_recovery_db_order(wallet_public_id: str, exchange: str = "kraken") -> OrderRow:
    """Build a legacy active DB order row carrying a whitespace venue order ID."""
    now = datetime.now(UTC)
    return cast(
        OrderRow,
        {
            "id": 7,
            "public_id": "ord-pub-blank",
            "client_order_id": "cid-blank",
            "exchange": exchange,
            "exchange_order_id": "   ",
            "instrument": "BTC-USD",
            "side": "buy",
            "order_type": "market",
            "size": 1.0,
            "price": None,
            "status": "open",
            "filled_size": 0.0,
            "mode": "live",
            "created_at": now,
            "timestamp": now,
            "session_id": "s1",
            "sequence_id": 1,
            "wallet_public_id": wallet_public_id,
        },
    )


@pytest.mark.asyncio
async def test_startup_recovery_ignores_whitespace_exchange_order_id() -> None:
    """Startup recovery refuses blank venue IDs and parks unprovable legacy rows.

    Given: An active DB order row whose exchange_order_id is whitespace-only,
    When: _restore_confirmed_terminal inspects it, client_order_id is empty, or
        the venue cannot prove the order by client_order_id,
    Then: Blank IDs never register in client_by_exchange and unprovable rows
        are parked durably for operator review.
    """
    ex, _repo = _cancel_executor(tracked=False, live=True)
    db_order = _blank_recovery_db_order(ex.wallet_public_id)
    assert await ex._restore_confirmed_terminal(db_order, "kraken") is False
    assert (
        await ex._recover_single_order({**db_order, "client_order_id": ""}, {}, "kraken") is False
    )

    ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
    park = AsyncMock(return_value=True)
    ex._park_for_recovery_review = park
    failed: set[str] = set()
    assert (
        await ex._recover_or_schedule(db_order, {}, "kraken", repeated=False, failed=failed)
        is False
    )
    assert failed == set()
    assert ex._terminal_recovery_review["ord-pub-blank"] == "cid-blank"
    park.assert_awaited_once()
    assert not ex.pending_orders
    assert not ex.client_by_exchange


@pytest.mark.asyncio
async def test_startup_recovery_resolves_legacy_blank_id_open_and_terminal_across_reconcile() -> (
    None
):
    """Legacy blank-ID rows recover open or terminal orders across startup and reconcile.

    Given: An accepted legacy active order row carrying whitespace exchange_order_id,
    When: Startup hits a transient venue outage and the next reconcile cycle gets
        a terminal venue snapshot, or startup finds the open snapshot directly,
        or DB venue-ID repair returns None,
    Then: Transient errors retry on reconcile and finalize terminal outcomes,
        open matches repair and track directly, and repair failure schedules retry.
    """
    ex_retry, retry_repo = _cancel_executor(tracked=False, live=True)
    db_order = _blank_recovery_db_order(ex_retry.wallet_public_id)
    terminal_snap = ExchangeOrderSnapshot(
        id="OREAL-TERM-1",
        client_order_id="cid-blank",
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=1.0,
        filled=1.0,
        remaining=0.0,
        price=100.0,
        status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=datetime.now(UTC),
    )
    retry_repo.get_active_orders_for_recovery = AsyncMock(return_value=[db_order])
    retry_repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    retry_repo.get_executions_for_order = AsyncMock(return_value=[])
    retry_repo.get_order_lifecycle_events = AsyncMock(return_value=[])
    ex_retry.exchange_client.get_orders = AsyncMock(return_value=[])
    ex_retry.exchange_client.find_order_by_client_id = AsyncMock(
        side_effect=[ConnectionError("temporary venue outage"), terminal_snap]
    )
    ex_retry.exchange_client._log_order_update_to_db = AsyncMock(return_value=14)
    ex_retry._reconcile_fill_gap = AsyncMock(return_value="emitted")
    emit_terminal = AsyncMock()
    ex_retry._emit_disappeared_terminal = emit_terminal

    await ex_retry._recover_pending_orders("kraken")
    assert ex_retry._spot_restore_ids == {"ord-pub-blank"}
    assert not ex_retry.pending_orders

    await ex_retry._retry_failed_spot_recoveries("kraken")
    assert ex_retry._spot_restore_ids == set()
    ex_retry.exchange_client._log_order_update_to_db.assert_awaited_once_with(
        db_order_id=7,
        status=ExchangeOrderStatusEnum.OPEN,
        exchange_order_id="OREAL-TERM-1",
        error=None,
    )
    emit_terminal.assert_awaited_once()
    assert emit_terminal.await_args is not None
    assert emit_terminal.await_args.args[1] == "OREAL-TERM-1"

    ex_open, open_repo = _cancel_executor(tracked=False, live=True)
    open_snap = replace(
        terminal_snap,
        id="OREAL-OPEN-1",
        filled=0.0,
        remaining=1.0,
        status=ExchangeOrderStatusEnum.OPEN,
    )
    open_repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    open_repo.get_executions_for_order = AsyncMock(return_value=[])
    open_repo.get_order_lifecycle_events = AsyncMock(return_value=[])
    ex_open.exchange_client.find_order_by_client_id = AsyncMock()
    ex_open.exchange_client._log_order_update_to_db = AsyncMock(return_value=21)
    ex_open._publish_order_status = AsyncMock(return_value=True)
    ex_open._recovered_oneshot = AsyncMock(return_value=False)
    assert (
        await ex_open._recover_single_order(db_order, {"OREAL-OPEN-1": open_snap}, "kraken") is True
    )
    ex_open.exchange_client.find_order_by_client_id.assert_not_awaited()
    assert ex_open.pending_orders["cid-blank"].db_order_id == 21
    assert ex_open.client_by_exchange["OREAL-OPEN-1"] == "cid-blank"

    ex_db_fail, _fail_repo = _cancel_executor(tracked=False, live=True)
    ex_db_fail.exchange_client.find_order_by_client_id = AsyncMock(return_value=terminal_snap)
    ex_db_fail.exchange_client._log_order_update_to_db = AsyncMock(return_value=None)
    retry_failed: set[str] = set()
    assert (
        await ex_db_fail._recover_or_schedule(
            db_order, {}, "kraken", repeated=False, failed=retry_failed
        )
        is False
    )
    assert retry_failed == {"ord-pub-blank"}


@pytest.mark.asyncio
async def test_restore_failed_parks_not_implemented_and_retries_until_park_commits(
    resolution_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Park NotImplementedError permanently and keep retrying if the durable park fails.

    Given: a legacy blank-ID live order whose adapter raises NotImplementedError
        (e.g. Walutomat without zero-fill terminal proof), and an OrderResolutionStore
        whose first park_for_review write fails before succeeding on retry,
    When: _recover_or_schedule runs twice,
    Then: the first attempt returns retry=True so the order stays in failed,
        and the second attempt commits the durable guard and drops it from failed.
    """
    ex, _mock_repo = _cancel_executor(tracked=False, live=True)
    wallet = "00000000-0000-7000-8000-000000000077"
    ex.wallet_public_id = wallet
    ex.repository = resolution_repository
    db_order = _blank_recovery_db_order(wallet, exchange="walutomat")
    ex.exchange_client.find_order_by_client_id = AsyncMock(
        side_effect=NotImplementedError("Walutomat cannot prove zero-fill terminal absence")
    )
    real_park = OrderResolutionStore.park_for_review
    attempts = 0

    async def flaky_park(self: OrderResolutionStore, *args: Any, **kwargs: Any) -> GuardKey | None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("temporary db write failure")
        return await real_park(self, *args, **kwargs)

    monkeypatch.setattr(OrderResolutionStore, "park_for_review", flaky_park)

    failed_first: set[str] = set()
    await ex._recover_or_schedule(db_order, {}, "walutomat", repeated=False, failed=failed_first)
    assert failed_first == {"ord-pub-blank"}
    assert ex._terminal_recovery_review["ord-pub-blank"] == "cid-blank"
    assert await OrderResolutionStore(resolution_repository).list_open() == []

    failed_second: set[str] = set()
    await ex._recover_or_schedule(db_order, {}, "walutomat", repeated=True, failed=failed_second)
    assert failed_second == set()
    open_guards = await OrderResolutionStore(resolution_repository).list_open()
    assert len(open_guards) == 1
    assert open_guards[0].key.client_order_id == "cid-blank"


@pytest.mark.asyncio
async def test_recovery_watermarks_ignore_foreign_scope_fills_sharing_cid(
    tmp_path: Path,
) -> None:
    """Two orders sharing a CID never leak durable fills across scopes on recovery.

    Given: a real SQLite repository where durable fill_observed rows under
        ``cid-shared`` exist in another wallet, another exchange, another mode,
        another instrument, and under a different usable exchange_order_id,
    When: _read_recovery_watermarks runs for the target order's verified scope,
    Then: all foreign-scope fills are excluded, while a same-scope fill with
        blank or matching exchange_order_id is retained.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'scoped_watermarks.db'}")
    await repo.create_all()
    now = datetime.now(UTC)
    wallet_a = "00000000-0000-7000-8000-0000000000aa"
    wallet_b = "00000000-0000-7000-8000-0000000000bb"
    try:
        base_event: dict[str, Any] = {
            "timestamp": now,
            "session_id": "s1",
            "event_type": "fill_observed",
            "command_public_id": None,
            "client_order_id": "cid-shared",
            "venue_client_id": None,
            "side": "buy",
            "status": "partially_filled",
            "fill_price": 100.0,
            "fill_size": 0.5,
            "cum_fill_size": 0.5,
            "fee": 0.01,
            "fee_asset": "USD",
            "trade_id": None,
            "error": None,
            "venue_timestamp": now,
            "received_at": now,
        }
        foreign_cases = [
            {
                "wallet_public_id": wallet_b,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "BTC-USD",
                "exchange_order_id": "OID-A",
                "exec_id": "e-wallet",
            },
            {
                "wallet_public_id": wallet_a,
                "exchange": "walutomat",
                "mode": "live",
                "instrument": "BTC-USD",
                "exchange_order_id": "OID-A",
                "exec_id": "e-ex",
            },
            {
                "wallet_public_id": wallet_a,
                "exchange": "kraken",
                "mode": "paper",
                "instrument": "BTC-USD",
                "exchange_order_id": "OID-A",
                "exec_id": "e-mode",
            },
            {
                "wallet_public_id": wallet_a,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "ETH-USD",
                "exchange_order_id": "OID-A",
                "exec_id": "e-inst",
            },
            {
                "wallet_public_id": wallet_a,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "BTC-USD",
                "exchange_order_id": "OID-OTHER",
                "exec_id": "e-oid",
            },
        ]
        for idx, overrides in enumerate(foreign_cases, start=1):
            await repo.insert_venue_event(
                cast(
                    VenueEventInsertRow,
                    {
                        **base_event,
                        **overrides,
                        "sequence_id": idx,
                        "shard_key": f"{overrides['exchange']}.{overrides['instrument']}.{overrides['mode']}",
                    },
                )
            )

        ex = MergedDummyExecutor(wallet_public_id=wallet_a)
        ex.repository = repo
        scope = OrderIdentityScope(
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            wallet_public_id=wallet_a,
            exchange_order_id="OID-A",
        )
        empty_seeds = await ex._read_recovery_watermarks("cid-shared", "ord-pub-a", scope)
        assert empty_seeds is not None
        assert empty_seeds.fill_rows == []
        assert empty_seeds.last_recorded_cum_qty == 0.0

        await repo.insert_venue_event(
            cast(
                VenueEventInsertRow,
                {
                    **base_event,
                    "sequence_id": 10,
                    "wallet_public_id": wallet_a.upper().replace("-", ""),
                    "exchange": "kraken",
                    "mode": "live",
                    "instrument": "BTC-USD",
                    "shard_key": "kraken.BTC-USD.live",
                    "exchange_order_id": "   ",
                    "exec_id": "e-same-blank",
                    "cum_fill_size": 0.25,
                    "fill_size": 0.25,
                },
            )
        )
        matched_seeds = await ex._read_recovery_watermarks("cid-shared", "ord-pub-a", scope)
        assert matched_seeds is not None
        assert [row["exec_id"] for row in matched_seeds.fill_rows] == ["e-same-blank"]
        assert matched_seeds.last_recorded_cum_qty == pytest.approx(0.25)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_recovery_preserves_published_fill_across_symbol_rename_and_rejects_reused_symbol(
    tmp_path: Path,
) -> None:
    """Executor recovery proves pre-rename fills by stable instrument lineage.

    Given: an active partially-filled order whose instrument symbol renamed from
        ``XBT-USD`` to ``BTC-USD`` after publishing a ``0.4`` fill under
        ``XBT-USD``, while a competing distinct instrument later reused
        ``XBT-USD`` and recorded a pre-ACK fill sharing the same CID alongside
        an unrelated ``ETH-USD`` pre-ACK fill,
    When: startup recovery loads the active order under ``BTC-USD`` and seeds
        watermarks (and delta-only cumulative persistence reads durable fills),
    Then: the pre-rename ``XBT-USD`` fill proves the published ``0.4`` prefix
        without blocking recovery, while both the competing post-rename
        ``XBT-USD`` fill and the ``ETH-USD`` fill are rejected.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'recovery_rename.db'}")
    await repo.create_all()
    t0 = datetime(2026, 7, 1, 10, 0, tzinfo=UTC)
    t_rename = t0 + timedelta(hours=1)
    wallet = "00000000-0000-7000-8000-0000000000aa"
    sym_a = "00000000-0000-7000-8000-000000000a01"
    sym_b = "00000000-0000-7000-8000-000000000a02"
    inst_a = "00000000-0000-7000-8000-000000000b01"
    inst_b = "00000000-0000-7000-8000-000000000b02"
    ord_a = "00000000-0000-7000-8000-000000000c01"
    session_id = "00000000-0000-7000-8000-000000000901"

    try:
        async with repo.session() as s:
            s.add_all(
                [
                    Symbol(
                        public_id=sym_a,
                        native_symbol="XBT-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t0,
                        known_to=t_rename,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Symbol(
                        public_id=sym_a,
                        native_symbol="BTC-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Symbol(
                        public_id=sym_b,
                        native_symbol="XBT-USD",
                        base="XBT",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t_rename,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=3,
                    ),
                    Instrument(
                        public_id=inst_a,
                        symbol_public_id=sym_a,
                        exchange="kraken",
                        timestamp=t0,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Instrument(
                        public_id=inst_b,
                        symbol_public_id=sym_b,
                        exchange="kraken",
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Order(
                        public_id=ord_a,
                        instrument_public_id=inst_a,
                        wallet_public_id=wallet,
                        mode="live",
                        client_order_id="cid-rename",
                        exchange_order_id="OID-A",
                        created_at=t0,
                        timestamp=t0,
                        side="buy",
                        order_type="limit",
                        price=100.0,
                        size=1.0,
                        filled_size=0.4,
                        status="partially_filled",
                        session_id=session_id,
                        sequence_id=1,
                        known_to=KNOWN_TO_MAX,
                    ),
                    Execution(
                        order_public_id=ord_a,
                        wallet_public_id=wallet,
                        operator_public_id=None,
                        exchange="kraken",
                        mode="live",
                        scope_sequence=1,
                        exec_id="e-pre-rename",
                        trade_id="t-pre-rename",
                        side="buy",
                        status="partial",
                        price=100.0,
                        size=0.4,
                        fee=0.02,
                        fee_asset="USD",
                        executed_at=t0 + timedelta(minutes=5),
                        liquidity_role="maker",
                        timestamp=t0 + timedelta(minutes=5),
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                ]
            )
            await s.commit()

        pre_rename_at = t0 + timedelta(minutes=5)
        post_rename_at = t_rename + timedelta(minutes=5)
        for seq, symbol, at, exec_id, oid, fill_sz, cum_sz in (
            (1, "XBT-USD", pre_rename_at, "e-pre-rename", "OID-A", 0.4, 0.4),
            (2, "XBT-USD", post_rename_at, "e-competing-reused", "   ", 0.6, 1.0),
            (3, "ETH-USD", pre_rename_at, "e-unrelated", "   ", 0.5, 0.5),
        ):
            row: VenueEventInsertRow = {
                "event_type": "fill_observed",
                "shard_key": f"kraken.{symbol}.live",
                "exchange": "kraken",
                "instrument": symbol,
                "mode": "live",
                "client_order_id": "cid-rename",
                "side": "buy",
                "status": "partially_filled",
                "fill_price": 100.0,
                "fill_size": fill_sz,
                "cum_fill_size": cum_sz,
                "fee": 0.02,
                "fee_asset": "USD",
                "exec_id": exec_id,
                "trade_id": f"t-{seq}",
                "exchange_order_id": oid,
                "wallet_public_id": wallet,
                "received_at": at,
                "venue_timestamp": at,
                "session_id": session_id,
                "sequence_id": seq,
                "timestamp": at,
            }
            await repo.insert_venue_event(row)

        recovery_rows = await repo.get_active_orders_for_recovery(
            as_of=None, exchange="kraken", wallet_public_id=wallet
        )
        assert len(recovery_rows) == 1
        db_order = recovery_rows[0]
        assert db_order["instrument"] == "BTC-USD"
        assert db_order.get("instrument_public_id") == inst_a

        ex = MergedDummyExecutor(wallet_public_id=wallet)
        ex.repository = repo
        ex.exchange_client = MagicMock(spec=ExchangeClientBase)
        ex.msg_publisher = SimpleNamespace(send=AsyncMock())
        venue_snap = ExchangeOrderSnapshot(
            id="OID-A",
            client_order_id="cid-rename",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            status=ExchangeOrderStatusEnum.OPEN,
            amount=1.0,
            filled=0.4,
            remaining=0.6,
            price=100.0,
            timestamp=post_rename_at.timestamp(),
        )

        recovered = await ex._recover_single_order(db_order, {"OID-A": venue_snap}, "kraken")
        assert recovered is True
        pending = ex.pending_orders["cid-rename"]
        assert pending.instrument_public_id == inst_a
        assert pending.recovery_blocked is None
        assert pending.last_seen_cum_qty == pytest.approx(0.4)
        assert pending.last_recorded_cum_qty == pytest.approx(0.4)
        assert pending.published_exec_ids == {"e-pre-rename"}
        assert pending.recorded_exec_ids == {"e-pre-rename"}

        delta_frame = ExecutionUpdate(
            order_id="OID-A",
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            exec_type="trade",
            order_status=ExchangeOrderStatusEnum.PARTIALLY_FILLED,
            last_qty=0.1,
            last_price=100.0,
            cum_qty=None,
            timestamp=post_rename_at,
        )
        synth_fill = ExecutionData(
            session_id=session_id,
            sequence_id=1,
            public_id="00000000-0000-7000-8000-000000000d01",
            timestamp=post_rename_at,
            trade_id="t-delta",
            exchange_order_id="OID-A",
            client_order_id="cid-rename",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.3,
            price=100.0,
            last_size=0.1,
            last_price=100.0,
            fee=0.0,
            fee_asset="USD",
            status=FillStatusEnum.PARTIAL,
            executed_at=post_rename_at,
        )
        persisted_cum = await ex._resolve_persisted_cumulative(
            delta_frame, synth_fill, "cid-rename", pending
        )
        assert persisted_cum == pytest.approx(0.4)
    finally:
        await repo.engine.dispose()
