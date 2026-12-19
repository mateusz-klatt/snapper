"""Verify WP4 explicit order_base_qty sizing and Kraken Futures contract_count lots."""

import math
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from loguru import logger
from pydantic import ValidationError
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.service import InstrumentSpecMissingError
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import FUTURES_PROJECTION_CALC_VERSION
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.services.signals.service import signal_service
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.strategy_order_cap import resolve_configured_order_base_qty
from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import TradeSideEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec as InstrumentSpecModel
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Operator
from snapper.data.models import PairedExecutionGroup
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import SQLAlchemyRepository
from snapper.interface.websocket.schemas import TradeSide
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal
from snapper.strategies.process_wrapper import create_strategy_process
from snapper.strategies.rsi import RSIReversion
from tests.helpers.live_admission import admitting_caps_enforcer
from tests.helpers.live_admission import seed_strategy_wallet_exposure
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import seed_filled_order

_SPOT_INSTRUMENT = "BTC-EUR"
_FUTURES_INSTRUMENT = "BTC-USD-PERP"
_WALLET = "8b60e3ff-eb15-4fcb-9159-aa751edbb28d"
_OPERATOR = "19e4896d-3505-4f47-b53d-e15b50d8357a"
_SPOT_INSTRUMENT_ID = "2fba5f8b-18e7-48cd-94d0-f554d4d00b82"
_FUTURES_INSTRUMENT_ID = "7b6e9a14-0e12-4c9a-9f88-112233445566"


class _DummySizingStrategy(BaseStrategy):
    """Minimal concrete strategy used to verify BaseStrategy.order_base_qty."""

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Return no signal for the dummy strategy.

        Args:
            instrument: Instrument symbol.
            candle: Candle frame.

        Returns:
            Always None.
        """
        del instrument, candle
        return None

    async def reset(self) -> None:
        """Reset dummy strategy state."""
        return None


@dataclass(frozen=True)
class _LiveFixture:
    """SQLite-backed process registry and repository fixture for end-to-end signal routing."""

    repo: SQLAlchemyRepository
    settings: AppSettings
    writer: ProcessRegistrySyncer


def _capture_errors() -> tuple[list[str], int]:
    """Attach an ERROR-level loguru sink and return collected messages plus sink ID."""
    messages: list[str] = []
    sink_id = logger.add(messages.append, format="{message}", level="ERROR")
    return messages, sink_id


def _spot_engine(spec_override: dict[str, object] | None = None) -> TradingEngineService:
    """Create a live Kraken Spot engine with observable side-effect boundaries."""
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = MagicMock(spec=SequenceTracker)
    publisher.send = AsyncMock()
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository.insert_trade_command = AsyncMock(return_value=(1, "spot-cmd-1"))
    repository.session.return_value.__aenter__.return_value.execute = AsyncMock(
        return_value=MagicMock(all=MagicMock(return_value=[]))
    )
    base_spec: dict[str, object] = {
        "public_id": _SPOT_INSTRUMENT_ID,
        "lot_size": 1e-8,
        "quantity_unit": "base_asset",
        "native_order_quantity_unit": "base_asset",
    }
    if spec_override is not None:
        base_spec.update(spec_override)
    spec = cast(InstrumentSpec, base_spec)
    return TradingEngineService(
        _SPOT_INSTRUMENT,
        publisher,
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=_WALLET,
        repository=repository,
        outbox=MagicMock(spec=OutboxDispatcher),
        caps_enforcer=admitting_caps_enforcer(),
        instrument_specs={_SPOT_INSTRUMENT: spec},
    )


def _futures_engine(
    spec_override: dict[str, object] | None = None,
    *,
    exchange: OrderExchange = ExchangeEnum.KRAKEN_FUTURES,
    omit_contract_size: bool = False,
) -> TradingEngineService:
    """Create a live Kraken Futures contract_count engine with observable boundaries."""
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = MagicMock(spec=SequenceTracker)
    publisher.send = AsyncMock()
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository.insert_trade_command = AsyncMock(return_value=(1, "fut-cmd-1"))
    base_spec: dict[str, object] = {
        "public_id": _FUTURES_INSTRUMENT_ID,
        "tick_size": 0.5,
        "lot_size": 1.0,
        "quantity_unit": "contract_count",
        "native_order_quantity_unit": "contract_count",
        "contract_size": Decimal("0.001"),
        "contract_payoff_model": "linear",
    }
    if omit_contract_size:
        del base_spec["contract_size"]
    if spec_override is not None:
        base_spec.update(spec_override)
    spec = cast(InstrumentSpec, base_spec)
    return TradingEngineService(
        _FUTURES_INSTRUMENT,
        publisher,
        exchange=exchange,
        wallet_public_id=_WALLET,
        repository=repository,
        outbox=MagicMock(spec=OutboxDispatcher),
        caps_enforcer=admitting_caps_enforcer(),
        instrument_specs={_FUTURES_INSTRUMENT: spec},
    )


def _policy(
    *,
    max_cap: object = Decimal("0.01"),
    order_qty: object = Decimal("0.005"),
    registry_name: str = "wp4_strategy",
) -> LiveStrategyOrderPolicy:
    """Construct a LiveStrategyOrderPolicy, allowing raw invalid values for defense-in-depth tests."""
    return LiveStrategyOrderPolicy(
        strategy_name="wp4_strategy",
        wallet_public_id=_WALLET,
        operator_public_id=_OPERATOR,
        max_order_base_qty=cast(Decimal, max_cap),
        registry_name=registry_name,
        order_base_qty=cast(Decimal | None, order_qty),
    )


def _assert_no_order_side_effects(engine: TradingEngineService) -> None:
    """Verify no sequence IDs, DB rows, outbox wakes, ZMQ sends, or in-flight flags occurred."""
    assert not engine.order_in_flight
    assert engine.pending_client_order_id is None
    engine.execution_socket.tracker.next_sequence.assert_not_called()
    assert engine._repository is not None
    assert engine._outbox is not None
    engine._repository.insert_trade_command.assert_not_awaited()
    engine._outbox.notify.assert_not_called()
    engine.execution_socket.send.assert_not_awaited()


async def _seed_spot_and_futures_scope(repo: SQLAlchemyRepository) -> None:
    """Seed wallet, operator, and both Kraken Spot and Kraken Futures instrument specs."""
    now = datetime.now(UTC)
    prov = {"timestamp": now, "session_id": "wp4-seed", "sequence_id": 1}
    spot_sym = str(uuid4())
    fut_sym = str(uuid4())
    async with repo.session() as session:
        session.add_all(
            [
                Wallet(public_id=_WALLET, label="live_wallet", is_paper=False, **prov),
                Operator(public_id=_OPERATOR, label="live_op", **prov),
                Symbol(
                    public_id=spot_sym,
                    native_symbol=_SPOT_INSTRUMENT,
                    base="BTC",
                    quote="EUR",
                    created_at=now,
                    **prov,
                ),
                Symbol(
                    public_id=fut_sym,
                    native_symbol=_FUTURES_INSTRUMENT,
                    base="BTC",
                    quote="USD",
                    created_at=now,
                    **prov,
                ),
                Instrument(
                    public_id=_SPOT_INSTRUMENT_ID,
                    symbol_public_id=spot_sym,
                    exchange="kraken",
                    **prov,
                ),
                Instrument(
                    public_id=_FUTURES_INSTRUMENT_ID,
                    symbol_public_id=fut_sym,
                    exchange="kraken_futures",
                    **prov,
                ),
                WalletOperatorScopeGrant(
                    wallet_public_id=_WALLET,
                    operator_public_id=_OPERATOR,
                    granted_by_user_public_id=str(uuid4()),
                    scope_kind="instrument",
                    instrument_public_id=_SPOT_INSTRUMENT_ID,
                    **prov,
                ),
                WalletOperatorScopeGrant(
                    wallet_public_id=_WALLET,
                    operator_public_id=_OPERATOR,
                    granted_by_user_public_id=str(uuid4()),
                    scope_kind="instrument",
                    instrument_public_id=_FUTURES_INSTRUMENT_ID,
                    **prov,
                ),
                InstrumentSpecModel(
                    instrument_public_id=_SPOT_INSTRUMENT_ID,
                    tick_size=0.1,
                    lot_size=1e-8,
                    quantity_unit="base_asset",
                    native_order_quantity_unit="base_asset",
                    **prov,
                ),
                InstrumentSpecModel(
                    instrument_public_id=_FUTURES_INSTRUMENT_ID,
                    tick_size=0.5,
                    lot_size=1.0,
                    contract_size=Decimal("0.001"),
                    quantity_unit="contract_count",
                    native_order_quantity_unit="contract_count",
                    contract_payoff_model="linear",
                    contract_value_currency="BTC",
                    settlement_currency="USD",
                    spec_source="kraken_futures_instruments_v3",
                    spec_version="v1:test",
                    spec_observed_at=now,
                    unit_certified=True,
                    **prov,
                ),
            ]
        )
        await session.commit()


@pytest.fixture
async def wp4_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_LiveFixture]:
    """Provide an isolated SQLite database seeded with Spot and Futures instruments."""
    url = f"sqlite+aiosqlite:///{tmp_path}/wp4.db"
    settings = MagicMock(spec=AppSettings)
    settings.db_url = url
    settings.risk_r_per_trade = 0.01
    settings.risk_max_leverage = 2.0
    settings.risk_max_drawdown = 0.2
    repo = SQLAlchemyRepository(url)
    monkeypatch.setattr(
        "snapper.application.process_manager.registry_syncer.get_repository", lambda _url: repo
    )
    monkeypatch.setattr("snapper.application.engine.trader.get_repository", lambda _url: repo)
    monkeypatch.setattr("snapper.application.engine.trader.get_settings", lambda: settings)
    monkeypatch.setattr("snapper.application.engine.trader.is_tradeable", lambda *_args: True)
    try:
        await repo.create_all()
        await _seed_spot_and_futures_scope(repo)
        await seed_strategy_wallet_exposure(repo, _WALLET, _SPOT_INSTRUMENT_ID)
        yield _LiveFixture(repo, settings, ProcessRegistrySyncer(settings))
    finally:
        await repo.engine.dispose()


def _make_trader(fixture: _LiveFixture, topic: str) -> TraderCoordinator:
    """Wire a TraderCoordinator to the SQLite repository and outbox without broker sockets."""
    trader = TraderCoordinator()
    trader._caps_enforcer = admitting_caps_enforcer()
    trader.msg_publisher = MagicMock(spec=MessagePublisher)
    trader.msg_publisher.tracker = SequenceTracker()
    trader.msg_publisher.send = AsyncMock()
    trader.execution_publisher = MagicMock()
    trader.outbox = OutboxDispatcher(fixture.repo)
    trader._current_topic = topic
    return trader


def _live_signal(
    *,
    exchange: OrderExchange,
    instrument: str,
    strength: float,
    price: float = 50_000.0,
    side: TradeSide = TradeSideEnum.BUY,
) -> SignalData:
    """Construct a live SignalData envelope for routing tests."""
    now = datetime.now(UTC)
    return SignalData(
        public_id=str(uuid4()),
        timestamp=now,
        session_id="wp4-signal",
        sequence_id=1,
        instrument=instrument,
        exchange=exchange,
        side=side,
        strength=strength,
        reason="wp4-test",
        price=price,
        strategy_name="wp4_strategy",
        fired_at=now,
        wallet_public_id=_WALLET,
        operator_public_id=_OPERATOR,
    )


async def _store_signal(fixture: _LiveFixture, signal: SignalData) -> SignalData:
    """Store the row a live strategy writes before it publishes an opening signal."""
    async with fixture.repo.session() as session:
        session.add(
            Signal(
                public_id=signal.public_id,
                instrument_public_id=(
                    _FUTURES_INSTRUMENT_ID
                    if signal.instrument == _FUTURES_INSTRUMENT
                    else _SPOT_INSTRUMENT_ID
                ),
                wallet_public_id=_WALLET,
                operator_public_id=_OPERATOR,
                fired_at=signal.fired_at,
                side=signal.side,
                strength=signal.strength,
                reason=signal.reason,
                strategy_name=signal.strategy_name,
                price=signal.price,
                timestamp=signal.timestamp,
                session_id=signal.session_id,
                sequence_id=signal.sequence_id,
            )
        )
        await session.commit()
    return signal


async def _route_stored_signal(
    fixture: _LiveFixture, trader: TraderCoordinator, signal: SignalData
) -> None:
    """Route a live signal whose stored row proves its strategy."""
    await trader._on_signal(await _store_signal(fixture, signal))


def _raw_live_signal_json(
    *,
    exchange: str,
    instrument: str,
    strength_text: str,
    origin: str = "live",
    price: float = 50_000.0,
) -> str:
    """Build a raw JSON signal frame whose strength token is spliced verbatim."""
    now_iso = datetime.now(UTC).isoformat()
    return (
        f'{{"type":"signal","public_id":"{uuid4()}","timestamp":"{now_iso}",'
        f'"session_id":"wp4-wire","sequence_id":1,"instrument":"{instrument}",'
        f'"exchange":"{exchange}","side":"buy","strength":{strength_text},'
        f'"reason":"wp4-wire","price":{price},"strategy_name":"wp4_strategy",'
        f'"fired_at":"{now_iso}","wallet_public_id":"{_WALLET}",'
        f'"operator_public_id":"{_OPERATOR}","origin":"{origin}"}}'
    )


def _execution_fill(
    *,
    instrument: str,
    side: TradeSide,
    size: float,
    price: float,
    fee: float = 0.0,
) -> ExecutionData:
    """Build a filled ExecutionData event for portfolio and engine accounting tests."""
    now = datetime.now(UTC)
    exchange = (
        ExchangeEnum.KRAKEN_FUTURES if instrument == _FUTURES_INSTRUMENT else ExchangeEnum.KRAKEN
    )
    return ExecutionData(
        public_id=str(uuid4()),
        timestamp=now,
        session_id="wp4-exec",
        sequence_id=1,
        instrument=instrument,
        exchange=exchange,
        exchange_order_id=f"venue-{uuid4()}",
        client_order_id=f"coid-{uuid4()}",
        trade_id=f"fill-{uuid4()}",
        side=side,
        status=FillStatusEnum.FILLED,
        size=size,
        price=price,
        last_size=size,
        last_price=price,
        fee=fee,
        fee_asset="USD" if exchange == ExchangeEnum.KRAKEN_FUTURES else "EUR",
        executed_at=now,
    )


async def test_happy_path_spot_order_base_qty_submits_exact_base_size(
    wp4_db: _LiveFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spot live strategy admits explicit order_base_qty and persists exact base units.

    Given: An enabled Kraken Spot strategy with order_base_qty <= max_order_base_qty,
        plus StrategyConfig, process wrapper, and BaseStrategy instances.
    When: A live BUY signal with strength equal to order_base_qty is routed (including > 1.0).
    Then: The durable TradeCommand records the exact base quantity and BaseStrategy exposes it.
    """
    monkeypatch.setattr("snapper.strategies.models.is_tradeable", lambda *_args: True)
    cfg = StrategyConfig(
        name="wp4_spot",
        strategy_class="_DummySizingStrategy",
        inputs=["market.kraken.BTC-EUR.ticks"],
        outputs=[_SPOT_INSTRUMENT],
        exchange=ExchangeEnum.KRAKEN,
        params={"order_base_qty": 2.5},
        max_order_base_qty=5,
        order_base_qty=2.5,
    )
    strat = _DummySizingStrategy(cfg)
    assert strat.order_base_qty == Decimal("2.5")

    wrapper_cls = create_strategy_process(
        process_name="wp4_wrapped_spot",
        strategy_class="_DummySizingStrategy",
        default_config={
            "name": "wp4_wrapped_spot",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
        },
    )
    wrapped = wrapper_cls(
        name="wp4_wrapped_spot",
        inputs=["market.kraken.BTC-EUR.ticks"],
        outputs=[_SPOT_INSTRUMENT],
        exchange=ExchangeEnum.KRAKEN,
        max_order_base_qty=5.0,
        order_base_qty=2.5,
    )
    assert wrapped.config.order_base_qty == pytest.approx(2.5)
    int_validated = StrategyProcessParameters.model_validate(
        {
            "name": "wp4_int",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "max_order_base_qty": 5,
            "order_base_qty": 2,
        }
    )
    assert int_validated.order_base_qty == 2

    await wp4_db.writer.create_process_config(
        name="wp4_spot_proc",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 3.0,
            "params": {"order_base_qty": 2.5},
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    trader = _make_trader(wp4_db, "signals.kraken.BTC-EUR.live")
    await _route_stored_signal(
        wp4_db,
        trader,
        _live_signal(
            exchange=ExchangeEnum.KRAKEN,
            instrument=_SPOT_INSTRUMENT,
            strength=2.5,
            price=1_000.0,
        ),
    )
    async with wp4_db.repo.session() as session:
        cmd = (await session.scalars(select(TradeCommand))).one()
        assert cmd.quantity == pytest.approx(2.5)
        assert cmd.side == "buy"


async def test_refuse_kraken_futures_command_creation_when_execution_not_enabled(
    wp4_db: _LiveFixture,
) -> None:
    """Refuse Kraken Futures orders before creating any durable command while executor submits are gated.

    Given: An enabled Kraken Futures strategy on BTC-USD-PERP with valid linear contract metadata
        and valid order_base_qty <= max_order_base_qty while product_execution_refusal rejects submits.
    When: A BUY signal is routed through TraderCoordinator and direct engine submit methods run.
    Then: Every path refuses with 'futures_execution_not_enabled' before creating any TradeCommand
        or PairedExecutionGroup row.
    """
    await wp4_db.writer.create_process_config(
        name="wp4_futures_proc",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken_futures.BTC-USD-PERP.ticks"],
            "outputs": [_FUTURES_INSTRUMENT],
            "exchange": "kraken_futures",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 0.01,
            "order_base_qty": 0.005,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    trader = _make_trader(wp4_db, "signals.kraken_futures.BTC-USD-PERP.live")
    errors, sink_id = _capture_errors()
    try:
        await _route_stored_signal(
            wp4_db,
            trader,
            _live_signal(
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                instrument=_FUTURES_INSTRUMENT,
                strength=0.005,
                price=50_000.0,
            ),
        )
    finally:
        logger.remove(sink_id)
    routed_engine = next(iter(trader.engines.values()))
    assert routed_engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    assert not routed_engine.order_in_flight
    assert routed_engine.pending_client_order_id is None
    assert any("reason=futures_execution_not_enabled" in msg for msg in errors)
    async with wp4_db.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0
        assert await session.scalar(select(func.count()).select_from(PairedExecutionGroup)) == 0

    direct_engine = _futures_engine()
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.005"))
    prepared_qty = _LiveQuantity(Decimal("5"), 5.0, Decimal("0.005"))
    assert await direct_engine.execute_desired_units(0.005, 50_000.0, policy=policy) is None
    assert direct_engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    assert await direct_engine._send_order("buy", 0.005, 50_000.0, "test", policy=policy) is None
    assert direct_engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    assert (
        await direct_engine._send_order("buy", prepared_qty, 50_000.0, "test", policy=policy)
        is None
    )
    assert direct_engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    _assert_no_order_side_effects(direct_engine)


def test_pure_unit_kraken_futures_decimal_contract_conversion() -> None:
    """Convert base-asset targets to exact whole Kraken Futures contracts in Decimal.

    Given: Linear Kraken Futures engines with contract_size=0.001 and lot_size=1.0 or 10.0.
    When: _live_lot and _prepare_live_quantity convert exact Decimal base quantities.
    Then: Base lots and whole-contract counts are produced without float drift.
    """
    policy = _policy(max_cap=Decimal("0.05"), order_qty=Decimal("0.025"))
    unit_engine = _futures_engine()
    assert unit_engine._live_lot() == Decimal("0.001")
    converted = unit_engine._prepare_live_quantity(Decimal("0.005"), policy)
    assert converted == _LiveQuantity(
        exact=Decimal("5"),
        serialized=5.0,
        base_qty=Decimal("0.005"),
        requires_order_qty=True,
    )
    assert converted is not None
    assert converted.base_amount == Decimal("0.005")

    ten_lot_engine = _futures_engine({"lot_size": 10.0})
    assert ten_lot_engine._live_lot() == Decimal("0.010")
    ten_lot_converted = ten_lot_engine._prepare_live_quantity(Decimal("0.020"), policy)
    assert ten_lot_converted == _LiveQuantity(
        exact=Decimal("20"),
        serialized=20.0,
        base_qty=Decimal("0.020"),
        requires_order_qty=True,
    )


@pytest.mark.parametrize("position, price", [(5.0, 40_000.0), (-5.0, 60_000.0)])
async def test_futures_close_refuses_before_submitting_contracts(
    position: float, price: float
) -> None:
    """Keep the futures product gate ahead of strategy close order creation.

    Given: Five long or short contracts at a 0.001 base multiplier.
    When: A strategy targets a flat position while futures execution is disabled.
    Then: The engine refuses without publishing or allocating an order.
    """
    engine = _futures_engine()
    engine.position_qty = position
    assert await engine.execute_desired_units(0.0, price, policy=_policy()) is None
    assert engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize("payoff", ["linear", None])
async def test_futures_close_requires_linear_terms_for_contract_conversion(
    monkeypatch: pytest.MonkeyPatch, payoff: str | None
) -> None:
    """Verify strategy close conversion independently of the futures product gate.

    Given: A five-contract position with a 0.001 multiplier and varying payoff evidence.
    When: A strategy targets a flat position with the product gate stubbed open.
    Then: It sizes to five contracts with linear terms and refuses otherwise.
    """
    engine = _futures_engine({"contract_payoff_model": payoff})
    engine.position_qty = 5.0
    monkeypatch.setattr(engine, "_futures_submit_not_enabled", lambda: False)
    result = await engine.execute_desired_units(
        0.0, 40_000.0, policy=_policy(max_cap=Decimal("0.005"))
    )
    if payoff is None:
        assert result is None
        assert engine.last_sizing_refusal_reason == "instrument-spec"
        _assert_no_order_side_effects(engine)
        return
    assert result == "fut-cmd-1"
    assert engine._repository is not None
    command = engine._repository.insert_trade_command.call_args.args[0]
    assert command["quantity"] == 5.0
    assert command["side"] == "sell"
    assert command["reduce_only"] is True


@pytest.mark.parametrize("direction", [Decimal(1), Decimal(-1)])
def test_pure_reduce_applies_cap_to_delta_instead_of_remaining_position(direction: Decimal) -> None:
    """Apply the order cap to the units actually submitted for a reduction.

    Given: An accumulated position whose size is above both configured order limits.
    When: A target reduces it by more than order_base_qty and leaves a residual above the cap.
    Then: The reduction is sized from the position delta under the independent maximum cap.
    """
    engine = _spot_engine()
    engine.position_qty = float(direction * Decimal("0.020"))
    result = engine.prepare_desired_units(
        direction * Decimal("0.014"), 50_000.0, _policy(order_qty=Decimal("0.002"))
    )
    assert result is not None
    assert isinstance(result.quantity, _LiveQuantity)
    assert result.quantity.exact == Decimal("0.006")
    assert not result.quantity.requires_order_qty


async def test_missing_order_base_qty_refuses_open_increase_and_flip_end_to_end(
    wp4_db: _LiveFixture,
) -> None:
    """Refuse opening, increasing, or flipping exposure when order_base_qty is omitted.

    Given: An enabled live Kraken Spot strategy configured with max_order_base_qty=0.01
        and no order_base_qty.
    When: Signals attempt to open a long, open a short, scale in, or flip through zero.
    Then: Every attempt is refused with 'missing live strategy order_base_qty' and writes
        zero TradeCommand rows.
    """
    await wp4_db.writer.create_process_config(
        name="wp4_missing_order_qty",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 0.01,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    trader = _make_trader(wp4_db, "signals.kraken.BTC-EUR.live")
    for open_side in (TradeSideEnum.BUY, TradeSideEnum.SELL):
        await _route_stored_signal(
            wp4_db,
            trader,
            _live_signal(
                exchange=ExchangeEnum.KRAKEN,
                instrument=_SPOT_INSTRUMENT,
                strength=0.005,
                side=open_side,
            ),
        )
    engine = next(iter(trader.engines.values()))
    assert engine.last_sizing_refusal_reason == "missing live strategy order_base_qty"

    engine.position_qty = 0.006
    for side, strength, peak in (
        (TradeSideEnum.BUY, 0.009, 10_000.0),
        (TradeSideEnum.SELL, 0.002, 10_000.0),
        (TradeSideEnum.SELL, 0.002, 50_000.0),
    ):
        engine.peak_equity = peak
        await _route_stored_signal(
            wp4_db,
            trader,
            _live_signal(
                exchange=ExchangeEnum.KRAKEN,
                instrument=_SPOT_INSTRUMENT,
                strength=strength,
                side=side,
            ),
        )
        assert engine.last_sizing_refusal_reason == "missing live strategy order_base_qty"

    engine.position_qty = -0.006
    engine.peak_equity = 10_000.0
    for side, strength in ((TradeSideEnum.SELL, 0.009), (TradeSideEnum.BUY, 0.002)):
        await _route_stored_signal(
            wp4_db,
            trader,
            _live_signal(
                exchange=ExchangeEnum.KRAKEN,
                instrument=_SPOT_INSTRUMENT,
                strength=strength,
                side=side,
            ),
        )
        assert engine.last_sizing_refusal_reason == "missing live strategy order_base_qty"

    async with wp4_db.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0


async def _settle_position(
    repo: SQLAlchemyRepository, engine: TradingEngineService, position: float, sequence: int
) -> None:
    """Book a simulated fill: close the open orders, then store the fill and the new position.

    The fill carries the engine's leverage, so it proves a long as cash and a
    short as margin.
    """
    now = datetime.now(UTC)
    async with repo.session() as session:
        await release_by_owner(
            session, await list_open_guards(session), ("test", "simulated fill"), now
        )
        session.add_all(
            LiveWalletReservationFact(
                wallet_id=_WALLET, client_id=client_id, fact="closed", recorded_at=now
            )
            for client_id in await LiveWalletStore(session, _WALLET).reservations()
        )
        await session.execute(update(TradeCommand).values(status="filled"))
        await seed_filled_order(
            session,
            (_WALLET, _SPOT_INSTRUMENT_ID, _SPOT_INSTRUMENT),
            position - engine.position_qty,
            engine.cfg.leverage,
        )
        await session.commit()
    row = checkpoint_row(sequence, position)
    row["shard_key"] = engine._shard_key
    row["wallet_public_id"] = engine.wallet_public_id
    await repo.upsert_checkpoint(row)
    engine.position_qty = position


@pytest.mark.parametrize("order_qty", [None, 0.002])
async def test_admit_partial_reduce_and_full_close_for_long_and_short(
    wp4_db: _LiveFixture,
    order_qty: float | None,
) -> None:
    """Admit partial reductions and full closes without order_base_qty for open longs and shorts.

    Given: A live strategy with max_order_base_qty=0.01 and an absent or smaller order_base_qty.
    When: An open long (+0.008) and an open short (-0.008) receive partial-reduce and full-close signals.
    Then: Each exit is admitted, sized strictly from the current position (never exceeding it),
        and refuses if the exit itself exceeds max_order_base_qty.

    Each simulated position is also booked durably, with the previous exit
    closed, because the central live admission reads the checkpoint and the
    fills. The short is a margin position, so its exits carry leverage; a cash
    buy can't close it.
    """
    await wp4_db.writer.create_process_config(
        name="wp4_exit_without_order_qty",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 0.01,
            "order_base_qty": order_qty,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    trader = _make_trader(wp4_db, "signals.kraken.BTC-EUR.live")
    await _route_stored_signal(
        wp4_db,
        trader,
        _live_signal(exchange=ExchangeEnum.KRAKEN, instrument=_SPOT_INSTRUMENT, strength=0.005),
    )
    engine = next(iter(trader.engines.values()))

    strategy = _DummySizingStrategy(
        StrategyConfig(
            name="wp4_strategy",
            strategy_class="_DummySizingStrategy",
            inputs=["market.kraken.BTC-EUR.ticks"],
            outputs=[_SPOT_INSTRUMENT],
            exchange=ExchangeEnum.KRAKEN,
            max_order_base_qty=0.01,
            order_base_qty=order_qty,
        )
    )
    flat = strategy.emit_flat(_SPOT_INSTRUMENT, "wp4 exit", 50_000.0)
    flat_envelope = _live_signal(
        exchange=ExchangeEnum.KRAKEN,
        instrument=flat.instrument,
        strength=flat.strength,
        price=flat.price,
        side=flat.side,
    )
    await _settle_position(wp4_db.repo, engine, 0.008, 1)
    await _route_stored_signal(
        wp4_db,
        trader,
        _live_signal(
            exchange=ExchangeEnum.KRAKEN,
            instrument=_SPOT_INSTRUMENT,
            strength=0.003,
            side=TradeSideEnum.BUY,
        ),
    )
    assert engine.pending_client_order_id is not None
    engine.clear_pending_intent(engine.pending_client_order_id)
    await _settle_position(wp4_db.repo, engine, 0.003, 2)
    await trader._on_signal(flat_envelope)
    assert engine.pending_client_order_id is not None
    engine.clear_pending_intent(engine.pending_client_order_id)

    await _settle_position(wp4_db.repo, engine, 0.0, 3)
    engine.cfg.leverage = 2
    await _settle_position(wp4_db.repo, engine, -0.008, 4)
    await _route_stored_signal(
        wp4_db,
        trader,
        _live_signal(
            exchange=ExchangeEnum.KRAKEN,
            instrument=_SPOT_INSTRUMENT,
            strength=0.003,
            side=TradeSideEnum.SELL,
        ),
    )
    assert engine.pending_client_order_id is not None
    engine.clear_pending_intent(engine.pending_client_order_id)
    await _settle_position(wp4_db.repo, engine, -0.003, 5)
    await trader._on_signal(flat_envelope)
    assert engine.pending_client_order_id is not None
    engine.clear_pending_intent(engine.pending_client_order_id)

    await _settle_position(wp4_db.repo, engine, 0.0, 6)
    engine.cfg.leverage = None
    await _settle_position(wp4_db.repo, engine, 0.015, 7)
    await trader._on_signal(
        _live_signal(exchange=ExchangeEnum.KRAKEN, instrument=_SPOT_INSTRUMENT, strength=0.0)
    )
    assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"

    async with wp4_db.repo.session() as session:
        cmds = list((await session.scalars(select(TradeCommand).order_by(TradeCommand.id))).all())
        assert [(cmd.side, cmd.quantity, cmd.leverage, cmd.reduce_only) for cmd in cmds] == [
            ("sell", pytest.approx(0.005), None, False),
            ("sell", pytest.approx(0.003), None, False),
            ("buy", pytest.approx(0.005), 2, True),
            ("buy", pytest.approx(0.003), 2, True),
        ]


async def test_refuse_missing_order_base_qty_in_engine_policy() -> None:
    """Refuse live order in TradingEngineService when policy.order_base_qty is None.

    Given: A live Spot engine and a non-oneshot LiveStrategyOrderPolicy with order_base_qty=None.
    When: execute_desired_units is invoked.
    Then: The order is refused and logged with 'missing live strategy order_base_qty'.
    """
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(0.005, 50_000.0, policy=_policy(order_qty=None))
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "missing live strategy order_base_qty"
    assert any("reason=missing live strategy order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize("bad_value", [0, -1, 0.0, -0.005, Decimal("0"), Decimal("-0.005")])
async def test_refuse_non_positive_order_base_qty(bad_value: object) -> None:
    """Refuse non-positive order_base_qty at config validation and engine admission.

    Given: A zero or negative order_base_qty operand.
    When: Validating StrategyProcessParameters or executing against an internal policy.
    Then: Config validation fails and the engine refuses with 'invalid live strategy order_base_qty'.
    """
    if not isinstance(bad_value, Decimal):
        with pytest.raises(
            ValidationError, match="order_base_qty must be a positive finite number"
        ):
            StrategyProcessParameters.model_validate(
                {
                    "name": "wp4",
                    "inputs": ["market.kraken.BTC-EUR.ticks"],
                    "outputs": [_SPOT_INSTRUMENT],
                    "exchange": "kraken",
                    "max_order_base_qty": 0.01,
                    "order_base_qty": bad_value,
                }
            )
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.001, 50_000.0, policy=_policy(order_qty=bad_value)
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "invalid live strategy order_base_qty"
    assert any("reason=invalid live strategy order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    "bad_value",
    [float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity")],
)
async def test_refuse_nan_or_infinite_order_base_qty(bad_value: object) -> None:
    """Refuse NaN or infinite order_base_qty at config validation and engine admission.

    Given: A NaN or infinite float or Decimal order_base_qty.
    When: Validating StrategyProcessParameters or executing against an internal policy.
    Then: Config validation fails and the engine refuses with 'invalid live strategy order_base_qty'.
    """
    if not isinstance(bad_value, Decimal):
        with pytest.raises(
            ValidationError, match="order_base_qty must be a positive finite number"
        ):
            StrategyProcessParameters.model_validate(
                {
                    "name": "wp4",
                    "inputs": ["market.kraken.BTC-EUR.ticks"],
                    "outputs": [_SPOT_INSTRUMENT],
                    "exchange": "kraken",
                    "max_order_base_qty": 0.01,
                    "order_base_qty": bad_value,
                }
            )
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.001, 50_000.0, policy=_policy(order_qty=bad_value)
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "invalid live strategy order_base_qty"
    assert any("reason=invalid live strategy order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize("bad_value", ["0.005", "not-a-decimal", True, False, [], {}])
async def test_refuse_non_decimal_order_base_qty(bad_value: object, wp4_db: _LiveFixture) -> None:
    """Refuse boolean, string, or container order_base_qty values fail-closed.

    Given: A non-decimal or boolean order_base_qty value (top-level, nested, or on policy).
    When: Validating process writes or executing against an internal policy.
    Then: Paper/live writes fail closed and the engine refuses with 'invalid live strategy order_base_qty'.
    """
    with pytest.raises(StrategyScopeError, match="order_base_qty must be a positive finite number"):
        await wp4_db.writer.create_process_config(
            name="wp4_bad_paper",
            class_path="snapper.strategies.process_wrapper.StrategyProcess",
            method="start",
            enabled=False,
            mode="thread",
            parameters=cast(
                JsonObject,
                {
                    "name": "wp4_paper",
                    "inputs": ["ticks"],
                    "outputs": [_SPOT_INSTRUMENT],
                    "params": {"order_base_qty": bad_value},
                },
            ),
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            role=ProcessRoleEnum.STRATEGY,
            tags=(),
        )
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.001, 50_000.0, policy=_policy(order_qty=bad_value)
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "invalid live strategy order_base_qty"
    assert any("reason=invalid live strategy order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


def test_refuse_conflicting_top_level_and_nested_order_base_qty() -> None:
    """Refuse mismatched top-level order_base_qty and nested params.order_base_qty.

    Given: A strategy configuration supplying differing top-level and nested order_base_qty.
    When: Resolving or validating StrategyProcessParameters.
    Then: Validation fails with 'order_base_qty conflicts with params.order_base_qty'.
    """
    with pytest.raises(
        ValidationError, match="order_base_qty conflicts with params.order_base_qty"
    ):
        StrategyProcessParameters.model_validate(
            {
                "name": "wp4",
                "inputs": ["market.kraken.BTC-EUR.ticks"],
                "outputs": [_SPOT_INSTRUMENT],
                "exchange": "kraken",
                "max_order_base_qty": 0.01,
                "order_base_qty": 0.004,
                "params": {"order_base_qty": 0.005},
            }
        )


async def test_refuse_order_base_qty_exceeding_max_order_base_qty() -> None:
    """Refuse order_base_qty values above max_order_base_qty at config and engine boundaries.

    Given: order_base_qty=0.02 and max_order_base_qty=0.01.
    When: Validating StrategyProcessParameters or executing against an internal policy.
    Then: Config validation fails and the engine refuses with 'order_base_qty exceeds live strategy cap'.
    """
    with pytest.raises(ValidationError, match="order_base_qty must not exceed max_order_base_qty"):
        StrategyProcessParameters.model_validate(
            {
                "name": "wp4",
                "inputs": ["market.kraken.BTC-EUR.ticks"],
                "outputs": [_SPOT_INSTRUMENT],
                "exchange": "kraken",
                "max_order_base_qty": 0.01,
                "order_base_qty": 0.02,
            }
        )
    assert resolve_configured_order_base_qty(0.02, None, None) == Decimal("0.02")
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.005,
            50_000.0,
            policy=_policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.02")),
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "order_base_qty exceeds live strategy cap"
    assert any("reason=order_base_qty exceeds live strategy cap" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


async def test_refuse_missing_max_order_base_qty() -> None:
    """Refuse live order when max_order_base_qty is missing.

    Given: A live engine receiving a policy whose max_order_base_qty is None.
    When: execute_desired_units is called.
    Then: The order is refused and logged with 'missing live strategy max_order_base_qty'.
    """
    with pytest.raises(
        ValidationError, match="max_order_base_qty must be a positive finite number"
    ):
        StrategyProcessParameters.model_validate(
            {
                "name": "wp4",
                "inputs": ["market.kraken.BTC-EUR.ticks"],
                "outputs": [_SPOT_INSTRUMENT],
                "exchange": "kraken",
                "order_base_qty": 0.005,
            }
        )
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.005, 50_000.0, policy=_policy(max_cap=None, order_qty=Decimal("0.005"))
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "missing live strategy max_order_base_qty"
    assert any("reason=missing live strategy max_order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    "bad_cap",
    [0, -1, 0.0, -0.5, float("nan"), float("inf"), Decimal("0"), Decimal("NaN"), "0.01", True],
)
async def test_refuse_invalid_max_order_base_qty(bad_cap: object) -> None:
    """Refuse non-positive, NaN, infinite, boolean, or non-decimal max_order_base_qty.

    Given: A policy with an invalid max_order_base_qty value.
    When: execute_desired_units is called.
    Then: The order is refused and logged with 'invalid live strategy cap'.
    """
    assert parse_positive_decimal(bad_cap) is None
    assert parse_positive_decimal(5) == Decimal(5)
    engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(
            0.005, 50_000.0, policy=_policy(max_cap=bad_cap, order_qty=Decimal("0.005"))
        )
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "invalid live strategy cap"
    assert any("reason=invalid live strategy cap" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


async def test_refuse_signal_target_exceeding_order_base_qty_without_clamping() -> None:
    """Refuse signal strength above order_base_qty before synthetic cash capping can clamp it.

    Given: order_base_qty=0.004, max_order_base_qty=0.01, and a high price where synthetic
        10,000 cash would clamp an oversized 0.008 target down to ~0.002 (< 0.004).
    When: execute_desired_units is called with desired_units=0.005 or desired_units=0.008.
    Then: Both attempts are refused with 'quantity exceeds live strategy order_base_qty'.
    """
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.004"))
    for target, price in ((0.005, 50_000.0), (0.008, 5_000_000.0)):
        engine = _spot_engine()
        errors, sink_id = _capture_errors()
        try:
            result = await engine.execute_desired_units(target, price, policy=policy)
        finally:
            logger.remove(sink_id)
        assert result is None
        assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy order_base_qty"
        assert any("reason=quantity exceeds live strategy order_base_qty" in msg for msg in errors)
        _assert_no_order_side_effects(engine)


@pytest.mark.parametrize("side, direction", [("sell", Decimal(1)), ("buy", Decimal(-1))])
async def test_reversal_closes_first_and_reassertion_opens_from_flat(
    side: TradeSide, direction: Decimal
) -> None:
    """Close either side before opening the reversed position on a later signal.

    Given: A margin position and an opposite target, each of size order_base_qty.
    When: The target arrives, the close fills, and the same target arrives again.
    Then: The commands close and open separately, with reduce-only set only on the close.
    """
    quantity = Decimal("0.004")
    policy = _policy(max_cap=Decimal("0.01"), order_qty=quantity)
    engine = _spot_engine()
    engine.cfg.leverage = 2
    entry_side = TradeSideEnum.BUY if direction > 0 else TradeSideEnum.SELL
    engine.apply_fill(
        _execution_fill(
            instrument=_SPOT_INSTRUMENT, side=entry_side, size=float(quantity), price=50_000.0
        ),
        leverage=2,
    )
    target = -direction * quantity
    decisions: list[str] = []
    sink_id = logger.add(decisions.append, format="{message}", level="INFO")
    try:
        assert await engine.execute_desired_units(target, 50_000.0, policy=policy) == "spot-cmd-1"
    finally:
        logger.remove(sink_id)
    assert any("reversal_open_leg_deferred" in decision for decision in decisions)
    assert engine._repository is not None
    close = engine._repository.insert_trade_command.call_args.args[0]
    assert (close["side"], close["quantity"], close["reduce_only"]) == (side, float(quantity), True)
    fill = _execution_fill(
        instrument=_SPOT_INSTRUMENT, side=side, size=float(quantity), price=50_000.0
    )
    assert engine.apply_fill(
        fill.model_copy(update={"client_order_id": engine.pending_client_order_id})
    )
    assert engine.position_qty == 0.0
    assert await engine.execute_desired_units(target, 50_000.0, policy=policy) == "spot-cmd-1"
    opened = engine._repository.insert_trade_command.call_args.args[0]
    assert (opened["side"], opened["quantity"], opened["reduce_only"]) == (
        side,
        float(quantity),
        False,
    )


@pytest.mark.parametrize("position, expected", [(0.007, "spot-cmd-1"), (0.011, None)])
async def test_deferred_reversal_close_obeys_only_the_independent_maximum(
    position: float, expected: str | None
) -> None:
    """Apply the independent maximum cap to a deferred reversal close.

    Given: An accumulated position larger than order_base_qty.
    When: A reversal defers its opening leg.
    Then: The full close may exceed order_base_qty and is refused if above max_order_base_qty.
    """
    engine = _spot_engine()
    engine.position_qty = position
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.004"))
    assert (
        await engine.execute_desired_units(Decimal("-0.004"), 50_000.0, policy=policy) == expected
    )
    if expected is None:
        assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"
        _assert_no_order_side_effects(engine)
    else:
        assert engine._repository is not None
        assert engine._repository.insert_trade_command.call_args.args[0]["quantity"] == position


async def test_refuse_direct_order_delta_exceeding_order_base_qty() -> None:
    """Refuse oversized direct openings in either supported submit representation.

    Given: order_base_qty=0.004, max_order_base_qty=0.01, and a flat position.
    When: _send_order is called directly with 0.005 base units.
    Then: Both unprepared and prepared quantities fail the order_base_qty check.
    """
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.004"))
    direct_engine = _spot_engine()
    errors, sink_id = _capture_errors()
    try:
        assert (
            await direct_engine._send_order("buy", 0.005, 50_000.0, "test", policy=policy) is None
        )
        prepared_over = _LiveQuantity(Decimal("0.005"), 0.005, Decimal("0.005"))
        assert (
            await direct_engine._send_order("buy", prepared_over, 50_000.0, "test", policy=policy)
            is None
        )
    finally:
        logger.remove(sink_id)
    assert (
        direct_engine.last_sizing_refusal_reason == "quantity exceeds live strategy order_base_qty"
    )
    assert len(errors) == 2
    _assert_no_order_side_effects(direct_engine)


async def test_small_flip_at_order_base_qty_submits_one_order() -> None:
    """Submit a single reversal when both legs fit the order target.

    Given: A margin long of 0.003 and order_base_qty of 0.004.
    When: The target becomes a 0.001 short.
    Then: One sell of 0.004 is submitted with reduce-only unset.
    """
    engine = _spot_engine()
    engine.position_qty = 0.003
    engine.cfg.leverage = 2
    policy = _policy(order_qty=Decimal("0.004"))
    assert (
        await engine.execute_desired_units(Decimal("-0.001"), 50_000.0, policy=policy)
        == "spot-cmd-1"
    )
    assert engine._repository is not None
    engine._repository.insert_trade_command.assert_awaited_once()
    command = engine._repository.insert_trade_command.call_args.args[0]
    assert (command["side"], command["quantity"], command["reduce_only"]) == ("sell", 0.004, False)


async def test_rsi_reversal_signal_closes_short_through_live_coordinator(
    wp4_db: _LiveFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Route a real RSI reversal through the live signal and order admission path.

    Given: An RSI strategy configured for both directions and a short of one order_base_qty.
    When: Falling candle closes trigger a BUY target and the emitted envelope reaches the coordinator.
    Then: The durable command covers the short without opening a long in that order.
    """
    config = StrategyConfig(
        name="wp4_strategy",
        strategy_class="RSIReversion",
        inputs=["market.kraken.BTC-EUR.candles.1h"],
        outputs=[_SPOT_INSTRUMENT],
        exchange=ExchangeEnum.KRAKEN,
        params={"period": 2, "long_only": False},
        wallet_public_id=_WALLET,
        operator_public_id=_OPERATOR,
        order_base_qty=0.004,
        max_order_base_qty=0.01,
    )
    await wp4_db.writer.create_process_config(
        name="wp4_rsi_reversal",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": config.name,
            "inputs": config.inputs,
            "outputs": config.outputs,
            "exchange": config.exchange,
            "wallet_public_id": "label:live_wallet",
            "operator_public_id": "label:live_op",
            "order_base_qty": config.order_base_qty,
            "max_order_base_qty": config.max_order_base_qty,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    trader = _make_trader(wp4_db, "signals.kraken.BTC-EUR.live")
    await trader._on_signal(
        _live_signal(exchange=ExchangeEnum.KRAKEN, instrument=_SPOT_INSTRUMENT, strength=0.0)
    )
    engine = next(iter(trader.engines.values()))
    engine.apply_fill(
        _execution_fill(instrument=_SPOT_INSTRUMENT, side="sell", size=0.004, price=50_000.0)
    )
    strategy = RSIReversion(config)
    candle = CandleData(
        public_id=str(uuid4()),
        timestamp=datetime.now(UTC),
        session_id="wp4-rsi",
        sequence_id=1,
        instrument=_SPOT_INSTRUMENT,
        exchange=ExchangeEnum.KRAKEN,
        timeframe="1h",
        open_at=datetime.now(UTC),
        open=50_000.0,
        high=50_200.0,
        low=50_000.0,
        close=50_000.0,
        volume=1.0,
    )
    strategy.candle_buffer[_SPOT_INSTRUMENT] = [
        candle.model_copy(update={"close": close}) for close in (50_200.0, 50_100.0, 50_000.0)
    ]
    signal = await strategy.on_candle(_SPOT_INSTRUMENT, candle)
    assert signal is not None
    assert signal.side == TradeSideEnum.BUY
    assert Decimal(str(signal.strength)) == Decimal("0.004")
    publisher = MagicMock(spec=MessagePublisher, tracker=SequenceTracker(), send=AsyncMock())
    strategy.msg_publisher = publisher
    monkeypatch.setattr(
        signal_service,
        "store_signal",
        AsyncMock(side_effect=lambda *_args, public_id, **_kwargs: public_id),
    )
    await strategy.emit_signal(signal)
    topic, envelope = publisher.send.call_args.args
    await _store_signal(wp4_db, envelope)
    await trader._handle_signal_message(topic, envelope.publish_to(topic))
    async with wp4_db.repo.session() as session:
        commands = list((await session.scalars(select(TradeCommand))).all())
    assert [(command.side, command.quantity) for command in commands] == [("buy", 0.004)]


async def test_refuse_signal_or_order_exceeding_max_order_base_qty() -> None:
    """Refuse orders whose base quantity exceeds max_order_base_qty.

    Given: order_base_qty=0.005 and max_order_base_qty=0.005.
    When: execute_desired_units is called with desired_units=0.006.
    Then: The order is refused and logged with 'quantity exceeds live strategy cap'.
    """
    engine = _spot_engine()
    policy = _policy(max_cap=Decimal("0.005"), order_qty=Decimal("0.005"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(0.006, 50_000.0, policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"
    assert any("reason=quantity exceeds live strategy cap" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    ("omit", "raw_multiplier"),
    [
        (True, None),
        (False, None),
        (False, "0.001"),
        (False, "unknown"),
        (False, True),
        (False, False),
        (False, float("nan")),
        (False, float("inf")),
        (False, Decimal("NaN")),
        (False, Decimal("Infinity")),
    ],
)
async def test_refuse_futures_unknown_contract_multiplier(
    omit: bool, raw_multiplier: object
) -> None:
    """Refuse Kraken Futures contract_count orders when contract_size is missing or invalid.

    Given: A Kraken Futures contract_count instrument whose contract_size is missing, None,
        non-decimal, boolean, NaN, or infinite.
    When: _live_lot, execute_desired_units, and direct _send_order are evaluated.
    Then: _live_lot returns None and orders refuse with 'missing or invalid contract multiplier'.
    """
    override = None if omit else {"contract_size": raw_multiplier}
    engine = _futures_engine(override, omit_contract_size=omit)
    assert engine._live_lot() is None
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.005"))
    errors, sink_id = _capture_errors()
    try:
        assert await engine.execute_desired_units(0.005, 50_000.0, policy=policy) is None
        assert engine.last_sizing_refusal_reason == "contract-multiplier"
        assert await engine._send_order("buy", 0.005, 50_000.0, "test", policy=policy) is None
        assert engine.last_sizing_refusal_reason == "contract-multiplier"
    finally:
        logger.remove(sink_id)
    assert len(errors) == 2
    assert all("reason=missing or invalid contract multiplier" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize("bad_multiplier", [0, -1, 0.0, -0.001, Decimal("0"), Decimal("-0.001")])
async def test_refuse_futures_non_positive_contract_multiplier(bad_multiplier: object) -> None:
    """Refuse Kraken Futures contract_count orders when contract_size is zero or negative.

    Given: A Kraken Futures contract_count instrument with zero or negative contract_size.
    When: _live_lot and execute_desired_units are evaluated.
    Then: _live_lot returns None and the order is refused with 'missing or invalid contract multiplier'.
    """
    engine = _futures_engine({"contract_size": bad_multiplier})
    assert engine._live_lot() is None
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.005"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(0.005, 50_000.0, policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "contract-multiplier"
    assert any("reason=missing or invalid contract multiplier" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    ("lot_size", "target_base"),
    [
        (1.0, 0.0025),
        (1.0, 0.0029),
        (10.0, 0.015),
    ],
)
async def test_refuse_futures_non_whole_contract_count_without_rounding(
    lot_size: float, target_base: float
) -> None:
    """Refuse Kraken Futures orders that do not convert to an exact whole contract lot.

    Given: contract_size=0.001 with lot_size=1.0 or 10.0.
    When: Target base quantity yields 2.5, 2.9, or 15 (not a multiple of 10) contracts.
    Then: The order is neither rounded up nor truncated, refusing with
        'quantity is not a whole number of contracts'.
    """
    engine = _futures_engine({"lot_size": lot_size})
    policy = _policy(max_cap=Decimal("0.05"), order_qty=Decimal("0.05"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(target_base, 50_000.0, policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "fractional-contracts"
    assert any("reason=quantity is not a whole number of contracts" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    ("lot_size", "target_base"),
    [
        (1.0, 0.0004),
        (1.0, 0.0009),
        (10.0, 0.009),
    ],
)
async def test_refuse_futures_contract_count_rounding_to_zero_without_rounding_up(
    lot_size: float, target_base: float
) -> None:
    """Refuse Kraken Futures orders whose contract count floors to zero without rounding up.

    Given: contract_size=0.001 with lot_size=1.0 or 10.0.
    When: Target base quantity yields 0.4, 0.9, or 9 (< 10 lot) contracts.
    Then: 0.9 is never rounded up to 1 and the order refuses with 'contract count rounds to zero'.
    """
    engine = _futures_engine({"lot_size": lot_size})
    policy = _policy(max_cap=Decimal("0.05"), order_qty=Decimal("0.05"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(target_base, 50_000.0, policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "contract-zero"
    assert any("reason=contract count rounds to zero" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


@pytest.mark.parametrize(
    ("exchange", "spec_override"),
    [
        (ExchangeEnum.KRAKEN, {}),
        (ExchangeEnum.WALUTOMAT, {}),
        (ExchangeEnum.KRAKEN_FUTURES, {"native_order_quantity_unit": None}),
        (ExchangeEnum.KRAKEN_FUTURES, {"native_order_quantity_unit": "base_asset"}),
        (ExchangeEnum.KRAKEN_FUTURES, {"contract_payoff_model": None}),
        (ExchangeEnum.KRAKEN_FUTURES, {"contract_payoff_model": "inverse"}),
        (ExchangeEnum.KRAKEN_FUTURES, {"lot_size": 0.5}),
        (ExchangeEnum.KRAKEN_FUTURES, {"public_id": ""}),
        (ExchangeEnum.KRAKEN_FUTURES, {"lot_size": 0.0}),
    ],
)
async def test_refuse_futures_unsupported_contract_spec_metadata(
    exchange: OrderExchange, spec_override: dict[str, object]
) -> None:
    """Refuse contract_count specs on non-futures venues, inverse contracts, or fractional lots.

    Given: A contract_count spec with non-futures exchange, mismatched native unit, inverse
        payoff model, fractional contract lot_size, or missing public_id/lot_size.
    When: _live_lot and execute_desired_units are evaluated.
    Then: _live_lot returns None and the order refuses with
        'missing or unsupported live instrument specs'.
    """
    engine = _futures_engine(spec_override, exchange=exchange)
    assert engine._live_lot() is None
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.005"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine.execute_desired_units(0.005, 50_000.0, policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "instrument-spec"
    assert any("reason=missing or unsupported live instrument specs" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


async def test_refuse_futures_contract_float_roundtrip_loss() -> None:
    """Refuse Kraken Futures contract counts that cannot round-trip losslessly through Float.

    Given: A contract_size small enough that the resulting integer contract count exceeds
        IEEE-754 float64 integer precision (10**17 + 1 contracts).
    When: _prepare_live_quantity evaluates the exact Decimal quantity.
    Then: The order is refused and logged with 'quantity cannot round-trip through Float'.
    """
    engine = _futures_engine({"contract_size": Decimal("1e-20")})
    policy = _policy(max_cap=Decimal("1"), order_qty=Decimal("1"))
    exact_base = Decimal("100000000000000001") * Decimal("1e-20")
    errors, sink_id = _capture_errors()
    try:
        prepared = engine._prepare_live_quantity(exact_base, policy)
    finally:
        logger.remove(sink_id)
    assert prepared is None
    assert engine.last_sizing_refusal_reason == "float-roundtrip"
    assert any("reason=quantity cannot round-trip through Float" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


async def test_refuse_futures_contract_order_exceeding_max_cap() -> None:
    """Refuse Kraken Futures whole-contract orders whose base equivalent exceeds max cap.

    Given: contract_size=0.001, lot_size=1.0, and a direct _send_order above max_order_base_qty.
    When: _send_order converts 0.006 BTC to 6 contracts and checks policy max_cap=0.005.
    Then: The order is refused with 'quantity exceeds live strategy cap'.
    """
    engine = _futures_engine({"contract_size": 0.001})
    policy = _policy(max_cap=Decimal("0.005"), order_qty=Decimal("0.005"))
    errors, sink_id = _capture_errors()
    try:
        result = await engine._send_order("buy", 0.006, 50_000.0, "test", policy=policy)
    finally:
        logger.remove(sink_id)
    assert result is None
    assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"
    assert any("reason=quantity exceeds live strategy cap" in msg for msg in errors)
    _assert_no_order_side_effects(engine)


async def test_refuse_futures_none_and_inverse_contract_payoff_model() -> None:
    """Refuse Kraken Futures specs when contract_payoff_model is omitted, None, or inverse.

    Given: Kraken Futures contract_count specs with contract_payoff_model omitted, None, or 'inverse'.
    When: _live_lot, prepare_desired_units, and _send_order evaluate each spec.
    Then: Only explicit 'linear' is accepted; omitted, None, and 'inverse' all fail closed.
    """
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.005"))
    for payoff in (None, "inverse"):
        engine = _futures_engine({"contract_payoff_model": payoff})
        assert engine._live_lot() is None
        assert engine.prepare_desired_units(Decimal("0.005"), 50_000.0, policy) is None
        assert engine.last_sizing_refusal_reason == "instrument-spec"
        assert await engine._send_order("buy", 0.005, 50_000.0, "test", policy=policy) is None
        assert engine.last_sizing_refusal_reason == "instrument-spec"
        _assert_no_order_side_effects(engine)

    omitted_engine = _futures_engine()
    del omitted_engine.instrument_specs[_FUTURES_INSTRUMENT]["contract_payoff_model"]
    assert omitted_engine._live_lot() is None
    assert omitted_engine.prepare_desired_units(Decimal("0.005"), 50_000.0, policy) is None
    assert omitted_engine.last_sizing_refusal_reason == "instrument-spec"


@pytest.mark.parametrize("venue_time", [True, False])
async def test_futures_shadow_fill_and_replay_use_historical_contract_terms(
    wp4_db: _LiveFixture, venue_time: bool
) -> None:
    """Use the effective linear multiplier across both checkpoint projection folds.

    Given: A stored linear 0.001 spec and a five-contract short fill.
    When: Live shadow and historical replay resolve the fill's terms.
    Then: Positions remain in contracts and the short books $250 of cash and turnover.
    """
    engine = _futures_engine()
    trader = _make_trader(wp4_db, "signals.kraken_futures.BTC-USD-PERP.live")
    fill = _execution_fill(instrument=_FUTURES_INSTRUMENT, side="sell", size=5.0, price=50_000.0)
    event = trader._live_fill_event(fill, engine)
    if not venue_time:
        event["venue_timestamp"] = None
    await trader._resolve_contract_fill_units([event])
    assert event["linear_contract_size"] == Decimal("0.001")
    assert engine.apply_fill(fill, contract_size=event["linear_contract_size"])
    trader.trade_service.apply_venue_event(event)
    projection = trader.trade_service.project_fill_state_from_events([event])
    assert projection["position_qty"] == engine.position_qty == -5.0
    assert projection["cash"] == engine.portfolio.cash == 10_250.0
    assert trader.trade_service.get_equity(engine._shard_key) == projection["cash"]
    assert projection["turnover"] == engine.portfolio.turnover == 250.0
    checkpoint = trader._build_checkpoint_upsert_row(
        engine._shard_key,
        trader.trade_service.snapshot_for_checkpoint(engine._shard_key),
        now=datetime.now(UTC),
        watermark=0,
        wallet_public_id=engine.wallet_public_id,
        operator_public_id=None,
    )
    assert checkpoint["projection_calc_version"] == FUTURES_PROJECTION_CALC_VERSION


async def test_futures_fill_refuses_when_contract_terms_are_missing(wp4_db: _LiveFixture) -> None:
    """Refuse monetary fills and historical replay without effective linear terms.

    Given: A futures engine without a payoff model and a fill preceding the symbol history.
    When: Engine and replay resolve the fill's terms.
    Then: Both refuse before increasing exposure, writing cash, or consuming the fill identity.
    """
    engine = _futures_engine({"contract_payoff_model": None})
    trader = _make_trader(wp4_db, "signals.kraken_futures.BTC-USD-PERP.live")
    fill = _execution_fill(instrument=_FUTURES_INSTRUMENT, side="sell", size=5.0, price=50_000.0)
    event = trader._live_fill_event(fill, engine)
    event["venue_timestamp"] = datetime(2000, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="Missing linear contract terms"):
        await trader._resolve_contract_fill_units([event])
    with pytest.raises(ValueError, match="Missing linear contract terms"):
        trader.trade_service.apply_venue_event(event)
    with pytest.raises(InstrumentSpecMissingError, match="Missing linear contract terms"):
        engine.apply_fill(fill)
    assert not engine.seen_exec_ids
    assert engine.position_qty == 0.0
    assert trader.trade_service.get_position(engine._shard_key).position_qty == 0.0


def test_futures_contract_multiplier_monetary_accounting_short_and_scale_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep futures positions in contracts while applying contract_size to short and scale-in money math.

    Given: A linear Kraken Futures engine (contract_size=0.001, initial_cash=1000, max_leverage=1.0).
    When: A 6-contract short fills at 50,000 and then scales in after an adverse move to 52,000.
    Then: Position stays in contracts (-6, then -10) while cash, notional exposure, equity,
        drawdown, and leverage capping apply the 0.001 contract multiplier.
    """
    monkeypatch.setattr(
        "snapper.application.engine.service.product_execution_refusal", lambda *_: None
    )
    engine = _futures_engine()
    engine.cfg = EngineConfigModel(initial_cash=1_000.0, fee_bps=0.0)
    engine.portfolio.cash = 1_000.0
    engine.peak_equity = 1_000.0
    engine.risk = RiskEvaluator(RiskConfigModel(max_leverage=1.0, max_drawdown=0.20))

    assert engine.apply_fill(
        _execution_fill(
            instrument=_FUTURES_INSTRUMENT,
            side=TradeSideEnum.SELL,
            size=6.0,
            price=50_000.0,
            fee=1.0,
        )
    )
    assert engine.position_qty == pytest.approx(-6.0)
    assert engine.portfolio.position_qty(_FUTURES_INSTRUMENT) == pytest.approx(-6.0)
    assert engine.portfolio.cash == pytest.approx(1_299.0)
    assert engine.portfolio.turnover == pytest.approx(300.0)
    assert engine.portfolio.notional_exposure(_FUTURES_INSTRUMENT, 50_000.0) == pytest.approx(300.0)
    assert engine.portfolio.equity({_FUTURES_INSTRUMENT: 50_000.0}) == pytest.approx(999.0)
    assert engine._mark_to_market(52_000.0) == pytest.approx(987.0)

    policy = _policy(max_cap=Decimal("0.030"), order_qty=Decimal("0.025"))
    admitted_scale_in = engine.prepare_desired_units(Decimal("-0.010"), 52_000.0, policy)
    assert admitted_scale_in is not None
    assert admitted_scale_in.side == TradeSideEnum.SELL
    assert isinstance(admitted_scale_in.quantity, _LiveQuantity)
    assert admitted_scale_in.quantity.exact == Decimal("4")

    assert engine.prepare_desired_units(Decimal("-0.025"), 52_000.0, policy) is None
    assert engine.last_sizing_refusal_reason == "fractional-contracts"

    assert engine.apply_fill(
        _execution_fill(
            instrument=_FUTURES_INSTRUMENT,
            side=TradeSideEnum.SELL,
            size=4.0,
            price=52_000.0,
        )
    )
    assert engine.position_qty == pytest.approx(-10.0)
    assert engine.entry_price == pytest.approx(50_800.0)
    assert engine.portfolio.cash == pytest.approx(1_507.0)
    assert engine._mark_to_market(52_000.0) == pytest.approx(987.0)


def test_futures_contract_multiplier_monetary_accounting_flip_and_drawdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply contract_size across short-to-long flips, realized PnL, and drawdown gating.

    Given: A linear Kraken Futures engine holding a -10 contract short (VWAP 50,800, cash 1,507).
    When: A 15-contract BUY fill at 48,800 flips the position to +5 contracts and price later drops.
    Then: Position flips to +5 contracts, realized PnL and equity conserve multiplier-scaled cash,
        and drawdown blocks further opening exposure when contract-scaled equity breaches max_drawdown.
    """
    monkeypatch.setattr(
        "snapper.application.engine.service.product_execution_refusal", lambda *_: None
    )
    engine = _futures_engine()
    engine.cfg = EngineConfigModel(initial_cash=1_000.0, fee_bps=0.0)
    engine.portfolio.cash = 1_000.0
    engine.peak_equity = 1_000.0
    engine.risk = RiskEvaluator(RiskConfigModel(max_leverage=1.0, max_drawdown=0.20))
    engine.apply_fill(
        _execution_fill(
            instrument=_FUTURES_INSTRUMENT,
            side=TradeSideEnum.SELL,
            size=6.0,
            price=50_000.0,
            fee=1.0,
        )
    )
    engine.apply_fill(
        _execution_fill(
            instrument=_FUTURES_INSTRUMENT, side=TradeSideEnum.SELL, size=4.0, price=52_000.0
        )
    )

    policy = _policy(max_cap=Decimal("0.020"), order_qty=Decimal("0.020"))
    flip_prepared = engine.prepare_desired_units(Decimal("0.005"), 48_800.0, policy)
    assert flip_prepared is not None
    assert flip_prepared.side == TradeSideEnum.BUY
    assert flip_prepared.reduce_only is False
    assert isinstance(flip_prepared.quantity, _LiveQuantity)
    assert flip_prepared.quantity.exact == Decimal("15")
    assert flip_prepared.peak_equity == pytest.approx(1_019.0)

    engine.apply_fill(
        _execution_fill(
            instrument=_FUTURES_INSTRUMENT,
            side=TradeSideEnum.BUY,
            size=15.0,
            price=48_800.0,
            fee=2.0,
        )
    )
    assert engine.position_qty == pytest.approx(5.0)
    assert engine.portfolio.positions[_FUTURES_INSTRUMENT].realized_pnl == pytest.approx(17.0)
    assert engine.portfolio.cash == pytest.approx(773.0)
    assert engine._mark_to_market(48_800.0) == pytest.approx(1_017.0)
    engine.peak_equity = 1_019.0

    assert engine.prepare_desired_units(Decimal("0.008"), 6_000.0, policy) is None
    assert engine.last_sizing_refusal_reason == "drawdown"
    assert engine.prepare_desired_units(Decimal("NaN"), 48_800.0, policy) is None
    assert engine.last_sizing_refusal_reason == "invalid-sizing"

    missing_mult_engine = _futures_engine(omit_contract_size=True)
    missing_mult_engine.position_qty = 2.0
    with pytest.raises(InstrumentSpecMissingError, match="Missing linear contract terms"):
        missing_mult_engine._mark_to_market(100.0)


async def test_raw_json_wire_decimal_strength_preserves_boundary_refusals(
    wp4_db: _LiveFixture,
) -> None:
    """Keep exact Decimal strength from raw wire JSON so sub-ULP values cannot bypass refusals.

    Given: Raw JSON frames carrying 0.0049999999999999999 and 0.0050000000000000001 (both equal
        to 0.005 in IEEE-754 binary64 float).
    When: Routed through TraderCoordinator._handle_signal_message and futures contract conversion.
    Then: 0.0050000000000000001 refuses on the 0.005 cap and fractional contracts, and
        0.0049999999999999999 refuses on a 0.005 lot floor and fractional contracts.
    """
    async with wp4_db.repo.session() as session:
        spot_spec = (
            await session.scalars(
                select(InstrumentSpecModel).where(
                    InstrumentSpecModel.instrument_public_id == _SPOT_INSTRUMENT_ID
                )
            )
        ).one()
        spot_spec.lot_size = 0.005
        await session.commit()

    await wp4_db.writer.create_process_config(
        name="wp4_wire_spot",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 0.005,
            "order_base_qty": 0.005,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    topic = "signals.kraken.BTC-EUR.live"
    trader = _make_trader(wp4_db, topic)

    over_raw = _raw_live_signal_json(
        exchange="kraken", instrument=_SPOT_INSTRUMENT, strength_text="0.0050000000000000001"
    )
    await _store_signal(wp4_db, SignalData.from_json(over_raw))
    await trader._handle_signal_message(topic, over_raw.encode("utf-8"))
    engine = next(iter(trader.engines.values()))
    assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"

    under_raw = _raw_live_signal_json(
        exchange="kraken", instrument=_SPOT_INSTRUMENT, strength_text="0.0049999999999999999"
    )
    await _store_signal(wp4_db, SignalData.from_json(under_raw))
    await trader._handle_signal_message(topic, under_raw.encode("utf-8"))
    assert engine.last_sizing_refusal_reason == "lot-zero"

    async with wp4_db.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0

    fut_engine = _futures_engine()
    fut_policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.01"))
    for raw_frame in (over_raw, under_raw):
        parsed_sig = SignalData.from_json(raw_frame)
        assert (
            fut_engine.prepare_desired_units(parsed_sig.strength_decimal, 50_000.0, fut_policy)
            is None
        )
        assert fut_engine.last_sizing_refusal_reason == "fractional-contracts"


async def test_paper_and_replay_wire_signals_enforce_unit_ceiling_separately_from_live(
    wp4_db: _LiveFixture,
) -> None:
    """Refuse paper and replay wire signals above 1.0 while admitting live targets above 1.0.

    Given: Paper (exchange='paper') and replay (origin='replay') wire frames with strength > 1.0,
        alongside an enabled live Kraken Spot strategy with order_base_qty=2.5.
    When: TraderCoordinator._handle_signal_message processes all three raw JSON frames.
    Then: Both non-live frames are rejected at schema validation while the live 2.5 signal executes.
    """
    await wp4_db.writer.create_process_config(
        name="wp4_live_above_one",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": "wp4_strategy",
            "inputs": ["market.kraken.BTC-EUR.ticks"],
            "outputs": [_SPOT_INSTRUMENT],
            "exchange": "kraken",
            "operator_public_id": "label:live_op",
            "wallet_public_id": "label:live_wallet",
            "max_order_base_qty": 3.0,
            "order_base_qty": 2.5,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    topic = "signals.kraken.BTC-EUR.live"
    trader = _make_trader(wp4_db, topic)
    errors, sink_id = _capture_errors()
    try:
        paper_over = _raw_live_signal_json(
            exchange="paper", instrument=_SPOT_INSTRUMENT, strength_text="1.5"
        )
        replay_over = _raw_live_signal_json(
            exchange="kraken",
            instrument=_SPOT_INSTRUMENT,
            strength_text="1.5",
            origin="replay",
        )
        await trader._handle_signal_message(
            "signals.paper.BTC-EUR.wp4_strategy", paper_over.encode("utf-8")
        )
        await trader._handle_signal_message(topic, replay_over.encode("utf-8"))
    finally:
        logger.remove(sink_id)
    assert sum("Strategy signal frame refused" in msg for msg in errors) == 2

    live_ok = _raw_live_signal_json(
        exchange="kraken",
        instrument=_SPOT_INSTRUMENT,
        strength_text="2.5",
        price=1_000.0,
    )
    await _store_signal(wp4_db, SignalData.from_json(live_ok))
    await trader._handle_signal_message(topic, live_ok.encode("utf-8"))
    async with wp4_db.repo.session() as session:
        cmd = (await session.scalars(select(TradeCommand))).one()
        assert cmd.quantity == pytest.approx(2.5)


def test_spot_close_recovers_the_lot_lost_to_float_noise() -> None:
    """Verify a flat target sells the whole position despite float noise.

    Given: A spot position one representable value below 0.0004,
    When: An ordinary live strategy asks for flat,
    Then: The order is the full 0.0004 instead of one lot less.
    """
    engine = _spot_engine()
    engine.position_qty = math.nextafter(0.0004, 0.0)
    prepared = engine.prepare_desired_units(0.0, 45000.0, _policy())
    assert prepared is not None and isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.base_amount == Decimal("0.0004")


@pytest.mark.parametrize(
    ("position", "target", "sold"),
    [
        (0.000400009, 0.0, "0.0004"),
        (0.0003999999, 0.0, "0.00039999"),
        (99999.99999999, 0.0, "99999.99999999"),
        (99999.9999999999, 0.0, "99999.99999999"),
        (2992.384149998, 0.0, "2992.38414999"),
        (math.nextafter(0.0004, 0.0), 0.0001, "0.00029999"),
    ],
)
def test_spot_sizing_never_rounds_a_real_difference_up(
    position: float, target: float, sold: str
) -> None:
    """Verify only float noise on a flat target is corrected.

    Given: A genuine partial lot, or a target that is not flat,
    When: The order is sized,
    Then: The quantity is floored to what the position covers.
    """
    engine = _spot_engine()
    engine.position_qty = position
    prepared = engine.prepare_desired_units(target, 45000.0, _policy(max_cap=Decimal(100_000)))
    assert prepared is not None and isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.base_amount == Decimal(sold)


def test_coarse_lot_close_never_exceeds_a_base_fee_remainder() -> None:
    """Verify a remainder left by a base-asset fee is not mistaken for noise.

    Given: A 0.00001 lot and 2992.384149998 held after a base-asset fee,
    When: The target is flat,
    Then: The close stays below the holding.
    """
    engine = _spot_engine({"lot_size": 1e-5})
    engine.position_qty = 2992.384149998
    prepared = engine.prepare_desired_units(0.0, 0.01, _policy(max_cap=Decimal(100_000)))
    assert prepared is not None and isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.base_amount == Decimal("2992.38414")


@pytest.mark.parametrize(
    ("registry_name", "sold"),
    [("oneshot_roundtrip", "0.00023777"), ("wp4_strategy", "0.00023776")],
)
def test_fragmented_fills_close_fully_only_for_the_journaled_one_shot(
    registry_name: str, sold: str
) -> None:
    """Verify summation error over many fills does not shorten a one-shot close.

    Given: A position summed as floats from 31 fills of 0.00000767,
    When: The one-shot round trip or another strategy asks for flat,
    Then: The one-shot sells every lot, since its journal checks the size, and
        the other strategy stays within the projected position.
    """
    engine = _spot_engine()
    for _ in range(31):
        engine.position_qty += 0.00000767
    prepared = engine.prepare_desired_units(0.0, 45000.0, _policy(registry_name=registry_name))
    assert prepared is not None and isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.base_amount == Decimal(sold)


def test_futures_close_is_not_fractional_because_of_float_noise() -> None:
    """Verify float noise does not turn a futures close into a fractional one.

    Given: A short one representable value below 3 contracts,
    When: The target is flat,
    Then: Sizing yields whole contracts and only the disabled venue refuses it.
    """
    engine = _futures_engine()
    engine.position_qty = -math.nextafter(3.0, 0.0)
    assert engine.prepare_desired_units(0.0, 45000.0, _policy()) is None
    assert engine.last_sizing_refusal_reason == "futures_execution_not_enabled"
    engine.position_qty = -2.5
    assert engine.prepare_desired_units(0.0, 45000.0, _policy()) is None
    assert engine.last_sizing_refusal_reason == "fractional-contracts"
