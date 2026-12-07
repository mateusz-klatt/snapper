"""Verify WP4 explicit order_base_qty sizing and Kraken Futures contract_count lots."""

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

from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.application.process_manager.strategy_scope import StrategyScopeError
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
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec as InstrumentSpecModel
from snapper.data.models import Operator
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal
from snapper.strategies.process_wrapper import create_strategy_process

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
        yield _LiveFixture(repo, settings, ProcessRegistrySyncer(settings))
    finally:
        await repo.engine.dispose()


def _make_trader(fixture: _LiveFixture, topic: str) -> TraderCoordinator:
    """Wire a TraderCoordinator to the SQLite repository and outbox without broker sockets."""
    trader = TraderCoordinator()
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
        side=TradeSideEnum.BUY,
        strength=strength,
        reason="wp4-test",
        price=price,
        strategy_name="wp4_strategy",
        fired_at=now,
        wallet_public_id=_WALLET,
        operator_public_id=_OPERATOR,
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
    await trader._on_signal(
        _live_signal(
            exchange=ExchangeEnum.KRAKEN,
            instrument=_SPOT_INSTRUMENT,
            strength=2.5,
            price=1_000.0,
        )
    )
    async with wp4_db.repo.session() as session:
        cmd = (await session.scalars(select(TradeCommand))).one()
        assert cmd.quantity == pytest.approx(2.5)
        assert cmd.side == "buy"


async def test_happy_path_kraken_futures_contract_count_converts_base_qty_to_whole_contracts(
    wp4_db: _LiveFixture,
) -> None:
    """Kraken Futures contract_count converts base units to whole contracts and flattens cleanly.

    Given: An enabled Kraken Futures strategy on BTC-USD-PERP (contract_size=0.001, lot_size=1)
        with order_base_qty=0.005 and max_order_base_qty=0.01.
    When: A BUY signal for 0.005 BTC is routed, filled as 5 contracts, reasserted, and flattened.
    Then: The BUY command submits 5.0 contracts, reassertion is a no-op, and flatten submits
        5.0 contracts SELL with reduce_only=True.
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
    await trader._on_signal(
        _live_signal(
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=_FUTURES_INSTRUMENT,
            strength=0.005,
            price=50_000.0,
        )
    )
    engine = next(iter(trader.engines.values()))
    assert engine._live_lot() == Decimal("0.001")
    pending_coid = engine.pending_client_order_id
    assert pending_coid is not None

    async with wp4_db.repo.session() as session:
        open_cmd = (await session.scalars(select(TradeCommand))).one()
        assert open_cmd.quantity == pytest.approx(5.0)
        assert open_cmd.side == "buy"
        assert open_cmd.reduce_only is False

    now = datetime.now(UTC)
    engine.apply_fill(
        ExecutionData(
            public_id=str(uuid4()),
            timestamp=now,
            session_id="exec",
            sequence_id=1,
            instrument=_FUTURES_INSTRUMENT,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            exchange_order_id="venue-1",
            client_order_id=pending_coid,
            trade_id="fill-1",
            side=TradeSideEnum.BUY,
            status=FillStatusEnum.FILLED,
            size=5.0,
            price=50_000.0,
            last_size=5.0,
            last_price=50_000.0,
            fee=0.0,
            fee_asset="USD",
            executed_at=now,
        )
    )
    assert engine.position_qty == pytest.approx(5.0)

    await trader._on_signal(
        _live_signal(
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=_FUTURES_INSTRUMENT,
            strength=0.005,
            price=50_000.0,
        )
    )
    assert engine.last_sizing_refusal_reason == "target-reached"
    async with wp4_db.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 1

    await trader._on_signal(
        _live_signal(
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=_FUTURES_INSTRUMENT,
            strength=0.0,
            price=50_000.0,
        )
    )
    async with wp4_db.repo.session() as session:
        cmds = list((await session.scalars(select(TradeCommand).order_by(TradeCommand.id))).all())
        assert len(cmds) == 2
        assert cmds[1].quantity == pytest.approx(5.0)
        assert cmds[1].side == "sell"
        assert cmds[1].reduce_only is True


async def test_refuse_missing_order_base_qty_at_signal_policy_resolution(
    wp4_db: _LiveFixture,
) -> None:
    """Refuse live signal when persisted strategy omits order_base_qty.

    Given: An enabled live strategy configured with max_order_base_qty but no order_base_qty.
    When: A live signal is routed through TraderCoordinator.
    Then: The signal is refused with 'order_base_qty must be configured for a live strategy'.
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
    errors, sink_id = _capture_errors()
    try:
        await trader._on_signal(
            _live_signal(
                exchange=ExchangeEnum.KRAKEN,
                instrument=_SPOT_INSTRUMENT,
                strength=0.005,
            )
        )
    finally:
        logger.remove(sink_id)
    assert any(
        "reason=order_base_qty must be configured for a live strategy" in msg for msg in errors
    )
    async with wp4_db.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0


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


async def test_refuse_order_delta_exceeding_order_base_qty_on_flip_or_direct_send() -> None:
    """Refuse order quantities exceeding order_base_qty on position flips and direct sends.

    Given: order_base_qty=0.004, max_order_base_qty=0.01, and an open +0.003 position.
    When: Flipping to -0.003 (delta 0.006 > 0.004) or calling _send_order directly with 0.005.
    Then: Every attempt is refused with 'quantity exceeds live strategy order_base_qty'.
    """
    policy = _policy(max_cap=Decimal("0.01"), order_qty=Decimal("0.004"))
    flip_engine = _spot_engine()
    flip_engine.position_qty = 0.003
    errors, sink_id = _capture_errors()
    try:
        assert await flip_engine.execute_desired_units(-0.003, 50_000.0, policy=policy) is None
    finally:
        logger.remove(sink_id)
    assert flip_engine.last_sizing_refusal_reason == "quantity exceeds live strategy order_base_qty"
    assert any("reason=quantity exceeds live strategy order_base_qty" in msg for msg in errors)
    _assert_no_order_side_effects(flip_engine)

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
