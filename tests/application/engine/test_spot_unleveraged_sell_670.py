"""Regression tests for snapper#670: unleveraged spot SELL of unrecorded coins.

Verifies that an unleveraged Kraken Spot sale exceeding Snapper's recorded
inventory does not fabricate a phantom SHORT position, does not inflate later
strategy BUY sizing, does not create phantom unrealized P&L on PnlTimeline, and
preserves true leveraged Kraken Spot margin shorts across engine, coordinator,
repository, and timeline paths.
"""

from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSide
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import ExecutionData

_T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
_T1 = datetime(2026, 12, 16, 10, 1, tzinfo=UTC)
_T2 = datetime(2026, 12, 16, 10, 2, tzinfo=UTC)
_T3 = datetime(2026, 12, 16, 10, 3, tzinfo=UTC)
_WALLET_ID = "019d0000-0000-7000-8000-000000000670"
_OTHER_WALLET_ID = "019d0000-0000-7000-8000-000000000671"
_OPERATOR_ID = "019d0000-0000-7000-8000-000000000679"
_SYM_ID = "019d0000-0000-7000-8000-000000000101"
_INST_ID = "019d0000-0000-7000-8000-000000000201"


def _make_engine(*, leverage: int | None = None) -> TradingEngineService:
    """Build a live Kraken Spot ETH-EUR engine for offline sizing checks."""
    socket = MagicMock()
    socket.send = AsyncMock()
    risk = RiskEvaluator(RiskConfigModel(max_drawdown=0.5, max_leverage=5.0))
    return TradingEngineService(
        "ETH-EUR",
        socket,
        risk=risk,
        cfg=EngineConfigModel(
            initial_cash=10_000.0,
            leverage=leverage,
        ),
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=_WALLET_ID,
        repository=MagicMock(spec=SQLAlchemyRepository),
        outbox=MagicMock(spec=OutboxDispatcher),
        instrument_specs={
            "ETH-EUR": {
                "public_id": _INST_ID,
                "lot_size": 0.001,
                "quantity_unit": "base_asset",
                "native_order_quantity_unit": "base_asset",
            }
        },
    )


def _make_policy() -> LiveStrategyOrderPolicy:
    """Build a live strategy sizing cap matching the #670 reproduction."""
    return LiveStrategyOrderPolicy(
        strategy_name="spot_eth_eur",
        wallet_public_id=_WALLET_ID,
        operator_public_id=_OPERATOR_ID,
        max_order_base_qty=Decimal("0.20"),
        registry_name="daily_average_trend",
        order_base_qty=Decimal("0.05"),
    )


def _make_fill(
    side: TradeSide,
    size: float,
    price: float,
    *,
    trade_id: str,
    leverage: int | None = None,
) -> ExecutionData:
    """Build a synthetic Kraken Spot ETH-EUR execution fill."""
    return ExecutionData(
        public_id=f"exec-{trade_id}",
        timestamp=_T0,
        session_id="sess-670",
        sequence_id=1,
        trade_id=trade_id,
        exchange_order_id=f"exch-{trade_id}",
        client_order_id=f"cid-{trade_id}",
        instrument="ETH-EUR",
        exchange=ExchangeEnum.KRAKEN,
        side=side,
        size=size,
        price=price,
        last_size=size,
        last_price=price,
        fee=0.0,
        fee_asset="EUR",
        status=FillStatusEnum.FILLED,
        executed_at=_T0,
        wallet_public_id=_WALLET_ID,
        leverage=leverage,
    )


def _make_venue_event(
    event_id: int,
    *,
    client_order_id: str | None = "cid-1",
    command_public_id: str | None = None,
    wallet_public_id: str = _WALLET_ID,
) -> VenueEventRow:
    """Build a Kraken Spot fill_observed VenueEventRow without pre-resolved leverage."""
    shard_key = compute_shard_key(
        instrument="ETH-EUR",
        exchange=ExchangeEnum.KRAKEN,
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=wallet_public_id or _WALLET_ID,
        strategy_tag=None,
    )
    return {
        "id": event_id,
        "public_id": f"ve-{event_id}",
        "timestamp": _T0,
        "session_id": "sess-670",
        "sequence_id": event_id,
        "event_type": "fill_observed",
        "shard_key": shard_key,
        "wallet_public_id": wallet_public_id,
        "command_public_id": command_public_id,
        "exchange": ExchangeEnum.KRAKEN,
        "instrument": "ETH-EUR",
        "mode": ExecutionModeEnum.LIVE,
        "exchange_order_id": f"ex-{event_id}",
        "client_order_id": client_order_id,
        "venue_client_id": None,
        "side": "sell",
        "status": "filled",
        "fill_price": 2000.0,
        "fill_size": 0.10,
        "cum_fill_size": 0.10,
        "fee": 0.0,
        "fee_asset": "EUR",
        "exec_id": f"exid-{event_id}",
        "trade_id": f"tid-{event_id}",
        "error": None,
        "venue_timestamp": _T0,
        "received_at": _T0,
    }


def _make_repo(tmp_path: Path, name: str) -> SQLAlchemyRepository:
    """Create an isolated SQLite SQLAlchemyRepository with full schema."""
    db_path = tmp_path / name
    schema_engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(schema_engine)
    schema_engine.dispose()
    return SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")


def test_unleveraged_spot_sell_from_flat_keeps_sizing_clean() -> None:
    """Cash spot SELL of unrecorded coins leaves position flat and sizing exact.

    Given: A flat live Kraken Spot engine with cap 0.20 and no prior recorded buy,
    When: an unleveraged SELL 0.10 @ 2000 is applied and flat/positive targets size,
    Then: position stays 0.0, flat target prepares no order, and +0.05 target
        prepares BUY 0.05 rather than 0.15.
    """
    engine = _make_engine(leverage=None)
    policy = _make_policy()
    assert engine.apply_fill(_make_fill("sell", 0.10, 2000.0, trade_id="cash-sell-1")) is True
    assert engine.position_qty == 0.0
    assert engine.entry_price is None
    assert engine.portfolio.positions["ETH-EUR"].quantity == 0.0

    assert engine.prepare_desired_units(0.0, 1900.0, policy) is None
    assert engine.last_sizing_refusal_reason == "target-reached"

    prepared = engine.prepare_desired_units(0.05, 1900.0, policy)
    assert prepared is not None
    assert prepared.side == "buy"
    assert isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == Decimal("0.05")
    assert prepared.reduce_only is False


def test_leveraged_spot_margin_sell_preserves_short_and_reduce_only_close() -> None:
    """Leveraged Kraken Spot margin SELL still projects a real short and reduce-only close.

    Given: A flat live Kraken Spot engine configured with 2x leverage,
    When: a leveraged SELL 0.10 @ 2000 is applied,
    Then: position projects -0.10 at entry 2000 and flat target prepares a
        reduce-only BUY 0.10.
    """
    engine = _make_engine(leverage=2)
    policy = _make_policy()
    fill = _make_fill("sell", 0.10, 2000.0, trade_id="margin-sell-1", leverage=2)
    assert engine.apply_fill(fill) is True
    assert engine.position_qty == pytest.approx(-0.10)
    assert engine.entry_price == pytest.approx(2000.0)
    assert engine.portfolio.positions["ETH-EUR"].quantity == pytest.approx(-0.10)

    prepared = engine.prepare_desired_units(0.0, 1900.0, policy)
    assert prepared is not None
    assert prepared.side == "buy"
    assert isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == Decimal("0.10")
    assert prepared.reduce_only is True


def test_known_cash_buy_and_partial_overshoot_sell_clamp_to_flat() -> None:
    """Cash spot BUY followed by exact or oversized cash SELL snaps flat cleanly.

    Given: A cash Kraken Spot engine with a recorded BUY 0.04 @ 1800,
    When: an unleveraged SELL 0.10 @ 2000 (0.06 unrecorded) is applied,
    Then: position closes cleanly to 0.0 and a +0.05 target buys only 0.05.
    """
    engine = _make_engine(leverage=None)
    policy = _make_policy()
    assert engine.apply_fill(_make_fill("buy", 0.04, 1800.0, trade_id="cash-buy-1")) is True
    assert engine.position_qty == pytest.approx(0.04)

    assert engine.apply_fill(_make_fill("sell", 0.10, 2000.0, trade_id="cash-sell-2")) is True
    assert engine.position_qty == 0.0
    assert engine.entry_price is None
    assert engine.portfolio.positions["ETH-EUR"].quantity == 0.0

    prepared = engine.prepare_desired_units(0.05, 1900.0, policy)
    assert prepared is not None
    assert prepared.side == "buy"
    assert isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == Decimal("0.05")


def test_live_fill_event_propagates_explicit_leverage_only() -> None:
    """TraderCoordinator._live_fill_event sets leverage only when present on ExecutionData."""
    engine = _make_engine(leverage=None)
    cash_ev = TraderCoordinator._live_fill_event(
        _make_fill("sell", 0.10, 2000.0, trade_id="live-cash"), engine
    )
    assert "leverage" not in cash_ev

    margin_ev = TraderCoordinator._live_fill_event(
        _make_fill("sell", 0.10, 2000.0, trade_id="live-margin", leverage=2), engine
    )
    assert margin_ev.get("leverage") == 2


@pytest.mark.asyncio
async def test_repository_get_fill_leverages_resolves_and_fails_closed(tmp_path: Path) -> None:
    """get_fill_leverages resolves unanimous scoped margin leverage and fails closed otherwise."""
    repo = _make_repo(tmp_path, "leverages.db")
    try:
        assert await repo.get_fill_leverages([]) == {}
        no_id_event = _make_venue_event(1, client_order_id=None, command_public_id=None)
        assert await repo.get_fill_leverages([no_id_event]) == {}

        shard = compute_shard_key(
            instrument="ETH-EUR",
            exchange=ExchangeEnum.KRAKEN,
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=_WALLET_ID,
            strategy_tag=None,
        )
        async with repo.session() as session, session.begin():
            session.add(
                Symbol(
                    public_id=_SYM_ID,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=1,
                    native_symbol="ETH-EUR",
                    base="ETH",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=_T0,
                )
            )
            session.add(
                Instrument(
                    public_id=_INST_ID,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=2,
                    symbol_public_id=_SYM_ID,
                    exchange=ExchangeEnum.KRAKEN,
                )
            )
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ID,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-cash",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=None,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        instrument_public_id=_INST_ID,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-margin",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=2,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ID,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-conflict",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=2,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        instrument_public_id=_INST_ID,
                        mode="live",
                        wallet_public_id=_OTHER_WALLET_ID,
                        client_order_id="cid-foreign",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=3,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001005",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=7,
                        instrument_public_id=_INST_ID,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-zero",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=0,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-000000002001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=8,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-margin",
                        venue_client_id="vcid-2001",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-000000002002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=9,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-conflict",
                        venue_client_id="vcid-2002",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=None,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-000000002003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=10,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-cmd-only",
                        venue_client_id="vcid-2003",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=3,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-000000002004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=11,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="submit",
                        client_order_id="cid-multi-cmd",
                        venue_client_id="vcid-2004",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-000000002005",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=12,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-multi-cmd",
                        venue_client_id="vcid-2005",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                ]
            )

        events = [
            _make_venue_event(10, client_order_id="cid-cash"),
            _make_venue_event(11, client_order_id="cid-margin"),
            _make_venue_event(12, client_order_id="cid-conflict"),
            _make_venue_event(13, client_order_id="cid-foreign"),
            _make_venue_event(14, client_order_id="cid-zero"),
            _make_venue_event(
                15,
                client_order_id=None,
                command_public_id="019d0000-0000-7000-8000-000000002003",
            ),
            _make_venue_event(16, client_order_id="cid-multi-cmd"),
            _make_venue_event(
                17,
                client_order_id="cid-cash",
                command_public_id="019d0000-0000-7000-8000-000000009999",
            ),
            _make_venue_event(18, client_order_id="cid-margin", wallet_public_id=""),
            _make_venue_event(19, client_order_id="cid-missing"),
        ]
        resolved = await repo.get_fill_leverages(events)
        assert resolved == {
            10: None,
            11: 2,
            12: None,
            13: None,
            14: None,
            15: 3,
            16: None,
            17: None,
            18: None,
            19: None,
        }

        coordinator = TraderCoordinator.__new__(TraderCoordinator)
        coordinator.repository = repo
        already_resolved = _make_venue_event(20, client_order_id="cid-margin")
        already_resolved["leverage"] = 5
        await coordinator._resolve_spot_fill_leverages([already_resolved])
        assert already_resolved["leverage"] == 5

        fresh_events = [
            _make_venue_event(21, client_order_id="cid-cash"),
            _make_venue_event(22, client_order_id="cid-margin"),
        ]
        await coordinator._resolve_spot_fill_leverages(fresh_events)
        assert fresh_events[0]["leverage"] is None
        assert fresh_events[1]["leverage"] == 2

        non_dict_repo = AsyncMock(spec=SQLAlchemyRepository)
        coordinator.repository = non_dict_repo
        mock_event = _make_venue_event(23, client_order_id="cid-margin")
        await coordinator._resolve_spot_fill_leverages([mock_event])
        assert "leverage" not in mock_event

        coordinator.repository = MagicMock()
        non_sql_event = _make_venue_event(24, client_order_id="cid-margin")
        await coordinator._resolve_spot_fill_leverages([non_sql_event])
        assert "leverage" not in non_sql_event
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_pnl_timeline_end_to_end_separates_cash_and_margin_spot_sells(
    tmp_path: Path,
) -> None:
    """DB-backed PnlTimeline keeps unleveraged spot SELL flat and preserves margin shorts."""
    repo = _make_repo(tmp_path, "pnl-timeline-670.db")
    try:
        shard = compute_shard_key(
            instrument="ETH-EUR",
            exchange=ExchangeEnum.KRAKEN,
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=_WALLET_ID,
            strategy_tag=None,
        )
        order_cash = "019d0000-0000-7000-8000-000000003001"
        order_margin = "019d0000-0000-7000-8000-000000003002"
        async with repo.session() as session, session.begin():
            session.add(
                Symbol(
                    public_id=_SYM_ID,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=1,
                    native_symbol="ETH-EUR",
                    base="ETH",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=_T0,
                )
            )
            session.add(
                Instrument(
                    public_id=_INST_ID,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=2,
                    symbol_public_id=_SYM_ID,
                    exchange=ExchangeEnum.KRAKEN,
                )
            )
            session.add(
                Candle(
                    public_id="019d0000-0000-7000-8000-000000006000",
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=3,
                    instrument_public_id=_INST_ID,
                    timeframe="1m",
                    open_at=datetime(2026, 12, 16, 9, 59, tzinfo=UTC),
                    open=2000.0,
                    high=2000.0,
                    low=2000.0,
                    close=2000.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                )
            )
            session.add(
                Candle(
                    public_id="019d0000-0000-7000-8000-000000006001",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=4,
                    instrument_public_id=_INST_ID,
                    timeframe="1m",
                    open_at=_T0,
                    open=2000.0,
                    high=2000.0,
                    low=1800.0,
                    close=1800.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                )
            )
            session.add(
                Candle(
                    public_id="019d0000-0000-7000-8000-000000006002",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=5,
                    instrument_public_id=_INST_ID,
                    timeframe="1m",
                    open_at=_T1,
                    open=1800.0,
                    high=1800.0,
                    low=1800.0,
                    close=1800.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                )
            )
            session.add(
                Candle(
                    public_id="019d0000-0000-7000-8000-000000006003",
                    timestamp=_T3,
                    session_id="s1",
                    sequence_id=6,
                    instrument_public_id=_INST_ID,
                    timeframe="1m",
                    open_at=_T2,
                    open=1800.0,
                    high=1800.0,
                    low=1800.0,
                    close=1800.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                )
            )

        await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T0, _T0, "1m", _T0, valuation_ccy="EUR"
        )

        async with repo.session() as session, session.begin():
            session.add(
                Order(
                    public_id=order_cash,
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=7,
                    instrument_public_id=_INST_ID,
                    mode="live",
                    wallet_public_id=_WALLET_ID,
                    client_order_id="cid-pnl-cash",
                    created_at=_T1,
                    side="sell",
                    order_type="limit",
                    size=1.0,
                    status="filled",
                    leverage=None,
                )
            )
            session.add(
                Execution(
                    public_id="019d0000-0000-7000-8000-000000004001",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=8,
                    order_public_id=order_cash,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    mode="live",
                    scope_sequence=1,
                    exec_id="exec-pnl-cash",
                    trade_id="trade-pnl-cash",
                    side="sell",
                    status="filled",
                    price=2000.0,
                    size=1.0,
                    fee=2.0,
                    fee_asset="EUR",
                    executed_at=_T1,
                )
            )
            session.add(
                VenueEvent(
                    public_id="019d0000-0000-7000-8000-000000005001",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=9,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    client_order_id="cid-pnl-cash",
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=1.0,
                    cum_fill_size=1.0,
                    fee=2.0,
                    fee_asset="EUR",
                    exec_id="exec-pnl-cash",
                    trade_id="trade-pnl-cash",
                    venue_timestamp=_T1,
                    received_at=_T1,
                )
            )

        rec_rows = await repo.get_executions_for_recovery(as_of=None)
        assert rec_rows[0].get("leverage") is None
        direct_rows = await repo.get_pnl_timeline_executions(_WALLET_ID, "live", _T2)
        assert direct_rows[0].get("leverage") is None

        cash_series = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T0, _T2, "1m", _T2, valuation_ccy="EUR"
        )
        point = cash_series.points[-1]
        assert point.valuation_status == "complete"
        assert point.realized_pnl == pytest.approx(0.0)
        assert point.fee_pnl == pytest.approx(-2.0)
        assert point.unrealized_pnl == pytest.approx(0.0)
        assert point.net_pnl == pytest.approx(-2.0)

        async with repo.session() as session, session.begin():
            session.add(
                Order(
                    public_id=order_margin,
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=10,
                    instrument_public_id=_INST_ID,
                    mode="live",
                    wallet_public_id=_WALLET_ID,
                    client_order_id="cid-pnl-margin",
                    created_at=_T2,
                    side="sell",
                    order_type="limit",
                    size=1.0,
                    status="filled",
                    leverage=2,
                )
            )
            session.add(
                Execution(
                    public_id="019d0000-0000-7000-8000-000000004002",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=11,
                    order_public_id=order_margin,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    mode="live",
                    scope_sequence=2,
                    exec_id="exec-pnl-margin",
                    trade_id="trade-pnl-margin",
                    side="sell",
                    status="filled",
                    price=2000.0,
                    size=1.0,
                    fee=2.0,
                    fee_asset="EUR",
                    executed_at=_T2,
                )
            )
            session.add(
                VenueEvent(
                    public_id="019d0000-0000-7000-8000-000000005002",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=12,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    client_order_id="cid-pnl-margin",
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=1.0,
                    cum_fill_size=1.0,
                    fee=2.0,
                    fee_asset="EUR",
                    exec_id="exec-pnl-margin",
                    trade_id="trade-pnl-margin",
                    venue_timestamp=_T2,
                    received_at=_T2,
                )
            )

        margin_series = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T0, _T3, "1m", _T3, valuation_ccy="EUR"
        )
        margin_point = margin_series.points[-1]
        assert margin_point.valuation_status == "complete"
        assert margin_point.fee_pnl == pytest.approx(-4.0)
        assert margin_point.unrealized_pnl == pytest.approx(200.0)
        assert margin_point.net_pnl == pytest.approx(196.0)
    finally:
        await repo.engine.dispose()
