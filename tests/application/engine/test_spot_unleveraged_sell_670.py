"""Regression tests for snapper#670: unleveraged spot SELL of unrecorded coins.

Verifies that a proven unleveraged Kraken Spot sale exceeding Snapper's recorded
inventory stays flat without inflating strategy BUY sizing or creating phantom
unrealized P&L, preserves proven leveraged Kraken Spot margin shorts, rejects
stale/unverified payload overrides, and holds conflicting or missing financing
evidence for reconciliation consistently across live, replay, recovery, and
PnlTimeline surfaces.
"""

from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine

import snapper.application.engine.trader as trader_module
from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import CheckpointGapContext
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.pnl_timeline_service import PnlAnchorEvidenceError
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.trade_service import TradeService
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
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _PnlTimelineExecutionPrefixSource
from snapper.data.repository_types import PnlTimelineOpeningExecutionRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import ExecutionData

_T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
_T1 = datetime(2026, 12, 16, 10, 1, tzinfo=UTC)
_T2 = datetime(2026, 12, 16, 10, 2, tzinfo=UTC)
_T3 = datetime(2026, 12, 16, 10, 3, tzinfo=UTC)
_WALLET_ID = "019d0000-0000-7000-8000-000000000670"
_OTHER_WALLET_ID = "019d0000-0000-7000-8000-000000000671"
_OPERATOR_ID = "019d0000-0000-7000-8000-000000000679"
_SYM_ETH_EUR = "019d0000-0000-7000-8000-000000000101"
_INST_ETH_EUR = "019d0000-0000-7000-8000-000000000201"
_SYM_EUR_USD = "019d0000-0000-7000-8000-000000000102"
_INST_EUR_USD = "019d0000-0000-7000-8000-000000000202"


def _shard_key(wallet_public_id: str = _WALLET_ID) -> str:
    """Return the canonical Kraken Spot ETH-EUR live shard key."""
    return compute_shard_key(
        instrument="ETH-EUR",
        exchange=ExchangeEnum.KRAKEN,
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=wallet_public_id,
        strategy_tag=None,
    )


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
                "public_id": _INST_ETH_EUR,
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
    client_order_id: str | None = None,
) -> ExecutionData:
    """Build a synthetic Kraken Spot ETH-EUR execution fill."""
    return ExecutionData(
        public_id=f"exec-{trade_id}",
        timestamp=_T0,
        session_id="sess-670",
        sequence_id=1,
        trade_id=trade_id,
        exchange_order_id=f"exch-{trade_id}",
        client_order_id=client_order_id or f"cid-{trade_id}",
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
    )


def _make_venue_event(
    event_id: int,
    *,
    client_order_id: str | None = "cid-1",
    command_public_id: str | None = None,
    wallet_public_id: str = _WALLET_ID,
    spot_financing: SpotFillFinancing | None = None,
) -> VenueEventRow:
    """Build a Kraken Spot fill_observed VenueEventRow."""
    event: VenueEventRow = {
        "id": event_id,
        "public_id": f"ve-{event_id}",
        "timestamp": _T0,
        "session_id": "sess-670",
        "sequence_id": event_id,
        "event_type": "fill_observed",
        "shard_key": _shard_key(wallet_public_id or _WALLET_ID),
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
    if spot_financing is not None:
        event["spot_financing"] = spot_financing
    return event


def _make_repo(tmp_path: Path, name: str) -> SQLAlchemyRepository:
    """Create an isolated SQLite SQLAlchemyRepository with full schema."""
    db_path = tmp_path / name
    schema_engine = create_engine(f"sqlite:///{db_path}")
    with schema_engine.begin() as conn:
        Base.metadata.create_all(conn)
    schema_engine.dispose()
    return SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")


def _make_coordinator(repo: SQLAlchemyRepository) -> TraderCoordinator:
    """Build an offline TraderCoordinator wired to an isolated SQLite repository."""
    coord = TraderCoordinator()
    coord.repository = repo
    coord.msg_publisher = MagicMock(tracker=Mock(session_id="sess-670"))
    return coord


async def _seed_eth_eur_instrument(repo: SQLAlchemyRepository) -> None:
    """Seed canonical ETH-EUR Symbol and Kraken Instrument rows."""
    async with repo.session() as session, session.begin():
        session.add(
            Symbol(
                public_id=_SYM_ETH_EUR,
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
                public_id=_INST_ETH_EUR,
                timestamp=_T0,
                session_id="s1",
                sequence_id=2,
                symbol_public_id=_SYM_ETH_EUR,
                exchange=ExchangeEnum.KRAKEN,
            )
        )


def test_unleveraged_spot_sell_from_flat_keeps_sizing_clean() -> None:
    """Cash spot SELL of unrecorded coins leaves position flat and sizing exact."""
    engine = _make_engine(leverage=None)
    policy = _make_policy()
    fill = _make_fill("sell", 0.10, 2000.0, trade_id="cash-sell-1")
    assert not hasattr(fill, "leverage")
    assert engine.apply_fill(fill, spot_financing="spot") is True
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
    """Proven margin spot SELL projects a real short and reduce-only close."""
    engine = _make_engine(leverage=2)
    policy = _make_policy()
    fill = _make_fill("sell", 0.10, 2000.0, trade_id="margin-sell-1")
    assert engine.apply_fill(fill, spot_financing="margin") is True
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
    """Cash spot BUY followed by oversized cash SELL snaps flat cleanly."""
    engine = _make_engine(leverage=None)
    policy = _make_policy()
    assert (
        engine.apply_fill(
            _make_fill("buy", 0.04, 1800.0, trade_id="cash-buy-1"),
            spot_financing="spot",
        )
        is True
    )
    assert engine.position_qty == pytest.approx(0.04)

    assert (
        engine.apply_fill(
            _make_fill("sell", 0.10, 2000.0, trade_id="cash-sell-2"),
            spot_financing="spot",
        )
        is True
    )
    assert engine.position_qty == 0.0
    assert engine.entry_price is None
    assert engine.portfolio.positions["ETH-EUR"].quantity == 0.0

    prepared = engine.prepare_desired_units(0.05, 1900.0, policy)
    assert prepared is not None
    assert prepared.side == "buy"
    assert isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == Decimal("0.05")


def test_ambiguous_spot_financing_refuses_without_mutating_engine_or_trade_service() -> None:
    """Ambiguous Kraken Spot SELL fails closed before mutating state or dedup caches."""
    engine = _make_engine(leverage=None)
    fill = _make_fill("sell", 0.10, 2000.0, trade_id="ambig-1")
    with pytest.raises(AmbiguousSpotFinancingError):
        engine.apply_fill(fill, spot_financing="unknown")
    assert engine.position_qty == 0.0
    assert not engine.seen_exec_ids
    assert engine.portfolio.cash == pytest.approx(10_000.0)

    service = TradeService()
    event = _make_venue_event(1, spot_financing="unknown")
    with pytest.raises(AmbiguousSpotFinancingError):
        service.apply_venue_event(event)
    shard = service._get_or_create_shard(event["shard_key"])
    assert shard.position.position_qty == 0.0
    assert not shard.seen_exec_ids
    assert shard.turnover == 0.0


@pytest.mark.asyncio
async def test_repository_get_fill_financing_and_no_bypass_override(tmp_path: Path) -> None:
    """get_fill_financing separates spot/margin/unknown and cannot be bypassed."""
    repo = _make_repo(tmp_path, "financing.db")
    try:
        assert await repo.get_fill_financing([]) == {}
        no_id_event = _make_venue_event(1, client_order_id=None, command_public_id=None)
        assert await repo.get_fill_financing([no_id_event]) == {1: "unknown"}

        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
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
                        instrument_public_id=_INST_ETH_EUR,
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
                        instrument_public_id=_INST_ETH_EUR,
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
                        public_id="019d0000-0000-7000-8000-000000001006",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=13,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-conflict-inverse",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=None,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-000000001004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        instrument_public_id=_INST_ETH_EUR,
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
                        instrument_public_id=_INST_ETH_EUR,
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
                        public_id="019d0000-0000-7000-8000-000000002006",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=14,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-conflict-inverse",
                        venue_client_id="vcid-2006",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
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
            _make_venue_event(25, client_order_id="cid-conflict-inverse"),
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
        resolved = await repo.get_fill_financing(events)
        assert resolved == {
            10: "spot",
            11: "margin",
            12: "unknown",
            25: "unknown",
            13: "unknown",
            14: "unknown",
            15: "margin",
            16: "unknown",
            17: "unknown",
            18: "unknown",
            19: "unknown",
        }

        coordinator = _make_coordinator(repo)
        spoofed = _make_venue_event(20, client_order_id="cid-cash", spot_financing="margin")
        await coordinator._resolve_spot_fill_financing([spoofed])
        assert spoofed["spot_financing"] == "spot"

        fresh_events = [
            _make_venue_event(21, client_order_id="cid-cash"),
            _make_venue_event(22, client_order_id="cid-margin"),
            _make_venue_event(23, client_order_id="cid-conflict"),
        ]
        await coordinator._resolve_spot_fill_financing(fresh_events)
        assert fresh_events[0]["spot_financing"] == "spot"
        assert fresh_events[1]["spot_financing"] == "margin"
        assert fresh_events[2]["spot_financing"] == "unknown"

        non_dict_repo = AsyncMock(spec=SQLAlchemyRepository)
        coordinator.repository = non_dict_repo
        mock_event = _make_venue_event(24, client_order_id="cid-margin")
        await coordinator._resolve_spot_fill_financing([mock_event])
        assert "spot_financing" not in mock_event

        coordinator.repository = MagicMock()
        non_sql_event = _make_venue_event(26, client_order_id="cid-margin")
        await coordinator._resolve_spot_fill_financing([non_sql_event])
        assert "spot_financing" not in non_sql_event
    finally:
        await repo.engine.dispose()


async def _seed_conflicting_spot_sell(
    repo: SQLAlchemyRepository,
    order_leverage: int | None,
    command_leverage: int | None,
) -> str:
    """Seed one ETH-EUR Kraken Spot sell whose Order and TradeCommand leverages disagree."""
    shard = _shard_key()
    order_pid = "019d0000-0000-7000-8000-000000007001"
    cmd_pid = "019d0000-0000-7000-8000-000000007002"
    await _seed_eth_eur_instrument(repo)
    async with repo.session() as session, session.begin():
        session.add_all(
            [
                Order(
                    public_id=order_pid,
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=3,
                    instrument_public_id=_INST_ETH_EUR,
                    mode="live",
                    wallet_public_id=_WALLET_ID,
                    client_order_id="cid-conflict-e2e",
                    created_at=_T1,
                    side="sell",
                    order_type="limit",
                    size=0.10,
                    status="filled",
                    leverage=order_leverage,
                ),
                TradeCommand(
                    public_id=cmd_pid,
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=4,
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    strategy_id="strat-670",
                    command_type="create",
                    client_order_id="cid-conflict-e2e",
                    venue_client_id="vcid-conflict-e2e",
                    side="sell",
                    quantity=0.10,
                    order_type="limit",
                    status="filled",
                    created_at=_T1,
                    leverage=command_leverage,
                ),
                Execution(
                    public_id="019d0000-0000-7000-8000-000000007003",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=5,
                    order_public_id=order_pid,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    mode="live",
                    scope_sequence=1,
                    exec_id="exec-conflict-e2e",
                    trade_id="trade-conflict-e2e",
                    side="sell",
                    status="filled",
                    price=2000.0,
                    size=0.10,
                    fee=0.0,
                    fee_asset="EUR",
                    executed_at=_T1,
                ),
                VenueEvent(
                    public_id="019d0000-0000-7000-8000-000000007004",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=6,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    command_public_id=cmd_pid,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    client_order_id="cid-conflict-e2e",
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=0.10,
                    cum_fill_size=0.10,
                    fee=0.0,
                    fee_asset="EUR",
                    exec_id="exec-conflict-e2e",
                    trade_id="trade-conflict-e2e",
                    venue_timestamp=_T1,
                    received_at=_T1,
                ),
                Candle(
                    public_id="019d0000-0000-7000-8000-000000007010",
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=7,
                    instrument_public_id=_INST_ETH_EUR,
                    timeframe="1m",
                    open_at=datetime(2026, 12, 16, 9, 59, tzinfo=UTC),
                    open=2000.0,
                    high=2000.0,
                    low=2000.0,
                    close=2000.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                ),
                Candle(
                    public_id="019d0000-0000-7000-8000-000000007011",
                    timestamp=_T1,
                    session_id="s1",
                    sequence_id=8,
                    instrument_public_id=_INST_ETH_EUR,
                    timeframe="1m",
                    open_at=_T0,
                    open=2000.0,
                    high=2000.0,
                    low=1800.0,
                    close=1800.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                ),
                Candle(
                    public_id="019d0000-0000-7000-8000-000000007012",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=9,
                    instrument_public_id=_INST_ETH_EUR,
                    timeframe="1m",
                    open_at=_T1,
                    open=1800.0,
                    high=1800.0,
                    low=1800.0,
                    close=1800.0,
                    volume=10.0,
                    source="native",
                    complete=True,
                ),
            ]
        )
    return shard


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("order_leverage", "command_leverage"),
    [
        pytest.param(2, None, id="order-margin-cmd-cash"),
        pytest.param(None, 2, id="order-cash-cmd-margin"),
    ],
)
async def test_conflicting_spot_financing_holds_live_restart_recovery_and_timeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    order_leverage: int | None,
    command_leverage: int | None,
) -> None:
    """Conflicting Order vs TradeCommand leverage fails closed identically on every path."""
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value=_SYM_ETH_EUR),
    )
    repo = _make_repo(tmp_path, f"conflict-{order_leverage}-{command_leverage}.db")
    try:
        shard = await _seed_conflicting_spot_sell(repo, order_leverage, command_leverage)

        live_coord = _make_coordinator(repo)
        engine = _make_engine(leverage=None)
        engine_key = live_coord._build_engine_key("ETH-EUR", "kraken", "live", _WALLET_ID)
        live_coord.engines[engine_key] = engine
        live_fill = _make_fill(
            "sell",
            0.10,
            2000.0,
            trade_id="trade-conflict-e2e",
            client_order_id="cid-conflict-e2e",
        )
        await live_coord._handle_execution_fill("orders.events.kraken.ETH-EUR.executed", live_fill)
        assert engine.position_qty == 0.0
        assert not engine.seen_exec_ids
        assert live_coord._refuse_failed_recovery_shard(shard) is True

        replay_coord = _make_coordinator(repo)
        await replay_coord._recover_engine_state()
        assert shard not in replay_coord._trusted_recovery_shards
        assert replay_coord._refuse_failed_recovery_shard(shard) is True

        with pytest.raises(PnlAnchorEvidenceError):
            await build_wallet_pnl_series(
                repo, _WALLET_ID, "live", _T2, _T2, "1m", _T2, valuation_ccy="EUR"
            )

        await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T0, _T0, "1m", _T0, valuation_ccy="EUR"
        )
        post_series = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T0, _T2, "1m", _T2, valuation_ccy="EUR"
        )
        post_point = post_series.points[-1]
        assert post_point.valuation_status == "incomplete"
        assert post_point.unrealized_pnl is None
        assert post_point.net_pnl is None
        assert any(r.reason == "fill_evidence_gap" for r in post_point.incompleteness_reasons)

        async with repo.session() as session, session.begin():
            session.add(
                TradeProjectionCheckpoint(
                    public_id="019d0000-0000-7000-8000-000000007020",
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=10,
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    position_qty=0.0,
                    entry_price=None,
                    realized_pnl=0.0,
                    cash=10_000.0,
                    peak_equity=10_000.0,
                    turnover=0.0,
                    last_venue_event_id=0,
                    projection_calc_version=PROJECTION_CALC_VERSION,
                    checkpoint_at=_T0,
                )
            )
        cp_coord = _make_coordinator(repo)
        await cp_coord._recover_engine_state()
        assert shard not in cp_coord._trusted_recovery_shards
        assert cp_coord._refuse_failed_recovery_shard(shard) is True

        digest_coord = _make_coordinator(repo)
        cp_rows = await repo.get_all_checkpoints(_T2)
        latest_cp = {**cp_rows[0], "last_venue_event_id": 999}
        events = await repo.get_venue_events_after(shard, 0)
        assert (
            await digest_coord._checkpoint_fill_digest_certain(shard, _WALLET_ID, latest_cp, events)
            is False
        )
        assert digest_coord._refuse_failed_recovery_shard(shard) is True
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_cold_activation_cash_spot_sell_from_flat_usd_needs_no_price_fx(
    tmp_path: Path,
) -> None:
    """Cold USD activation with pre-activation cash ETH-EUR SELL needs no EUR-USD price FX."""
    repo = _make_repo(tmp_path, "cold-activation-fx.db")
    try:
        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        order_pre = "019d0000-0000-7000-8000-000000008001"
        order_post = "019d0000-0000-7000-8000-000000008002"
        async with repo.session() as session, session.begin():
            session.add(
                Order(
                    public_id=order_pre,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=3,
                    instrument_public_id=_INST_ETH_EUR,
                    mode="live",
                    wallet_public_id=_WALLET_ID,
                    client_order_id="cid-pre-cash",
                    created_at=_T0,
                    side="sell",
                    order_type="limit",
                    size=1.0,
                    status="filled",
                    leverage=None,
                )
            )
            session.add(
                Execution(
                    public_id="019d0000-0000-7000-8000-000000008011",
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=4,
                    order_public_id=order_pre,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    mode="live",
                    scope_sequence=1,
                    exec_id="exec-pre-cash",
                    trade_id="trade-pre-cash",
                    side="sell",
                    status="filled",
                    price=2000.0,
                    size=1.0,
                    fee=0.0,
                    fee_asset="EUR",
                    executed_at=_T0,
                )
            )
            session.add(
                VenueEvent(
                    public_id="019d0000-0000-7000-8000-000000008021",
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=5,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    client_order_id="cid-pre-cash",
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=1.0,
                    cum_fill_size=1.0,
                    fee=0.0,
                    fee_asset="EUR",
                    exec_id="exec-pre-cash",
                    trade_id="trade-pre-cash",
                    venue_timestamp=_T0,
                    received_at=_T0,
                )
            )

        cold_usd = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T1, _T1, "1m", _T1, valuation_ccy="USD"
        )
        assert len(cold_usd.points) == 1
        point = cold_usd.points[0]
        assert point.valuation_status == "complete"
        assert point.realized_pnl == pytest.approx(0.0)
        assert point.fee_pnl == pytest.approx(0.0)
        assert point.unrealized_pnl == pytest.approx(0.0)
        assert point.net_pnl == pytest.approx(0.0)
        assert cold_usd.rate_sources == ()

        async with repo.session() as session, session.begin():
            session.add(
                Symbol(
                    public_id=_SYM_EUR_USD,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=6,
                    native_symbol="EUR-USD",
                    base="EUR",
                    quote="USD",
                    asset_type="forex",
                    created_at=_T0,
                )
            )
            session.add(
                Instrument(
                    public_id=_INST_EUR_USD,
                    timestamp=_T0,
                    session_id="s1",
                    sequence_id=7,
                    symbol_public_id=_SYM_EUR_USD,
                    exchange=ExchangeEnum.KRAKEN,
                )
            )
            session.add(
                Candle(
                    public_id="019d0000-0000-7000-8000-000000008031",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=8,
                    instrument_public_id=_INST_EUR_USD,
                    timeframe="1m",
                    open_at=_T1,
                    open=1.10,
                    high=1.10,
                    low=1.10,
                    close=1.10,
                    volume=100.0,
                    source="native",
                    complete=True,
                )
            )
            session.add(
                Order(
                    public_id=order_post,
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=9,
                    instrument_public_id=_INST_ETH_EUR,
                    mode="live",
                    wallet_public_id=_WALLET_ID,
                    client_order_id="cid-post-cash-fee",
                    created_at=_T2,
                    side="sell",
                    order_type="limit",
                    size=1.0,
                    status="filled",
                    leverage=None,
                )
            )
            session.add(
                Execution(
                    public_id="019d0000-0000-7000-8000-000000008012",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=10,
                    order_public_id=order_post,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    mode="live",
                    scope_sequence=2,
                    exec_id="exec-post-cash-fee",
                    trade_id="trade-post-cash-fee",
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
                    public_id="019d0000-0000-7000-8000-000000008022",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=11,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    client_order_id="cid-post-cash-fee",
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=1.0,
                    cum_fill_size=1.0,
                    fee=2.0,
                    fee_asset="EUR",
                    exec_id="exec-post-cash-fee",
                    trade_id="trade-post-cash-fee",
                    venue_timestamp=_T2,
                    received_at=_T2,
                )
            )

        with_fee = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T1, _T2, "1m", _T2, valuation_ccy="USD"
        )
        fee_point = with_fee.points[-1]
        assert fee_point.valuation_status == "complete"
        assert fee_point.realized_pnl == pytest.approx(0.0)
        assert fee_point.fee_pnl == pytest.approx(-2.20)
        assert fee_point.unrealized_pnl == pytest.approx(0.0)
        assert fee_point.net_pnl == pytest.approx(-2.20)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_pnl_timeline_end_to_end_separates_cash_and_margin_spot_sells(
    tmp_path: Path,
) -> None:
    """DB-backed PnlTimeline keeps proven cash spot SELL flat and preserves margin shorts."""
    repo = _make_repo(tmp_path, "pnl-timeline-670.db")
    try:
        shard = _shard_key()
        order_cash = "019d0000-0000-7000-8000-000000003001"
        order_margin = "019d0000-0000-7000-8000-000000003002"
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Candle(
                        public_id="019d0000-0000-7000-8000-000000006000",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=datetime(2026, 12, 16, 9, 59, tzinfo=UTC),
                        open=2000.0,
                        high=2000.0,
                        low=2000.0,
                        close=2000.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                    Candle(
                        public_id="019d0000-0000-7000-8000-000000006001",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=4,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=_T0,
                        open=2000.0,
                        high=2000.0,
                        low=1800.0,
                        close=1800.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                    Candle(
                        public_id="019d0000-0000-7000-8000-000000006002",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=_T1,
                        open=1800.0,
                        high=1800.0,
                        low=1800.0,
                        close=1800.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                    Candle(
                        public_id="019d0000-0000-7000-8000-000000006003",
                        timestamp=_T3,
                        session_id="s1",
                        sequence_id=6,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=_T2,
                        open=1800.0,
                        high=1800.0,
                        low=1800.0,
                        close=1800.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                ]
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
                    instrument_public_id=_INST_ETH_EUR,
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
                    instrument_public_id=_INST_ETH_EUR,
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
                TradeCommand(
                    public_id="019d0000-0000-7000-8000-000000003012",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=11,
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    exchange=ExchangeEnum.KRAKEN,
                    instrument="ETH-EUR",
                    mode="live",
                    strategy_id="strat-670",
                    command_type="create",
                    client_order_id="cid-pnl-margin",
                    venue_client_id="vcid-pnl-margin",
                    side="sell",
                    quantity=1.0,
                    order_type="limit",
                    status="filled",
                    created_at=_T2,
                    leverage=2,
                )
            )
            session.add(
                Execution(
                    public_id="019d0000-0000-7000-8000-000000004002",
                    timestamp=_T2,
                    session_id="s1",
                    sequence_id=12,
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
                    sequence_id=13,
                    event_type="fill_observed",
                    shard_key=shard,
                    wallet_public_id=_WALLET_ID,
                    command_public_id="019d0000-0000-7000-8000-000000003012",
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


@pytest.mark.asyncio
async def test_conflicting_spot_financing_holds_checkpoint_gap_overlay_and_venue_gap_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ambiguous financing quarantines both checkpoint gap overlay and venue-only gap recovery."""
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value=_SYM_ETH_EUR),
    )
    repo = _make_repo(tmp_path, "conflict-gap-recovery.db")
    try:
        shard = _shard_key()
        order_pid = "019d0000-0000-7000-8000-000000009001"
        cmd_pid = "019d0000-0000-7000-8000-000000009002"
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id=order_pid,
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-gap-conflict",
                        created_at=_T1,
                        side="sell",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id=cmd_pid,
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=4,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="strat-670",
                        command_type="create",
                        client_order_id="cid-gap-conflict",
                        venue_client_id="vcid-gap-conflict",
                        side="sell",
                        quantity=0.10,
                        order_type="limit",
                        status="filled",
                        created_at=_T1,
                        leverage=None,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-000000009003",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=5,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        command_public_id=cmd_pid,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-gap-conflict",
                        side="sell",
                        status="filled",
                        fill_price=2000.0,
                        fill_size=0.10,
                        cum_fill_size=0.10,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-gap-conflict",
                        trade_id="trade-gap-conflict",
                        venue_timestamp=_T1,
                        received_at=_T1,
                    ),
                    TradeProjectionCheckpoint(
                        public_id="019d0000-0000-7000-8000-000000009004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        position_qty=0.0,
                        entry_price=None,
                        realized_pnl=0.0,
                        cash=10_000.0,
                        peak_equity=10_000.0,
                        turnover=0.0,
                        last_venue_event_id=999,
                        projection_calc_version=PROJECTION_CALC_VERSION,
                        checkpoint_at=_T0,
                    ),
                ]
            )
        checkpoints = await repo.get_all_checkpoints(_T2)
        overlay_coord = _make_coordinator(repo)
        overlay_ctx = CheckpointGapContext(
            shard_key=shard,
            wallet_public_id=_WALLET_ID,
            exchange=ExchangeEnum.KRAKEN,
            mode="live",
            now=_T2,
            checkpoint=checkpoints[0],
        )
        assert (
            await overlay_coord._correct_checkpoint_fill_gap_from_repository(overlay_ctx) is False
        )
        assert overlay_coord._refuse_failed_recovery_shard(shard) is True

        gap_coord = _make_coordinator(repo)
        gap_coord._trusted_recovery_shards.add(shard)
        assert await gap_coord._rebuild_shard_if_gapped(shard, _T2) is False
        assert shard not in gap_coord._trusted_recovery_shards
        assert gap_coord._refuse_failed_recovery_shard(shard) is True
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_pnl_timeline_spot_financing_helpers_fail_closed_on_missing_metadata(
    tmp_path: Path,
) -> None:
    """Missing symbol metadata, conflicting commands, or missing ids classify as unknown."""
    repo = _make_repo(tmp_path, "spot-financing-meta.db")
    try:
        exec_no_inst = Execution(public_id="exec-no-inst")
        exec_ambig = Execution(public_id="exec-ambig")
        exec_ok = Execution(public_id="exec-ok")
        inst_ambig = Instrument(public_id="inst-ambig", symbol_public_id="sym-ambig")
        inst_ok = Instrument(public_id="inst-ok", symbol_public_id="sym-ok")
        source = _PnlTimelineExecutionPrefixSource(
            wallet_public_id=_WALLET_ID,
            mode="live",
            watermarks={"kraken": 1},
            source_rows=[
                (exec_no_inst, None, None),
                (exec_ambig, None, inst_ambig),
                (exec_ok, None, inst_ok),
            ],
            fill_rows=[],
            native_symbols_by_symbol_public_id={
                "sym-ambig": {"ETH-EUR", "XETHZEUR"},
                "sym-ok": {"ETH-EUR"},
            },
            order_instrument_ids_by_scope={},
            annulment_rows=[],
            annulment_witnesses={},
        )
        assert SQLAlchemyRepository._pnl_timeline_symbols_by_execution(source) == {
            "exec-ok": "ETH-EUR",
        }
        row: PnlTimelineOpeningExecutionRow = {
            "public_id": "exec-ok",
            "instrument_public_id": "inst-ok",
            "exchange": ExchangeEnum.KRAKEN,
            "scope_sequence": 1,
            "order_public_id": "ord-1",
            "client_order_id": "",
            "shard_key": _shard_key(),
            "side": "sell",
            "status": "filled",
            "size": 1.0,
            "price": 2000.0,
            "fee": 0.0,
            "fee_asset": "EUR",
            "executed_at": _T1,
            "timestamp": _T1,
            "exec_id": "e1",
            "trade_id": "t1",
        }
        assert (
            SQLAlchemyRepository._classify_pnl_timeline_spot_row(
                row,
                source=source,
                native_symbol=None,
                witness_commands=set(),
                evidence=[],
            )
            == "unknown"
        )
        assert (
            SQLAlchemyRepository._classify_pnl_timeline_spot_row(
                row,
                source=source,
                native_symbol="ETH-EUR",
                witness_commands={"cmd-1", "cmd-2"},
                evidence=[],
            )
            == "unknown"
        )
        async with repo.session() as session:
            await repo._attach_pnl_timeline_spot_financing(session, source, [row])
        assert row["spot_financing"] == "unknown"
    finally:
        await repo.engine.dispose()
