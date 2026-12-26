"""Regression tests for snapper#670: unleveraged spot SELL of unrecorded coins.

Verifies that a proven unleveraged Kraken Spot sale exceeding Snapper's recorded
inventory stays flat without inflating strategy BUY sizing or creating phantom
unrealized P&L, preserves proven leveraged Kraken Spot margin shorts, rejects
stale/unverified payload overrides, and holds conflicting or missing financing
evidence for reconciliation consistently across live, replay, recovery, and
PnlTimeline surfaces.
"""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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
from snapper.application.engine.trader import CheckpointRecoveryContext
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.application.portfolio.pnl_opening_checkpoint_verifier import PnlCheckpointFallback
from snapper.application.portfolio.pnl_opening_checkpoint_verifier import (
    PnlCheckpointResumeEligibility,
)
from snapper.application.portfolio.pnl_opening_checkpoint_verifier import (
    verify_checkpoint_for_resume,
)
from snapper.application.portfolio.pnl_timeline_service import PNL_ANCHOR_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_CARRIED_ANCHOR_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MARK_SOURCE
from snapper.application.portfolio.pnl_timeline_service import PnlAnchorEvidenceError
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import _effective_mark_events
from snapper.application.portfolio.pnl_timeline_service import _eligible_mark_minutes_and_state
from snapper.application.portfolio.pnl_timeline_service import _MarkFxWindow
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
from snapper.data.models import PortfolioPnlPoint
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.pnl_correction_state import IdAggregate
from snapper.data.pnl_correction_state import PnlCorrectionKey
from snapper.data.pnl_correction_state import PnlOpeningCheckpointCertificate
from snapper.data.pnl_correction_state import PnlOpeningCheckpointRecord
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _PnlTimelineExecutionPrefixSource
from snapper.data.repository_types import PnlTimelineCandleRow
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
        executed_at=_T0 if side == "buy" else _T0 + timedelta(minutes=1),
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
    """Cash spot SELL of unrecorded coins leaves position flat and sizing exact.

    Given: A flat live Kraken Spot engine without margin leverage,
    When: a proven cash spot sell fill is applied and strategy sizing runs,
    Then: position stays flat at 0.0 and desired buy units are not inflated.
    """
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
    """Proven margin spot SELL projects a real short and reduce-only close.

    Given: A live Kraken Spot engine trading with margin leverage two,
    When: a proven margin spot sell fill is applied and target zero is sized,
    Then: a -0.10 short is projected and closing emits a reduce-only buy.
    """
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
    """Cash spot BUY followed by oversized cash SELL snaps flat cleanly.

    Given: A live Kraken Spot cash position holding 0.04 ETH,
    When: a proven cash sell of 0.10 ETH arrives exceeding recorded inventory,
    Then: the position clamps cleanly to flat 0.0 without opening a phantom short.
    """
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
    """Ambiguous Kraken Spot SELL fails closed before mutating state or dedup caches.

    Given: Fresh TradingEngineService and TradeService instances at flat 0.0,
    When: a Kraken Spot sell fill with unknown financing is applied,
    Then: both raise AmbiguousSpotFinancingError without mutating position, cash, or dedup state.
    """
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
    """get_fill_financing separates spot/margin/unknown and cannot be bypassed.

    Given: A database with scoped cash, margin, foreign, conflicting, and zero-leverage
        Order and TradeCommand witnesses,
    When: repository get_fill_financing and coordinator _resolve_spot_fill_financing run,
    Then: unanimous scoped evidence classifies cleanly, conflicts stay unknown, and
        pre-populated spoofed event keys are overwritten from durable storage.
    """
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
            12: "conflict",
            25: "conflict",
            13: "conflict",
            14: "conflict",
            15: "margin",
            16: "conflict",
            17: "conflict",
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
        assert fresh_events[2]["spot_financing"] == "conflict"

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
                    exchange_order_id="exch-trade-conflict-e2e",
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
    """Conflicting Order vs TradeCommand leverage fails closed identically on every path.

    Given: A Kraken Spot ETH-EUR sell whose durable Order and TradeCommand disagree on
        cash versus margin leverage,
    When: live fill handling, restart replay, checkpoint delta, digest check, and
        PnlTimeline cold and post-activation reads execute,
    Then: every path fails closed and holds the shard or withholds the timeline.
    """
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value=_SYM_ETH_EUR),
    )
    repo = _make_repo(tmp_path, f"conflict-{order_leverage}-{command_leverage}.db")
    try:
        shard = await _seed_conflicting_spot_sell(repo, order_leverage, command_leverage)

        live_coord = _make_coordinator(repo)
        live_coord.order_resolution = live_coord._build_order_resolution()
        assert live_coord.order_resolution is not None
        engine = _make_engine(leverage=None)
        engine_key = live_coord._build_engine_key("ETH-EUR", "kraken", "live", _WALLET_ID)
        live_coord.engines[engine_key] = engine
        live_fill = _make_fill(
            "sell",
            0.10,
            2000.0,
            trade_id="trade-conflict-e2e",
            client_order_id="cid-conflict-e2e",
        ).model_copy(update={"executed_at": _T1})
        await live_coord._handle_execution_fill("orders.events.kraken.ETH-EUR.executed", live_fill)
        assert engine.position_qty == 0.0
        assert not engine.seen_exec_ids
        assert live_coord._unbooked_fills == {}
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
    """Cold USD activation with pre-activation cash ETH-EUR SELL needs no EUR-USD price FX.

    Given: A flat wallet with a pre-activation unleveraged ETH-EUR cash sell and no
        EUR-USD FX candles at the sell minute,
    When: a USD-valued PnlTimeline activates cold and later receives a fee-bearing cash sell,
    Then: cold activation completes cleanly with zero rate sources and only the later fee
        consumes EUR-USD FX.
    """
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
    """DB-backed PnlTimeline keeps proven cash spot SELL flat and preserves margin shorts.

    Given: An activated EUR PnlTimeline with an unleveraged ETH-EUR cash sell followed by
        a proven leveraged margin sell from flat,
    When: the series is built after each fill against falling ETH-EUR marks,
    Then: the cash sell records only its fee with zero unrealized P&L while the margin sell
        opens a real short with positive unrealized gain.
    """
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
    """Ambiguous financing quarantines both checkpoint gap overlay and venue-only gap recovery.

    Given: A gapped Kraken Spot shard carrying a fill_observed event whose Order and
        TradeCommand disagree on leverage with no matching Execution row,
    When: checkpoint gap overlay and venue-gap rebuild execute,
    Then: both refuse the fold, revoke recovery trust, and hold the shard for reconciliation.
    """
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
    """Missing symbol metadata, conflicting commands, or missing ids classify as unknown.

    Given: Prefix source metadata with a missing instrument, an ambiguous multi-symbol
        mapping, conflicting witness commands, and an id-less Kraken Spot row,
    When: the timeline spot-financing helper methods classify the rows,
    Then: every unproven or ambiguous input fails closed to unknown.
    """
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
            == "conflict"
        )
        async with repo.session() as session:
            await repo._attach_pnl_timeline_spot_financing(session, source, [row])
        assert row["spot_financing"] == "unknown"
    finally:
        await repo.engine.dispose()


async def _seed_command_only_spot_sell(
    repo: SQLAlchemyRepository,
    order_leverage: int | None,
    command_leverage: int | None,
) -> tuple[str, str]:
    """Seed a Kraken Spot fill carrying only command_public_id alongside Order and TradeCommand."""
    shard = _shard_key()
    order_pid = "019d0000-0000-7000-8000-00000000a001"
    cmd_pid = "019d0000-0000-7000-8000-00000000a002"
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
                    client_order_id="cid-cmd-only-e2e",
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
                    client_order_id="cid-cmd-only-e2e",
                    venue_client_id="vcid-cmd-only-e2e",
                    side="sell",
                    quantity=0.10,
                    order_type="limit",
                    status="filled",
                    created_at=_T1,
                    leverage=command_leverage,
                ),
                VenueEvent(
                    public_id="019d0000-0000-7000-8000-00000000a004",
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
                    client_order_id=None,
                    side="sell",
                    status="filled",
                    fill_price=2000.0,
                    fill_size=0.10,
                    cum_fill_size=0.10,
                    fee=0.0,
                    fee_asset="EUR",
                    exec_id="exec-cmd-only-e2e",
                    trade_id="trade-cmd-only-e2e",
                    venue_timestamp=_T1,
                    received_at=_T1,
                ),
            ]
        )
    return shard, cmd_pid


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        pytest.param((None, 2, "conflict", None, None), id="order-cash-cmd-margin"),
        pytest.param((2, None, "conflict", None, None), id="order-margin-cmd-cash"),
        pytest.param((2, 2, "margin", "margin", -0.10), id="both-margin"),
        pytest.param((None, None, "spot", "spot", 0.0), id="both-cash"),
    ],
)
async def test_command_only_fill_derives_client_order_id_and_catches_order_conflicts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: tuple[int | None, int | None, SpotFillFinancing, str | None, float | None],
) -> None:
    """Command-only fills derive client_order_id and cross-check matching Order rows.

    Given: A Kraken Spot sell VenueEvent with command_public_id set and client_order_id
        omitted alongside durable Order and TradeCommand rows,
    When: get_fill_financing, get_shard_fill_financing, and restart gap recovery run,
    Then: conflicting leverages fail closed and hold the shard while unanimous leverages
        project the exact spot or margin position.
    """
    order_leverage, command_leverage, expected_fill, expected_shard, expected_pos = case
    monkeypatch.setattr(
        trader_module,
        "resolve_symbol_public_id",
        AsyncMock(return_value=_SYM_ETH_EUR),
    )
    repo = _make_repo(tmp_path, f"cmd-only-{order_leverage}-{command_leverage}.db")
    try:
        shard, cmd_pid = await _seed_command_only_spot_sell(repo, order_leverage, command_leverage)
        events = await repo.get_venue_events_after(shard, 0)
        assert await repo.get_fill_financing(events) == {events[0]["id"]: expected_fill}
        assert await repo.get_shard_fill_financing(shard, _WALLET_ID) == expected_shard
        coord = _make_coordinator(repo)
        rebuilt = await coord._rebuild_shard_if_gapped(shard, _T2)
        if expected_pos is None:
            assert rebuilt is False
            assert coord._refuse_failed_recovery_shard(shard) is True
        else:
            assert rebuilt is True
            assert coord.trade_service.get_position(shard).position_qty == pytest.approx(
                expected_pos
            )
            assert cmd_pid
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_command_only_mixed_batch_and_ambiguous_identities(tmp_path: Path) -> None:
    """Mixed batches isolate per-event command derivation and fail closed on ambiguity.

    Given: A single batch mixing a command-only conflict, a command-only margin match,
        an explicit-CID cash match, a missing command, a blank-CID command, and a sibling
        command sharing one derived CID,
    When: get_fill_financing classifies the entire batch together,
    Then: each event resolves strictly from its own scoped witnesses without leakage.
    """
    repo = _make_repo(tmp_path, "cmd-only-batch.db")
    try:
        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        cmd_conflict = "019d0000-0000-7000-8000-00000000b001"
        cmd_margin = "019d0000-0000-7000-8000-00000000b002"
        cmd_blank = "019d0000-0000-7000-8000-00000000b003"
        cmd_sib_a = "019d0000-0000-7000-8000-00000000b004"
        cmd_sib_b = "019d0000-0000-7000-8000-00000000b005"
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000b101",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-batch-conflict",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.1,
                        status="filled",
                        leverage=None,
                    ),
                    TradeCommand(
                        public_id=cmd_conflict,
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="create",
                        client_order_id="cid-batch-conflict",
                        venue_client_id="vc-1",
                        side="sell",
                        quantity=0.1,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000b102",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-batch-margin",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.1,
                        status="filled",
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id=cmd_margin,
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="create",
                        client_order_id="cid-batch-margin",
                        venue_client_id="vc-2",
                        side="sell",
                        quantity=0.1,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000b103",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=7,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-batch-spot",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=0.1,
                        status="filled",
                        leverage=None,
                    ),
                    TradeCommand(
                        public_id=cmd_blank,
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=8,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="create",
                        client_order_id="",
                        venue_client_id="vc-3",
                        side="sell",
                        quantity=0.1,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id=cmd_sib_a,
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=9,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="create",
                        client_order_id="cid-batch-sibling",
                        venue_client_id="vc-4",
                        side="sell",
                        quantity=0.1,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                    TradeCommand(
                        public_id=cmd_sib_b,
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=10,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="submit",
                        client_order_id="cid-batch-sibling",
                        venue_client_id="vc-5",
                        side="sell",
                        quantity=0.1,
                        order_type="limit",
                        status="filled",
                        created_at=_T0,
                        leverage=2,
                    ),
                ]
            )
        batch = [
            _make_venue_event(1, client_order_id=None, command_public_id=cmd_conflict),
            _make_venue_event(2, client_order_id=None, command_public_id=cmd_margin),
            _make_venue_event(3, client_order_id="cid-batch-spot", command_public_id=None),
            _make_venue_event(4, client_order_id=None, command_public_id="missing-cmd"),
            _make_venue_event(5, client_order_id=None, command_public_id=cmd_blank),
            _make_venue_event(6, client_order_id=None, command_public_id=cmd_sib_a),
        ]
        assert await repo.get_fill_financing(batch) == {
            1: "conflict",
            2: "margin",
            3: "spot",
            4: "unknown",
            5: "conflict",
            6: "conflict",
        }
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_mixed_cash_and_margin_live_checkpoint_and_pnl_timeline_fail_closed(
    tmp_path: Path,
) -> None:
    """Mixed cash and margin fills fail closed on live, checkpoint restore, and PnlTimeline.

    Given: An open Kraken Spot margin long of +1.0 ETH followed by an unleveraged cash
        sell of 1.0 ETH on the same shard,
    When: live engine, TradeService, checkpoint delta restore, and PnlTimeline process them,
    Then: every surface refuses to blend cash and margin inventories without partial mutation.
    """
    engine = _make_engine(leverage=2)
    assert engine.apply_fill(
        _make_fill("buy", 1.0, 100.0, trade_id="mb-1"), spot_financing="margin"
    )
    assert engine.pool_spot_financing == "margin"
    with pytest.raises(AmbiguousSpotFinancingError):
        engine.apply_fill(_make_fill("sell", 1.0, 110.0, trade_id="cs-1"), spot_financing="spot")
    assert engine.position_qty == pytest.approx(1.0)
    assert "cs-1" not in engine.seen_exec_ids

    service = TradeService()
    margin_buy_ev = _make_venue_event(1)
    margin_buy_ev["side"] = "buy"
    margin_buy_ev["fill_size"] = 1.0
    margin_buy_ev["fill_price"] = 100.0
    margin_buy_ev["spot_financing"] = "margin"
    service.apply_venue_event(margin_buy_ev)
    cash_sell_ev = _make_venue_event(2)
    cash_sell_ev["side"] = "sell"
    cash_sell_ev["fill_size"] = 1.0
    cash_sell_ev["fill_price"] = 110.0
    cash_sell_ev["spot_financing"] = "spot"
    with pytest.raises(AmbiguousSpotFinancingError):
        service.apply_venue_event(cash_sell_ev)
    assert service.get_position(margin_buy_ev["shard_key"]).position_qty == pytest.approx(1.0)

    repo = _make_repo(tmp_path, "mixed-pool-e2e.db")
    try:
        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000c001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-mix-mb",
                        created_at=_T0,
                        side="buy",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=2,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000c002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-mix-mb",
                        side="buy",
                        status="filled",
                        fill_price=100.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-mix-mb",
                        trade_id="trade-mix-mb",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000c003",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-mix-cs",
                        created_at=_T1,
                        side="sell",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=None,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000c004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        order_public_id="019d0000-0000-7000-8000-00000000c001",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=1,
                        exec_id="exec-mix-mb",
                        trade_id="trade-mix-mb",
                        side="buy",
                        status="filled",
                        price=100.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T0,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000c005",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=7,
                        order_public_id="019d0000-0000-7000-8000-00000000c003",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=2,
                        exec_id="exec-mix-cs",
                        trade_id="trade-mix-cs",
                        side="sell",
                        status="filled",
                        price=110.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T1,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000c006",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=8,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-mix-cs",
                        side="sell",
                        status="filled",
                        fill_price=110.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-mix-cs",
                        trade_id="trade-mix-cs",
                        venue_timestamp=_T1,
                        received_at=_T1,
                    ),
                    TradeProjectionCheckpoint(
                        public_id="019d0000-0000-7000-8000-00000000c007",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=9,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        position_qty=1.0,
                        entry_price=100.0,
                        position_opened_at=_T0,
                        realized_pnl=0.0,
                        cash=9_900.0,
                        peak_equity=10_000.0,
                        turnover=100.0,
                        last_venue_event_id=1,
                        projection_calc_version=PROJECTION_CALC_VERSION,
                        checkpoint_at=_T0,
                    ),
                ]
            )
        checkpoints = await repo.get_all_checkpoints(_T2)
        coord = _make_coordinator(repo)
        ctx = CheckpointRecoveryContext(
            shard_key=shard,
            exchange=ExchangeEnum.KRAKEN,
            instrument="ETH-EUR",
            mode="live",
            strategy_tag=None,
            wallet_public_id=_WALLET_ID,
        )
        assert (
            await coord._restore_checkpoint_trade_service(ctx, checkpoints[0], [cash_sell_ev])
            is False
        )
        assert coord._refuse_failed_recovery_shard(shard) is True

        with pytest.raises(PnlAnchorEvidenceError):
            await build_wallet_pnl_series(
                repo, _WALLET_ID, "live", _T2, _T2, "1m", _T2, valuation_ccy="EUR"
            )
    finally:
        await repo.engine.dispose()


def test_zero_price_clamped_cash_spot_sell_does_not_suppress_subsequent_mark_fx() -> None:
    """A zero-price clamped cash sell leaves mark FX eligible for a later valid open.

    Given: A flat Kraken Spot shard receiving a cash sell with price 0.0 followed by a
        valid cash buy at 2000.0,
    When: _effective_mark_events and _eligible_mark_minutes_and_state evaluate marks,
    Then: the clamped zero-effective sell does not latch mark_eligible false and the
        subsequent open minute requests mark FX normally.
    """
    rows: list[PnlTimelineOpeningExecutionRow] = [
        {
            "public_id": "e1",
            "instrument_public_id": _INST_ETH_EUR,
            "exchange": ExchangeEnum.KRAKEN,
            "scope_sequence": 1,
            "order_public_id": "o1",
            "client_order_id": "c1",
            "shard_key": _shard_key(),
            "side": "sell",
            "status": "filled",
            "size": 1.0,
            "price": 0.0,
            "fee": 0.0,
            "fee_asset": "EUR",
            "executed_at": _T0,
            "timestamp": _T0,
            "exec_id": "ex1",
            "trade_id": "tr1",
            "spot_financing": "spot",
        },
        {
            "public_id": "e2",
            "instrument_public_id": _INST_ETH_EUR,
            "exchange": ExchangeEnum.KRAKEN,
            "scope_sequence": 2,
            "order_public_id": "o2",
            "client_order_id": "c2",
            "shard_key": _shard_key(),
            "side": "buy",
            "status": "filled",
            "size": 1.0,
            "price": 2000.0,
            "fee": 0.0,
            "fee_asset": "EUR",
            "executed_at": _T1,
            "timestamp": _T1,
            "exec_id": "ex2",
            "trade_id": "tr2",
            "spot_financing": "spot",
        },
    ]
    candles: list[PnlTimelineCandleRow] = [
        {"instrument_public_id": _INST_ETH_EUR, "open_at": _T0, "close": 2000.0},
        {"instrument_public_id": _INST_ETH_EUR, "open_at": _T1, "close": 2100.0},
    ]
    events_by_inst, shadows = _effective_mark_events(
        rows,
        {_INST_ETH_EUR: "ETH"},
        {_INST_ETH_EUR: "EUR"},
    )
    window = _MarkFxWindow(grid_start=_T0, to_time=_T2, regression_shadows=shadows)
    minutes, state = _eligible_mark_minutes_and_state(
        _INST_ETH_EUR,
        candles,
        events_by_inst[_INST_ETH_EUR],
        {},
        window,
    )
    assert state.mark_eligible is True
    assert minutes == {_T1, _T2}


async def _seed_legacy_anchor(
    repo: SQLAlchemyRepository,
    *,
    calc_version: str,
    shard: str,
    position_qty: float,
    watermarks: dict[str, int] | None = None,
) -> str:
    """Persist one canonical legacy 5A.13 or 5A.14-carry anchor row for upgrade tests."""
    anchor_pid = portfolio_pnl_anchor_public_id(_WALLET_ID, "live", "EUR")
    t0_mark = 100.0
    opening_unrealized = position_qty * (t0_mark - 100.0)
    pool_entry: dict[str, object] = {
        "instrument_public_id": _INST_ETH_EUR,
        "shard_key": shard,
        "exchange": ExchangeEnum.KRAKEN,
        "position_qty": position_qty,
        "historical_entry_price": 100.0,
        "t0_mark": t0_mark,
        "opening_unrealized_value": opening_unrealized,
    }
    if calc_version == PNL_CARRIED_ANCHOR_CALC_VERSION:
        pool_entry["t0_mark_source_minute"] = _T0.strftime("%Y-%m-%dT%H:%M:%SZ")
    opening_json = json.dumps(
        {
            "annulments": [],
            "native_basket": {_INST_ETH_EUR: position_qty},
            "pools": [pool_entry],
            "schema_version": 3,
        },
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    contrib_json = json.dumps(
        {
            "pools": [
                {
                    "exchange": ExchangeEnum.KRAKEN,
                    "instrument_public_id": _INST_ETH_EUR,
                    "shard_key": shard,
                    "weights": [
                        {
                            "origin": "unattributed",
                            "quantity": abs(position_qty),
                            "strategy_name": None,
                        }
                    ],
                }
            ],
            "schema_version": 3,
        },
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    watermarks_json = json.dumps(
        {ExchangeEnum.KRAKEN: 1} if watermarks is None else watermarks,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    async with repo.session() as session, session.begin():
        session.add(
            PortfolioPnlPoint(
                public_id=anchor_pid,
                timestamp=_T1,
                session_id="019d0000-0000-7000-8000-000000005100",
                sequence_id=20,
                wallet_public_id=_WALLET_ID,
                mode="live",
                valuation_ccy="EUR",
                point_time=_T1,
                point_kind="anchor",
                epoch_public_id=anchor_pid,
                calc_version=calc_version,
                valuation_status="complete",
                realized_pnl=0.0,
                fee_pnl=0.0,
                accrual_pnl=0.0,
                unrealized_pnl=opening_unrealized,
                mark_source=PNL_TIMELINE_MARK_SOURCE,
                mark_time=_T1,
                opening_basket_json=opening_json,
                contributions_json=contrib_json,
                watermarks_json=watermarks_json,
            )
        )
    return anchor_pid


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "calc_version",
    [
        pytest.param(PNL_ANCHOR_CALC_VERSION, id="legacy-5A.13"),
        pytest.param(PNL_CARRIED_ANCHOR_CALC_VERSION, id="legacy-5A.14-carry"),
    ],
)
async def test_saved_legacy_synthetic_short_anchor_fails_closed_preserving_audit_history(
    tmp_path: Path,
    calc_version: str,
) -> None:
    """Pre-upgrade anchors freezing a cash synthetic short fail closed without deleting audit rows.

    Given: A persisted legacy 5A.13 or 5A.14-carry anchor containing a -1.0 synthetic short
        derived from a pre-activation unleveraged cash spot sell,
    When: exact and carried PnlTimeline series reads execute under 5A.19,
    Then: both fail closed with PnlAnchorEvidenceError naming anchor_spot_financing_drift and
        leave the persisted anchor row untouched in storage.
    """
    repo = _make_repo(tmp_path, f"legacy-anchor-{calc_version}.db")
    try:
        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000d001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-legacy-cash",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=None,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000d002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        order_public_id="019d0000-0000-7000-8000-00000000d001",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=1,
                        exec_id="exec-legacy-cash",
                        trade_id="trade-legacy-cash",
                        side="sell",
                        status="filled",
                        price=100.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T0,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000d003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-legacy-cash",
                        side="sell",
                        status="filled",
                        fill_price=100.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-legacy-cash",
                        trade_id="trade-legacy-cash",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                    Candle(
                        public_id="019d0000-0000-7000-8000-00000000d004",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=6,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=_T1,
                        open=110.0,
                        high=110.0,
                        low=110.0,
                        close=110.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                ]
            )
        anchor_pid = await _seed_legacy_anchor(
            repo,
            calc_version=calc_version,
            shard=shard,
            position_qty=-1.0,
        )
        for policy in (
            PnlSeriesReadPolicy(carry_valuation=False),
            PnlSeriesReadPolicy(carry_valuation=True),
        ):
            with pytest.raises(PnlAnchorEvidenceError, match="anchor_spot_financing_drift"):
                await build_wallet_pnl_series(
                    repo,
                    _WALLET_ID,
                    "live",
                    _T1,
                    _T2,
                    "1m",
                    _T2,
                    valuation_ccy="EUR",
                    policy=policy,
                )
        preserved = await repo.get_portfolio_pnl_anchor(_WALLET_ID, "live", "EUR", None)
        assert preserved is not None
        assert preserved["public_id"] == anchor_pid
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_saved_legacy_valid_margin_anchor_hydrates_and_5a18_checkpoint_falls_back(
    tmp_path: Path,
) -> None:
    """Valid legacy margin anchors hydrate financing while legacy 5A.18 checkpoints fall back.

    Given: A persisted legacy 5A.13 anchor matching a pre-activation margin long plus a
        legacy 5A.18 opening checkpoint record,
    When: the series reads cleanly, then receives a post-activation cash sell, and
        verify_checkpoint_for_resume inspects the 5A.18 checkpoint under 5A.19,
    Then: the valid margin anchor succeeds before conflict, catches the post-activation
        mixed cash sell, and the 5A.18 checkpoint falls back with checkpoint_version_mismatch.
    """
    repo = _make_repo(tmp_path, "legacy-anchor-margin.db")
    try:
        shard = _shard_key()
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000e001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-legacy-margin",
                        created_at=_T0,
                        side="buy",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=2,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000e002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        order_public_id="019d0000-0000-7000-8000-00000000e001",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=1,
                        exec_id="exec-legacy-margin",
                        trade_id="trade-legacy-margin",
                        side="buy",
                        status="filled",
                        price=100.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T0,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000e003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-legacy-margin",
                        side="buy",
                        status="filled",
                        fill_price=100.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-legacy-margin",
                        trade_id="trade-legacy-margin",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                    Candle(
                        public_id="019d0000-0000-7000-8000-00000000e004",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=6,
                        instrument_public_id=_INST_ETH_EUR,
                        timeframe="1m",
                        open_at=_T1,
                        open=110.0,
                        high=110.0,
                        low=110.0,
                        close=110.0,
                        volume=10.0,
                        source="native",
                        complete=True,
                    ),
                ]
            )
        anchor_pid = await _seed_legacy_anchor(
            repo,
            calc_version=PNL_ANCHOR_CALC_VERSION,
            shard=shard,
            position_qty=1.0,
        )
        clean = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T1, _T2, "1m", _T2, valuation_ccy="EUR"
        )
        assert clean.points[-1].valuation_status == "complete"
        assert clean.points[-1].unrealized_pnl == pytest.approx(10.0)

        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000e011",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=7,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-post-cash",
                        created_at=_T2,
                        side="sell",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=None,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000e012",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=8,
                        order_public_id="019d0000-0000-7000-8000-00000000e011",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=2,
                        exec_id="exec-post-cash",
                        trade_id="trade-post-cash",
                        side="sell",
                        status="filled",
                        price=110.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T2,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000e013",
                        timestamp=_T2,
                        session_id="s1",
                        sequence_id=9,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-post-cash",
                        side="sell",
                        status="filled",
                        fill_price=110.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-post-cash",
                        trade_id="trade-post-cash",
                        venue_timestamp=_T2,
                        received_at=_T2,
                    ),
                ]
            )
        mixed = await build_wallet_pnl_series(
            repo, _WALLET_ID, "live", _T1, _T2, "1m", _T2, valuation_ccy="EUR"
        )
        assert mixed.points[-1].valuation_status == "incomplete"
        assert any(r.reason == "fill_evidence_gap" for r in mixed.points[-1].incompleteness_reasons)

        key = PnlCorrectionKey(
            wallet_public_id=_WALLET_ID,
            mode="live",
            valuation_ccy="EUR",
            epoch_public_id=anchor_pid,
            calc_version="5C.6",
        )
        legacy_record = PnlOpeningCheckpointRecord(
            certificate=PnlOpeningCheckpointCertificate(
                key=key,
                timeline_calc_version="5A.18",
                fx_policy_version="pnl-fiat-pointwise-v1",
                schema_version=1,
                anchor_public_id=anchor_pid,
                anchor_digest="a" * 64,
                source_generation=1,
                checkpoint_minute=_T1,
                as_of=_T1,
                cutoff_execution_watermarks={"kraken": 1},
                execution_chain_digests={"kraken": "b" * 64},
                cutoff_execution_counts={"kraken": 1},
                applied_watermarks_by_exchange={"kraken": 1},
                deferred_execution_sequences={},
                prefix_has_idless_executions=False,
                execution_manifest_digest="d" * 64,
                prefix_annulment_digest="c" * 64,
                accrual_prefix_fingerprint=IdAggregate(0, 0, 0, None),
                prefix_lineage_digest="f" * 64,
                prefix_fill_witness_digest="e" * 64,
                prefix_venue_event_watermarks={shard: 1},
                source_expected_venues=frozenset({"kraken"}),
                source_venue_event_watermarks={shard: 1},
                source_fill_witness_digest="e" * 64,
                symbol_ref_digest="0" * 64,
                consumed_fx_pairs=(),
                consumed_fx_open_ats=(),
                event_fx_exchanges_digest="1" * 64,
                event_fx_candles_fingerprint=IdAggregate(0, 0, 0, None),
            ),
            state_json="{}",
            updated_at=_T1,
        )
        scope = PortfolioPnlSampleScope(
            wallet_public_id=_WALLET_ID,
            mode="live",
            valuation_ccy="EUR",
            epoch_public_id=anchor_pid,
            anchor_point_time=_T1,
        )
        eligibility = PnlCheckpointResumeEligibility(
            mode="active",
            calc_version="5C.6",
            timeline_calc_version=PNL_TIMELINE_CALC_VERSION,
            fx_policy_version="pnl-fiat-pointwise-v1",
            expected_anchor_public_id=anchor_pid,
            expected_anchor_digest="a" * 64,
            expected_execution_manifest_digest="d" * 64,
            from_time=_T2,
            frontier_tip=_T3,
            replay_generation_tip=_T3,
            pointwise_exact_fx=True,
            metadata_only=False,
            has_fill_gap=False,
        )
        res = await verify_checkpoint_for_resume(repo, legacy_record, scope, _T3, eligibility)
        assert isinstance(res, PnlCheckpointFallback)
        assert res.reason == "checkpoint_version_mismatch"
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_saved_legacy_anchor_ambiguous_or_unbacked_short_fails_closed(
    tmp_path: Path,
) -> None:
    """Legacy anchors with ambiguous financing or unbacked Kraken Spot shorts fail closed.

    Given: Two persisted legacy anchors, one covering a Kraken Spot sell with missing
        financing witnesses and another holding a negative Kraken Spot pool with no
        executions inside its watermark,
    When: build_wallet_pnl_series validates each persisted anchor before suffix replay,
    Then: both reads raise PnlAnchorEvidenceError naming anchor_spot_financing_drift.
    """
    shard = _shard_key()
    repo_ambiguous = _make_repo(tmp_path, "legacy-anchor-ambiguous.db")
    try:
        await _seed_eth_eur_instrument(repo_ambiguous)
        async with repo_ambiguous.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000f001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-legacy-ambig",
                        created_at=_T0,
                        side="sell",
                        order_type="limit",
                        size=1.0,
                        status="filled",
                        leverage=None,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-00000000f009",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="submit",
                        client_order_id="cid-legacy-ambig",
                        venue_client_id="vc-f009",
                        side="sell",
                        quantity=1.0,
                        order_type="limit",
                        leverage=2,
                        status="filled",
                        created_at=_T0,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000f002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        order_public_id="019d0000-0000-7000-8000-00000000f001",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=1,
                        exec_id="exec-legacy-ambig",
                        trade_id="trade-legacy-ambig",
                        side="sell",
                        status="filled",
                        price=100.0,
                        size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T0,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000f003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-legacy-ambig",
                        side="sell",
                        status="filled",
                        fill_price=100.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-legacy-ambig",
                        trade_id="trade-legacy-ambig",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                ]
            )
        await _seed_legacy_anchor(
            repo_ambiguous,
            calc_version=PNL_ANCHOR_CALC_VERSION,
            shard=shard,
            position_qty=-1.0,
        )
        with pytest.raises(PnlAnchorEvidenceError, match="anchor_spot_financing_drift"):
            await build_wallet_pnl_series(
                repo_ambiguous, _WALLET_ID, "live", _T1, _T2, "1m", _T2, valuation_ccy="EUR"
            )
    finally:
        await repo_ambiguous.engine.dispose()

    repo_unbacked = _make_repo(tmp_path, "legacy-anchor-unbacked.db")
    try:
        await _seed_eth_eur_instrument(repo_unbacked)
        await _seed_legacy_anchor(
            repo_unbacked,
            calc_version=PNL_ANCHOR_CALC_VERSION,
            shard=shard,
            position_qty=-1.0,
            watermarks={},
        )
        with pytest.raises(PnlAnchorEvidenceError, match="anchor_spot_financing_drift"):
            await build_wallet_pnl_series(
                repo_unbacked, _WALLET_ID, "live", _T1, _T2, "1m", _T2, valuation_ccy="EUR"
            )
    finally:
        await repo_unbacked.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("order_leverage", "command_leverage", "sell_size"),
    [
        pytest.param(None, 2, 0.10, id="equal-close-order-cash-cmd-margin"),
        pytest.param(2, None, 0.10, id="equal-close-order-margin-cmd-cash"),
        pytest.param(None, 2, 0.05, id="partial-close-order-cash-cmd-margin"),
        pytest.param(2, None, 0.05, id="partial-close-order-margin-cmd-cash"),
    ],
)
async def test_covered_contradictory_sale_on_cash_long_holds_without_mutation(
    tmp_path: Path,
    order_leverage: int | None,
    command_leverage: int | None,
    sell_size: float,
) -> None:
    """Contradictory equal or partial closes on a cash long hold before mutating any state.

    Given: A confirmed Kraken Spot cash long of 0.10 ETH at 1,900 EUR followed by a
        covered sale whose Order and TradeCommand leverages contradict each other,
    When: live engine, TradeService, checkpoint reload, and PnlTimeline process the sale,
    Then: get_fill_financing classifies the sale as conflict, every projection surface
        holds before mutating position, cash, fees, realized P&L, or seen_exec_ids,
        and PnlTimeline withholds with fill_evidence_gap.
    """
    shard = _shard_key()
    repo = _make_repo(
        tmp_path, f"covered-conflict-{order_leverage}-{command_leverage}-{sell_size}.db"
    )
    try:
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000g001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-cov-buy",
                        created_at=_T0,
                        side="buy",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=None,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000g002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-cov-buy",
                        side="buy",
                        status="filled",
                        fill_price=1900.0,
                        fill_size=0.10,
                        cum_fill_size=0.10,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-cov-buy",
                        trade_id="trade-cov-buy",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000g003",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-cov-sell",
                        created_at=_T1,
                        side="sell",
                        order_type="limit",
                        size=sell_size,
                        status="filled",
                        leverage=order_leverage,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-00000000g004",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=6,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="submit",
                        client_order_id="cid-cov-sell",
                        venue_client_id="vc-cov-sell",
                        side="sell",
                        quantity=sell_size,
                        order_type="limit",
                        leverage=command_leverage,
                        status="filled",
                        created_at=_T1,
                    ),
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000g005",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=7,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-cov-sell",
                        side="sell",
                        status="filled",
                        fill_price=2000.0,
                        fill_size=sell_size,
                        cum_fill_size=sell_size,
                        fee=2.0,
                        fee_asset="EUR",
                        exec_id="exec-cov-sell",
                        trade_id="trade-cov-sell",
                        venue_timestamp=_T1,
                        received_at=_T1,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000g006",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=8,
                        order_public_id="019d0000-0000-7000-8000-00000000g001",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=1,
                        exec_id="exec-cov-buy",
                        trade_id="trade-cov-buy",
                        side="buy",
                        status="filled",
                        price=1900.0,
                        size=0.10,
                        fee=0.0,
                        fee_asset="EUR",
                        executed_at=_T0,
                    ),
                    Execution(
                        public_id="019d0000-0000-7000-8000-00000000g007",
                        timestamp=_T1,
                        session_id="s1",
                        sequence_id=9,
                        order_public_id="019d0000-0000-7000-8000-00000000g003",
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        mode="live",
                        scope_sequence=2,
                        exec_id="exec-cov-sell",
                        trade_id="trade-cov-sell",
                        side="sell",
                        status="filled",
                        price=2000.0,
                        size=sell_size,
                        fee=2.0,
                        fee_asset="EUR",
                        executed_at=_T1,
                    ),
                    TradeProjectionCheckpoint(
                        public_id="019d0000-0000-7000-8000-00000000g008",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=10,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        position_qty=0.10,
                        entry_price=1900.0,
                        position_opened_at=_T0,
                        realized_pnl=0.0,
                        cash=9_810.0,
                        peak_equity=10_000.0,
                        turnover=190.0,
                        last_venue_event_id=1,
                        projection_calc_version=PROJECTION_CALC_VERSION,
                        checkpoint_at=_T0,
                    ),
                ]
            )
        events = await repo.get_venue_events_after(shard, 0)
        financing = await repo.get_fill_financing(events)
        assert financing == {events[0]["id"]: "spot", events[1]["id"]: "conflict"}
        assert (
            await repo.get_shard_pool_spot_financing(
                shard, _WALLET_ID, since=_T0, until_venue_event_id=events[0]["id"]
            )
            == "spot"
        )
        assert await repo.get_shard_pool_spot_financing(shard, _WALLET_ID) == "conflict"

        engine = _make_engine(leverage=None)
        assert engine.apply_fill(
            _make_fill("buy", 0.10, 1900.0, trade_id="b1"), spot_financing="spot"
        )
        cash_before = engine.portfolio.cash
        with pytest.raises(AmbiguousSpotFinancingError):
            engine.apply_fill(
                _make_fill("sell", sell_size, 2000.0, trade_id="s-conf").model_copy(
                    update={"fee": 2.0}
                ),
                spot_financing="conflict",
            )
        assert engine.position_qty == pytest.approx(0.10)
        assert engine.portfolio.positions["ETH-EUR"].realized_pnl == pytest.approx(0.0)
        assert engine.portfolio.cash == pytest.approx(cash_before)
        assert "s-conf" not in engine.seen_exec_ids

        service = TradeService()
        events[0]["spot_financing"] = "spot"
        events[1]["spot_financing"] = "conflict"
        service.apply_venue_event(events[0])
        cash_before_ts = service._shards[shard].cash
        with pytest.raises(AmbiguousSpotFinancingError):
            service.apply_venue_event(events[1])
        shard_after = service._shards[shard]
        assert shard_after.position.position_qty == pytest.approx(0.10)
        assert shard_after.position.realized_pnl == pytest.approx(0.0)
        assert shard_after.cash == pytest.approx(cash_before_ts)
        assert "exec-cov-sell" not in shard_after.seen_exec_ids
        with pytest.raises(AmbiguousSpotFinancingError):
            service.project_fill_state_from_events(events)

        checkpoints = await repo.get_all_checkpoints(_T2)
        coord = _make_coordinator(repo)
        ctx = CheckpointRecoveryContext(
            shard_key=shard,
            exchange=ExchangeEnum.KRAKEN,
            instrument="ETH-EUR",
            mode="live",
            strategy_tag=None,
            wallet_public_id=_WALLET_ID,
        )
        assert (
            await coord._restore_checkpoint_trade_service(ctx, checkpoints[0], [events[1]]) is False
        )
        assert coord._refuse_failed_recovery_shard(shard) is True

        with pytest.raises(PnlAnchorEvidenceError):
            await build_wallet_pnl_series(
                repo, _WALLET_ID, "live", _T0, _T1, "1m", _T2, valuation_ccy="EUR"
            )
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_conflicting_entry_unknown_to_margin_and_homogeneous_legacy_behavior(
    tmp_path: Path,
) -> None:
    """Conflicting entries and mixed-provenance pairs hold while homogeneous legacy closes cleanly.

    Given: Conflicting opening buys from flat, an absent-metadata opening buy followed
        by a confirmed margin or spot sell, a checkpoint backed by conflicting or
        absent-metadata fills, and a homogeneous absent-metadata 0.3 - 0.1 - 0.2 round trip,
    When: live engine, TradeService, checkpoint reload, and repository financing helpers run,
    Then: conflicting entries and unknown-to-margin/spot transitions hold before mutating
        position, cash, fees, or seen_exec_ids while homogeneous legacy dust closes flat.
    """
    engine = _make_engine(leverage=None)
    initial_cash = engine.portfolio.cash
    with pytest.raises(AmbiguousSpotFinancingError):
        engine.apply_fill(
            _make_fill("buy", 0.10, 1900.0, trade_id="bad-open").model_copy(update={"fee": 2.0}),
            spot_financing="conflict",
        )
    assert engine.position_qty == pytest.approx(0.0)
    assert engine.portfolio.cash == pytest.approx(initial_cash)
    assert "bad-open" not in engine.seen_exec_ids

    assert engine.apply_fill(
        _make_fill("buy", 0.30, 1900.0, trade_id="leg-1"), spot_financing="unknown"
    )
    assert engine.pool_spot_financing == "unknown"
    cash_after_open = engine.portfolio.cash
    for incoming in ("margin", "spot", "conflict"):
        with pytest.raises(AmbiguousSpotFinancingError):
            engine.apply_fill(
                _make_fill("sell", 0.10, 2000.0, trade_id=f"mix-{incoming}").model_copy(
                    update={"fee": 1.5}
                ),
                spot_financing=incoming,
            )
        assert engine.position_qty == pytest.approx(0.30)
        assert engine.portfolio.cash == pytest.approx(cash_after_open)
        assert f"mix-{incoming}" not in engine.seen_exec_ids

    assert engine.apply_fill(
        _make_fill("sell", 0.10, 1900.0, trade_id="leg-2"), spot_financing="unknown"
    )
    assert engine.apply_fill(
        _make_fill("sell", 0.20, 1900.0, trade_id="leg-3"), spot_financing="unknown"
    )
    assert engine.position_qty == pytest.approx(0.0)
    assert engine.pool_spot_financing is None

    shard = _shard_key()
    repo = _make_repo(tmp_path, "conflict-and-unknown-checkpoint.db")
    try:
        await _seed_eth_eur_instrument(repo)
        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    VenueEvent(
                        public_id="019d0000-0000-7000-8000-00000000h001",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=3,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        client_order_id="cid-legacy-absent",
                        side="buy",
                        status="filled",
                        fill_price=1900.0,
                        fill_size=0.10,
                        cum_fill_size=0.10,
                        fee=0.0,
                        fee_asset="EUR",
                        exec_id="exec-legacy-absent",
                        trade_id="trade-legacy-absent",
                        venue_timestamp=_T0,
                        received_at=_T0,
                    ),
                    TradeProjectionCheckpoint(
                        public_id="019d0000-0000-7000-8000-00000000h002",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=4,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        position_qty=0.10,
                        entry_price=1900.0,
                        position_opened_at=_T0,
                        realized_pnl=0.0,
                        cash=9_810.0,
                        peak_equity=10_000.0,
                        turnover=190.0,
                        last_venue_event_id=1,
                        projection_calc_version=PROJECTION_CALC_VERSION,
                        checkpoint_at=_T0,
                    ),
                ]
            )
        assert await repo.get_shard_pool_spot_financing(shard, _WALLET_ID, since=_T0) == "unknown"
        assert (
            await repo.get_shard_pool_spot_financing(shard, _WALLET_ID, until_venue_event_id=0)
            is None
        )
        assert (
            await repo.get_shard_pool_spot_financing(shard, "019d0000-0000-7000-8000-000000009999")
            == "conflict"
        )
        assert (
            await repo.get_shard_fill_financing(shard, "019d0000-0000-7000-8000-000000009999")
            is None
        )

        checkpoints = await repo.get_all_checkpoints(_T2)
        coord = _make_coordinator(repo)
        ctx = CheckpointRecoveryContext(
            shard_key=shard,
            exchange=ExchangeEnum.KRAKEN,
            instrument="ETH-EUR",
            mode="live",
            strategy_tag=None,
            wallet_public_id=_WALLET_ID,
        )
        margin_delta = _make_venue_event(
            2, client_order_id="cid-margin-close", spot_financing="margin"
        )
        margin_delta["side"] = "sell"
        margin_delta["fill_size"] = 0.10
        assert (
            await coord._restore_checkpoint_trade_service(ctx, checkpoints[0], [margin_delta])
            is False
        )
        assert coord._refuse_failed_recovery_shard(shard) is True

        async with repo.session() as session, session.begin():
            session.add_all(
                [
                    Order(
                        public_id="019d0000-0000-7000-8000-00000000h003",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=5,
                        instrument_public_id=_INST_ETH_EUR,
                        mode="live",
                        wallet_public_id=_WALLET_ID,
                        client_order_id="cid-legacy-absent",
                        created_at=_T0,
                        side="buy",
                        order_type="limit",
                        size=0.10,
                        status="filled",
                        leverage=None,
                    ),
                    TradeCommand(
                        public_id="019d0000-0000-7000-8000-00000000h004",
                        timestamp=_T0,
                        session_id="s1",
                        sequence_id=6,
                        shard_key=shard,
                        wallet_public_id=_WALLET_ID,
                        exchange=ExchangeEnum.KRAKEN,
                        instrument="ETH-EUR",
                        mode="live",
                        strategy_id="s",
                        command_type="submit",
                        client_order_id="cid-legacy-absent",
                        venue_client_id="vc-h004",
                        side="buy",
                        quantity=0.10,
                        order_type="limit",
                        leverage=2,
                        status="filled",
                        created_at=_T0,
                    ),
                ]
            )
        coord_conflict = _make_coordinator(repo)
        assert (
            await coord_conflict._restore_checkpoint_trade_service(ctx, checkpoints[0], []) is False
        )
        assert coord_conflict._refuse_failed_recovery_shard(shard) is True
    finally:
        await repo.engine.dispose()


@pytest.mark.parametrize(
    ("fee", "fee_asset", "expected_cash"),
    [
        (2.0, "EUR", 10_126.0),
        (0.001, "ETH", 10_128.0),
    ],
)
def test_cash_sell_above_inventory_books_quote_and_base_fees_in_engine(
    fee: float,
    fee_asset: str,
    expected_cash: float,
) -> None:
    """Engine cash spot oversell clamps portfolio flat while booking quote and base fees.

    Given: A live Kraken Spot ETH-EUR engine holding 0.04 ETH bought at 1800.0 EUR,
    When: a proven cash sell of 0.10 ETH at 2000.0 EUR arrives with a quote or base fee,
    Then: engine and portfolio both clamp flat at 0.0, realized PnL equals 6.0 EUR,
        quote cash deducts only the quote fee, and subsequent buy sizing stays exact.
    """
    engine = _make_engine(leverage=None)
    policy = _make_policy()
    buy_fill = _make_fill("buy", 0.04, 1800.0, trade_id="oversell-buy-1")
    assert engine.apply_fill(buy_fill, spot_financing="spot") is True

    sell_fill = _make_fill("sell", 0.10, 2000.0, trade_id="oversell-sell-1").model_copy(
        update={"fee": fee, "fee_asset": fee_asset}
    )
    assert engine.apply_fill(sell_fill, spot_financing="spot") is True

    pos = engine.portfolio.positions["ETH-EUR"]
    assert engine.position_qty == 0.0
    assert engine.entry_price is None
    assert pos.quantity == 0.0
    assert pos.average_price == 0.0
    assert pos.realized_pnl == pytest.approx(6.0)
    assert pos.fee_accounting_incomplete is False
    assert pos.unpriced_fees == {}
    assert engine.portfolio.cash == pytest.approx(expected_cash)

    prepared = engine.prepare_desired_units(0.05, 1900.0, policy)
    assert prepared is not None
    assert prepared.side == "buy"
    assert isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == Decimal("0.05")


@pytest.mark.parametrize(
    ("fee", "fee_asset"),
    [
        (2.0, "EUR"),
        (0.001, "ETH"),
        (5.0, "KFEE"),
    ],
)
def test_ambiguous_spot_financing_with_fee_leaves_engine_clean(
    fee: float,
    fee_asset: str,
) -> None:
    """Ambiguous financing refuses before engine fee booking, unpriced logging, or dedup.

    Given: A flat live Kraken Spot ETH-EUR engine,
    When: a sell fill with unknown financing carries a quote, base, or unpriced fee,
    Then: AmbiguousSpotFinancingError raises without mutating position, cash, realized PnL,
        unpriced fee tracking, or seen execution IDs.
    """
    engine = _make_engine(leverage=None)
    fill = _make_fill("sell", 0.10, 2000.0, trade_id="ambig-fee-1").model_copy(
        update={"fee": fee, "fee_asset": fee_asset}
    )
    with pytest.raises(AmbiguousSpotFinancingError):
        engine.apply_fill(fill, spot_financing="unknown")

    assert engine.position_qty == 0.0
    assert not engine.seen_exec_ids
    assert engine.portfolio.cash == pytest.approx(10_000.0)
    assert "ETH-EUR" not in engine.portfolio.positions
