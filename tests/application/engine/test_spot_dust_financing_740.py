"""Regression tests for snapper#740: dust left under one Kraken Spot financing.

A position sold down to one venue step stays open under its original financing.
The next fill with the other proven financing must start its own cycle instead
of being refused, on the live path, on replay and on the P&L timeline.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import ExecutionData

type _Fill = tuple[TradeSide, float, float, Literal["spot", "margin"]]

_T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
_WALLET = "019d0000-0000-7000-8000-000000000740"
_SYMBOL = "019d0000-0000-7000-8000-000000000741"
_INSTRUMENT = "019d0000-0000-7000-8000-000000000742"
_HEALTHY_SYMBOL = "019d0000-0000-7000-8000-000000000743"
_HEALTHY_INSTRUMENT = "019d0000-0000-7000-8000-000000000744"
_STEP = 1e-8

_CASH_DUST_THEN_MARGIN: list[_Fill] = [
    (TradeSideEnum.BUY, 5.0, 2.0, "spot"),
    (TradeSideEnum.SELL, 5.0 - _STEP, 2.0, "spot"),
    (TradeSideEnum.BUY, 3.0, 2.0, "margin"),
    (TradeSideEnum.SELL, 3.0, 2.5, "margin"),
]
"""The production shape: cash dust, then a margin round trip worth 1.5 EUR."""

_MARGIN_DUST_THEN_CASH: list[_Fill] = [
    (TradeSideEnum.SELL, 5.0, 2.0, "margin"),
    (TradeSideEnum.BUY, 5.0 - _STEP, 2.0, "margin"),
    (TradeSideEnum.BUY, 3.0, 2.0, "spot"),
    (TradeSideEnum.SELL, 3.0, 2.5, "spot"),
]
"""The mirror: margin short dust, then a cash round trip worth 1.5 EUR."""

_BOTH_DIRECTIONS = pytest.mark.parametrize(
    "fills",
    [
        pytest.param(_CASH_DUST_THEN_MARGIN, id="cash-dust-then-margin"),
        pytest.param(_MARGIN_DUST_THEN_CASH, id="margin-dust-then-cash"),
    ],
)


def _shard_key() -> str:
    """Return the live Kraken Spot XRP-EUR shard key."""
    return compute_shard_key(
        instrument="XRP-EUR",
        exchange=ExchangeEnum.KRAKEN,
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=_WALLET,
        strategy_tag=None,
    )


def _event(index: int, fill: _Fill) -> VenueEventRow:
    """Build one resolved fill event, one minute after the previous one."""
    side, size, price, financing = fill
    at = _T0 + timedelta(minutes=index)
    return {
        "id": index + 1,
        "public_id": f"ve-{index}",
        "timestamp": at,
        "session_id": "s1",
        "sequence_id": index + 1,
        "event_type": "fill_observed",
        "shard_key": _shard_key(),
        "wallet_public_id": _WALLET,
        "command_public_id": None,
        "exchange": ExchangeEnum.KRAKEN,
        "instrument": "XRP-EUR",
        "mode": ExecutionModeEnum.LIVE,
        "exchange_order_id": f"ex-{index}",
        "client_order_id": f"cid-{index}",
        "venue_client_id": None,
        "side": side,
        "status": "filled",
        "fill_price": price,
        "fill_size": size,
        "cum_fill_size": size,
        "fee": 0.0,
        "fee_asset": "EUR",
        "exec_id": f"exec-{index}",
        "trade_id": f"trade-{index}",
        "error": None,
        "venue_timestamp": at,
        "received_at": at,
        "spot_financing": financing,
    }


def _execution(index: int, fill: _Fill) -> ExecutionData:
    """Build the bus execution that matches one venue event."""
    side, size, price, _financing = fill
    at = _T0 + timedelta(minutes=index)
    return ExecutionData(
        public_id=f"exec-{index}",
        timestamp=at,
        session_id="s1",
        sequence_id=index + 1,
        trade_id=f"trade-{index}",
        exchange_order_id=f"ex-{index}",
        client_order_id=f"cid-{index}",
        instrument="XRP-EUR",
        exchange=ExchangeEnum.KRAKEN,
        side=side,
        size=size,
        price=price,
        last_size=size,
        last_price=price,
        fee=0.0,
        fee_asset="EUR",
        status=FillStatusEnum.FILLED,
        executed_at=at,
        wallet_public_id=_WALLET,
    )


def _engine() -> TradingEngineService:
    """Build an offline live Kraken Spot XRP-EUR engine."""
    return TradingEngineService(
        "XRP-EUR",
        MagicMock(send=AsyncMock()),
        risk=RiskEvaluator(RiskConfigModel(max_drawdown=0.5, max_leverage=5.0)),
        cfg=EngineConfigModel(initial_cash=10_000.0),
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=_WALLET,
    )


@pytest.mark.parametrize(
    ("quantity", "pool", "fill"),
    [
        pytest.param(_STEP, "spot", "margin", id="cash-dust-margin-fill"),
        pytest.param(_STEP, "margin", "spot", id="margin-dust-cash-fill"),
        pytest.param(-_STEP, "margin", "spot", id="margin-short-dust-cash-fill"),
        pytest.param(-_STEP, None, "spot", id="short-dust-implies-margin"),
        pytest.param(5.0 - (5.0 - _STEP), "spot", "margin", id="binary-rounding-above-one-step"),
    ],
)
def test_other_proven_financing_starts_from_flat(
    quantity: float, pool: SpotPoolFinancing | None, fill: SpotFillFinancing
) -> None:
    """One venue step of dust ends when the other proven financing arrives.

    Given: at most one step held under a known financing,
    When: a fill with the other proven financing arrives,
    Then: it books against an empty pool.
    """
    assert spot_pool_before_fill("kraken", quantity, pool, fill) == (0.0, None)


@pytest.mark.parametrize(
    ("exchange", "quantity", "pool", "fill"),
    [
        pytest.param("kraken", _STEP, "spot", "spot", id="same-financing"),
        pytest.param("kraken", -_STEP, None, "margin", id="short-dust-margin-fill"),
        pytest.param("kraken", 2 * _STEP, "spot", "margin", id="two-steps"),
        pytest.param("kraken", 1.0, "spot", "margin", id="real-position"),
        pytest.param("kraken", 0.0, None, "margin", id="flat"),
        pytest.param("kraken", float("nan"), "spot", "margin", id="non-finite"),
        pytest.param("kraken", _STEP, "unknown", "margin", id="unknown-pool"),
        pytest.param("kraken", _STEP, None, "margin", id="long-dust-without-financing"),
        pytest.param("kraken", _STEP, "spot", "unknown", id="unknown-fill"),
        pytest.param("kraken", _STEP, "spot", "conflict", id="conflicting-fill"),
        pytest.param("kraken", _STEP, "spot", None, id="unspecified-fill"),
        pytest.param("kraken_futures", _STEP, "spot", "margin", id="other-venue"),
    ],
)
def test_everything_else_keeps_the_pool(
    exchange: str,
    quantity: float,
    pool: SpotPoolFinancing | None,
    fill: SpotFillFinancing | None,
) -> None:
    """Real positions and unproven financing are left for the existing refusals.

    Given: a larger remainder, matching financing or missing proof,
    When: the pool before the fill is resolved,
    Then: quantity and financing come back unchanged.
    """
    result_quantity, result_pool = spot_pool_before_fill(exchange, quantity, pool, fill)
    assert result_quantity is quantity
    assert result_pool is pool


@_BOTH_DIRECTIONS
def test_live_engine_and_trade_service_agree(fills: list[_Fill]) -> None:
    """The engine and the projection both book the second cycle from flat.

    Given: dust under one financing and a round trip under the other,
    When: the live engine and TradeService apply every fill,
    Then: both end flat, with the second cycle's entry price and opening time.
    """
    engine = _engine()
    service = TradeService()
    for index, fill in enumerate(fills):
        assert engine.apply_fill(_execution(index, fill), spot_financing=fill[3]) is True
        service.apply_venue_event(_event(index, fill))
        position = service.get_position(_shard_key())
        assert engine.position_qty == position.position_qty
        assert engine.portfolio.positions["XRP-EUR"].quantity == position.position_qty
        if index == 1:
            assert abs(position.position_qty) == pytest.approx(_STEP, rel=1e-6)
        if index == 2:
            assert position.position_qty == 3.0
            assert position.entry_price == engine.entry_price == 2.0
            assert position.position_opened_at == _T0 + timedelta(minutes=2)
            assert engine.pool_spot_financing == fill[3]
    assert engine.position_qty == 0.0
    assert position.realized_pnl == pytest.approx(1.5)


def test_engine_without_a_portfolio_entry_still_starts_from_flat() -> None:
    """Dust restored without a portfolio entry is dropped from the engine alone.

    Given: engine dust under cash financing and no portfolio position,
    When: a margin buy arrives,
    Then: engine and portfolio both hold exactly the new fill.
    """
    engine = _engine()
    engine.position_qty = _STEP
    engine.entry_price = 2.0
    engine.pool_spot_financing = "spot"
    assert engine.apply_fill(
        _execution(0, (TradeSideEnum.BUY, 3.0, 2.0, "margin")), spot_financing="margin"
    )
    assert engine.position_qty == 3.0
    assert engine.portfolio.positions["XRP-EUR"].quantity == 3.0


@pytest.mark.parametrize(
    ("event_id", "identity"),
    [
        pytest.param(3, 1, id="known-fill-under-a-new-event"),
        pytest.param(2, 9, id="event-below-the-watermark"),
    ],
)
def test_skipped_event_does_not_end_a_dust_cycle(event_id: int, identity: int) -> None:
    """An event that the fold would skip leaves the dust and its cycle alone.

    Given: cash dust after two applied events,
    When: a margin fill arrives that was already booked, or whose event id is
        not above the shard's watermark,
    Then: the dust cycle stays open, and applying the event changes nothing.
    """
    service = TradeService()
    for index, fill in enumerate(_CASH_DUST_THEN_MARGIN[:2]):
        service.apply_venue_event(_event(index, fill))
    dust = service.get_position(_shard_key()).position_qty
    fill_shape: _Fill = (
        (*_CASH_DUST_THEN_MARGIN[identity][:3], "margin")
        if identity < len(_CASH_DUST_THEN_MARGIN)
        else _CASH_DUST_THEN_MARGIN[2]
    )
    skipped = _event(identity, fill_shape)
    skipped["id"] = event_id
    assert service.close_superseded_spot_dust(skipped) is False
    service.apply_venue_event(skipped)
    assert service.get_position(_shard_key()).position_qty == dust > 0.0


def test_two_steps_are_still_refused() -> None:
    """A remainder above one venue step still holds the shard.

    Given: a cash remainder of two steps,
    When: a margin buy arrives,
    Then: the fill is refused and nothing changes.
    """
    service = TradeService()
    service.apply_venue_event(_event(0, (TradeSideEnum.BUY, 2 * _STEP, 2.0, "spot")))
    with pytest.raises(AmbiguousSpotFinancingError):
        service.apply_venue_event(_event(1, (TradeSideEnum.BUY, 3.0, 2.0, "margin")))
    assert service.get_position(_shard_key()).position_qty == 2 * _STEP


async def test_live_fill_closes_the_dust_cycle_before_opening_the_next() -> None:
    """The trader records a close and then an open, never one growing cycle.

    Given: a live shard with cash dust,
    When: a margin buy is synced,
    Then: the dust cycle is closed and a new cycle opens at the fill quantity.
    """
    coordinator = TraderCoordinator()
    coordinator.repository = MagicMock(spec=SQLAlchemyRepository)
    engine = _engine()
    for index, fill in enumerate(_CASH_DUST_THEN_MARGIN[:2]):
        assert engine.apply_fill(_execution(index, fill), spot_financing=fill[3])
        coordinator.trade_service.apply_venue_event(_event(index, fill))
    dust = coordinator.trade_service.get_position(_shard_key()).position_qty
    buy = _CASH_DUST_THEN_MARGIN[2]
    assert engine.apply_fill(_execution(2, buy), spot_financing=buy[3])
    with (
        patch.object(coordinator, "_resolve_live_fill_aliases", AsyncMock()),
        patch.object(coordinator, "_project_paired_execution_leg_fill", AsyncMock()),
        patch.object(coordinator, "_persist_checkpoint", AsyncMock()),
        patch.object(coordinator, "_sync_position_cycle_on_fill", AsyncMock()) as sync,
    ):
        await coordinator._sync_fill_to_trade_service(
            _execution(2, buy), engine, _event(2, buy), 0.0
        )
    assert [call.args[1:3] for call in sync.await_args_list] == [(dust, 0.0), (0.0, 3.0)]


async def _seed(tmp_path: Path, fills: list[_Fill]) -> SQLAlchemyRepository:
    """Store the fills, their orders and marks beside one healthy instrument."""
    path = tmp_path / "dust.db"
    schema = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(schema)
    schema.dispose()
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{path}")
    rows: list[Base] = []
    identity = iter(range(1000, 2000))

    def key() -> str:
        """Return the next synthetic public id."""
        return f"019d0000-0000-7000-8000-00000000{next(identity)}"

    for symbol, instrument, base in (
        (_SYMBOL, _INSTRUMENT, "XRP"),
        (_HEALTHY_SYMBOL, _HEALTHY_INSTRUMENT, "ETH"),
    ):
        rows.append(
            Symbol(
                public_id=symbol,
                timestamp=_T0,
                session_id="s1",
                sequence_id=next(identity),
                native_symbol=f"{base}-EUR",
                base=base,
                quote="EUR",
                asset_type="crypto",
                created_at=_T0,
            )
        )
        rows.append(
            Instrument(
                public_id=instrument,
                timestamp=_T0,
                session_id="s1",
                sequence_id=next(identity),
                symbol_public_id=symbol,
                exchange=ExchangeEnum.KRAKEN,
            )
        )
        rows.extend(
            Candle(
                public_id=key(),
                timestamp=_T0 + timedelta(minutes=minute + 1),
                session_id="s1",
                sequence_id=next(identity),
                instrument_public_id=instrument,
                timeframe="1m",
                open_at=_T0 + timedelta(minutes=minute),
                open=2.5,
                high=2.5,
                low=2.5,
                close=2.5,
                volume=1.0,
                source="native",
                complete=True,
            )
            for minute in range(-2, 8)
        )
    booked = [(_INSTRUMENT, "XRP-EUR", fill) for fill in fills]
    booked.append((_HEALTHY_INSTRUMENT, "ETH-EUR", (TradeSideEnum.BUY, 1.0, 2.0, "spot")))
    for index, (instrument, native, (side, size, price, financing)) in enumerate(booked):
        at = _T0 + timedelta(minutes=index, seconds=30)
        order = key()
        shard = _shard_key().replace("XRP-EUR", native)
        rows.append(
            Order(
                public_id=order,
                timestamp=at,
                session_id="s1",
                sequence_id=next(identity),
                instrument_public_id=instrument,
                mode="live",
                wallet_public_id=_WALLET,
                client_order_id=f"cid-{index}",
                created_at=at,
                side=side,
                order_type="limit",
                size=size,
                status="filled",
                leverage=2 if financing == "margin" else None,
            )
        )
        rows.append(
            Execution(
                public_id=key(),
                timestamp=at,
                session_id="s1",
                sequence_id=next(identity),
                order_public_id=order,
                wallet_public_id=_WALLET,
                exchange=ExchangeEnum.KRAKEN,
                mode="live",
                scope_sequence=index + 1,
                exec_id=f"exec-{index}",
                trade_id=f"trade-{index}",
                side=side,
                status="filled",
                price=price,
                size=size,
                fee=0.0,
                fee_asset="EUR",
                executed_at=at,
            )
        )
        rows.append(
            VenueEvent(
                public_id=key(),
                timestamp=at,
                session_id="s1",
                sequence_id=next(identity),
                event_type="fill_observed",
                shard_key=shard,
                wallet_public_id=_WALLET,
                exchange=ExchangeEnum.KRAKEN,
                instrument=native,
                mode="live",
                client_order_id=f"cid-{index}",
                side=side,
                status="filled",
                fill_price=price,
                fill_size=size,
                cum_fill_size=size,
                fee=0.0,
                fee_asset="EUR",
                exec_id=f"exec-{index}",
                trade_id=f"trade-{index}",
                venue_timestamp=at,
                received_at=at,
            )
        )
    async with repo.session() as session, session.begin():
        session.add_all(rows)
    return repo


@_BOTH_DIRECTIONS
async def test_timeline_publishes_every_point_after_the_dust(
    tmp_path: Path, fills: list[_Fill]
) -> None:
    """The wallet series stays complete beside a healthy instrument.

    Given: stored fills with dust under one financing, then the other financing,
    When: the timeline activates before them and reads past them,
    Then: every point is complete and realized P&L is the second cycle's profit.
    """
    repo = await _seed(tmp_path, fills)
    start = _T0 - timedelta(minutes=1)
    end = _T0 + timedelta(minutes=7)
    try:
        await build_wallet_pnl_series(
            repo, _WALLET, "live", start, start, "1m", start, valuation_ccy="EUR"
        )
        series = await build_wallet_pnl_series(
            repo, _WALLET, "live", start, end, "1m", end, valuation_ccy="EUR"
        )
    finally:
        await repo.engine.dispose()
    assert [point.incompleteness_reasons for point in series.points] == [()] * len(series.points)
    assert series.points[-1].realized_pnl == pytest.approx(1.5)
    assert series.points[-1].unrealized_pnl == pytest.approx(0.5)


@_BOTH_DIRECTIONS
async def test_timeline_activates_after_the_dust(tmp_path: Path, fills: list[_Fill]) -> None:
    """Activation replays a prefix that contains the financing change.

    Given: the financing change lies before activation, with the new cycle open,
    When: the wallet's first read activates the timeline and a later one resumes,
    Then: both succeed and the closing fill books against the new cycle only.
    """
    repo = await _seed(tmp_path, fills)
    start = _T0 + timedelta(minutes=3)
    end = _T0 + timedelta(minutes=7)
    try:
        await build_wallet_pnl_series(
            repo, _WALLET, "live", start, start, "1m", start, valuation_ccy="EUR"
        )
        series = await build_wallet_pnl_series(
            repo, _WALLET, "live", start, end, "1m", end, valuation_ccy="EUR"
        )
    finally:
        await repo.engine.dispose()
    assert all(point.valuation_status == "complete" for point in series.points)


async def test_restart_rebuilds_the_new_cycle(tmp_path: Path) -> None:
    """A restart recovers the shard that 5A.19 rules quarantined.

    Given: stored cash dust followed by a margin round trip,
    When: a new coordinator recovers engine state,
    Then: the shard is trusted and flat.
    """
    repo = await _seed(tmp_path, _CASH_DUST_THEN_MARGIN)
    coordinator = TraderCoordinator()
    coordinator.repository = repo
    coordinator.msg_publisher = MagicMock(tracker=Mock(session_id="s1"))
    try:
        await coordinator._recover_engine_state()
    finally:
        await repo.engine.dispose()
    assert coordinator._refuse_failed_recovery_shard(_shard_key()) is False
    assert coordinator.trade_service.get_position(_shard_key()).position_qty == 0.0
