"""Fills whose amounts would corrupt a position are refused before they change it."""

import math
import sys
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from snapper.application.engine.service import InstrumentSpec
from snapper.application.engine.trader import CheckpointRecoveryContext
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import SPOT_POOL_DUST_QUANTITY
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import optional_cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import resolve_fill_booking
from snapper.application.portfolio.models import PortfolioTracker
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.trade_service import ShardState
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine.test_checkpoint_recovery import _make_checkpoint
from tests.application.engine.test_engine_config import _make_engine
from tests.application.engine.test_seen_execution_aliases import _SHARD
from tests.application.engine.test_seen_execution_aliases import _WALLET
from tests.application.engine.test_seen_execution_aliases import _coord_with_events
from tests.application.engine.test_seen_execution_aliases import _fill

_TOPIC = "orders.events.kraken.BTC-USD.executed"
_UNUSABLE = [
    (math.nan, 100.0, 0.0),
    (-0.1, 100.0, 0.0),
    (math.inf, 100.0, 0.0),
    (0.1, math.nan, 0.0),
    (0.1, 0.0, 0.0),
    (0.1, -100.0, 0.0),
    (0.1, 100.0, math.nan),
    (1e200, 1e200, 0.0),
]


def _execution(size: float, price: float, fee: float) -> ExecutionData:
    """Build a published live fill with the given amounts."""
    now = datetime.now(UTC)
    return ExecutionData(
        public_id="live-fill",
        timestamp=now,
        session_id="s-test",
        sequence_id=1,
        trade_id="E-1",
        client_order_id="cid-1",
        exchange_order_id="OID-1",
        exchange="kraken",
        instrument="BTC-USD",
        side=TradeSideEnum.BUY,
        size=0.1,
        price=100.0,
        last_size=size,
        last_price=price,
        fee=fee,
        fee_asset="USD",
        status=FillStatusEnum.FILLED,
        executed_at=now,
        wallet_public_id=_WALLET,
    )


@pytest.mark.parametrize(
    ("size", "price", "fee", "usable"),
    [
        (0.1, 100.0, 0.01, True),
        (1, 100, None, True),
        (0.1, 100.0, -0.01, True),
        (True, 100.0, 0.0, False),
        (0.1, True, 0.0, False),
        (0.1, 100.0, False, False),
        (1e300, 1e8, 1e308, False),
        (1e300, 1e8, -1e308, False),
        (10**400, 1.0, 0.0, False),
        (1.0, 10**400, 0.0, False),
        (1.0, 1.0, 10**400, False),
        (10**200, 10**200, 0.0, False),
        (None, 100.0, 0.0, False),
        (0.1, "100", 0.0, False),
        (0.1, 100.0, "0", False),
        *[(*amounts, False) for amounts in _UNUSABLE],
    ],
)
def test_amount_rule(size: object, price: object, fee: object, usable: bool) -> None:
    """Accept only amounts that keep a position finite.

    Given: a fill size, price and fee, with a rebate, booleans, fee-cash overflow
        and a missing fee among them,
    When: the shared rule checks them,
    Then: only positive finite non-boolean size and price with finite cash deltas pass.
    """
    assert fill_amounts_are_usable(size, price, fee) is usable


@pytest.mark.parametrize(
    ("size", "price", "fee", "multiplier", "usable"),
    [
        (2.0, 50000.0, 1.0, Decimal("0.001"), True),
        (2.0, 50000.0, 1.0, 0.001, True),
        (1.0, 1e300, 0.0, Decimal("1e20"), False),
        (1e200, 1e100, 0.0, Decimal("1e20"), False),
        (1.0, 1e300, 0.0, 1e20, False),
        (1e200, 1e100, 0.0, 1e20, False),
        (1.0, 1.0, 0.0, Decimal("1e400"), False),
        (1.4856968056713353e308, 1.1, 0.0, Decimal("1.1"), True),
        (1.7976931348623157e308, 1.0, 0.0, Decimal("1.0000000000000001"), False),
        (1e308, 0.1, 0.0, Decimal("2"), False),
        (1e308, 0.1, 0.0, 2.0, False),
    ],
)
def test_amount_rule_with_multiplier(
    size: float,
    price: float,
    fee: float,
    multiplier: Decimal | float,
    usable: bool,
) -> None:
    """Reject futures fills whose multiplier-adjusted unit price or notional overflows.

    Given: finite fill amounts paired with Decimal and float contract multipliers,
    When: fill_amounts_are_usable checks them,
    Then: finite multiplied notionals pass and overflowing products are rejected.
    """
    assert fill_amounts_are_usable(size, price, fee, multiplier=multiplier) is usable


def test_portfolio_close_flat_price_with_large_scaled_quantity_stays_finite() -> None:
    """Avoid inf * 0.0 NaN poisoning when closing a futures position at entry price.

    Given: a PortfolioTracker holding a position with contract multiplier 2.0,
    When: a fill closes the position at the exact entry price and another closes with P&L,
    Then: realized_pnl remains finite instead of becoming NaN.
    """
    tracker = PortfolioTracker(cash=1e308)
    tracker.set_contract_multiplier("BTC-USD-PERP", 2.0)
    tracker.update_fill("BTC-USD-PERP", "buy", 1e308, 0.1, fee=0.0)
    tracker.update_fill("BTC-USD-PERP", "sell", 1e308, 0.1, fee=0.0)
    pos = tracker.positions["BTC-USD-PERP"]
    assert pos.quantity == 0.0
    assert math.isfinite(pos.realized_pnl) and pos.realized_pnl == 0.0

    tracker.update_fill("BTC-USD-PERP", "buy", 10.0, 100.0, fee=0.0)
    tracker.update_fill("BTC-USD-PERP", "sell", 10.0, 105.0, fee=0.0)
    assert tracker.positions["BTC-USD-PERP"].realized_pnl == pytest.approx(100.0)


@pytest.mark.parametrize(
    ("size", "usable"),
    [
        (0.0, True),
        (0, True),
        (1.5, True),
        (-0.1, False),
        (math.nan, False),
        (math.inf, False),
        (-math.inf, False),
        (True, False),
        (False, False),
        (None, False),
        ("1.0", False),
    ],
)
def test_cumulative_fill_size_rule(size: object, usable: bool) -> None:
    """Reject non-finite, negative and boolean cumulative fill sizes.

    Given: candidate cumulative fill quantities,
    When: cumulative_fill_size_is_usable evaluates each value,
    Then: only non-negative finite non-boolean numbers pass.
    """
    assert cumulative_fill_size_is_usable(size) is usable


@pytest.mark.parametrize(
    ("size", "usable"),
    [(None, True), (0.0, True), (2.5, True), (-0.1, False), (math.nan, False), (math.inf, False)],
)
def test_optional_cumulative_fill_size_rule(size: object, usable: bool) -> None:
    """Allow explicit None while rejecting invalid persisted cumulative fill sizes.

    Given: optional persisted cumulative fill values,
    When: optional_cumulative_fill_size_is_usable checks them,
    Then: None and non-negative finite numbers pass; negative and non-finite fail.
    """
    assert optional_cumulative_fill_size_is_usable(size) is usable


@pytest.mark.parametrize(("size", "price", "fee"), _UNUSABLE)
async def test_unusable_live_fill_holds_its_shard(
    monkeypatch: pytest.MonkeyPatch, size: float, price: float, fee: float
) -> None:
    """Refuse the fill, change no state and hold the shard.

    Given: a live engine with an in-flight order in a trusted shard,
    When: a fill of that order arrives with amounts that cannot be booked,
    Then: position, cash and dedupe history stay, the order stays in flight,
        and the shard is held for reconciliation.
    """
    coord = _coord_with_events(monkeypatch, [])
    engine, _ = _make_engine(exchange="kraken")
    engine._shard_key = _SHARD
    engine.wallet_public_id = _WALLET
    engine.track_pending_intent("cid-1")
    cash = engine.portfolio.cash
    coord._trusted_recovery_shards.add(_SHARD)
    failure = AsyncMock()
    sync = AsyncMock()
    monkeypatch.setattr(coord, "_record_recovery_shard_failure", failure)
    monkeypatch.setattr(coord, "_sync_fill_to_trade_service", sync)
    monkeypatch.setattr(coord, "_find_engine_for_fill", Mock(return_value=engine))
    fill = _execution(size, price, fee)

    await coord._handle_execution_fill(_TOPIC, fill)

    assert (engine.position_qty, engine.entry_price, engine.portfolio.cash) == (0.0, None, cash)
    assert not engine.seen_exec_ids
    assert engine.order_in_flight
    assert _SHARD not in coord._trusted_recovery_shards
    failure.assert_awaited_once_with(
        _SHARD, durable_wallet_public_id=_WALLET, anchor=fill.executed_at
    )
    sync.assert_not_awaited()
    cast(AsyncMock, coord.repository).upsert_checkpoint.assert_not_awaited()


def test_engine_refuses_unusable_amounts_itself() -> None:
    """Protect the engine from callers that skip the coordinator.

    Given: an engine without a position,
    When: a fill with a NaN price is applied directly,
    Then: it raises and the fill can still be booked with correct amounts.
    """
    engine, _ = _make_engine(exchange="kraken")
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(_execution(0.1, math.nan, 0.0))
    assert engine.position_qty == 0.0
    assert engine.apply_fill(_execution(0.1, 100.0, 0.0)) is True


def test_recovery_refuses_a_non_finite_fee() -> None:
    """Apply the same rule to durable fills, including futures multipliers.

    Given: a sound durable fill,
    When: its fee becomes NaN or its futures multiplier overflows notional,
    Then: the history no longer counts as sound and live replay blocks it.
    """
    event = _fill(1)
    assert TraderCoordinator._fill_events_sound([event])
    assert not OrderResolutionGuard.blocks_replay(event)
    event["fee"] = math.nan
    assert not TraderCoordinator._fill_events_sound([event])
    assert OrderResolutionGuard.blocks_replay(event)
    futures_event = cast(
        VenueEventRow,
        dict(_fill(2))
        | {
            "fill_size": 1e200,
            "fill_price": 1e100,
            "fee": 0.0,
            "linear_contract_size": Decimal("1e20"),
        },
    )
    assert not TraderCoordinator._fill_events_sound([futures_event])
    assert OrderResolutionGuard.blocks_replay(futures_event)
    bad_cum_event = cast(
        VenueEventRow,
        dict(_fill(3)) | {"fill_size": 0.5, "fill_price": 100.0, "cum_fill_size": math.inf},
    )
    assert not TraderCoordinator._fill_events_sound([bad_cum_event])
    assert OrderResolutionGuard.blocks_replay(bad_cum_event)
    none_cum_event = cast(
        VenueEventRow,
        dict(_fill(4)) | {"fill_size": 0.5, "fill_price": 100.0, "cum_fill_size": None},
    )
    assert TraderCoordinator._fill_events_sound([none_cum_event])
    assert not OrderResolutionGuard.blocks_replay(none_cum_event)


def test_trade_service_refuses_unusable_fills_without_mutation() -> None:
    """Protect TradeService direct callers from unusable spot and futures fills.

    Given: a TradeService shard holding a sound position,
    When: a fill with a NaN fee or overflowing futures multiplier is applied,
    Then: UnusableFillAmountError is raised and shard state stays unchanged.
    """
    service = TradeService()
    sound = _fill(1)
    sound["fee"] = None
    service.apply_venue_event(sound)
    before = service.snapshot_for_checkpoint(_SHARD)

    bad_fee = cast(VenueEventRow, dict(_fill(2)) | {"fee": math.nan})
    with pytest.raises(UnusableFillAmountError):
        service.apply_venue_event(bad_fee)

    bad_futures = cast(
        VenueEventRow,
        dict(_fill(3))
        | {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "fill_size": 1e200,
            "fill_price": 1e100,
            "fee": 0.0,
            "linear_contract_size": Decimal("1e20"),
        },
    )
    with pytest.raises(UnusableFillAmountError):
        service.apply_venue_event(bad_futures)

    assert (
        service.snapshot_for_checkpoint(_SHARD)
        | {
            "checkpoint_at": before["checkpoint_at"],
            "last_venue_event_at": before["last_venue_event_at"],
        }
        == before
    )


def test_engine_refuses_futures_multiplier_overflow_without_mutating_portfolio() -> None:
    """Reject futures multiplier overflow before updating portfolio multiplier or dedupe.

    Given: a Kraken Futures engine with an overflowing linear contract size,
    When: apply_fill runs with finite raw size and price whose multiplied notional overflows,
    Then: UnusableFillAmountError is raised with no multiplier, position or dedupe mutation,
        and a later valid contract size applies cleanly.
    """
    engine, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES, instrument="BTC-USD-PERP")
    engine.instrument_specs["BTC-USD-PERP"] = InstrumentSpec(
        quantity_unit="contract_count",
        contract_payoff_model="linear",
        contract_size=Decimal("1e20"),
    )
    fill = _execution(1e200, 1e100, 0.0).model_copy(
        update={"exchange": ExchangeEnum.KRAKEN_FUTURES, "instrument": "BTC-USD-PERP"}
    )
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(fill)
    assert engine.position_qty == 0.0
    assert not engine.seen_exec_ids
    assert engine.portfolio.contract_multipliers.get("BTC-USD-PERP") is None

    valid_fill = _execution(2.0, 50000.0, 1.0).model_copy(
        update={
            "trade_id": "E-valid-fut",
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
        }
    )
    assert engine.apply_fill(valid_fill, contract_size=Decimal("0.001")) is True
    assert engine.portfolio.contract_multipliers["BTC-USD-PERP"] == 0.001


@pytest.mark.parametrize("bad_cum_size", [math.nan, math.inf, -1.0])
async def test_unusable_cumulative_size_refused_before_booking_and_paired_projection(
    monkeypatch: pytest.MonkeyPatch, bad_cum_size: float
) -> None:
    """Refuse positive-delta fills carrying unusable cumulative fill sizes.

    Given: a live engine and a fill with finite positive delta but non-finite or negative size,
    When: _handle_execution_fill processes it,
    Then: booking admission and paired-leg projection are never reached and the shard is held.
    """
    coord = _coord_with_events(monkeypatch, [])
    engine, _ = _make_engine(exchange="kraken")
    engine._shard_key = _SHARD
    engine.wallet_public_id = _WALLET
    coord._trusted_recovery_shards.add(_SHARD)
    admit = AsyncMock()
    paired = AsyncMock()
    failure = AsyncMock()
    monkeypatch.setattr(coord, "_admit_live_booking", admit)
    monkeypatch.setattr(coord, "_project_paired_execution_leg_fill", paired)
    monkeypatch.setattr(coord, "_record_recovery_shard_failure", failure)
    monkeypatch.setattr(coord, "_find_engine_for_fill", Mock(return_value=engine))
    fill = _execution(0.1, 100.0, 0.0).model_copy(update={"size": bad_cum_size})

    await coord._handle_execution_fill(_TOPIC, fill)

    admit.assert_not_awaited()
    paired.assert_not_awaited()
    failure.assert_awaited_once()
    assert _SHARD not in coord._trusted_recovery_shards


async def test_paired_leg_projection_rejects_unusable_cumulative_size_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enforce cumulative size usability directly inside paired-leg projection.

    Given: a coordinator and a fill whose cumulative size is NaN,
    When: _project_paired_execution_leg_fill is called directly,
    Then: UnusableFillAmountError is raised before touching the repository.
    """
    coord = _coord_with_events(monkeypatch, [])
    bad_fill = _execution(0.1, 100.0, 0.0).model_copy(update={"size": math.nan})
    with pytest.raises(UnusableFillAmountError):
        await coord._project_paired_execution_leg_fill(bad_fill, _fill(1))


async def test_apply_live_fill_holds_shard_on_futures_multiplier_overflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catch UnusableFillAmountError raised by engine.apply_fill on futures overflow.

    Given: a Kraken Futures live engine and an overflowing linear_contract_size event,
    When: _apply_live_fill invokes engine.apply_fill,
    Then: the shard is held via _hold_unusable_fill and None is returned.
    """
    coord = _coord_with_events(monkeypatch, [])
    engine, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES, instrument="BTC-USD-PERP")
    engine._shard_key = _SHARD
    engine.wallet_public_id = _WALLET
    hold = AsyncMock()
    monkeypatch.setattr(coord, "_hold_unusable_fill", hold)
    fill = _execution(1e200, 1e100, 0.0).model_copy(
        update={"exchange": ExchangeEnum.KRAKEN_FUTURES, "instrument": "BTC-USD-PERP"}
    )
    event = cast(
        VenueEventRow,
        dict(_fill(1))
        | {
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "fill_size": 1e200,
            "fill_price": 1e100,
            "linear_contract_size": Decimal("1e20"),
        },
    )

    result = await coord._apply_live_fill(fill, fill, engine, event)

    assert result is None
    hold.assert_awaited_once_with(engine, fill, venue_event=event)


async def test_checkpoint_delta_with_nan_fee_aborts_restore_and_blocks_checkpoint_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse checkpoint delta restore when an ID-bearing delta fill has NaN fee.

    Given: a checkpoint followed by an ID-bearing delta fill with fee=NaN,
    When: _recover_checkpoint_row runs and _commit_checkpoint is later attempted,
    Then: restore aborts without folding the delta, records the shard as failed,
        and _commit_checkpoint refuses to persist a checkpoint on the failed shard.
    """
    bad_delta = cast(VenueEventRow, dict(_fill(11)) | {"fee": math.nan})
    coord = _coord_with_events(monkeypatch, [bad_delta])
    mock_repo = cast(AsyncMock, coord.repository)
    mock_repo.get_venue_events_after = AsyncMock(return_value=[bad_delta])
    mock_repo.get_accruals = AsyncMock(return_value=[])
    mock_repo.shard_has_any_accruals = AsyncMock(return_value=False)
    mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-pid")
    checkpoint = _make_checkpoint(shard_key=_SHARD, position_qty=0.5, last_venue_event_id=10)
    checkpoint["wallet_public_id"] = _WALLET

    restored = await coord._recover_checkpoint_row(checkpoint, datetime.now(UTC))

    assert restored is None
    assert _SHARD in coord._checkpoint_recovered_shard_keys
    assert coord._refuse_failed_recovery_shard(_SHARD) is True
    assert coord.trade_service.get_position(_SHARD).position_qty == 0.0
    assert await coord._commit_checkpoint(_SHARD) is None
    mock_repo.upsert_checkpoint.assert_not_awaited()


async def test_restore_and_project_quarantine_unusable_fill_amount_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Quarantine shards when TradeService raises UnusableFillAmountError during recovery.

    Given: a futures delta fill whose contract multiplier overflows quote notional,
    When: _restore_checkpoint_trade_service and _project_fills_or_quarantine run,
    Then: both catch UnusableFillAmountError, reset/hold the shard and return False/None.
    """
    coord = _coord_with_events(monkeypatch, [])
    mock_repo = cast(AsyncMock, coord.repository)
    mock_repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst-pid")
    futures_shard = f"kraken_futures.BTC-USD-PERP.live.w{_WALLET[-12:]}"
    coord._trusted_recovery_shards.add(futures_shard)
    ctx = CheckpointRecoveryContext(
        shard_key=futures_shard,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="BTC-USD-PERP",
        mode=ExecutionModeEnum.LIVE,
        strategy_tag=None,
        wallet_public_id=_WALLET,
    )
    checkpoint = _make_checkpoint(shard_key=futures_shard, position_qty=0.0, last_venue_event_id=10)
    checkpoint["wallet_public_id"] = _WALLET
    bad_futures = cast(
        VenueEventRow,
        dict(_fill(12))
        | {
            "shard_key": futures_shard,
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "fill_size": 1e200,
            "fill_price": 1e100,
            "fee": 0.0,
            "linear_contract_size": Decimal("1e20"),
        },
    )

    assert await coord._restore_checkpoint_trade_service(ctx, checkpoint, [bad_futures]) is False
    assert futures_shard not in coord._trusted_recovery_shards
    assert (
        await coord._project_fills_or_quarantine(
            futures_shard,
            [bad_futures],
            wallet_public_id=_WALLET,
            anchor=checkpoint["checkpoint_at"],
        )
        is None
    )
    assert isinstance(coord.repository, SQLAlchemyRepository)


def test_base_rebate_overflow_and_subsequent_position_overflow_stay_finite() -> None:
    """Route overflowing base fee rebates to unpriced_fees and reject post-fill overflow.

    Given: a spot buy of 1e308 BTC at 0.1 with a -1e308 BTC base fee rebate followed
        by a second 1e308 BTC buy in both TradingEngineService and TradeService,
    When: the first fill is booked and the second fill is attempted,
    Then: the first fill stays finite with the base rebate routed to unpriced_fees,
        and the second fill raises UnusableFillAmountError with zero state mutation.
    """
    engine, _ = _make_engine(exchange="kraken")
    first_fill = _execution(1e308, 0.1, -1e308).model_copy(
        update={"trade_id": "E-rebate-1", "fee_asset": "BTC", "size": 1e308}
    )
    assert engine.apply_fill(first_fill) is True
    assert engine.position_qty == 1e308
    assert engine.entry_price == 0.1
    assert engine.portfolio.positions["BTC-USD"].quantity == 1e308
    assert engine.portfolio.positions["BTC-USD"].fee_accounting_incomplete is True
    assert engine.portfolio.positions["BTC-USD"].unpriced_fees == {"BTC": -1e308}

    second_fill = _execution(1e308, 0.1, 0.0).model_copy(
        update={"trade_id": "E-rebate-2", "fee_asset": "USD", "size": 1e308}
    )
    cash_before = engine.portfolio.cash
    turnover_before = engine.portfolio.turnover
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(second_fill)
    assert engine.position_qty == 1e308
    assert engine.entry_price == 0.1
    assert engine.portfolio.cash == cash_before
    assert engine.portfolio.turnover == turnover_before
    assert "E-rebate-2" not in engine.seen_exec_ids
    assert engine.portfolio.positions["BTC-USD"].unpriced_fees == {"BTC": -1e308}

    service = TradeService()
    first_event = cast(
        VenueEventRow,
        dict(_fill(1))
        | {
            "exec_id": "E-rebate-1",
            "trade_id": "T-rebate-1",
            "fill_size": 1e308,
            "cum_fill_size": 1e308,
            "fill_price": 0.1,
            "fee": -1e308,
            "fee_asset": "BTC",
        },
    )
    service.apply_venue_event(first_event)
    pos = service.get_position(_SHARD)
    assert pos.position_qty == 1e308
    assert pos.entry_price == 0.1
    assert pos.fee_accounting_incomplete is True
    assert pos.unpriced_fees == {"BTC": -1e308}
    before = service.snapshot_for_checkpoint(_SHARD)

    second_event = cast(
        VenueEventRow,
        dict(_fill(2))
        | {
            "exec_id": "E-rebate-2",
            "trade_id": "T-rebate-2",
            "fill_size": 1e308,
            "cum_fill_size": 1e308,
            "fill_price": 0.1,
            "fee": 0.0,
            "fee_asset": "USD",
        },
    )
    with pytest.raises(UnusableFillAmountError):
        service.apply_venue_event(second_event)
    assert (
        service.snapshot_for_checkpoint(_SHARD)
        | {
            "checkpoint_at": before["checkpoint_at"],
            "last_venue_event_at": before["last_venue_event_at"],
        }
        == before
    )


def test_futures_sub_unit_multiplier_vwap_and_realized_pnl_stay_finite() -> None:
    """Keep sub-unit-multiplier futures VWAP and realized close P&L finite in live and replay.

    Given: Kraken Futures fills with linear contract multiplier 0.1 whose unscaled
        products exceed float max while scaled economics stay finite,
    When: two 1e150 @ 1e158 buys add together, and a 1e150 @ 1e159 long closes at 1e158,
    Then: both TradingEngineService and TradeService produce finite 1e158 entry and
        finite -9e307 realized P&L without overflow.
    """
    mult = Decimal("0.1")
    fut_shard = f"kraken_futures.BTC-USD-PERP.live.w{_WALLET[-12:]}"

    engine_vwap, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES, instrument="BTC-USD-PERP")
    for idx in (1, 2):
        buy_fill = _execution(1e150, 1e158, 0.0).model_copy(
            update={
                "trade_id": f"E-vwap-{idx}",
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "BTC-USD-PERP",
                "size": 1e150,
            }
        )
        assert engine_vwap.apply_fill(buy_fill, contract_size=mult) is True
    assert engine_vwap.position_qty == 2e150
    assert engine_vwap.entry_price == pytest.approx(1e158)
    assert engine_vwap.portfolio.positions["BTC-USD-PERP"].average_price == pytest.approx(1e158)
    assert math.isfinite(engine_vwap.portfolio.cash)
    assert math.isfinite(engine_vwap.portfolio.turnover)

    service_vwap = TradeService()
    for idx in (1, 2):
        service_vwap.apply_venue_event(
            cast(
                VenueEventRow,
                dict(_fill(idx))
                | {
                    "shard_key": fut_shard,
                    "exchange": ExchangeEnum.KRAKEN_FUTURES,
                    "instrument": "BTC-USD-PERP",
                    "exec_id": f"E-vwap-{idx}",
                    "trade_id": f"T-vwap-{idx}",
                    "fill_size": 1e150,
                    "cum_fill_size": 1e150,
                    "fill_price": 1e158,
                    "fee": 0.0,
                    "linear_contract_size": mult,
                },
            )
        )
    replay_vwap = service_vwap.get_position(fut_shard)
    assert replay_vwap.position_qty == 2e150
    assert replay_vwap.entry_price == pytest.approx(1e158)

    engine_close, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES, instrument="BTC-USD-PERP")
    open_fill = _execution(1e150, 1e159, 0.0).model_copy(
        update={
            "trade_id": "E-close-1",
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "size": 1e150,
        }
    )
    close_fill = _execution(1e150, 1e158, 0.0).model_copy(
        update={
            "trade_id": "E-close-2",
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "side": TradeSideEnum.SELL,
            "size": 1e150,
        }
    )
    assert engine_close.apply_fill(open_fill, contract_size=mult) is True
    assert engine_close.apply_fill(close_fill, contract_size=mult) is True
    assert engine_close.position_qty == 0.0
    assert engine_close.entry_price is None
    assert engine_close.portfolio.positions["BTC-USD-PERP"].realized_pnl == pytest.approx(-9e307)

    service_close = TradeService()
    service_close.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "shard_key": fut_shard,
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "BTC-USD-PERP",
                "exec_id": "E-close-1",
                "trade_id": "T-close-1",
                "fill_size": 1e150,
                "cum_fill_size": 1e150,
                "fill_price": 1e159,
                "fee": 0.0,
                "linear_contract_size": mult,
            },
        )
    )
    service_close.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(2))
            | {
                "shard_key": fut_shard,
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "instrument": "BTC-USD-PERP",
                "exec_id": "E-close-2",
                "trade_id": "T-close-2",
                "side": "sell",
                "fill_size": 1e150,
                "cum_fill_size": 1e150,
                "fill_price": 1e158,
                "fee": 0.0,
                "linear_contract_size": mult,
            },
        )
    )
    replay_close = service_close.get_position(fut_shard)
    assert replay_close.position_qty == 0.0
    assert replay_close.entry_price is None
    assert replay_close.realized_pnl == pytest.approx(-9e307)


def test_post_fill_scalar_overflows_refuse_without_mutating_engine_or_trade_service() -> None:
    """Reject post-fill turnover, cash, realized P&L, unpriced fee and dust-reset overflows.

    Given: live engines and TradeService shards near float limits across turnover,
        realized P&L, unpriced fees and superseded spot dust,
    When: a fill would push any post-fill scalar non-finite,
    Then: UnusableFillAmountError is raised and every pre-fill field remains untouched.
    """
    engine, _ = _make_engine(exchange="kraken")
    first = _execution(1e154, 1e154, 0.0).model_copy(update={"trade_id": "E-turn-1", "size": 1e154})
    assert engine.apply_fill(first) is True
    second = _execution(1e154, 1e154, 0.0).model_copy(
        update={"trade_id": "E-turn-2", "side": TradeSideEnum.SELL, "size": 1e154}
    )
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(second)
    assert engine.position_qty == 1e154
    assert "E-turn-2" not in engine.seen_exec_ids

    dust_qty = SPOT_POOL_DUST_QUANTITY / 2.0
    dust_engine, _ = _make_engine(exchange="kraken")
    dust_fill = _execution(dust_qty, 100.0, 0.0).model_copy(
        update={"trade_id": "E-dust-1", "size": dust_qty}
    )
    assert dust_engine.apply_fill(dust_fill, spot_financing="spot") is True
    dust_engine.portfolio.turnover = 1e308
    overflow_margin = _execution(1e154, 1e154, 0.0).model_copy(
        update={"trade_id": "E-dust-ovf", "size": 1e154}
    )
    with pytest.raises(UnusableFillAmountError):
        dust_engine.apply_fill(overflow_margin, spot_financing="margin")
    assert dust_engine.position_qty == pytest.approx(dust_qty)
    assert dust_engine.pool_spot_financing == "spot"
    assert "E-dust-ovf" not in dust_engine.seen_exec_ids
    dust_engine.portfolio.turnover = 0.0
    valid_margin = _execution(2.0, 100.0, 0.0).model_copy(
        update={"trade_id": "E-dust-ok", "size": 2.0}
    )
    assert dust_engine.apply_fill(valid_margin, spot_financing="margin") is True
    assert dust_engine.position_qty == 2.0
    assert dust_engine.pool_spot_financing == "margin"
    partial_reduce = _execution(1.0, 105.0, 0.0).model_copy(
        update={"trade_id": "E-dust-reduce", "side": TradeSideEnum.SELL, "size": 1.0}
    )
    assert dust_engine.apply_fill(partial_reduce, spot_financing="margin") is True
    assert dust_engine.position_qty == 1.0
    assert dust_engine.entry_price == 100.0

    service = TradeService()
    service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "E-svc-1",
                "trade_id": "T-svc-1",
                "fill_size": 1e154,
                "cum_fill_size": 1e154,
                "fill_price": 1e154,
                "fee": 0.0,
            },
        )
    )
    before_turn = service.snapshot_for_checkpoint(_SHARD)
    with pytest.raises(UnusableFillAmountError):
        service.apply_venue_event(
            cast(
                VenueEventRow,
                dict(_fill(2))
                | {
                    "exec_id": "E-svc-2",
                    "trade_id": "T-svc-2",
                    "side": "sell",
                    "fill_size": 1e154,
                    "cum_fill_size": 1e154,
                    "fill_price": 1e154,
                    "fee": 0.0,
                },
            )
        )
    assert (
        service.snapshot_for_checkpoint(_SHARD)
        | {
            "checkpoint_at": before_turn["checkpoint_at"],
            "last_venue_event_at": before_turn["last_venue_event_at"],
        }
        == before_turn
    )

    fee_service = TradeService()
    fee_service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "E-ufee-1",
                "trade_id": "T-ufee-1",
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 1e308,
                "fee_asset": "EUR",
            },
        )
    )
    before_fee = fee_service.snapshot_for_checkpoint(_SHARD)
    with pytest.raises(UnusableFillAmountError):
        fee_service.apply_venue_event(
            cast(
                VenueEventRow,
                dict(_fill(2))
                | {
                    "exec_id": "E-ufee-2",
                    "trade_id": "T-ufee-2",
                    "fill_size": 1.0,
                    "cum_fill_size": 1.0,
                    "fill_price": 100.0,
                    "fee": 1e308,
                    "fee_asset": "EUR",
                },
            )
        )
    assert (
        fee_service.snapshot_for_checkpoint(_SHARD)
        | {
            "checkpoint_at": before_fee["checkpoint_at"],
            "last_venue_event_at": before_fee["last_venue_event_at"],
        }
        == before_fee
    )

    pnl_service = TradeService()
    pnl_service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "E-pnl-1",
                "trade_id": "T-pnl-1",
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 0.0,
            },
        )
    )
    pnl_service._shards[_SHARD].position.realized_pnl = 1.7976931348623157e308
    before_pnl = pnl_service.snapshot_for_checkpoint(_SHARD)
    with pytest.raises(UnusableFillAmountError):
        pnl_service.apply_venue_event(
            cast(
                VenueEventRow,
                dict(_fill(2))
                | {
                    "exec_id": "E-pnl-2",
                    "trade_id": "T-pnl-2",
                    "side": "sell",
                    "fill_size": 1.0,
                    "cum_fill_size": 1.0,
                    "fill_price": 1e308,
                    "fee": 0.0,
                },
            )
        )
    assert (
        pnl_service.snapshot_for_checkpoint(_SHARD)
        | {
            "checkpoint_at": before_pnl["checkpoint_at"],
            "last_venue_event_at": before_pnl["last_venue_event_at"],
        }
        == before_pnl
    )


def test_trade_service_superseded_spot_dust_refuses_overflow_then_resets() -> None:
    """Keep superseded spot dust intact on post-fill overflow and reset it on valid fill.

    Given: a TradeService Kraken Spot shard holding dust under spot financing,
    When: an overflowing margin fill is refused and a valid margin fill then arrives,
    Then: the refused fill leaves dust and financing intact, and the valid fill resets dust.
    """
    dust_qty = SPOT_POOL_DUST_QUANTITY / 2.0
    dust_service = TradeService()
    dust_service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "E-svc-dust-1",
                "trade_id": "T-svc-dust-1",
                "fill_size": dust_qty,
                "cum_fill_size": dust_qty,
                "fill_price": 100.0,
                "fee": 0.0,
                "spot_financing": "spot",
            },
        )
    )
    dust_service._shards[_SHARD].turnover = 1e308
    with pytest.raises(UnusableFillAmountError):
        dust_service.apply_venue_event(
            cast(
                VenueEventRow,
                dict(_fill(2))
                | {
                    "exec_id": "E-svc-dust-ovf",
                    "trade_id": "T-svc-dust-ovf",
                    "fill_size": 1e154,
                    "cum_fill_size": 1e154,
                    "fill_price": 1e154,
                    "fee": 0.0,
                    "spot_financing": "margin",
                },
            )
        )
    assert dust_service.get_position(_SHARD).position_qty == pytest.approx(dust_qty)
    assert dust_service._shards[_SHARD].pool_spot_financing == "spot"
    dust_service._shards[_SHARD].turnover = 0.0
    dust_service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(3))
            | {
                "exec_id": "E-svc-dust-ok",
                "trade_id": "T-svc-dust-ok",
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "fill_price": 100.0,
                "fee": 0.0,
                "spot_financing": "margin",
            },
        )
    )
    assert dust_service.get_position(_SHARD).position_qty == 1.0
    assert dust_service._shards[_SHARD].pool_spot_financing == "margin"


def test_portfolio_can_apply_fill_covers_close_flip_reset_and_overflow_branches() -> None:
    """Exercise every PortfolioTracker.can_apply_fill preview branch without mutation.

    Given: a PortfolioTracker across open, flip, close, reset_position and overflow states,
    When: can_apply_fill evaluates candidate fills,
    Then: valid fills return True, overflowing fills return False, and tracker state stays intact.
    """
    tracker = PortfolioTracker(cash=10000.0)
    buy_input = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.BUY,
        fill_size=1.0,
        fill_price=100.0,
        fee=0.0,
        fee_asset="USD",
    )
    buy_booking = resolve_fill_booking(buy_input)
    assert tracker.can_apply_fill(buy_input, buy_booking) is True
    tracker.update_fill("BTC-USD", "buy", 1.0, 100.0, fee=0.0)

    flip_input = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.SELL,
        fill_size=2.0,
        fill_price=110.0,
        fee=0.0,
        fee_asset="USD",
    )
    flip_booking = resolve_fill_booking(flip_input)
    assert tracker.can_apply_fill(flip_input, flip_booking) is True
    assert tracker.can_apply_fill(flip_input, flip_booking, reset_position=True) is True
    assert tracker.positions["BTC-USD"].quantity == 1.0

    tracker.positions["BTC-USD"].unpriced_fees["EUR"] = 1e308
    ufee_input = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.BUY,
        fill_size=1.0,
        fill_price=100.0,
        fee=1e308,
        fee_asset="EUR",
    )
    ufee_booking = resolve_fill_booking(ufee_input)
    assert tracker.can_apply_fill(ufee_input, ufee_booking) is False
    assert tracker.positions["BTC-USD"].unpriced_fees["EUR"] == 1e308

    tracker.positions["BTC-USD"].unpriced_fees.clear()
    tracker.cash = -1e308
    big_buy = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.BUY,
        fill_size=1e154,
        fill_price=1e154,
        fee=0.0,
        fee_asset="USD",
    )
    big_booking = resolve_fill_booking(big_buy)
    assert tracker.can_apply_fill(big_buy, big_booking) is False

    short_tracker = PortfolioTracker(cash=10000.0)
    short_tracker.update_fill("BTC-USD", "sell", 1.0, 100.0, fee=0.0)
    close_short = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.BUY,
        fill_size=1.0,
        fill_price=90.0,
        fee=0.0,
        fee_asset="USD",
    )
    close_short_booking = resolve_fill_booking(close_short)
    assert short_tracker.can_apply_fill(close_short, close_short_booking) is True
    assert short_tracker.positions["BTC-USD"].quantity == -1.0

    short_tracker.positions["BTC-USD"].quantity = -1e308
    add_short = FillBookingInput(
        instrument="BTC-USD",
        exchange="kraken",
        side=TradeSideEnum.SELL,
        fill_size=1e308,
        fill_price=0.1,
        fee=0.0,
        fee_asset="USD",
    )
    add_short_booking = resolve_fill_booking(add_short)
    assert short_tracker.can_apply_fill(add_short, add_short_booking) is False

    bad_booking = resolve_fill_booking(buy_input)
    object.__setattr__(bad_booking, "signed_quantity", math.inf)
    assert tracker.can_apply_fill(buy_input, bad_booking) is False


def test_dominant_added_leg_vwap_and_valid_sell_base_rebate_preserve_inventory() -> None:
    """Avoid VWAP cancellation on dominant added legs and honor finite SELL base rebates.

    Given: a 1 @ 1e16 position scaled by 1e17 @ 1, plus a spot margin SELL of
        1e308 @ 0.1 with a -9e307 BTC base rebate (and a +9e307 BTC positive fee),
    When: booked through both TradingEngineService and TradeService,
    Then: VWAP converges to 1.1 (never 0.0), the finite SELL base rebate reduces the
        booked delta to -1e307 with 9e306 realized P&L credit, and an overflowing
        positive SELL base fee routes to unpriced_fees while booking -1e308.
    """
    engine, _ = _make_engine(exchange="kraken")
    assert engine.apply_fill(_execution(1.0, 1e16, 0.0).model_copy(update={"trade_id": "V1"}))
    assert engine.apply_fill(_execution(1e17, 1.0, 0.0).model_copy(update={"trade_id": "V2"}))
    assert engine.entry_price == pytest.approx(1.1)
    assert engine.portfolio.positions["BTC-USD"].average_price == pytest.approx(1.1)

    vwap_svc = TradeService()
    vwap_svc.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {"exec_id": "V1", "trade_id": "TV1", "fill_size": 1.0, "fill_price": 1e16},
        )
    )
    vwap_svc.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(2))
            | {"exec_id": "V2", "trade_id": "TV2", "fill_size": 1e17, "fill_price": 1.0},
        )
    )
    assert vwap_svc.get_position(_SHARD).entry_price == pytest.approx(1.1)

    sell_engine, _ = _make_engine(exchange="kraken")
    sell_rebate = _execution(1e308, 0.1, -9e307).model_copy(
        update={
            "trade_id": "S-rebate",
            "side": TradeSideEnum.SELL,
            "fee_asset": "BTC",
            "size": 1e308,
        }
    )
    assert sell_engine.apply_fill(sell_rebate, spot_financing="margin") is True
    assert sell_engine.position_qty == pytest.approx(-1e307)
    assert sell_engine.portfolio.positions["BTC-USD"].fee_accounting_incomplete is False
    assert sell_engine.portfolio.positions["BTC-USD"].realized_pnl == pytest.approx(9e306)

    sell_svc = TradeService()
    sell_svc.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "S-rebate",
                "trade_id": "TS-rebate",
                "side": "sell",
                "fill_size": 1e308,
                "cum_fill_size": 1e308,
                "fill_price": 0.1,
                "fee": -9e307,
                "fee_asset": "BTC",
                "spot_financing": "margin",
            },
        )
    )
    sell_pos = sell_svc.get_position(_SHARD)
    assert sell_pos.position_qty == pytest.approx(-1e307)
    assert sell_pos.fee_accounting_incomplete is False
    assert sell_pos.realized_pnl == pytest.approx(9e306)

    pos_fee_booking = resolve_fill_booking(
        FillBookingInput(
            instrument="BTC-USD",
            exchange="kraken",
            side=TradeSideEnum.SELL,
            fill_size=1e308,
            fill_price=0.1,
            fee=9e307,
            fee_asset="BTC",
        )
    )
    assert pos_fee_booking.signed_quantity == -1e308
    assert pos_fee_booking.fee_unpriced is True
    assert pos_fee_booking.unpriced_fee_amount == 9e307


async def test_live_and_shadow_agree_at_float_max_and_abort_before_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep live and shadow close P&L unified and block shadow overflow before mutation.

    Given: a futures short at 1.0000000000000007 closed at 1.0 with multiplier 0.1
        against float-max prior realized P&L, plus a coordinator whose TradeService
        shadow has saturated turnover while its live engine does not,
    When: both direct fill paths and _handle_execution_fill execute,
    Then: both projections reject the float-max close identically, and the coordinator
        refuses shadow overflow before mutating engine state or appending booked fills.
    """
    mult = Decimal("0.1")
    fut_shard = f"kraken_futures.BTC-USD-PERP.live.w{_WALLET[-12:]}"
    engine, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES, instrument="BTC-USD-PERP")
    engine.position_qty = -1.45e308
    engine.entry_price = 1.0000000000000007
    engine.portfolio.set_contract_multiplier("BTC-USD-PERP", mult)
    engine.portfolio.positions["BTC-USD-PERP"] = engine.portfolio.positions.setdefault(
        "BTC-USD-PERP",
        engine.portfolio._clone_position_for_preview("BTC-USD-PERP", reset_position=False),
    )
    engine.portfolio.positions["BTC-USD-PERP"].quantity = -1.45e308
    engine.portfolio.positions["BTC-USD-PERP"].average_price = 1.0000000000000007
    engine.portfolio.positions["BTC-USD-PERP"].realized_pnl = sys.float_info.max
    close_fill = _execution(1.45e308, 1.0, 0.0).model_copy(
        update={
            "trade_id": "E-boundary-close",
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "size": 1.45e308,
        }
    )
    with pytest.raises(UnusableFillAmountError):
        engine.apply_fill(close_fill, contract_size=mult)
    assert engine.position_qty == -1.45e308

    service = TradeService()
    shard = service._get_or_create_shard(fut_shard)
    shard.position.position_qty = -1.45e308
    shard.position.entry_price = 1.0000000000000007
    shard.position.realized_pnl = sys.float_info.max
    close_event = cast(
        VenueEventRow,
        dict(_fill(10))
        | {
            "shard_key": fut_shard,
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "BTC-USD-PERP",
            "exec_id": "E-boundary-close",
            "trade_id": "T-boundary-close",
            "fill_size": 1.45e308,
            "cum_fill_size": 1.45e308,
            "fill_price": 1.0,
            "fee": 0.0,
            "linear_contract_size": mult,
        },
    )
    assert service.can_apply_venue_event(close_event) is False
    assert (
        service.can_apply_venue_event(
            cast(VenueEventRow, dict(_fill(11)) | {"event_type": "order_terminal"})
        )
        is True
    )
    _assert_stale_event_checks_duplicate(service, shard, close_event)

    coord = _coord_with_events(monkeypatch, [])
    live, _ = _make_engine(exchange="kraken")
    live._shard_key = _SHARD
    live.wallet_public_id = _WALLET
    coord.trade_service._get_or_create_shard(_SHARD).turnover = 1e308
    coord._trusted_recovery_shards.add(_SHARD)
    monkeypatch.setattr(coord, "_find_engine_for_fill", Mock(return_value=live))
    monkeypatch.setattr(
        coord, "_engine_fill_with_durable_alias", AsyncMock(side_effect=lambda f, _e, _v: f)
    )
    booked_stub = {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "client_order_id": "cid-1",
        "exec_key": "E-shadow-ovf",
        "quantity": 1e154,
        "shard_key": _SHARD,
        "booked_at": datetime.now(UTC),
    }
    monkeypatch.setattr(coord, "_admit_live_booking", AsyncMock(return_value=(True, booked_stub)))
    monkeypatch.setattr(coord, "_resolve_spot_fill_financing", AsyncMock())
    hold = AsyncMock()
    monkeypatch.setattr(coord, "_hold_unusable_fill", hold)

    shadow_ovf_fill = _execution(1e154, 1e154, 0.0).model_copy(
        update={"trade_id": "E-shadow-ovf", "size": 1e154}
    )
    await coord._handle_execution_fill(_TOPIC, shadow_ovf_fill)

    hold.assert_awaited_once()
    assert hold.await_args is not None
    assert hold.await_args.args == (live, shadow_ovf_fill)
    assert live.position_qty == 0.0
    assert not live.seen_exec_ids
    assert _SHARD not in coord._unbooked_fills
    assert coord.trade_service.get_position(_SHARD).position_qty == 0.0

    cast(AsyncMock, coord.repository).get_instrument_spec = AsyncMock(return_value=None)
    missing_spec_event = cast(
        VenueEventRow,
        dict(_fill(15)) | {"exchange": ExchangeEnum.KRAKEN_FUTURES, "instrument": "UNLISTED-PERP"},
    )
    await coord._enrich_futures_multipliers([missing_spec_event])
    assert missing_spec_event.get("linear_contract_size") is None


def _assert_stale_event_checks_duplicate(
    service: TradeService, shard: ShardState, close_event: VenueEventRow
) -> None:
    """Confirm stale event IDs return True only when already recorded as duplicates."""
    shard.last_venue_event_id = 12
    assert service.can_apply_venue_event(close_event) is False
    shard.seen_exec_ids["E-boundary-close"] = None
    assert service.can_apply_venue_event(close_event) is True


def test_engine_and_shadow_agree_when_increment_rounds_out_of_quantity() -> None:
    """Update weighted entry on same-side fills even when float quantity does not grow.

    Given: a long 1e16 @ 1.0 position in TradingEngineService, PortfolioTracker,
        and TradeService,
    When: a same-side BUY fill of 1.0 @ 1e16 is applied,
    Then: all three projections keep qty=1e16 and update entry price to ~2.0.
    """
    engine, _ = _make_engine(exchange="kraken")
    engine.portfolio.cash = 1e30
    open_fill = _execution(1e16, 1.0, 0.0).model_copy(
        update={"trade_id": "E-round-1", "size": 1e16}
    )
    add_fill = _execution(1.0, 1e16, 0.0).model_copy(update={"trade_id": "E-round-2", "size": 1e16})
    engine.apply_fill(open_fill)
    engine.apply_fill(add_fill)

    service = TradeService(initial_cash=1e30)
    service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(1))
            | {
                "exec_id": "E-round-1",
                "trade_id": "T-round-1",
                "fill_size": 1e16,
                "cum_fill_size": 1e16,
                "fill_price": 1.0,
                "fee": 0.0,
            },
        )
    )
    service.apply_venue_event(
        cast(
            VenueEventRow,
            dict(_fill(2))
            | {
                "exec_id": "E-round-2",
                "trade_id": "T-round-2",
                "fill_size": 1.0,
                "cum_fill_size": 1e16,
                "fill_price": 1e16,
                "fee": 0.0,
            },
        )
    )
    shadow = service.get_position(_SHARD)
    assert engine.position_qty == 1e16
    assert shadow.position_qty == 1e16
    assert engine.entry_price == pytest.approx(2.0)
    assert engine.portfolio.positions["BTC-USD"].average_price == pytest.approx(2.0)
    assert shadow.entry_price == pytest.approx(2.0)


def test_fill_amounts_accept_finite_scaled_notional_and_base_rebate_units() -> None:
    """Reject only genuinely non-finite final amounts, not unneeded intermediates.

    Given: a linear futures fill .001 @ 1e308 with multiplier 10 (whose raw
        price*multiplier overflows while scaled size and notional are finite)
        and a spot sell 1e308 @ 0.99 with -9e307 BTC rebate vs USD quote fee,
    When: fill_amounts_are_usable evaluates each fill with its unit context,
    Then: the finite scaled futures fill and finite base-rebate sell pass,
        while overflowing quote fees and overflowing scaled size fail.
    """
    assert fill_amounts_are_usable(0.001, 1e308, 0.0, multiplier=Decimal("10")) is True
    assert fill_amounts_are_usable(0.001, 1e308, 0.0, multiplier=10.0) is True
    assert fill_amounts_are_usable(1e308, 1.0, 0.0, multiplier=Decimal("10")) is False
    assert fill_amounts_are_usable(1e308, 1e308, 0.0, multiplier=Decimal("2")) is False
    assert (
        fill_amounts_are_usable(
            1e308,
            0.99,
            -9e307,
            context=FillUsabilityContext(
                instrument="BTC-USD",
                exchange=ExchangeEnum.KRAKEN,
                side="sell",
                fee_asset="BTC",
            ),
        )
        is True
    )
    assert (
        fill_amounts_are_usable(
            1e308,
            0.99,
            -9e307,
            context=FillUsabilityContext(
                instrument="BTC-USD",
                exchange=ExchangeEnum.KRAKEN,
                side="sell",
                fee_asset="USD",
            ),
        )
        is False
    )


async def test_live_futures_missing_historical_terms_holds_shard_before_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail closed before booking when a live futures fill lacks historical terms.

    Given: a live Kraken Futures fill whose event-time multiplier lookup misses,
    When: _handle_execution_fill processes it,
    Then: it holds the affected shard before _admit_live_booking and returns cleanly.
    """
    coord = _coord_with_events(monkeypatch, [])
    fut_shard = f"kraken_futures.UNLISTED-PERP.live.w{_WALLET[-12:]}"
    fut_engine, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES)
    fut_engine.instrument = "UNLISTED-PERP"
    fut_engine._shard_key = fut_shard
    fut_engine.wallet_public_id = _WALLET
    admit = AsyncMock()
    hold = AsyncMock()
    monkeypatch.setattr(coord, "_find_engine_for_fill", Mock(return_value=fut_engine))
    monkeypatch.setattr(coord, "_admit_live_booking", admit)
    monkeypatch.setattr(coord, "_hold_unusable_fill", hold)
    cast(AsyncMock, coord.repository).get_instrument_public_id_by_symbol = AsyncMock(
        return_value=None
    )
    fut_fill = _execution(1.0, 100.0, 0.0).model_copy(
        update={
            "exchange": ExchangeEnum.KRAKEN_FUTURES,
            "instrument": "UNLISTED-PERP",
            "trade_id": "E-fut-miss",
            "size": 1.0,
        }
    )
    await coord._handle_execution_fill(
        "orders.events.kraken_futures.UNLISTED-PERP.executed", fut_fill
    )
    hold.assert_awaited_once()
    admit.assert_not_awaited()
    assert fut_engine.position_qty == 0.0


async def test_execution_replay_missing_futures_terms_quarantines_only_affected_shard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Quarantine only the affected shard when execution replay lacks futures terms.

    Given: a Kraken Futures execution replay bucket whose historical contract
        multiplier lookup misses on _resolve_contract_fill_units,
    When: _sound_execution_replay_events runs,
    Then: it records failure for that shard and returns None instead of raising.
    """
    coord = _coord_with_events(monkeypatch, [])
    fut_shard = f"kraken_futures.MISSING-PERP.live.w{_WALLET[-12:]}"
    fut_engine, _ = _make_engine(exchange=ExchangeEnum.KRAKEN_FUTURES)
    fut_engine.instrument = "MISSING-PERP"
    fut_engine._shard_key = fut_shard
    fut_engine.wallet_public_id = _WALLET
    failure = AsyncMock()
    monkeypatch.setattr(coord, "_record_recovery_shard_failure", failure)
    monkeypatch.setattr(coord, "_enrich_futures_multipliers", AsyncMock())
    monkeypatch.setattr(
        coord, "_resolve_contract_fill_units", AsyncMock(side_effect=ValueError("missing terms"))
    )
    replay_row = {
        "exchange": ExchangeEnum.KRAKEN_FUTURES,
        "instrument": "MISSING-PERP",
        "client_order_id": "cid-miss",
        "exchange_order_id": "native-miss",
        "exec_id": "E-miss",
        "trade_id": "T-miss",
        "side": "buy",
        "status": "filled",
        "price": 100.0,
        "size": 1.0,
        "fee": 0.0,
        "fee_asset": "USD",
        "executed_at": datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
        "timestamp": datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
        "wallet_public_id": _WALLET,
    }
    result = await coord._sound_execution_replay_events(
        fut_engine, [cast(ExecutionRow, replay_row)], _WALLET
    )
    assert result is None
    failure.assert_awaited_once_with(
        fut_shard,
        durable_wallet_public_id=_WALLET,
        anchor=replay_row["timestamp"],
        candidate_anchors=(replay_row["timestamp"],),
    )
