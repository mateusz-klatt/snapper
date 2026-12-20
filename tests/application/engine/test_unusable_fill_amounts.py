"""Fills whose amounts would corrupt a position are refused before they change it."""

import math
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
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import cumulative_fill_size_is_usable
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import optional_cumulative_fill_size_is_usable
from snapper.application.portfolio.models import PortfolioTracker
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import SQLAlchemyRepository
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
        (1.4856968056713353e308, 1.1, 0.0, Decimal("1.1"), False),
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
    hold.assert_awaited_once_with(engine, fill)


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
