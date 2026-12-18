"""Fills whose amounts would corrupt a position are refused before they change it."""

import math
from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.core.types import FillStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.messaging.schemas.data import ExecutionData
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
        (None, 100.0, 0.0, False),
        (0.1, "100", 0.0, False),
        (0.1, 100.0, "0", False),
        *[(*amounts, False) for amounts in _UNUSABLE],
    ],
)
def test_amount_rule(size: object, price: object, fee: object, usable: bool) -> None:
    """Accept only amounts that keep a position finite.

    Given: a fill size, price and fee, with a rebate and a missing fee among them,
    When: the shared rule checks them,
    Then: only positive finite size and price with a finite or missing fee pass.
    """
    assert fill_amounts_are_usable(size, price, fee) is usable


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
    """Apply the same rule to durable fills.

    Given: a sound durable fill,
    When: its fee becomes NaN,
    Then: the history no longer counts as sound, so its shard is not replayed.
    """
    event = _fill(1)
    assert TraderCoordinator._fill_events_sound([event])
    event["fee"] = math.nan
    assert not TraderCoordinator._fill_events_sound([event])
