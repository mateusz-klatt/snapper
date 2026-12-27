"""Regression tests for snapper#1102: a cash purchase that arrives after its sale.

A lost private stream can deliver a filled purchase after the manual sale of the
same coins. The position, the entry price and the result must then match the
venue, or the shard must be held. Sales of coins that Snapper never bought
(snapper#670) keep their treatment.
"""

import json
import math
import random
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from itertools import permutations
from pathlib import Path
from typing import NamedTuple
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import CheckpointRecoveryContext
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.oneshot_roundtrip.evidence import _fee_assets
from snapper.application.portfolio.cash_fill_log import CASH_FILL_LOG_LIMIT
from snapper.application.portfolio.cash_fill_log import UNKNOWN_CASH_FILL_LOG
from snapper.application.portfolio.cash_fill_log import CashFillLog
from snapper.application.portfolio.cash_fill_log import UnprovenFillOrderError
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import UNKNOWN_FILL_TIME_PAYLOAD
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import FillWindow
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.fill_aliases import resolve_live_fill_event
from snapper.application.trade.spot_financing_admission import _FillWitness
from snapper.application.trade.spot_financing_admission import _replay_fills
from snapper.application.trade.trade_service import FillProjection
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.data.models import Base
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors.base import _fee_breakdown_payload
from snapper.messaging.executors.base import _parse_fee_breakdown_payload
from snapper.messaging.schemas.data import ExecutionData

_WALLET = "019d0000-0000-7000-8000-000000001102"
_START = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
_SHARD = compute_shard_key(
    instrument="BTC-EUR",
    exchange=ExchangeEnum.KRAKEN,
    mode=ExecutionModeEnum.LIVE,
    wallet_public_id=_WALLET,
    strategy_tag=None,
)
_CASH = 10_000.0


class _Fill(NamedTuple):
    """One synthetic fill.

    ``minute`` is the time stamped on it. For a corrective or aggregated fill the
    order was created at ``created`` and Snapper recorded the fill at ``recorded``.
    """

    minute: int | None
    side: str
    size: float
    price: float
    fee: float = 0.0
    fee_asset: str = "EUR"
    financing: SpotFillFinancing | None = "spot"
    corrective: bool = False
    created: int | None = None
    recorded: int | None = None
    order: str | None = None

    @property
    def payload(self) -> str:
        """Return the stored payload, marked when the time doesn't date the fill."""
        if self.recorded is None:
            return "[]"
        by = _START + timedelta(minutes=self.recorded)
        return json.dumps([{"executed_by": by.isoformat()}])

    def order_id(self, number: int) -> str:
        """Return the order id, which holds the creation time when that is known."""
        if self.created is None:
            return self.order or f"cid-{number}"
        moment = _START + timedelta(minutes=self.created)
        digits = f"{int(moment.timestamp() * 1000):012x}"
        return f"{digits[:8]}-{digits[8:]}-7000-8000-{number:012x}"

    def trade_id(self, number: int) -> str:
        """Return the native trade id, or the synthetic id of a corrective fill."""
        return f"recon-{number}" if self.corrective else f"trade-{number}"

    @property
    def at(self) -> datetime | None:
        """Return the venue time of the fill."""
        return None if self.minute is None else _START + timedelta(minutes=self.minute)


class _Book(NamedTuple):
    """Position, entry price, result and cash after a sequence of fills."""

    quantity: float
    entry: float | None
    realized: float
    cash: float


def _event(
    event_id: int, fill: _Fill, *, exchange: str = ExchangeEnum.KRAKEN, shard_key: str = _SHARD
) -> VenueEventRow:
    """Build the durable venue event of one fill."""
    event: VenueEventRow = {
        "id": event_id,
        "public_id": f"ve-{event_id}",
        "timestamp": _START,
        "session_id": "s-1102",
        "sequence_id": event_id,
        "event_type": "fill_observed",
        "shard_key": shard_key,
        "wallet_public_id": _WALLET,
        "command_public_id": None,
        "exchange": exchange,
        "instrument": "BTC-EUR",
        "mode": "live",
        "exchange_order_id": f"order-{event_id}",
        "client_order_id": fill.order_id(event_id),
        "venue_client_id": None,
        "side": fill.side,
        "status": "filled",
        "fill_price": fill.price,
        "fill_size": fill.size,
        "cum_fill_size": fill.size,
        "fee": fill.fee,
        "fee_asset": fill.fee_asset,
        "exec_id": f"exec-{event_id}",
        "trade_id": fill.trade_id(event_id),
        "payload_json": fill.payload,
        "error": None,
        "venue_timestamp": fill.at,
        "received_at": _START + timedelta(hours=1, minutes=event_id),
    }
    if fill.financing is not None:
        event["spot_financing"] = fill.financing
    return event


def _engine() -> TradingEngineService:
    """Build an offline live Kraken Spot engine."""
    socket = MagicMock()
    socket.send = AsyncMock()
    return TradingEngineService(
        "BTC-EUR",
        socket,
        risk=RiskEvaluator(RiskConfigModel(max_drawdown=0.5, max_leverage=5.0)),
        cfg=EngineConfigModel(initial_cash=_CASH),
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=_WALLET,
        repository=MagicMock(spec=SQLAlchemyRepository),
    )


def _apply_to_engine(engine: TradingEngineService, number: int, fill: _Fill) -> None:
    """Apply one fill to the live engine."""
    engine.apply_fill(
        ExecutionData(
            public_id=f"exec-{number}",
            timestamp=_START,
            session_id="s-1102",
            sequence_id=number,
            trade_id=fill.trade_id(number),
            exchange_order_id=f"order-{number}",
            client_order_id=fill.order_id(number),
            instrument="BTC-EUR",
            exchange=ExchangeEnum.KRAKEN,
            side="buy" if fill.side == "buy" else "sell",
            size=fill.size,
            price=fill.price,
            last_size=fill.size,
            last_price=fill.price,
            fee=fill.fee,
            fee_asset=fill.fee_asset,
            status=FillStatusEnum.FILLED,
            executed_at=fill.at,
            wallet_public_id=_WALLET,
        ),
        spot_financing=fill.financing,
        venue_payload=fill.payload,
    )


def _engine_book(fills: Sequence[_Fill]) -> _Book:
    """Fold fills through the live engine in arrival order."""
    engine = _engine()
    for number, fill in enumerate(fills, start=1):
        _apply_to_engine(engine, number, fill)
    held = engine.portfolio.positions["BTC-EUR"]
    assert held.quantity == pytest.approx(engine.position_qty, abs=1e-12)
    return _Book(engine.position_qty, engine.entry_price, held.realized_pnl, engine.portfolio.cash)


def _project(fills: Sequence[_Fill], exchange: str = ExchangeEnum.KRAKEN) -> FillProjection:
    """Fold fills through the TradeService projection in arrival order."""
    return TradeService(_CASH).project_fill_state_from_events(
        [_event(number, fill, exchange=exchange) for number, fill in enumerate(fills, start=1)]
    )


def _shadow_book(fills: Sequence[_Fill], exchange: str = ExchangeEnum.KRAKEN) -> _Book:
    """Return the book of the TradeService projection."""
    state = _project(fills, exchange)
    return _Book(state["position_qty"], state["entry_price"], state["realized_pnl"], state["cash"])


def _assert_same_book(actual: _Book, expected: _Book) -> None:
    """Compare two books within float rounding."""
    assert actual.quantity == pytest.approx(expected.quantity, abs=1e-12)
    assert actual.realized == pytest.approx(expected.realized, abs=1e-9)
    assert actual.cash == pytest.approx(expected.cash, abs=1e-9)
    if expected.entry is None:
        assert actual.entry is None
    else:
        assert actual.entry == pytest.approx(expected.entry, abs=1e-9)


@pytest.mark.parametrize(
    "arrival",
    [
        pytest.param(
            [
                _Fill(3, "sell", 0.00006, 90_100.0, 0.02159),
                _Fill(1, "buy", 0.00006, 90_000.0, 0.0216),
            ],
            id="reported-case",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 1.0, 150.0, 0.3),
                _Fill(1, "buy", 0.4, 100.0, 0.1),
                _Fill(2, "buy", 0.6, 110.0, 0.2),
            ],
            id="purchase-in-two-fills",
        ),
        pytest.param(
            [
                _Fill(4, "sell", 0.4, 150.0, 0.1),
                _Fill(5, "sell", 0.6, 160.0, 0.1),
                _Fill(1, "buy", 1.0, 100.0, 0.2),
            ],
            id="sale-in-two-fills",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 0.6, 160.0),
                _Fill(4, "sell", 0.4, 150.0),
                _Fill(1, "buy", 1.0, 100.0),
            ],
            id="sales-arrive-in-reverse",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(5, "sell", 2.0, 150.0),
                _Fill(2, "buy", 1.0, 130.0),
            ],
            id="earlier-lot-everything-sold",
        ),
        pytest.param(
            [_Fill(5, "sell", 1.0, 150.0), _Fill(1, "buy", 1.5, 100.0)],
            id="rest-of-the-purchase-stays-open",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 0.999, 150.0, 0.2),
                _Fill(1, "buy", 1.0, 100.0, 0.001, "BTC"),
            ],
            id="fee-in-base-asset",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 1.0, 150.0),
                _Fill(6, "buy", 0.5, 140.0),
                _Fill(1, "buy", 1.0, 100.0),
            ],
            id="new-purchase-before-the-late-one",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(26, "sell", 1.0, 120.0),
                _Fill(20, "sell", 1.0, 110.0),
                _Fill(21, "buy", 1.0, 105.0),
            ],
            id="two-round-trips-with-a-late-sale",
        ),
        pytest.param(
            [_Fill(10, "buy", 2.0, 100.0), _Fill(1, "sell", 2.0, 90.0)],
            id="late-sale-of-external-coins",
        ),
        pytest.param(
            [
                _Fill(2, "buy", 1.0, 100.0),
                _Fill(3, "sell", 1.0, 110.0),
                _Fill(4, "sell", 0.5, 120.0),
                _Fill(1, "buy", 1.0, 80.0),
            ],
            id="late-purchase-from-an-earlier-cycle",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 1.0, 250.0),
                _Fill(2, "buy", 1.0, 200.0),
                _Fill(1, "buy", 1.0, 100.0),
            ],
            id="older-purchase-after-the-sale-was-settled",
        ),
        pytest.param(
            [
                _Fill(5, "sell", 1.0, 350.0),
                _Fill(1, "buy", 1.0, 200.0),
                _Fill(3, "sell", 1.0, 250.0),
            ],
            id="older-sale-after-a-newer-one-was-settled",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(5, "sell", 2.0, 150.0),
                _Fill(2, "buy", 2.0, 130.0),
            ],
            id="mixed-lots",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(2, "buy", 1.0, 120.0),
                _Fill(4, "sell", 1.0, 150.0),
                _Fill(3, "sell", 1.0, 140.0),
            ],
            id="nothing-exceeds-the-inventory",
        ),
    ],
)
def test_late_purchase_gives_the_same_book_as_the_venue_order(arrival: list[_Fill]) -> None:
    """Quantity, entry, result and cash don't depend on when the purchase arrived.

    Given: Cash fills whose purchase arrives after the sale it paid for,
    When: The live engine and the shadow projection fold them as they arrive,
    Then: Both agree with the fold of the same fills in venue order.
    """
    expected = _shadow_book(sorted(arrival, key=lambda fill: fill.minute or 0))
    _assert_same_book(_shadow_book(arrival), expected)
    _assert_same_book(_engine_book(arrival), expected)


@pytest.mark.parametrize(
    ("arrival", "quantity"),
    [
        pytest.param(
            [_Fill(1, "sell", 1.0, 150.0), _Fill(2, "buy", 0.5, 100.0)], 0.5, id="later-purchase"
        ),
        pytest.param(
            [_Fill(2, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0, financing="margin")],
            0.5,
            id="margin-purchase",
        ),
        pytest.param(
            [_Fill(2, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0, financing="unknown")],
            0.5,
            id="unproven-purchase",
        ),
    ],
)
def test_sale_of_external_coins_keeps_its_treatment(arrival: list[_Fill], quantity: float) -> None:
    """A purchase that isn't proven to precede the sale is new inventory.

    Given: A cash sale of coins that Snapper never bought,
    When: A later or differently financed purchase follows,
    Then: The whole purchase opens a position at its own price, as before.
    """
    for book in (_shadow_book(arrival), _engine_book(arrival)):
        assert book.quantity == pytest.approx(quantity)
        assert book.entry == pytest.approx(100.0)
        assert book.realized == pytest.approx(0.0)


def test_every_arrival_order_gives_the_book_of_the_venue_order() -> None:
    """No arrival order of dated cash fills changes the book.

    Given: Forty reproducible sets of up to four fills, with external coins among them,
    When: Both planes fold every arrival order of every set,
    Then: Quantity, entry, result and cash equal the fold in venue order.
    """
    source = random.Random(1102)
    for _ in range(40):
        fills = [
            _Fill(
                minute,
                source.choice(["buy", "sell"]),
                source.choice([0.5, 1.0, 1.5]),
                source.choice([90.0, 100.0, 110.0, 130.0]),
                source.choice([0.0, 0.1]),
            )
            for minute in range(1, source.choice([3, 4, 5]))
        ]
        expected = _shadow_book(fills)
        for arrival in permutations(fills):
            _assert_same_book(_shadow_book(arrival), expected)
            _assert_same_book(_engine_book(arrival), expected)


def _naive_fold(order: Sequence[_Fill]) -> tuple[float, float, float]:
    """Return quantity, cost and result of cash fills booked in the given order."""
    quantity = cost = realized = 0.0
    for fill in order:
        if fill.side == "buy":
            quantity, cost = quantity + fill.size, cost + fill.size * fill.price
            continue
        sold = min(quantity, fill.size)
        average = cost / quantity if quantity > 1e-9 else 0.0
        realized += sold * (fill.price - average)
        quantity, cost = quantity - sold, cost - sold * average
    return round(quantity, 6), round(cost, 6), round(realized, 6)


def _possible_books(fills: Sequence[_Fill]) -> set[tuple[float, float, float]]:
    """Fold every order that the known times allow."""
    ranges = [
        (
            (fill.minute or 0, fill.minute or 0)
            if fill.recorded is None
            else (fill.created or 0, fill.recorded)
        )
        for fill in fills
    ]
    return {
        _naive_fold([fills[index] for index in order])
        for order in permutations(range(len(fills)))
        if all(
            ranges[later][1] >= ranges[earlier][0]
            for place, earlier in enumerate(order)
            for later in order[place + 1 :]
        )
    }


def test_an_accepted_book_is_the_only_possible_one() -> None:
    """Fills with unproven times are booked only when every possible order agrees.

    Given: Reproducible sets of four fills, some with only a range of time,
    When: Both planes fold them, in a random arrival order,
    Then: They agree on what to refuse, and an accepted book is the only possible one.
    """
    source = random.Random(1104)
    outcomes = {"refused": 0, "accepted": 0, "ambiguous": 0}
    for _ in range(1500):
        fills: list[_Fill] = []
        for minute in source.sample(range(1, 12), 4):
            side, size = source.choice(["buy", "sell"]), source.choice([0.5, 1.0, 1.5])
            fill = _Fill(minute, side, size, source.choice([90.0, 100.0, 130.0]))
            if source.random() < 0.4:
                width = source.choice([1, 3])
                fill = fill._replace(corrective=True, created=minute, recorded=minute + width)
            fills.append(fill)
        books = _possible_books(fills)
        outcomes["ambiguous"] += len(books) > 1
        try:
            shadow = _shadow_book(fills)
        except UnprovenFillOrderError:
            outcomes["refused"] += 1
            with pytest.raises(UnprovenFillOrderError):
                _engine_book(fills)
            continue
        outcomes["accepted"] += 1
        _assert_same_book(_engine_book(fills), shadow)
        assert len(books) == 1
        quantity, cost, realized = books.pop()
        assert shadow.quantity == pytest.approx(quantity, abs=1e-6)
        assert shadow.quantity * (shadow.entry or 0.0) == pytest.approx(cost, abs=1e-5)
        assert shadow.realized == pytest.approx(realized, abs=1e-5)
    assert min(outcomes.values()) > 100


_BUSY = [_Fill(minute, "buy", 0.1, 100.0) for minute in range(2, CASH_FILL_LOG_LIMIT + 3)]
_UNPROVEN = [
    pytest.param([_Fill(1, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0)], id="same-time"),
    pytest.param(
        [_Fill(2, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0, corrective=True)],
        id="corrective-purchase",
    ),
    pytest.param(
        [_Fill(2, "sell", 1.0, 150.0, corrective=True), _Fill(3, "buy", 0.5, 100.0)],
        id="corrective-sale",
    ),
    pytest.param(
        [_Fill(2, "sell", 1.0, 150.0), _Fill(3, "buy", 0.5, 100.0, created=1, recorded=3)],
        id="purchase-that-absorbed-a-missed-one",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 1.0, 100.0, corrective=True, created=0, recorded=4),
            _Fill(5, "sell", 1.0, 150.0),
            _Fill(3, "sell", 0.5, 140.0),
        ],
        id="older-fill-meets-a-corrective-one",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 0.5, 100.0),
            _Fill(5, "sell", 1.0, 150.0),
            _Fill(4, "sell", 0.5, 140.0, corrective=True),
        ],
        id="corrective-sale-after-one-that-exceeded-the-inventory",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 1.0, 100.0),
            _Fill(3, "buy", 1.0, 110.0),
            _Fill(1, "sell", 0.5, 150.0),
        ],
        id="older-fill-with-the-time-of-another-side",
    ),
    pytest.param(
        [_Fill(20, "buy", 1.0, 100.0, recorded=20), _Fill(10, "sell", 1.0, 110.0)],
        id="sale-while-an-undated-purchase-may-have-filled",
    ),
    pytest.param(
        [_Fill(1, "buy", 1.0, 100.0), _Fill(2, "buy", 1.0, 200.0), _Fill(2, "sell", 1.0, 250.0)],
        id="same-time-without-excess",
    ),
    pytest.param(
        [_Fill(1, "buy", 1.0, 100.0), _Fill(2, "sell", 1.0, 250.0), _Fill(2, "buy", 1.0, 200.0)],
        id="same-time-with-the-sale-first",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 1.0, 100.0),
            _Fill(5, "sell", 1.0, 150.0),
            _Fill(3, "sell", 1.0, 140.0, corrective=True, created=2, recorded=6),
        ],
        id="two-sales-compete-for-one-purchase",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 1.0, 100.0),
            _Fill(3, "sell", 0.5, 140.0, corrective=True, created=2, recorded=6),
            _Fill(3, "sell", 0.5, 130.0, corrective=True, created=2, recorded=6),
            _Fill(5, "sell", 0.5, 150.0),
        ],
        id="three-sales-compete-for-one-purchase",
    ),
    pytest.param(
        [_Fill(1, "buy", 1.0, 100.0), _Fill(2, "sell", 1.0, 150.0), _Fill(2, "sell", 1.0, 250.0)],
        id="two-orders-sell-one-purchase-at-the-same-time",
    ),
    pytest.param(
        [_Fill(90, "buy", 0.1, 100.0, recorded=90), *_BUSY[:-1], _Fill(80, "sell", 0.1, 100.0)],
        id="undated-purchase-left-the-kept-fills",
    ),
    pytest.param(
        [
            _Fill(1, "buy", 1.0, 100.0),
            *[_Fill(2, "sell", 0.02, 110.0, order="one-sale")] * (CASH_FILL_LOG_LIMIT + 1),
            _Fill(2, "sell", 1.0, 250.0, order="one-sale"),
        ],
        id="higher-bid-after-the-first-parts-left-the-kept-fills",
    ),
    pytest.param([*_BUSY, _Fill(1, "buy", 0.1, 100.0)], id="older-than-the-kept-fills"),
    pytest.param(
        [_Fill(5, "buy", 1.0, 100.0, financing="margin"), _Fill(3, "sell", 1.0, 100.0)],
        id="other-financing",
    ),
    pytest.param(
        [
            _Fill(4, "buy", 1.0, 100.0, financing="margin"),
            _Fill(5, "sell", 1.0, 110.0, financing="margin"),
            _Fill(3, "buy", 1.0, 100.0),
        ],
        id="older-than-a-closed-margin-position",
    ),
]


@pytest.mark.parametrize("arrival", _UNPROVEN)
def test_fill_with_an_unproven_place_is_refused(arrival: list[_Fill]) -> None:
    """A result that depends on an unproven order of fills is held, not guessed.

    Given: Fills whose last one has no provable place among the booked ones,
    When: The engine and the shadow projection see that last fill,
    Then: Both refuse it and nothing changes.
    """
    with pytest.raises(AmbiguousSpotFinancingError):
        _shadow_book(arrival)
    engine = _engine()
    for number, fill in enumerate(arrival[:-1], start=1):
        _apply_to_engine(engine, number, fill)
    before = (engine.position_qty, engine.portfolio.cash, engine.cash_fill_log)
    with pytest.raises(AmbiguousSpotFinancingError):
        _apply_to_engine(engine, len(arrival), arrival[-1])
    assert (engine.position_qty, engine.portfolio.cash, engine.cash_fill_log) == before


@pytest.mark.parametrize(
    "arrival",
    [
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(3, "sell", 1.0, 150.0, corrective=True, created=2, recorded=4),
            ],
            id="corrective-sale",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0, corrective=True, created=0, recorded=2),
                _Fill(3, "sell", 1.0, 150.0),
            ],
            id="corrective-purchase",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0, corrective=True, created=1, recorded=2),
                _Fill(4, "sell", 1.0, 150.0, corrective=True, created=3, recorded=5),
            ],
            id="both-legs-corrective",
        ),
        pytest.param(
            [
                _Fill(4, "sell", 1.0, 150.0),
                _Fill(1, "buy", 1.0, 100.0, corrective=True, created=1, recorded=2),
            ],
            id="corrective-purchase-arrives-last",
        ),
        pytest.param(
            [_Fill(3, "buy", 1.0, 100.0, recorded=3), _Fill(4, "sell", 1.0, 150.0)],
            id="aggregated-purchase",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0),
                _Fill(3, "sell", 0.5, 160.0, corrective=True, created=2, recorded=4),
                _Fill(3, "sell", 0.5, 140.0, corrective=True, created=2, recorded=4),
            ],
            id="two-corrective-parts-within-the-inventory",
        ),
        pytest.param(
            [
                _Fill(1, "buy", 1.0, 100.0, financing="margin"),
                _Fill(2, "sell", 1.0, 150.0, financing="margin"),
                _Fill(4, "buy", 1.0, 100.0),
                _Fill(5, "sell", 1.0, 100.0),
            ],
            id="cash-after-margin",
        ),
    ],
)
def test_ordinary_recovery_is_not_held(arrival: list[_Fill]) -> None:
    """A missing time holds nothing while the arrival order explains the position.

    Given: A round trip in which one leg came from recovery, or changed financing,
    When: Both planes fold it,
    Then: They end flat with the full result.
    """
    for book in (_shadow_book(arrival), _engine_book(arrival)):
        assert book.quantity == pytest.approx(0.0)
        assert book.realized == pytest.approx(50.0)


def test_sale_at_several_prices_takes_the_highest_bid_first() -> None:
    """Parts of one sale share a time, and external coins may be among them.

    Given: A purchase of 1.0 and one sale of 1.5 that fills at two prices at once,
    When: The parts arrive in either order,
    Then: The part at the higher price is sold from the inventory first.
    """
    purchase = _Fill(1, "buy", 1.0, 100.0)
    parts = [_Fill(2, "sell", 0.75, price, order="one-sale") for price in (150.0, 140.0)]
    for arrival in ([purchase, *parts], [purchase, *reversed(parts)]):
        for book in (_shadow_book(arrival), _engine_book(arrival)):
            assert book.quantity == pytest.approx(0.0)
            assert book.realized == pytest.approx(0.75 * 50.0 + 0.25 * 40.0)


def test_one_order_with_more_fills_than_the_log_keeps() -> None:
    """Many fills at one moment don't exhaust the log.

    Given: One purchase, then one sale, that each fill in more parts than the log
        keeps, all at once,
    When: Both planes fold the parts,
    Then: Every part is booked.
    """
    count = CASH_FILL_LOG_LIMIT + 6
    parts = [_Fill(1, "buy", 0.1, 100.0)] * count
    for book in (_shadow_book(parts), _engine_book(parts)):
        assert book.quantity == pytest.approx(0.1 * count)
    parts += [_Fill(2, "sell", 0.1, 110.0, order="one-sale")] * count
    for book in (_shadow_book(parts), _engine_book(parts)):
        assert book.quantity == pytest.approx(0.0)
        assert book.realized == pytest.approx(0.1 * count * 10.0)


def test_undated_sales_of_external_coins_are_not_held() -> None:
    """Sales alone can't change a position, whatever their order.

    Given: A sale of external coins that recovery reports in two undated parts,
    When: Both planes fold them,
    Then: They stay flat without a result.
    """
    parts = [_Fill(1, "sell", size, 150.0, corrective=True) for size in (0.1, 0.2)]
    for book in (_shadow_book(parts), _engine_book(parts)):
        assert (book.quantity, book.realized) == (0.0, 0.0)


def test_position_without_known_fills_takes_only_newer_ones() -> None:
    """A restored position whose fills weren't read can't be reordered.

    Given: An engine with a position and no log of its fills,
    When: A newer purchase and then an older sale arrive,
    Then: The purchase is averaged in, and the sale is refused.
    """
    engine = _engine()
    _apply_to_engine(engine, 1, _Fill(1, "buy", 1.0, 100.0))
    engine.cash_fill_log = UNKNOWN_CASH_FILL_LOG
    _apply_to_engine(engine, 2, _Fill(5, "buy", 1.0, 120.0))
    assert engine.entry_price == pytest.approx(110.0)
    with pytest.raises(UnprovenFillOrderError):
        _apply_to_engine(engine, 3, _Fill(3, "sell", 1.0, 130.0))


def test_repeated_delivery_changes_nothing() -> None:
    """A repeated fill neither settles a sale twice nor opens a position.

    Given: A sale and the late purchase that settles it,
    When: Both arrive again,
    Then: The shard stays flat with the same cash.
    """
    fills = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0)]
    service = TradeService(_CASH)
    for number, fill in enumerate(fills, start=1):
        service.apply_venue_event(_event(number, fill))
    for number, fill in enumerate(fills, start=1):
        service.apply_venue_event({**_event(number, fill), "id": number + 10})
    assert math.isclose(service.get_position(_SHARD).position_qty, 0.0, abs_tol=1e-12)
    engine = _engine()
    for _ in range(2):
        for number, fill in enumerate(fills, start=1):
            _apply_to_engine(engine, number, fill)
    assert math.isclose(engine.position_qty, 0.0, abs_tol=1e-12)
    assert engine.portfolio.cash == pytest.approx(_CASH + 50.0)


def test_other_venues_keep_their_rules() -> None:
    """The rule needs Kraken's proof of a cash fill, so other venues don't get it.

    Given: A sale and an earlier purchase that arrives after it,
    When: The polled cash venue and the paper venue fold them,
    Then: Neither keeps a log. Paper nets both fills, and the cash venue
        books the purchase as new inventory, as before.
    """
    fills = [
        _Fill(3, "sell", 1.0, 150.0, financing=None),
        _Fill(1, "buy", 1.0, 100.0, financing=None),
    ]
    for exchange, quantity in ((ExchangeEnum.WALUTOMAT, 1.0), (ExchangeEnum.PAPER, 0.0)):
        assert _project(fills[:1], exchange).get("cash_fill_log") == CashFillLog()
        assert _shadow_book(fills, exchange).quantity == pytest.approx(quantity)


@pytest.mark.parametrize("missing", [None, datetime(2026, 12, 26)])
def test_only_an_aware_venue_time_dates_a_fill(missing: datetime | None) -> None:
    """A missing or naive time proves nothing.

    Given: A native execution id and no usable time,
    When: The window of the fill is read,
    Then: It is open, while an aware time of the same fill is exact.
    """
    assert fill_window(None, ("exec-1", None), None, missing) == FillWindow()
    exact = fill_window(None, ("exec-1", None), None, _START)
    assert exact == FillWindow(_START, _START)


@pytest.mark.parametrize(
    ("order_id", "payload", "earliest", "latest"),
    [
        pytest.param(
            _Fill(0, "buy", 1.0, 1.0, created=0).order_id(1),
            _Fill(0, "buy", 1.0, 1.0, recorded=1).payload,
            _START - timedelta(seconds=5),
            _START + timedelta(seconds=65),
            id="both-bounds",
        ),
        pytest.param("ffffffff-ffff-7000-8000-000000000001", None, None, None, id="no-such-year"),
        pytest.param(None, '[{"executed_by": "soon"}]', None, None, id="unreadable-mark"),
        pytest.param(None, '[{"executed_by": "2026-12-26T12:00:00"}]', None, None, id="naive-mark"),
        pytest.param(
            _Fill(0, "buy", 1.0, 1.0, created=2).order_id(1),
            _Fill(0, "buy", 1.0, 1.0, recorded=1).payload,
            None,
            None,
            id="inverted-window",
        ),
        pytest.param(None, '{"executed_by": 1}', None, None, id="payload-is-no-list"),
        pytest.param(None, '["executed_by"]', None, None, id="mark-is-no-object"),
    ],
)
def test_window_of_a_corrective_fill(
    order_id: str | None, payload: str | None, earliest: datetime | None, latest: datetime | None
) -> None:
    """A corrective fill was executed after its order and before its record.

    Given: The order id and the stored payload of a corrective fill,
    When: Its window is read,
    Then: It has both bounds with a margin for the clocks, and is open where one is unknown.
    """
    window = fill_window(order_id, ("recon-1",), payload, _START)
    assert window == FillWindow(earliest or FillWindow().earliest, latest or FillWindow().latest)


def test_stored_fill_that_absorbed_another_is_marked() -> None:
    """The mark on an aggregated row changes neither reader of its fees.

    Given: A frame for 0.4 that is stored or published as 1.0, or states no quantity,
    When: Its payload is written and both fee readers parse it,
    Then: The row is marked, dates nothing and still states its fee.
    """
    frame = ExecutionUpdate(
        order_id="order-1",
        exec_type="trade",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=_START,
        last_qty=0.4,
        fees=[ExecutionFeeBreakdown("EUR", 0.01, "0.010")],
    )
    exact = FillWindow(_START, _START)
    payload = _fee_breakdown_payload(frame, 1.0)
    assert fill_window(None, ("exec-1",), _fee_breakdown_payload(frame, 0.4), _START) == exact
    for unproven in (
        payload,
        _fee_breakdown_payload(frame, 0.4, 1.0),
        _fee_breakdown_payload(replace(frame, last_qty=None), 0.4, 0.4),
        _fee_breakdown_payload(replace(frame, exec_id="recon-1"), 0.4, 0.4),
    ):
        assert '"executed_by"' in unproven
        assert fill_window(None, ("exec-1",), unproven, _START) != exact
    assert _fee_assets(payload) == ["EUR"]
    assert _parse_fee_breakdown_payload(payload) == [ExecutionFeeBreakdown("EUR", 0.01, "0.010")]
    assert len(json.loads(payload)) == 2


def test_admission_replay_agrees_with_the_position() -> None:
    """The financing check sees the same position as the books.

    Given: Stored cash fills whose purchase arrived after the sale,
    When: The admission replays them, with the whole purchase sold, with a rest, and
        with an unproven time,
    Then: The pool is flat, holds the rest, and refuses new orders.
    """

    def replay(fills: Sequence[_Fill], duplicate: _Fill | None = None) -> tuple[float, str]:
        """Replay fills with one cash order witness each and optional redelivery."""
        numbered = list(enumerate(fills, start=1))
        if duplicate is not None:
            numbered.append((len(numbered), duplicate))
        rows = [
            VenueEvent(
                exec_id=f"exec-{number}",
                client_order_id=fill.order_id(number),
                side=fill.side,
                fill_size=fill.size,
                fill_price=fill.price,
                fee=fill.fee,
                fee_asset=fill.fee_asset,
                venue_timestamp=fill.at,
                payload_json=fill.payload,
            )
            for number, fill in numbered
        ]
        witnesses = [
            _FillWitness(
                wallet_public_id=_WALLET,
                exchange="kraken",
                instrument="BTC-EUR",
                mode="live",
                client_order_id=fill.order_id(number),
                command_public_id=None,
                leverage=None,
            )
            for number, fill in enumerate(fills, start=1)
        ]
        return _replay_fills(rows, witnesses, (_WALLET, "kraken", "BTC-EUR", "live"))

    late = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0)]
    unproven = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0, recorded=3)]
    rest = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.5, 100.0)]
    assert replay(late) == (0.0, "flat")
    assert replay(rest) == (0.5, "spot")
    assert replay(unproven) == (0.0, "conflict")
    exact = _Fill(3, "buy", 1.0, 100.0, created=1)
    ranged = exact._replace(recorded=4)
    assert replay([exact], duplicate=ranged) == (0.0, "conflict")
    assert replay([ranged], duplicate=exact) == (0.0, "conflict")
    assert replay([ranged], duplicate=ranged._replace(recorded=5)) == (1.0, "spot")


async def _seed(repo: SQLAlchemyRepository, fills: Sequence[_Fill]) -> list[VenueEventRow]:
    """Store fills with their cash commands and return the durable events."""
    async with repo.session() as session, session.begin():
        for number, fill in enumerate(fills, start=1):
            event = _event(number, fill)
            clock = {"timestamp": _START, "session_id": "s-1102", "sequence_id": number}
            session.add(
                TradeCommand(
                    **clock,
                    command_type="create",
                    shard_key=_SHARD,
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    instrument="BTC-EUR",
                    mode="live",
                    strategy_id="manual",
                    client_order_id=event["client_order_id"],
                    venue_client_id=event["client_order_id"],
                    side=fill.side,
                    order_type="limit",
                    quantity=fill.size,
                    price=fill.price,
                    leverage=None,
                    status="filled",
                    origin="live",
                    created_at=_START,
                )
            )
            session.add(
                VenueEvent(
                    **clock,
                    event_type="fill_observed",
                    shard_key=_SHARD,
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    instrument="BTC-EUR",
                    mode="live",
                    client_order_id=event["client_order_id"],
                    side=fill.side,
                    status="filled",
                    fill_price=fill.price,
                    fill_size=fill.size,
                    cum_fill_size=fill.size,
                    fee=fill.fee,
                    fee_asset=fill.fee_asset,
                    exec_id=event["exec_id"],
                    trade_id=event["trade_id"],
                    payload_json=fill.payload,
                    venue_timestamp=fill.at,
                    received_at=event["received_at"],
                )
            )
    return await repo.get_venue_events_after(_SHARD, 0)


def _checkpoint(fills: Sequence[_Fill], watermark: int) -> TradeProjectionCheckpointRow:
    """Build the checkpoint that the trader wrote after the given fills."""
    state = _project(fills)
    seen = ", ".join(f'"{alias}"' for alias in state["seen_exec_ids"])
    return {
        "public_id": "cp-1102",
        "shard_key": _SHARD,
        "wallet_public_id": _WALLET,
        "operator_public_id": None,
        "projection_calc_version": PROJECTION_CALC_VERSION,
        "position_qty": state["position_qty"],
        "entry_price": state["entry_price"],
        "position_opened_at": state["position_opened_at"],
        "cash": state["cash"],
        "peak_equity": _CASH,
        "realized_pnl": state["realized_pnl"],
        "turnover": state["turnover"],
        "last_venue_event_id": watermark,
        "last_venue_event_at": _START,
        "open_command_ids": None,
        "seen_exec_ids": f"[{seen}]",
        "checkpoint_at": _START,
        "session_id": "s-1102",
    }


_CONTEXT = CheckpointRecoveryContext(
    shard_key=_SHARD,
    exchange=ExchangeEnum.KRAKEN,
    instrument="BTC-EUR",
    mode="live",
    strategy_tag=None,
    wallet_public_id=_WALLET,
)


def _repository(path: Path) -> SQLAlchemyRepository:
    """Create an isolated repository with the full schema."""
    schema = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(schema)
    schema.dispose()
    return SQLAlchemyRepository(f"sqlite+aiosqlite:///{path}")


def _coordinator(repo: SQLAlchemyRepository) -> TraderCoordinator:
    """Build an offline coordinator whose books start with the test cash."""
    coord = TraderCoordinator()
    coord.repository = repo
    coord.trade_service = TradeService(_CASH)
    coord.msg_publisher = MagicMock(tracker=Mock(session_id="s-1102"))
    return coord


@pytest.mark.asyncio
@pytest.mark.parametrize("stopped_after", [1, 2])
async def test_restart_between_the_sale_and_the_late_purchase(
    tmp_path: Path, stopped_after: int
) -> None:
    """A restart doesn't lose the sale that waits for its purchase.

    Given: A checkpoint written after the sale, or after both fills,
    When: The coordinator restores it, checks it against the whole history, and
        a late purchase comes with the delta or live afterwards,
    Then: The restored state is certain and both books end flat.
    """
    fills = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0)]
    repo = _repository(tmp_path / "restart.db")
    try:
        events = await _seed(repo, fills)
        coord = _coordinator(repo)
        delta = events[stopped_after:]
        await coord._resolve_spot_fill_financing(delta)
        checkpoint = _checkpoint(fills[:stopped_after], events[stopped_after - 1]["id"])
        assert await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, delta)
        assert await coord._checkpoint_fill_evidence_certain(_SHARD, _WALLET, checkpoint)
        position = coord.trade_service.get_position(_SHARD)
        assert position.position_qty == pytest.approx(0.0)
        assert position.realized_pnl == pytest.approx(50.0)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_purchase_that_arrives_live_after_the_restart(tmp_path: Path) -> None:
    """The engine that a restart rebuilds still knows the uncovered sale.

    Given: A checkpoint after the sale and no purchase in the history yet,
    When: The coordinator certifies the state, restores the engine, and the
        purchase then arrives live,
    Then: The engine stays flat and books the result.
    """
    repo = _repository(tmp_path / "live.db")
    try:
        sale = _Fill(3, "sell", 1.0, 150.0)
        events = await _seed(repo, [sale])
        coord = _coordinator(repo)
        checkpoint = _checkpoint([sale], events[0]["id"])
        assert await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, [])
        assert await coord._checkpoint_fill_evidence_certain(_SHARD, _WALLET, checkpoint)
        engine = _engine()
        coord._restore_engine_from_shard(engine, _SHARD, "BTC-EUR")
        _apply_to_engine(engine, 2, _Fill(1, "buy", 1.0, 100.0))
        assert engine.position_qty == pytest.approx(0.0)
        assert engine.portfolio.positions["BTC-EUR"].realized_pnl == pytest.approx(50.0)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_restart_holds_an_unproven_purchase(tmp_path: Path) -> None:
    """A restart holds the shard when the place of a fill isn't proven.

    Given: A checkpoint after a sale of external coins,
    When: The delta holds a purchase that absorbed a missed one, on two restarts in a row,
    Then: Each restart refuses the restore and holds the shard.
    """
    fills = [_Fill(5, "sell", 1.0, 150.0), _Fill(6, "buy", 1.0, 130.0, created=4, recorded=6)]
    repo = _repository(tmp_path / "unproven.db")
    try:
        events = await _seed(repo, fills)
        checkpoint = _checkpoint(fills[:1], events[0]["id"])
        for _ in range(2):
            coord = _coordinator(repo)
            delta = [event.copy() for event in events[1:]]
            await coord._resolve_spot_fill_financing(delta)
            assert not await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, delta)
            assert coord._refuse_failed_recovery_shard(_SHARD)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_restart_between_two_round_trips(tmp_path: Path) -> None:
    """A restart keeps what is needed to put later arrivals in order.

    Given: Two round trips whose first sale and second purchase arrive last,
    When: The coordinator restores a checkpoint from before those two and replays them,
    Then: The state is certain, flat, and has the result of the venue order.
    """
    fills = [
        _Fill(1, "buy", 1.0, 100.0),
        _Fill(26, "sell", 1.0, 120.0),
        _Fill(20, "sell", 1.0, 110.0),
        _Fill(21, "buy", 1.0, 105.0),
    ]
    repo = _repository(tmp_path / "trips.db")
    try:
        events = await _seed(repo, fills)
        coord = _coordinator(repo)
        delta = events[2:]
        await coord._resolve_spot_fill_financing(delta)
        checkpoint = _checkpoint(fills[:2], events[1]["id"])
        assert await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, delta)
        assert await coord._checkpoint_fill_evidence_certain(_SHARD, _WALLET, checkpoint)
        position = coord.trade_service.get_position(_SHARD)
        assert position.position_qty == pytest.approx(0.0)
        assert position.realized_pnl == pytest.approx(25.0)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_checkpoint_with_a_phantom_position_is_not_trusted(tmp_path: Path) -> None:
    """A checkpoint from before this rule can't bring back a position that isn't there.

    Given: The books of an earlier release, which kept the late purchase open,
    When: The coordinator compares them with the whole fill history,
    Then: The check fails and the node doesn't certify its positions.
    """
    fills = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0)]
    repo = _repository(tmp_path / "phantom.db")
    try:
        events = await _seed(repo, fills)
        coord = _coordinator(repo)
        checkpoint = _checkpoint(fills, events[1]["id"])
        checkpoint["position_qty"] = 1.0
        checkpoint["entry_price"] = 100.0
        checkpoint["realized_pnl"] = 0.0
        assert await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, [])
        assert not await coord._checkpoint_fill_evidence_certain(_SHARD, _WALLET, checkpoint)
        assert coord._recovery_certification_failed
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first_mark", "second_mark", "agrees"),
    [(None, 4, False), (4, None, False), (4, 5, True), (None, None, True)],
)
async def test_checkpoint_duplicate_fill_time_evidence(
    tmp_path: Path, first_mark: int | None, second_mark: int | None, agrees: bool
) -> None:
    """A matching checkpoint still requires consistent fill times across redeliveries.

    Given: Two durable observations of the same fill with a matching checkpoint,
    When: Live alias resolution and restart compare their time evidence,
    Then: Exact versus range refuses in either order, while agreeing witnesses pass.
    """
    fill = _Fill(3, "buy", 1.0, 100.0, created=1, recorded=first_mark)
    repo = _repository(tmp_path / "duplicate-time.db")
    try:
        await _seed(repo, [fill])
        async with repo.session() as session, session.begin():
            duplicate = _event(1, fill._replace(recorded=second_mark))
            session.add(
                VenueEvent(
                    timestamp=_START,
                    session_id="s-1102",
                    sequence_id=2,
                    event_type="fill_observed",
                    shard_key=_SHARD,
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    instrument="BTC-EUR",
                    mode="live",
                    client_order_id=duplicate["client_order_id"],
                    side=fill.side,
                    status="filled",
                    fill_price=fill.price,
                    fill_size=fill.size,
                    cum_fill_size=fill.size,
                    fee=fill.fee,
                    fee_asset=fill.fee_asset,
                    exec_id=duplicate["exec_id"],
                    trade_id=duplicate["trade_id"],
                    payload_json=duplicate["payload_json"],
                    venue_timestamp=fill.at,
                    received_at=duplicate["received_at"],
                )
            )
        events = await repo.get_venue_events_after(_SHARD, 0)
        coord = _coordinator(repo)
        checkpoint = _checkpoint([fill], events[0]["id"])
        assert await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, events[1:])
        assert (
            await coord._checkpoint_fill_evidence_certain(_SHARD, _WALLET, checkpoint)
        ) is agrees
        if agrees:
            assert resolve_live_fill_event(events[0], events) == events[0]
        else:
            with pytest.raises(ValueError, match="ambiguous execution alias"):
                resolve_live_fill_event(events[0], events)
            with pytest.raises(AmbiguousSpotFinancingError, match="disagree on execution time"):
                coord.trade_service.project_fill_state_from_events(events)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_rebuilt_fills_take_their_time_from_the_venue_events(tmp_path: Path) -> None:
    """A rebuild from execution rows keeps what is known about the time of a fill.

    Given: Rebuilt events of an exact fill, a corrective one, one without a durable
        event and one that isn't cash, all with the time they were stored,
    When: Their times are restored,
    Then: The first two match the durable events, the third is open, and the last is untouched.
    """
    fills = [
        _Fill(1, "buy", 1.0, 100.0),
        _Fill(3, "sell", 1.0, 150.0, corrective=True, created=2, recorded=4),
    ]
    repo = _repository(tmp_path / "rebuilt.db")
    try:
        await _seed(repo, fills)
        rebuilt = [
            _event(number, fill._replace(minute=9, recorded=None))
            for number, fill in enumerate([*fills, fills[0], fills[0]], start=1)
        ]
        rebuilt[3]["spot_financing"] = "margin"
        coord = _coordinator(repo)
        await coord._restore_cash_fill_times(_SHARD, rebuilt)
    finally:
        await repo.engine.dispose()
    assert [event["payload_json"] for event in rebuilt] == [
        fills[0].payload,
        fills[1].payload,
        UNKNOWN_FILL_TIME_PAYLOAD,
        "[]",
    ]
    assert [event["venue_timestamp"] for event in rebuilt[:2]] == [fills[0].at, fills[1].at]
    assert fill_window(None, ("exec-3",), rebuilt[2]["payload_json"], _START) == FillWindow()
    with pytest.raises(UnprovenFillOrderError):
        TradeService(_CASH).project_fill_state_from_events(rebuilt[1:3])


@pytest.mark.asyncio
@pytest.mark.parametrize("proven_first", [True, False])
async def test_rebuilt_fill_with_conflicting_events_has_no_proven_time(proven_first: bool) -> None:
    """Two durable events of one execution must agree on its time.

    Given: Events of one execution where only one is marked, in either order, and
        two equal events of another execution,
    When: The times of the rebuilt fills are restored,
    Then: The first fill gets an open range, and the second its exact time.
    """
    exact = _Fill(3, "sell", 1.0, 150.0)
    pair = [_event(1, exact), _event(1, exact._replace(recorded=3))]
    history = [*(pair if proven_first else reversed(pair)), _event(2, exact), _event(2, exact)]
    history.append({**_event(9, exact), "event_type": "order_accepted"})
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_venue_events_after = AsyncMock(return_value=history)
    rebuilt = [_event(number, exact._replace(minute=9)) for number in (1, 2)]
    await _coordinator(repo)._restore_cash_fill_times(_SHARD, rebuilt)
    assert rebuilt[0]["payload_json"] == UNKNOWN_FILL_TIME_PAYLOAD
    assert (rebuilt[1]["payload_json"], rebuilt[1]["venue_timestamp"]) == ("[]", exact.at)


@pytest.mark.asyncio
async def test_repository_without_history_has_no_log() -> None:
    """Only the SQL repository can replay the history behind a checkpoint.

    Given: A coordinator with another repository and a fill in the delta,
    When: The log of cash fills is derived,
    Then: It is unknown and nothing is read.
    """
    coord = TraderCoordinator()
    coord.repository = AsyncMock()
    fill = _Fill(1, "buy", 1.0, 100.0)
    log = await coord._checkpoint_cash_fill_log(_CONTEXT, _checkpoint([fill], 1), [_event(2, fill)])
    assert log == UNKNOWN_CASH_FILL_LOG
    coord.repository.get_venue_events_after.assert_not_awaited()
