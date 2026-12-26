"""Regression tests for snapper#1102: a cash purchase that arrives after its sale.

A lost private stream can deliver a filled purchase after the manual sale of the
same coins. The position, the entry price and the result must then match the
venue, or the shard must be held. Sales of coins that Snapper never bought
(snapper#670) keep their treatment.
"""

import math
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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
from snapper.application.engine.trader import _projection_calc_version
from snapper.application.portfolio.fill_booking import FUTURES_PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import PAPER_PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import REVERIFIED_PROJECTION_CALC_VERSION
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import UnresolvedLatePurchaseError
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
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
    """One synthetic fill. ``minute`` is its venue time, ``None`` when unknown."""

    minute: int | None
    side: str
    size: float
    price: float
    fee: float = 0.0
    fee_asset: str = "EUR"
    financing: SpotFillFinancing | None = "spot"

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
        "client_order_id": f"cid-{event_id}",
        "venue_client_id": None,
        "side": fill.side,
        "status": "filled",
        "fill_price": fill.price,
        "fill_size": fill.size,
        "cum_fill_size": fill.size,
        "fee": fill.fee,
        "fee_asset": fill.fee_asset,
        "exec_id": f"exec-{event_id}",
        "trade_id": f"trade-{event_id}",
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
            trade_id=f"trade-{number}",
            exchange_order_id=f"order-{number}",
            client_order_id=f"cid-{number}",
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
            [_Fill(1, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0)], 0.5, id="same-time"
        ),
        pytest.param(
            [_Fill(2, "sell", 1.0, 150.0), _Fill(None, "buy", 0.5, 100.0)],
            0.5,
            id="purchase-without-time",
        ),
        pytest.param(
            [_Fill(None, "sell", 1.0, 150.0), _Fill(1, "buy", 0.5, 100.0)],
            0.5,
            id="sale-without-time",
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
    When: A later, simultaneous, untimed or differently financed purchase follows,
    Then: The whole purchase opens a position at its own price, as before. A
        live fill always has a venue time, so only stored events can lack one.
    """
    books = [_shadow_book(arrival)]
    if all(fill.at for fill in arrival):
        books.append(_engine_book(arrival))
    for book in books:
        assert book.quantity == pytest.approx(quantity)
        assert book.entry == pytest.approx(100.0)
        assert book.realized == pytest.approx(0.0)


_MIXED_LOTS = [
    pytest.param(
        [_Fill(1, "buy", 1.0, 100.0), _Fill(5, "sell", 2.0, 150.0), _Fill(2, "buy", 2.0, 130.0)],
        id="average-120-realized-60",
    ),
    pytest.param(
        [_Fill(1, "buy", 1.0, 100.0), _Fill(5, "sell", 2.0, 150.0), _Fill(2, "buy", 2.0, 200.0)],
        id="average-166-realized-minus-33",
    ),
    pytest.param(
        [_Fill(4, "sell", 1.0, 150.0), _Fill(5, "sell", 1.0, 150.0), _Fill(2, "buy", 3.0, 130.0)],
        id="two-sales",
    ),
    pytest.param(
        [_Fill(5, "sell", 1.0, 150.0), _Fill(6, "buy", 1.0, 140.0), _Fill(2, "buy", 2.0, 130.0)],
        id="booked-since-the-sale",
    ),
]


@pytest.mark.parametrize("arrival", _MIXED_LOTS)
def test_rest_with_an_unproven_entry_price_is_refused(arrival: list[_Fill]) -> None:
    """A rest whose average price depends on the order is held, not guessed.

    Given: Several lots, and a late purchase larger than the sale it settles,
    When: The engine and the shadow projection see the late purchase,
    Then: Both refuse it and nothing changes.
    """
    with pytest.raises(UnresolvedLatePurchaseError):
        _shadow_book(arrival)
    engine = _engine()
    for number, fill in enumerate(arrival[:-1], start=1):
        _apply_to_engine(engine, number, fill)
    before = (engine.position_qty, engine.portfolio.cash, engine.uncovered_sales)
    with pytest.raises(UnresolvedLatePurchaseError):
        _apply_to_engine(engine, len(arrival), arrival[-1])
    assert (engine.position_qty, engine.portfolio.cash, engine.uncovered_sales) == before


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


def test_other_venues_follow_their_own_rules() -> None:
    """Cash venues settle a late purchase, and venues with shorts net it anyway.

    Given: A sale and an earlier purchase that arrives after it,
    When: A cash-only venue and the paper venue fold them,
    Then: Both end flat, and only the cash venue needed an uncovered sale.
    """
    fills = [
        _Fill(3, "sell", 1.0, 150.0, financing=None),
        _Fill(1, "buy", 1.0, 100.0, financing=None),
    ]
    for exchange, uncovered in ((ExchangeEnum.WALUTOMAT, 1), (ExchangeEnum.PAPER, 0)):
        assert len(_project(fills[:1], exchange).get("uncovered_sales", ())) == uncovered
        assert _shadow_book(fills, exchange).quantity == pytest.approx(0.0)


def test_admission_replay_agrees_with_the_position() -> None:
    """The financing check sees the same position as the books.

    Given: Stored cash fills whose purchase arrived after the sale,
    When: The admission replays them, once settled and once with mixed lots,
    Then: The first pool is flat and the second refuses new orders.
    """

    def replay(fills: Sequence[_Fill]) -> tuple[float, str]:
        """Replay fills with one cash order witness each."""
        rows = [
            VenueEvent(
                exec_id=f"exec-{number}",
                client_order_id=f"cid-{number}",
                side=fill.side,
                fill_size=fill.size,
                fill_price=fill.price,
                fee=fill.fee,
                fee_asset=fill.fee_asset,
                venue_timestamp=fill.at,
            )
            for number, fill in enumerate(fills, start=1)
        ]
        witnesses = [
            _FillWitness(
                wallet_public_id=_WALLET,
                exchange="kraken",
                instrument="BTC-EUR",
                mode="live",
                client_order_id=f"cid-{number}",
                command_public_id=None,
                leverage=None,
            )
            for number in range(1, len(fills) + 1)
        ]
        return _replay_fills(rows, witnesses, (_WALLET, "kraken", "BTC-EUR", "live"))

    late = [_Fill(3, "sell", 1.0, 150.0), _Fill(1, "buy", 1.0, 100.0)]
    mixed = [
        _Fill(1, "buy", 1.0, 100.0),
        _Fill(5, "sell", 2.0, 150.0),
        _Fill(2, "buy", 2.0, 130.0),
    ]
    assert replay(late) == (0.0, "flat")
    assert replay(mixed) == (0.0, "conflict")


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
async def test_restart_holds_mixed_lots(tmp_path: Path) -> None:
    """A restart holds the shard when the late purchase can't be priced.

    Given: A checkpoint after a sale of more than the recorded lot,
    When: The delta holds an earlier, larger purchase,
    Then: The restore is refused and the shard is held.
    """
    fills = [
        _Fill(1, "buy", 1.0, 100.0),
        _Fill(5, "sell", 2.0, 150.0),
        _Fill(2, "buy", 2.0, 130.0),
    ]
    repo = _repository(tmp_path / "mixed.db")
    try:
        events = await _seed(repo, fills)
        coord = _coordinator(repo)
        delta = events[2:]
        await coord._resolve_spot_fill_financing(delta)
        checkpoint = _checkpoint(fills[:2], events[1]["id"])
        assert not await coord._restore_checkpoint_trade_service(_CONTEXT, checkpoint, delta)
        assert coord._refuse_failed_recovery_shard(_SHARD)
    finally:
        await repo.engine.dispose()


def test_only_cash_and_margin_spot_get_a_new_fold_version() -> None:
    """Paper and Futures checkpoints stay valid.

    Given: The fold changed for venues that sell cash inventory,
    When: The checkpoint version of each venue is read,
    Then: Paper and Futures keep theirs.
    """
    assert _projection_calc_version(ExchangeEnum.KRAKEN) == PROJECTION_CALC_VERSION
    assert _projection_calc_version(ExchangeEnum.WALUTOMAT) == PROJECTION_CALC_VERSION
    assert _projection_calc_version(ExchangeEnum.PAPER) == PAPER_PROJECTION_CALC_VERSION == 5
    assert _projection_calc_version(ExchangeEnum.KRAKEN_FUTURES) == FUTURES_PROJECTION_CALC_VERSION


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("version", "accruals", "watermark", "restored", "held"),
    [
        pytest.param(REVERIFIED_PROJECTION_CALC_VERSION, False, 1, False, False, id="rebuilt"),
        pytest.param(REVERIFIED_PROJECTION_CALC_VERSION, True, 1, True, False, id="reverified"),
        pytest.param(REVERIFIED_PROJECTION_CALC_VERSION, True, None, False, True, id="no-mark"),
        pytest.param(REVERIFIED_PROJECTION_CALC_VERSION - 1, True, 1, False, True, id="older"),
    ],
)
async def test_checkpoint_of_the_previous_fold_after_the_upgrade(
    version: int, accruals: bool, watermark: int | None, restored: bool, held: bool
) -> None:
    """An upgrade neither drops accruals nor holds a healthy margin shard.

    Given: A Kraken checkpoint of an earlier fold, with or without accruals,
    When: The version gate runs after the upgrade,
    Then: Without accruals the shard is rebuilt from its events. With accruals
        the previous fold is restored for the check against the whole history,
        and anything older or without a watermark is held.
    """
    coord = TraderCoordinator()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_instrument_public_id_by_symbol = AsyncMock(return_value="inst")
    repo.shard_has_any_accruals = AsyncMock(return_value=accruals)
    coord.repository = repo
    checkpoint = _checkpoint([_Fill(1, "buy", 1.0, 100.0, financing="margin")], 1)
    checkpoint["projection_calc_version"] = version
    checkpoint["last_venue_event_id"] = watermark
    assert await coord._checkpoint_version_allows_restore(_CONTEXT, checkpoint) is restored
    assert (_SHARD in coord._checkpoint_recovered_shard_keys) is held
