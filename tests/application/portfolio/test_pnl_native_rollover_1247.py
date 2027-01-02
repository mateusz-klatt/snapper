"""Regression tests for snapper#1247: Kraken Spot rollover fees in the P&L timeline.

A live leveraged Kraken Spot position pays a rollover fee every four hours.
The trader books no estimate for it, so the timeline must charge the fees
Kraken itself posted. The rows below are synthetic. Their amounts follow the
drill reported in the issue: a chart loss of EUR 0.0465 beside a venue cash
loss of EUR 0.0515, with EUR 0.0050 of rollover between them.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Literal

import pytest
from sqlalchemy import create_engine

from snapper.application.engine.service import compute_shard_key
from snapper.application.portfolio.pnl_timeline_service import PnlWalletSeriesResult
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.data.models import AccrualLedger
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.models import VenueLedgerEntry
from snapper.data.repository import SQLAlchemyRepository

_T0 = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
_WALLET = "019d0000-0000-7000-8000-000000001247"
_OBSERVATION = "019d0000-0000-7000-8000-00000000124a"
_INSTRUMENTS = {
    "XRP": "019d0000-0000-7000-8000-000000001249",
    "SOL": "019d0000-0000-7000-8000-00000000124b",
}
_SYMBOLS = {
    "XRP": "019d0000-0000-7000-8000-000000001248",
    "SOL": "019d0000-0000-7000-8000-00000000124c",
}
_OPENING = "TOPEN1-AAAAA-BBBBBB"
_SECOND_LOT = "TOPEN2-AAAAA-BBBBBB"
_SOL_OPENING = "TOPEN3-AAAAA-BBBBBB"
_CLOSING = "TCLOSE-AAAAA-BBBBBB"
_COLLECTOR_LAG = timedelta(seconds=90)
_END = _T0 + timedelta(minutes=8)


@dataclass(frozen=True, slots=True)
class _Fill:
    """One leveraged fill of ten coins."""

    trade_id: str
    side: Literal["buy", "sell"]
    price: float
    fee: float
    minute: int
    base: str = "XRP"
    mode: Literal["live", "paper"] = "live"


@dataclass(frozen=True, slots=True)
class _Posting:
    """One ledger row Kraken posted, stored by the collector 90 seconds later."""

    ledger_id: str
    at: datetime
    fee: str = "0.0020"
    refid: str = _OPENING
    asset: str = "ZEUR"
    ledger_type: str = "rollover"
    amount: str = "0.0000"
    observed_at: datetime | None = None


_ROUND_TRIP = (
    _Fill(_OPENING, "sell", 2.0000, 0.0080, 0),
    _Fill(_CLOSING, "buy", 2.0030, 0.0085, 6),
)
"""A short of ten coins that loses EUR 0.0300 on price and EUR 0.0165 on trading fees."""

_ROLLOVERS = (
    _Posting("L1247A", _T0 + timedelta(minutes=2, seconds=10), "0.0020"),
    _Posting("L1247B", _T0 + timedelta(minutes=4, seconds=40), "0.0030"),
)
"""Two rollover charges on the opening trade, EUR 0.0050 together."""


def _market_rows(base: str) -> list[Base]:
    """Build one EUR market with a flat EUR 2.00 close for every minute."""
    instrument = _INSTRUMENTS[base]
    rows: list[Base] = [
        Symbol(
            public_id=_SYMBOLS[base],
            timestamp=_T0,
            session_id="s1",
            sequence_id=1,
            native_symbol=f"{base}-EUR",
            base=base,
            quote="EUR",
            asset_type="crypto",
            created_at=_T0,
        ),
        Instrument(
            public_id=instrument,
            timestamp=_T0,
            session_id="s1",
            sequence_id=2,
            symbol_public_id=_SYMBOLS[base],
            exchange=ExchangeEnum.KRAKEN,
        ),
    ]
    rows.extend(
        Candle(
            timestamp=_T0 + timedelta(minutes=minute + 1),
            session_id="s1",
            sequence_id=100 + minute,
            instrument_public_id=instrument,
            timeframe="1m",
            open_at=_T0 + timedelta(minutes=minute),
            open=2.0,
            high=2.0,
            low=2.0,
            close=2.0,
            volume=1.0,
            source="native",
            complete=True,
        )
        for minute in range(-3, 10)
    )
    return rows


def _fill_rows(index: int, fill: _Fill) -> list[Base]:
    """Build the order, the execution and the fill witness of one leveraged fill."""
    at = _T0 + timedelta(minutes=fill.minute, seconds=30)
    order_id = f"019d0000-0000-7000-8000-0000001247{index:02d}"
    client_order_id = f"cid-1247-{index}"
    native = f"{fill.base}-EUR"
    shard_key = compute_shard_key(
        instrument=native,
        exchange=ExchangeEnum.KRAKEN,
        mode=ExecutionModeEnum(fill.mode),
        wallet_public_id=_WALLET,
        strategy_tag=None,
    )
    return [
        Order(
            public_id=order_id,
            timestamp=at,
            session_id="s1",
            sequence_id=200 + index,
            instrument_public_id=_INSTRUMENTS[fill.base],
            mode=fill.mode,
            wallet_public_id=_WALLET,
            client_order_id=client_order_id,
            created_at=at,
            side=fill.side,
            order_type="limit",
            size=10.0,
            status="filled",
            leverage=2,
        ),
        Execution(
            timestamp=at,
            session_id="s1",
            sequence_id=300 + index,
            order_public_id=order_id,
            wallet_public_id=_WALLET,
            exchange=ExchangeEnum.KRAKEN,
            mode=fill.mode,
            scope_sequence=index + 1,
            exec_id=fill.trade_id,
            trade_id=f"trade-{index}",
            side=fill.side,
            status="filled",
            price=fill.price,
            size=10.0,
            fee=fill.fee,
            fee_asset="EUR",
            executed_at=at,
        ),
        VenueEvent(
            timestamp=at,
            session_id="s1",
            sequence_id=400 + index,
            event_type="fill_observed",
            shard_key=shard_key,
            wallet_public_id=_WALLET,
            exchange=ExchangeEnum.KRAKEN,
            instrument=native,
            mode=fill.mode,
            client_order_id=client_order_id,
            side=fill.side,
            status="filled",
            fill_price=fill.price,
            fill_size=10.0,
            cum_fill_size=10.0,
            fee=fill.fee,
            fee_asset="EUR",
            exec_id=fill.trade_id,
            trade_id=f"trade-{index}",
            venue_timestamp=at,
            received_at=at,
        ),
    ]


def _stored(posting: _Posting) -> VenueLedgerEntry:
    """Build the row the margin ledger pass stores for one posting."""
    whole, microsecond = int(posting.at.timestamp()), posting.at.microsecond
    return VenueLedgerEntry(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id=posting.ledger_id,
        refid=posting.refid,
        ledger_time_text=f"{whole}.{microsecond:06d}",
        ledger_type=posting.ledger_type,
        subtype="",
        aclass="currency",
        asset=posting.asset,
        amount_text=posting.amount,
        fee_text=posting.fee,
        balance_text="100.0000",
        observed_at=posting.observed_at or posting.at + _COLLECTOR_LAG,
        observation_id=_OBSERVATION,
    )


def _estimate(minute: int, amount: float, mode: Literal["live", "paper"]) -> AccrualLedger:
    """Build the schedule estimate the trader stores for one rollover boundary."""
    at = _T0 + timedelta(minutes=minute, seconds=10)
    return AccrualLedger(
        timestamp=at,
        session_id="s1",
        sequence_id=500 + minute,
        instrument_public_id=_INSTRUMENTS["XRP"],
        wallet_public_id=_WALLET,
        mode=mode,
        accrual_type="rollover",
        accrued_at=at,
        amount=amount,
        amount_asset="EUR",
        rate=0.0002,
        notional=20.0,
        position_quantity_at_accrual=10.0,
        exchange="kraken",
    )


async def _seed(
    tmp_path: Path, fills: Sequence[_Fill], rows: Sequence[Base] = ()
) -> SQLAlchemyRepository:
    """Store both markets, the given fills and any further rows."""
    path = tmp_path / "rollover.db"
    schema = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(schema)
    schema.dispose()
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{path}")
    stored = [*_market_rows("XRP"), *_market_rows("SOL"), *rows]
    for index, fill in enumerate(fills):
        stored.extend(_fill_rows(index, fill))
    async with repo.session() as session, session.begin():
        session.add_all(stored)
    return repo


async def _series(
    repo: SQLAlchemyRepository,
    mode: Literal["live", "paper"] = "live",
    as_of: datetime = _END,
) -> PnlWalletSeriesResult:
    """Activate the wallet's timeline before the first fill and read to the end."""
    start = _T0 - timedelta(minutes=1)
    await build_wallet_pnl_series(repo, _WALLET, mode, start, start, "1m", start, "EUR")
    return await build_wallet_pnl_series(repo, _WALLET, mode, start, _END, "1m", as_of, "EUR")


async def test_timeline_charges_the_rollover_fees_kraken_posted(tmp_path: Path) -> None:
    """The chart loss equals the venue's cash loss, rollover included.

    Given: a live leveraged short that is opened and closed, and two stored
        rollover postings for its opening trade,
    When: the wallet's timeline is read past the close,
    Then: accrual P&L is minus the sum of both fees from the minute of each
        posting on, and net P&L includes them.
    """
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(posting) for posting in _ROLLOVERS])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    by_minute = {point.point_time: point for point in series.points}
    assert [point.incompleteness_reasons for point in series.points] == [()] * len(series.points)
    assert by_minute[_T0 + timedelta(minutes=2)].accrual_pnl == 0.0
    assert by_minute[_T0 + timedelta(minutes=3)].accrual_pnl == pytest.approx(-0.0020)
    assert by_minute[_T0 + timedelta(minutes=5)].accrual_pnl == pytest.approx(-0.0050)
    last = series.points[-1]
    assert last.realized_pnl == pytest.approx(-0.0300)
    assert last.fee_pnl == pytest.approx(-0.0165)
    assert last.accrual_pnl == pytest.approx(-0.0050)
    assert last.unrealized_pnl == pytest.approx(0.0)
    assert last.net_pnl == pytest.approx(-0.0515)


async def test_two_lots_and_two_instruments_are_charged_apart(tmp_path: Path) -> None:
    """Every fee lands on the instrument of its own opening trade.

    Given: two open short lots on one instrument and one open long on another,
        and one rollover posting for each opening trade, all three at the same
        instant,
    When: the wallet's timeline is read,
    Then: the first instrument carries both of its fees, the second carries its
        own, and the wallet's accrual P&L is minus the sum of the three.
    """
    at = _T0 + timedelta(minutes=4, seconds=10)
    fills = (
        _Fill(_OPENING, "sell", 2.0, 0.0, 0),
        _Fill(_SECOND_LOT, "sell", 2.0, 0.0, 1),
        _Fill(_SOL_OPENING, "buy", 2.0, 0.0, 2, "SOL"),
    )
    postings = (
        _Posting("L1", at, "0.0020"),
        _Posting("L2", at, "0.0030", _SECOND_LOT),
        _Posting("L3", at, "0.0040", _SOL_OPENING),
    )
    repo = await _seed(tmp_path, fills, [_stored(posting) for posting in postings])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    last = series.points[-1]
    accruals = {part.instrument_public_id: part.accrual_pnl for part in last.per_instrument}
    assert last.valuation_status == "complete"
    assert accruals[_INSTRUMENTS["XRP"]] == pytest.approx(-0.0050)
    assert accruals[_INSTRUMENTS["SOL"]] == pytest.approx(-0.0040)
    assert last.accrual_pnl == pytest.approx(-0.0090)
    assert last.net_pnl == pytest.approx(-0.0090)


async def test_fee_in_eurc_is_charged_once_beside_its_conversion_pair(tmp_path: Path) -> None:
    """A fee paid from EURC counts as EUR and its conversion moves no P&L.

    Given: the round trip, a rollover posting in EURC and the
        ``collateralconversion`` pair that moved EUR into EURC to pay it,
    When: the wallet's timeline is read,
    Then: accrual P&L is minus the fee, once, and the point stays complete.
    """
    at = _T0 + timedelta(minutes=2, seconds=10)
    conversion = "collateralconversion"
    postings = (
        _Posting("L1", at, "0.005000", asset="EURC"),
        _Posting("L2", at, "0.000000", asset="EURC", ledger_type=conversion, amount="0.005000"),
        _Posting("L3", at, "0.0000", ledger_type=conversion, amount="-0.0050"),
    )
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(posting) for posting in postings])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    last = series.points[-1]
    assert last.valuation_status == "complete"
    assert last.accrual_pnl == pytest.approx(-0.0050)
    assert last.net_pnl == pytest.approx(-0.0515)


async def test_fee_no_local_fill_explains_is_charged_to_nothing(tmp_path: Path) -> None:
    """An unassigned posting changes no instrument and no total.

    Given: the round trip and a rollover posting whose ``refid`` names a trade
        the wallet has no fill for,
    When: the wallet's timeline is read,
    Then: accrual P&L stays zero, net P&L is the price loss and the trading
        fees only, and every point is complete.
    """
    unknown = _Posting("L1", _T0 + timedelta(minutes=2, seconds=10), refid="TGHOST-AAAAA-BBBBBB")
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(unknown)])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    assert {point.valuation_status for point in series.points} == {"complete"}
    assert series.points[-1].accrual_pnl == 0.0
    assert series.points[-1].net_pnl == pytest.approx(-0.0465)


async def test_fee_posted_after_the_close_is_still_charged(tmp_path: Path) -> None:
    """A fee Kraken posts once the position is flat still reaches its instrument.

    Given: the round trip and a rollover posting for its opening trade whose
        ledger time is forty seconds after the closing fill,
    When: the wallet's timeline is read,
    Then: the fee is charged to the instrument from its own minute on, and
        every point stays complete.
    """
    at = _T0 + timedelta(minutes=7, seconds=10)
    after_close = _Posting("L1", at, observed_at=at + timedelta(seconds=10))
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(after_close)])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    by_minute = {point.point_time: point for point in series.points}
    assert {point.valuation_status for point in series.points} == {"complete"}
    assert by_minute[_T0 + timedelta(minutes=7)].accrual_pnl == 0.0
    last = series.points[-1]
    assert [(part.instrument_public_id, part.accrual_pnl) for part in last.per_instrument] == [
        (_INSTRUMENTS["XRP"], pytest.approx(-0.0020))
    ]
    assert last.net_pnl == pytest.approx(-0.0485)


@pytest.mark.parametrize(
    ("postings", "expected"),
    [
        pytest.param((), 0.0, id="estimate-alone"),
        pytest.param(_ROLLOVERS, -0.0050, id="estimate-beside-postings"),
    ],
)
async def test_stored_estimate_for_live_kraken_spot_is_never_added(
    tmp_path: Path, postings: tuple[_Posting, ...], expected: float
) -> None:
    """Only the venue's postings count for a live Kraken Spot position.

    Given: the round trip, a schedule estimate of EUR 0.04 an earlier release
        stored in ``accrual_ledger``, and the venue's postings or none,
    When: the wallet's timeline is read,
    Then: accrual P&L is minus the venue's fees alone; a wallet without any
        ledger row is charged nothing.
    """
    rows: list[Base] = [_estimate(3, 0.04, "live"), *(_stored(posting) for posting in postings)]
    repo = await _seed(tmp_path, _ROUND_TRIP, rows)
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    assert series.points[-1].valuation_status == "complete"
    assert series.points[-1].accrual_pnl == pytest.approx(expected)
    assert series.points[-1].net_pnl == pytest.approx(-0.0465 + expected)


async def test_late_posting_counts_only_from_its_observation(tmp_path: Path) -> None:
    """An earlier knowledge horizon does not see a posting the collector stored later.

    Given: the round trip and two rollover postings, the first of which the
        collector stored only twenty minutes after its ledger time,
    When: the same window is read as known at its end and as known later,
    Then: the earlier horizon charges only the second posting, and the later
        horizon charges both, the late one at its own ledger minute.
    """
    late = replace(_ROLLOVERS[0], observed_at=_ROLLOVERS[0].at + timedelta(minutes=20))
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(late), _stored(_ROLLOVERS[1])])
    try:
        before = await _series(repo)
        after = await _series(repo, as_of=_END + timedelta(minutes=20))
    finally:
        await repo.engine.dispose()

    third_minute = _T0 + timedelta(minutes=3)
    assert before.points[-1].accrual_pnl == pytest.approx(-0.0030)
    assert {p.point_time: p.accrual_pnl for p in before.points}[third_minute] == 0.0
    assert after.points[-1].accrual_pnl == pytest.approx(-0.0050)
    assert {p.point_time: p.accrual_pnl for p in after.points}[third_minute] == pytest.approx(
        -0.0020
    )


async def test_repeated_read_and_restart_give_the_same_series(tmp_path: Path) -> None:
    """The projection is a pure read: it returns the same points every time.

    Given: the round trip and its two rollover postings,
    When: the timeline is read twice, and once more by a new repository on the
        same database,
    Then: all three reads return identical points.
    """
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(posting) for posting in _ROLLOVERS])
    try:
        first = await _series(repo)
        second = await _series(repo)
    finally:
        await repo.engine.dispose()
    restarted = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'rollover.db'}")
    try:
        third = await _series(restarted)
    finally:
        await restarted.engine.dispose()

    assert first.points[-1].accrual_pnl == pytest.approx(-0.0050)
    assert second.points == first.points
    assert third.points == first.points


async def test_paper_keeps_its_estimated_rates(tmp_path: Path) -> None:
    """A paper position is charged its stored estimate exactly as before.

    Given: a paper round trip with a stored schedule estimate of EUR 0.04, and
        rollover postings the live account of the same wallet received,
    When: the paper timeline is read,
    Then: accrual P&L is minus the estimate and no venue posting is charged.
    """
    fills = tuple(replace(fill, mode="paper") for fill in _ROUND_TRIP)
    rows: list[Base] = [_estimate(3, 0.04, "paper"), *(_stored(posting) for posting in _ROLLOVERS)]
    repo = await _seed(tmp_path, fills, rows)
    try:
        series = await _series(repo, "paper")
    finally:
        await repo.engine.dispose()

    last = series.points[-1]
    assert last.valuation_status == "complete"
    assert last.accrual_pnl == pytest.approx(-0.04)
    assert last.net_pnl == pytest.approx(-0.0465 - 0.04)


async def test_fee_in_the_traded_coin_converts_through_the_instrument_price(
    tmp_path: Path,
) -> None:
    """A fee Kraken took in the base coin is valued at the instrument's own close.

    Given: the round trip and a rollover posting of 0.0010 coins in Kraken's
        legacy code of the traded coin, while the coin closes at EUR 2.00,
    When: the wallet's timeline is read in EUR,
    Then: accrual P&L is minus EUR 0.0020 and the point is complete.
    """
    coin_fee = _Posting("L1", _T0 + timedelta(minutes=2, seconds=10), "0.00100000", asset="XXRP")
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(coin_fee)])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    assert series.points[-1].valuation_status == "complete"
    assert series.points[-1].accrual_pnl == pytest.approx(-0.0020)
    assert series.points[-1].net_pnl == pytest.approx(-0.0485)


async def test_fee_without_a_proven_rate_withholds_the_value(tmp_path: Path) -> None:
    """A fee the timeline cannot value is disclosed, not dropped.

    Given: the round trip and a rollover posting in US dollars, for which the
        wallet's series has no exchange rate,
    When: the wallet's timeline is read in EUR,
    Then: the points before the fee stay complete, and from the fee's minute on
        the points are incomplete with ``fx_conversion_unproven`` instead of
        showing a net P&L without the fee.
    """
    dollar_fee = _Posting("L1", _T0 + timedelta(minutes=2, seconds=10), "0.0020", asset="ZUSD")
    repo = await _seed(tmp_path, _ROUND_TRIP, [_stored(dollar_fee)])
    try:
        series = await _series(repo)
    finally:
        await repo.engine.dispose()

    by_minute = {point.point_time: point for point in series.points}
    assert by_minute[_T0 + timedelta(minutes=2)].valuation_status == "complete"
    withheld = by_minute[_T0 + timedelta(minutes=3)]
    assert withheld.valuation_status == "incomplete"
    assert withheld.net_pnl is None
    assert {entry.reason for entry in withheld.incompleteness_reasons} == {"fx_conversion_unproven"}
    assert series.points[-1].valuation_status == "incomplete"
