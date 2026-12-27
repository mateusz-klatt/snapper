"""A coarse series reads only what its published minutes need and values them alike."""

import random
from collections.abc import Sequence
from datetime import datetime
from datetime import timedelta
from typing import cast

import pytest

from snapper.application.portfolio import pnl_timeline_service
from snapper.application.portfolio.pnl_timeline import PnlTimelineWorkBudgetError
from snapper.application.portfolio.pnl_timeline import published_minutes
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import PnlWalletSeriesResult
from snapper.application.portfolio.pnl_timeline_service import _ballot_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _coarse_gap_intervals
from snapper.application.portfolio.pnl_timeline_service import _FxRequest
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.data.repository import Repository
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlFxRateRow
from snapper.data.repository_types import PnlTimelineCandleRow
from tests.application.portfolio.test_pnl_timeline_service import _I1
from tests.application.portfolio.test_pnl_timeline_service import _I2
from tests.application.portfolio.test_pnl_timeline_service import _T0
from tests.application.portfolio.test_pnl_timeline_service import _W1
from tests.application.portfolio.test_pnl_timeline_service import FakeRepo
from tests.application.portfolio.test_pnl_timeline_service import _accrual_row
from tests.application.portfolio.test_pnl_timeline_service import _candle
from tests.application.portfolio.test_pnl_timeline_service import _exec_row
from tests.application.portfolio.test_pnl_timeline_service import _fx_row
from tests.application.portfolio.test_pnl_timeline_service import _m
from tests.application.portfolio.test_pnl_timeline_service import _ref

_SPAN = 1500
_CARRY = PnlSeriesReadPolicy(carry_valuation=True)


@pytest.fixture
def _sparse_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read published minutes alone, as a request over the dense limit does."""
    monkeypatch.setattr(pnl_timeline_service, "PNL_TIMELINE_DENSE_WORK_UNITS", 0)


class _BoundedRepo(FakeRepo):
    """Repository double whose mark reads honour their bounds and count their rows."""

    mark_rows = 0

    async def get_pnl_timeline_candles(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return only candles whose open time lies inside the requested range."""
        return await self.get_pnl_timeline_candles_in(refs, [(start, end)], as_of)

    async def get_pnl_timeline_candles_in(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        open_intervals: Sequence[tuple[datetime, datetime]],
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return only candles whose open time lies inside one of the intervals."""
        rows = [
            row
            for row in await super().get_pnl_timeline_candles(refs, as_of, as_of, as_of)
            if any(lower <= row["open_at"] <= upper for lower, upper in open_intervals)
        ]
        self.mark_rows += len(rows)
        return rows

    async def get_pnl_latest_timeline_candles(
        self,
        ref: InstrumentSymbolRefRow,
        open_intervals: Sequence[tuple[datetime, datetime]],
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Count the rows a gap search returns, not those the database skips."""
        rows = await super().get_pnl_latest_timeline_candles(ref, open_intervals, as_of)
        self.mark_rows += len(rows)
        return rows


def _bars(rng: random.Random, instrument: str, density: float) -> list[PnlTimelineCandleRow]:
    """Build mark bars over the window, each minute present with one probability."""
    return [
        _candle(_m(minute), 100.0 + rng.random(), instrument)
        for minute in range(-30, _SPAN + 1)
        if rng.random() < density
    ]


def _rates(rng: random.Random, density: float, step: int = 1) -> list[PnlFxRateRow]:
    """Build EUR/USD closes over the window from one venue."""
    return [
        _fx_row("EUR", "USD", minute, 1.1 + rng.random() / 100)
        for minute in range(-30, _SPAN + 1, step)
        if rng.random() < density
    ]


def _wallet(seed: int, mark_density: float, rates: list[PnlFxRateRow]) -> _BoundedRepo:
    """Hold, reduce, close and reopen two instruments with fees and funding."""
    rng = random.Random(seed)
    return _BoundedRepo(
        executions=[
            _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.2, "USD"),
            _exec_row(_I2, 2, 47, "buy", 1.0, 100.0, 0.1, "EUR"),
            _exec_row(_I1, 3, 400, "sell", 2.0, 101.0, 0.2, "USD"),
            _exec_row(_I1, 4, 1111, "buy", 1.5, 100.5, 0.2, "USD"),
            _exec_row(_I2, 5, 1301, "sell", 0.5, 101.5, 0.1, "EUR"),
        ],
        accruals=[_accrual_row(_I2, 700, -0.3, "EUR")],
        refs=[_ref(_I1, "BTC-USD", "USD"), _ref(_I2, "SOL-EUR", "EUR")],
        candles=[*_bars(rng, _I1, 0.97), *_bars(rng, _I2, mark_density)],
        fx_rows=rates,
    )


async def _series(
    repo: FakeRepo,
    granularity: str,
    *,
    policy: PnlSeriesReadPolicy = _CARRY,
    span: int = _SPAN,
) -> PnlWalletSeriesResult:
    """Build one USD series over the window at the given granularity."""
    return await build_wallet_pnl_series(
        cast(Repository, repo),
        _W1,
        "live",
        _T0,
        _m(span),
        granularity,
        _m(span + 1),
        "USD",
        policy=policy,
    )


@pytest.mark.usefixtures("_sparse_reads")
@pytest.mark.parametrize("granularity", ["5m", "1h", "1d"])
@pytest.mark.parametrize(
    ("mark_density", "rate_density", "rate_step"),
    [(0.9, 0.9, 1), (0.02, 0.5, 1), (0.3, 1.0, 240), (0.02, 0.3, 30)],
    ids=["small gaps", "illiquid mark", "rate every four hours", "rare mark and rate"],
)
async def test_coarse_points_equal_the_minute_series_at_their_endpoints(
    granularity: str,
    mark_density: float,
    rate_density: float,
    rate_step: int,
) -> None:
    """Reading fewer rows changes no published value and no disclosure.

    Given: Two positions that open, shrink, close and reopen, with bars and rates
        that are complete, gappy or rare.
    When: The same window is built per minute and at a coarse granularity.
    Then: Every published point equals the minute point, carried inputs included.
    """
    for seed in range(3):
        rates = _rates(random.Random(seed), rate_density, rate_step)
        minute = await _series(_wallet(seed, mark_density, rates), "1m")
        coarse = await _series(_wallet(seed, mark_density, rates), granularity)
        by_minute = {point.point_time: point for point in minute.points}
        assert [point.point_time for point in coarse.points] == list(
            published_minutes(_T0, _m(_SPAN), granularity)
        )
        assert list(coarse.points) == [by_minute[point.point_time] for point in coarse.points]


def test_gap_search_reaches_the_bar_that_closes_at_the_carry_limit() -> None:
    """The gap search starts at the oldest bar a carried value may use.

    Given: Two read minutes further apart than the carry bound, the later one
        without a bar.
    When: The interval to search is planned.
    Then: Its oldest bar closes exactly one carry bound before the gap ends.
    """
    bound = timedelta(minutes=30)
    assert _coarse_gap_intervals([_m(100)], [_m(0), _m(100)], set(), bound) == [(_m(69), _m(98))]


@pytest.mark.usefixtures("_sparse_reads")
async def test_rate_at_the_exact_carry_limit_serves_a_coarse_series() -> None:
    """A rate exactly 96 hours old counts when nothing was read in between.

    Given: A flat stretch longer than the carry limit, then a fee in EUR whose
        only usable rate closed exactly 96 hours earlier.
    When: The window is built per minute and per day.
    Then: Both convert the fee with that rate and agree at every published point.
    """
    span = 7 * 24 * 60
    reopened = 6 * 24 * 60 + 100
    executions = [
        _exec_row(_I1, 1, 3, "buy", 1.0, 100.0, 0.1, "EUR"),
        _exec_row(_I1, 2, 9, "sell", 1.0, 100.0, 0.1, "EUR"),
        _exec_row(_I1, 3, reopened, "buy", 1.0, 100.0, 0.1, "EUR"),
        _exec_row(_I1, 4, reopened + 1, "sell", 1.0, 100.0, 0.1, "EUR"),
    ]
    rates = [
        _fx_row("EUR", "USD", 3, 1.1),
        _fx_row("EUR", "USD", 9, 1.1),
        _fx_row("EUR", "USD", reopened - 96 * 60, 1.2),
        _fx_row("EUR", "USD", reopened + 1, 1.3),
    ]
    results = [
        await _series(
            _BoundedRepo(
                executions=executions,
                refs=[_ref(_I1, "BTC-USD", "USD")],
                candles=[_candle(_m(minute), 100.0) for minute in range(-1, 10)]
                + [_candle(_m(reopened - 1), 100.0), _candle(_m(reopened), 100.0)],
                fx_rows=rates,
            ),
            granularity,
            span=span,
        )
        for granularity in ("1m", "1d")
    ]
    by_minute = {point.point_time: point for point in results[0].points}
    assert [by_minute[point.point_time] for point in results[1].points] == list(results[1].points)
    assert results[1].points[-1].fee_pnl == pytest.approx(-0.1 * (1.1 + 1.1 + 1.2 + 1.3))


@pytest.mark.usefixtures("_sparse_reads")
async def test_coarse_series_loads_only_the_marks_it_publishes() -> None:
    """Complete history costs one bar per instrument and point.

    Given: Two held instruments with a bar in every minute.
    When: The hourly series is built from its published minutes alone.
    Then: It loads one bar per instrument and point.
    """
    rates = _rates(random.Random(0), 1.0)
    repo = _wallet(0, 1.0, rates)
    repo._candles = [
        _candle(_m(minute), 100.0, instrument)
        for minute in range(-30, _SPAN + 1)
        for instrument in (_I1, _I2)
    ]
    coarse = await _series(repo, "1h")
    assert len(coarse.points) == 26
    assert repo.mark_rows == 2 * 26


@pytest.mark.usefixtures("_sparse_reads")
async def test_a_gap_adds_one_bar_however_long_it_is() -> None:
    """Endpoints without a bar cost one bar each, not every bar between them.

    Given: Two held instruments with a bar in every minute except the hourly ones
        that are published.
    When: The hourly series is built from its published minutes alone.
    Then: It loads at most one bar per instrument and point, besides the hour
        searched before the first point.
    """
    repo = _wallet(0, 1.0, _rates(random.Random(0), 1.0))
    endpoints = set(published_minutes(_T0, _m(_SPAN), "1h"))
    repo._candles = [
        _candle(_m(minute - 1), 100.0, instrument)
        for minute in range(-30, _SPAN + 1)
        for instrument in (_I1, _I2)
        if _m(minute) not in endpoints
    ]
    coarse = await _series(repo, "1h")
    assert {point.valuation_status for point in coarse.points} == {"complete"}
    assert 0 < repo.mark_rows <= 2 * (len(endpoints) + 60)


async def test_request_within_the_limit_elects_its_venue_with_every_minute() -> None:
    """A coarse series that fits the dense limit publishes the minute series' money.

    Given: A held position and a fee in EUR. One venue prices nearly every minute
        at 1.10, the other prices only the published five-minute endpoints at 1.20.
    When: The window is built per minute and per five minutes.
    Then: Both elect the venue that covers most minutes and agree on every point.
    """
    span = 19
    endpoints = {4, 9, 14, 19}
    rates = [
        _fx_row("EUR", "USD", minute, 1.1) for minute in range(span + 1) if minute not in endpoints
    ] + [_fx_row("EUR", "USD", minute, 1.2, exchange="walutomat") for minute in (0, *endpoints)]
    results = [
        await _series(
            _BoundedRepo(
                executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 1.0, "EUR")],
                refs=[_ref(_I1, "BTC-EUR", "EUR")],
                candles=[_candle(_m(minute), 110.0) for minute in range(-1, span)],
                fx_rows=rates,
            ),
            granularity,
            span=span,
        )
        for granularity in ("1m", "5m")
    ]
    by_minute = {point.point_time: point for point in results[0].points}
    assert [by_minute[point.point_time] for point in results[1].points] == list(results[1].points)
    assert results[1].points[-1].fee_pnl == pytest.approx(-1.1)


@pytest.mark.usefixtures("_sparse_reads")
@pytest.mark.parametrize(
    ("kraken_minutes", "walutomat_minutes"),
    [
        ([200, *range(59, 1439, 60)], [200, 1439, 1500]),
        (range(30, 1411, 60), [175, 1415, 1475]),
    ],
    ids=["both price the fee", "neither prices the fee"],
)
async def test_every_coarse_granularity_books_the_same_fee(
    kraken_minutes: Sequence[int], walutomat_minutes: Sequence[int]
) -> None:
    """The chosen granularity never changes a fee or a shared endpoint.

    Given: A held position and a fee in EUR at minute 200. One venue prices most
        hourly endpoints at 1.10, the other the daily endpoints at 1.20. In the
        second case both have only earlier rates for the fee and the endpoints.
    When: The window is read sparsely per five minutes, hour and day.
    Then: All of them publish the same money at the daily endpoints.
    """
    rates = [_fx_row("EUR", "USD", minute, 1.1) for minute in kraken_minutes] + [
        _fx_row("EUR", "USD", minute, 1.2, exchange="walutomat") for minute in walutomat_minutes
    ]
    results = [
        await _series(
            _BoundedRepo(
                executions=[_exec_row(_I1, 1, 200, "buy", 1.0, 100.0, 1.0, "EUR")],
                refs=[_ref(_I1, "BTC-EUR", "EUR")],
                candles=[_candle(_m(minute), 110.0) for minute in range(-1, _SPAN)],
                fx_rows=rates,
            ),
            granularity,
        )
        for granularity in ("1d", "1h", "5m")
    ]
    daily = {point.point_time: point for point in results[0].points}
    assert len(daily) == 2
    for result in results[1:]:
        shared = {p.point_time: p for p in result.points if p.point_time in daily}
        assert shared == daily
    assert results[0].points[-1].fee_pnl != 0.0


def _ninety_day_rates(case: str) -> list[PnlFxRateRow]:
    """Build EUR/USD closes of two venues over ninety days."""
    if case == "older rates only":
        return [
            _fx_row("EUR", "USD", -1, 1.1),
            _fx_row("EUR", "USD", 210, 1.1),
            _fx_row("EUR", "USD", 221, 1.2, exchange="walutomat"),
        ]
    daily = {1440 * day - 1 for day in range(1, 91)} | {90 * 1440}
    hourly = {60 * hour - 1 for hour in range(1, 90 * 24 + 1)}
    return [_fx_row("EUR", "USD", minute, 1.1) for minute in sorted({200} | hourly - daily)] + [
        _fx_row("EUR", "USD", minute, 1.2, exchange="walutomat") for minute in sorted({200} | daily)
    ]


@pytest.mark.parametrize(
    ("case", "expected_fee"), [("both price the fee", -1.2), ("older rates only", -1.1)]
)
async def test_ninety_day_fee_does_not_depend_on_the_granularity(
    case: str, expected_fee: float
) -> None:
    """A long request books one fee per event at the real work limits.

    Given: Ninety days of two instruments and a fee in EUR at minute 200. Either
        two venues price it and cover different endpoints, or the only earlier
        rate is hours old while the other venue starts right after the fee.
    When: The window is requested per hour and per day.
    Then: Both report the same fee, and the points they share are equal.
    """
    span = 90 * 24 * 60
    results = [
        await _series(
            _BoundedRepo(
                executions=[
                    _exec_row(_I1, 1, 200, "buy", 1.0, 100.0, 1.0, "EUR"),
                    _exec_row(_I2, 2, 5, "buy", 1.0, 100.0, 0.0, "USD"),
                ],
                refs=[_ref(_I1, "BTC-EUR", "EUR"), _ref(_I2, "SOL-USD", "USD")],
                candles=[
                    _candle(minute - timedelta(minutes=1), 110.0, instrument)
                    for minute in published_minutes(_T0, _m(span), "1h")
                    for instrument in (_I1, _I2)
                ],
                fx_rows=_ninety_day_rates(case),
            ),
            granularity,
            span=span,
        )
        for granularity in ("1h", "1d")
    ]
    by_time = {point.point_time: point for point in results[0].points}
    assert [by_time[point.point_time] for point in results[1].points] == list(results[1].points)
    assert results[1].points[0].fee_pnl == pytest.approx(expected_fee)


@pytest.mark.usefixtures("_sparse_reads")
@pytest.mark.parametrize("seed", range(12))
async def test_random_rates_give_every_granularity_the_same_points(seed: int) -> None:
    """Shared endpoints agree whatever minutes the venues happen to price.

    Given: Fees, a sale and funding in EUR, and three venues with few random
        rates, some of them quoted the other way round.
    When: The window is read sparsely per five minutes, hour and day.
    Then: All of them publish the same daily endpoints.
    """
    rng = random.Random(seed)
    rates: list[PnlFxRateRow] = []
    for exchange, price in (("kraken", 1.1), ("polygon", 1.3), ("walutomat", 1.2)):
        inverted = rng.random() < 0.3
        base, quote = ("USD", "EUR") if inverted else ("EUR", "USD")
        close = 1 / price if inverted else price
        rates.extend(
            _fx_row(base, quote, minute, close, exchange=exchange)
            for minute in rng.sample(range(-1500, _SPAN), rng.choice([0, 1, 2, 4, 10]))
        )
    opened, reduced = sorted(rng.sample(range(1, _SPAN), 2))
    results = [
        await _series(
            _BoundedRepo(
                executions=[
                    _exec_row(_I1, 1, opened, "buy", 1.0, 100.0, 1.0, "EUR"),
                    _exec_row(_I1, 2, reduced, "sell", 0.5, 101.0, 0.7, "EUR"),
                ],
                accruals=[_accrual_row(_I1, reduced, -0.3, "EUR")],
                refs=[_ref(_I1, "BTC-EUR", "EUR")],
                candles=[_candle(_m(minute), 110.0) for minute in range(-1, _SPAN)],
                fx_rows=rates,
            ),
            granularity,
        )
        for granularity in ("1d", "1h", "5m")
    ]
    daily = {point.point_time: point for point in results[0].points}
    for result in results[1:]:
        assert {p.point_time: p for p in result.points if p.point_time in daily} == daily


def test_pair_without_a_shared_minute_votes_with_its_own() -> None:
    """A pair that no other granularity shares still elects a venue.

    Given: One pair read at a daily endpoint and at another minute, and a second
        pair read only at a minute that is no daily endpoint.
    When: The voting minutes of a coarse series are derived.
    Then: The first pair votes with its daily endpoint and the second with its own.
    """
    euro, pound = ("EUR", "USD"), ("GBP", "USD")
    marks = {_I1: {euro: {_m(59), _m(1439)}, pound: {_m(119)}}}
    request = _FxRequest(
        mark_requirements=marks,
        event_requirements={},
        identity_planes={},
        as_of=_m(_SPAN),
        valuation_ccy="USD",
        ballot_minutes=frozenset({_m(1439)}),
    )
    assert _ballot_fx_minutes(request, marks) == {_I1: {euro: {_m(1439)}, pound: {_m(119)}}}


async def test_exact_valuation_is_never_read_sparsely() -> None:
    """Without carried valuation a request over the dense limit is refused.

    Given: Ninety days of two instruments and a policy without carried valuation,
        where a second price anchor depends on rates anywhere in the window.
    When: The daily series is requested.
    Then: It is refused, as its published minutes alone can't decide the anchor.
    """
    repo = _BoundedRepo(
        executions=[
            _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.0, "USD"),
            _exec_row(_I2, 2, 5, "buy", 1.0, 100.0, 0.0, "USD"),
        ]
    )
    with pytest.raises(PnlTimelineWorkBudgetError):
        await _series(repo, "1d", policy=PnlSeriesReadPolicy(), span=90 * 24 * 60)


async def test_long_window_loads_at_a_coarse_granularity_only() -> None:
    """A long window of several instruments works at a coarse granularity.

    Given: Ninety days of two held instruments.
    When: The window is requested per minute and per hour.
    Then: The minute series is refused and the hourly one is complete.
    """
    span = 90 * 24 * 60
    executions = [
        _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.0, "USD"),
        _exec_row(_I2, 2, 5, "buy", 1.0, 100.0, 0.0, "USD"),
    ]
    refs = [_ref(_I1, "BTC-USD", "USD"), _ref(_I2, "SOL-USD", "USD")]
    candles = [
        _candle(minute - timedelta(minutes=1), 101.0, instrument)
        for minute in published_minutes(_T0, _m(span), "1h")
        for instrument in (_I1, _I2)
    ]
    repo = _BoundedRepo(executions=executions, refs=refs, candles=candles)
    with pytest.raises(PnlTimelineWorkBudgetError):
        await _series(repo, "1m", span=span)
    hourly = await _series(repo, "1h", span=span)
    assert len(hourly.points) == 90 * 24 + 1
    assert {point.valuation_status for point in hourly.points} == {"complete"}


async def test_raw_span_stays_bounded_at_every_granularity() -> None:
    """Few published points don't lift the limit on the window itself.

    Given: An empty wallet.
    When: A year is requested with one point a day.
    Then: It is refused.
    """
    with pytest.raises(PnlTimelineWorkBudgetError):
        await _series(_BoundedRepo(), "1d", span=365 * 24 * 60)


@pytest.mark.parametrize(
    ("granularity", "offsets"),
    [("1m", range(8)), ("5m", [4, 7]), ("1h", [7])],
)
def test_published_minutes_are_bucket_endpoints(granularity: str, offsets: Sequence[int]) -> None:
    """The last minute of each bucket is published.

    Given: A window of eight minutes that starts within a minute.
    When: Its published minutes are listed at one granularity.
    Then: They are the bucket ends, the final bucket possibly partial.
    """
    start = _T0 + timedelta(seconds=30)
    assert published_minutes(start, _m(7), granularity) == tuple(_m(offset) for offset in offsets)


def test_published_minutes_of_an_inverted_window_are_empty() -> None:
    """A window that ends before it starts publishes nothing.

    Given: An end four minutes before the start.
    When: The published minutes are listed.
    Then: There are none.
    """
    assert published_minutes(_m(5), _m(1), "5m") == ()
