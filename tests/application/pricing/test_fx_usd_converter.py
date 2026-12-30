"""Exercise current FX evidence, temporal joins and final-clock cap valuation."""

import asyncio
import math
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import Overflow
from decimal import localcontext
from unittest.mock import AsyncMock

import pytest

from snapper.application.pricing.usd_converter import MAX_FUTURE_SKEW_SECONDS
from snapper.application.pricing.usd_converter import STALENESS_THRESHOLD_SECONDS
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.pricing.usd_converter import _normalized_fx_rate
from snapper.application.pricing.usd_converter import _select_fx_rate
from snapper.application.pricing.usd_converter import stored_usd_fx_rate
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import MarketSnapshot
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TradeCommand
from snapper.data.models import UserTradingCaps
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentValuationMetadataRow
from snapper.data.repository_types import UsdFxCandleCandidateRow

_NOW = datetime(2026, 11, 16, 12, tzinfo=UTC)


@dataclass(frozen=True)
class _Market:
    """One isolated catalog plane with independently controllable evidence."""

    identity: str
    base: str = "EUR"
    quote: str = "USD"
    price: float | None = 1.25
    timestamp: datetime = _NOW
    exchange: str = "kraken"
    asset_type: str = "forex"
    can_market_data: bool = True
    snapshot: bool = True
    candle: bool = True
    closed: str = ""
    capability_exchange: str | None = None


async def _seed(repo: SQLAlchemyRepository, market: _Market) -> None:
    """Persist catalog, capability, and selected pricing evidence for one plane."""
    common = {"timestamp": _NOW, "session_id": "test", "sequence_id": 1}
    symbol = Symbol(
        public_id=f"sym-{market.identity}",
        native_symbol=market.identity,
        base=market.base,
        quote=market.quote,
        asset_type=market.asset_type,
        created_at=_NOW,
        **common,
    )
    instrument = Instrument(
        public_id=market.identity,
        symbol_public_id=symbol.public_id,
        exchange=market.exchange,
        **common,
    )
    capability = SymbolExchangeCapability(
        public_id=f"cap-{market.identity}",
        symbol_public_id=symbol.public_id,
        exchange=market.capability_exchange or market.exchange,
        can_market_data=market.can_market_data,
        created_at=_NOW,
        **common,
    )
    snapshot = MarketSnapshot(
        public_id=f"snap-{market.identity}",
        instrument_public_id=instrument.public_id,
        last_price=market.price,
        timestamp=market.timestamp,
        session_id="test",
        sequence_id=1,
    )
    rows: dict[str, Symbol | Instrument | SymbolExchangeCapability | MarketSnapshot] = {
        "symbol": symbol,
        "instrument": instrument,
        "capability": capability,
    }
    if market.snapshot:
        rows["snapshot"] = snapshot
    for name, row in rows.items():
        row.known_to = _NOW if name == market.closed else KNOWN_TO_MAX
    async with repo.session() as session:
        session.add_all(rows.values())
        if market.candle:
            open_at = (
                market.timestamp
                if market.timestamp > _NOW
                else market.timestamp - timedelta(minutes=1)
            )
            session.add(_candle_row(market, open_at=open_at, complete=True))
        await session.commit()


@pytest.fixture
async def repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated repository with a fresh EUR-quoted spot instrument."""
    repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repository.create_all()
    await _seed(
        repository, _Market("main", base="BTC", quote="EUR", price=100, asset_type="crypto")
    )
    yield repository
    await repository.engine.dispose()


@pytest.mark.parametrize("inverse", [False, True])
@pytest.mark.parametrize("quantity", [Decimal(0), Decimal("2")])
async def test_direct_and_inverse_fx_produce_the_same_usd_notional(
    repo: SQLAlchemyRepository, inverse: bool, quantity: Decimal
) -> None:
    """Apply normalized Decimal FX after the submitted instrument's quote exposure.

    Given: BTC-EUR at 100 and either EUR-USD at 1.25 or USD-EUR at 0.8.
    When: zero or two units are valued.
    Then: both orientations yield identical USD notional without a zero shortcut.
    """
    market = _Market("fx", base="USD", quote="EUR", price=0.8) if inverse else _Market("fx")
    await _seed(repo, market)
    assert await USDConverter(repo, now=lambda: _NOW).to_usd("main", quantity) == quantity * 125


@pytest.mark.parametrize("inverse", [False, True])
async def test_stored_fx_rate_normalizes_the_fresh_candidate(
    repo: SQLAlchemyRepository, inverse: bool
) -> None:
    """Resolve the keeper's FX conversion against the same active candle query.

    Given: A stored direct or inverse EUR/USD candle.
    When: The local FX helper is asked for EUR with extra whitespace.
    Then: The stored rate is normalized to USD per EUR in either orientation.
    """
    fresh = _Market("fresh", base="USD", quote="EUR", price=0.8) if inverse else _Market("fresh")
    await _seed(repo, fresh)
    assert await stored_usd_fx_rate(repo, " eur ", _NOW) == Decimal("1.25")


async def test_stored_fx_rate_keeps_lowest_fresh_agreeing_plane(
    repo: SQLAlchemyRepository,
) -> None:
    """Keep the converted risk ceiling conservative across independent price sources.

    Given: Different current rates, a superseded lower one, and conflicting latest rows in a plane.
    When: The helper values EUR from all eligible stored FX candles.
    Then: The risk helper selects the lowest fresh plane and order pricing keeps its current plane.
    """
    older = _NOW - timedelta(minutes=2)
    await _seed(repo, _Market("older-direct", price=0.10, timestamp=older))
    await _seed(repo, _Market("current-direct", price=1.30))
    await _seed(
        repo,
        _Market("inverse", base="USD", quote="EUR", price=0.8, timestamp=older),
    )
    await _seed(repo, _Market("conflict-low", exchange="walutomat", price=1.00))
    await _seed(repo, _Market("conflict-high", exchange="walutomat", price=1.20))
    assert await stored_usd_fx_rate(repo, "EUR", _NOW) == Decimal("1.25")
    converter = USDConverter(repo, now=lambda: _NOW)
    assert await converter.to_usd("main", Decimal(1)) == Decimal("130")
    reference = await converter.reference_price("main")
    assert (reference.price, reference.currency) == (Decimal("100"), "EUR")


async def test_stored_fx_rate_distinguishes_missing_stale_and_conflicting_evidence(
    repo: SQLAlchemyRepository,
) -> None:
    """Report defined evidence failures to the keeper's conservative fallback.

    Given: Missing, stale, then internally conflicting stored FX evidence.
    When: The helper checks each collection of FX candles.
    Then: Each raises a typed PriceUnavailableError reason.
    """
    with pytest.raises(PriceUnavailableError) as missing:
        await stored_usd_fx_rate(repo, "EUR", _NOW)
    assert missing.value.reason_code == "fx_snapshot_missing"
    await _seed(repo, _Market("stale", timestamp=_NOW - timedelta(minutes=6)))
    with pytest.raises(PriceUnavailableError) as stale:
        await stored_usd_fx_rate(repo, "EUR", _NOW)
    assert stale.value.reason_code == "fx_price_stale"
    await _seed(repo, _Market("fresh-one", price=1.25))
    await _seed(repo, _Market("fresh-two", price=1.50))
    with pytest.raises(PriceUnavailableError) as conflict:
        await stored_usd_fx_rate(repo, "EUR", _NOW)
    assert conflict.value.reason_code == "fx_plane_conflict"


async def test_stored_fx_inverse_rounds_toward_the_lower_bound(
    repo: SQLAlchemyRepository,
) -> None:
    """Keep the caller's Decimal precision from rounding a risk ceiling upward.

    Given: A stored inverse candle whose reciprocal does not terminate.
    When: The risk helper values it using a limited Decimal precision.
    Then: The returned rate is rounded down at that precision.
    """
    await _seed(repo, _Market("inverse-only", base="USD", quote="EUR", price=0.6))
    with localcontext() as context:
        context.prec = 7
        assert await stored_usd_fx_rate(repo, "EUR", _NOW) == Decimal("1.666666")


async def test_stored_fx_rate_rejects_future_candles_and_an_unzoned_clock(
    repo: SQLAlchemyRepository,
) -> None:
    """Prevent risk evaluation from borrowing a rate after the observed time.

    Given: A candle slightly ahead of a current look.
    When: The helper checks that look and then an unzoned evaluation time.
    Then: Both fail closed using the stale FX evidence reason.
    """
    await _seed(repo, _Market("future", timestamp=_NOW + timedelta(seconds=1)))
    with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
        await stored_usd_fx_rate(repo, "EUR", _NOW)
    with pytest.raises(PriceUnavailableError, match="invalid evaluation timestamp"):
        await stored_usd_fx_rate(repo, "EUR", _NOW.replace(tzinfo=None))


async def test_stored_fx_rate_identity_and_blank_need_no_query(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Avoid unnecessary repository calls for degenerate conversion requests.

    Given: A repository with a monitored candidate query.
    When: The helper receives USD and an empty currency.
    Then: USD returns the identity rate and the empty currency raises a known error.
    """
    query = AsyncMock()
    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", query)
    assert await stored_usd_fx_rate(repo, " usd ", _NOW) == Decimal(1)
    with pytest.raises(PriceUnavailableError, match="fx_snapshot_missing"):
        await stored_usd_fx_rate(repo, " ", _NOW)
    query.assert_not_awaited()


async def test_same_venue_fx_tie_prefers_direct_orientation(repo: SQLAlchemyRepository) -> None:
    """Prefer direct USD conversion for equal evidence on one venue.

    Given: a Kraken direct and inverse pair with equal close times and disagreeing rates,
    When: the oracle values a EUR-quoted order,
    Then: it selects the direct rate even when the inverse identity sorts first.
    """
    await _seed(repo, _Market("z-direct", price=1.25))
    await _seed(repo, _Market("a-inverse", base="USD", quote="EUR", price=1.25))
    assert await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(2)) == 250


@pytest.mark.parametrize(
    "quote,kraken_age,walutomat_age,expected",
    [
        ("EUR", 0, 0, 250),
        ("EUR", 301, 0, 240),
        ("EUR", 30, 0, 240),
        ("PLN", 0, 0, 50),
        ("PLN", 0, 301, 250),
    ],
)
async def test_fx_candle_election_uses_freshness_then_venue(
    repo: SQLAlchemyRepository, quote: str, kraken_age: int, walutomat_age: int, expected: int
) -> None:
    """Rank equal-time cross-venue closes deterministically.

    Given: Kraken and Walutomat publish different USD rates, with Walutomat quoting PLN inversely,
    When: both rates enter the live FX query,
    Then: the newest usable close wins and venue preference breaks a tie.
    """
    await _seed(repo, _Market("asset", base="BTC", quote=quote, price=100, asset_type="crypto"))
    await _seed(
        repo,
        _Market("z-kraken", base=quote, price=1.25, timestamp=_NOW - timedelta(seconds=kraken_age)),
    )
    await _seed(
        repo,
        _Market(
            "a-walutomat",
            base="USD" if quote == "PLN" else quote,
            quote=quote if quote == "PLN" else "USD",
            price=4.0 if quote == "PLN" else 1.2,
            exchange="walutomat",
            timestamp=_NOW - timedelta(seconds=walutomat_age),
        ),
    )
    assert await USDConverter(repo, now=lambda: _NOW).to_usd("asset", Decimal(2)) == expected


@pytest.mark.parametrize("other_age", [0, 60])
async def test_fx_candle_election_drops_conflicting_newest_plane(
    repo: SQLAlchemyRepository, other_age: int
) -> None:
    """Elect from the remaining newest planes after dropping a conflicting one.

    Given: Kraken candles in the same plane disagree and a Walutomat candle is usable.
    When: the oracle converts EUR exposure at the newest usable timestamp.
    Then: an equally recent Walutomat plane supplies the rate, while an older one cannot.
    """
    await _seed(repo, _Market("clash-a", price=1.25))
    await _seed(repo, _Market("clash-b", price=1.80))
    await _seed(
        repo,
        _Market(
            "other-plane",
            price=1.50,
            timestamp=_NOW - timedelta(seconds=other_age),
            exchange="walutomat",
        ),
    )
    converter = USDConverter(repo, now=lambda: _NOW)
    if other_age == 0:
        assert await converter.to_usd("main", Decimal(2)) == 300
    else:
        with pytest.raises(PriceUnavailableError, match="fx_plane_conflict"):
            await converter.to_usd("main", Decimal(2))


@pytest.mark.parametrize(
    "second_instrument,expected_candle",
    [("instrument-z", "candle-z"), ("instrument-a", "candle-a")],
)
def test_agreeing_fx_rows_elect_same_identity_in_either_order(
    second_instrument: str, expected_candle: str
) -> None:
    """Break same-plane ties by instrument ID and then candle ID.

    Given: two agreeing candles in one FX plane at the same evidence time.
    When: the selector receives each possible input order.
    Then: the same candle wins according to the identity tie order.
    """
    first: UsdFxCandleCandidateRow = {
        "candle_public_id": "candle-z",
        "instrument_public_id": "instrument-a",
        "exchange": "kraken",
        "base": "EUR",
        "quote": "USD",
        "close": 1.25,
        "open_at": _NOW - timedelta(minutes=1),
    }
    second: UsdFxCandleCandidateRow = {
        **first,
        "candle_public_id": "candle-a",
        "instrument_public_id": second_instrument,
    }
    forward = _select_fx_rate([first, second], _NOW, "main", "EUR")
    reverse = _select_fx_rate([second, first], _NOW, "main", "EUR")
    assert forward.candidate["candle_public_id"] == reverse.candidate["candle_public_id"]
    assert forward.candidate["candle_public_id"] == expected_candle


async def test_newest_usable_fx_wins_and_main_cache_does_not_cache_fx(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read independent current FX on every call while coalescing the main price load.

    Given: older and newer usable FX rates and a 60-second main-price cache.
    When: two orders are valued and the newer rate changes between calls.
    Then: the main candle is loaded once and FX evidence is read twice.
    """
    await _seed(repo, _Market("older", price=1.1, timestamp=_NOW - timedelta(seconds=1)))
    await _seed(repo, _Market("newer", price=1.25))
    main = AsyncMock(wraps=repo.get_active_latest_1m_candle_price)
    fx = AsyncMock(wraps=repo.get_active_usd_fx_candle_candidates)
    monkeypatch.setattr(repo, "get_active_latest_1m_candle_price", main)
    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", fx)
    converter = USDConverter(repo, now=lambda: _NOW)
    assert await converter.to_usd("main", Decimal(2)) == 250
    async with repo.session() as session:
        candle = await session.get(Candle, 3)
        assert candle is not None
        candle.close = 1.5
        await session.commit()
    assert await converter.to_usd("main", Decimal(2)) == 300
    assert main.await_count == 1
    assert fx.await_count == 2


@pytest.mark.parametrize("quantity", [Decimal(0), Decimal(1)])
async def test_missing_fx_refuses_even_zero_quantity(
    repo: SQLAlchemyRepository, quantity: Decimal
) -> None:
    """Never bypass the independent FX leg merely because the requested size is zero.

    Given: a fresh main close and an FX plane carrying only a research snapshot.
    When: any supported quantity is converted.
    Then: the unavailable leg is identified without producing USD exposure.
    """
    await _seed(repo, _Market("research-only", candle=False))
    with pytest.raises(PriceUnavailableError, match="fx_snapshot_missing"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", quantity)


@pytest.mark.parametrize("price", [None, 0, -1, float("inf"), float("-inf"), float("nan")])
async def test_bad_fx_prices_are_unavailable(
    repo: SQLAlchemyRepository, price: float | None
) -> None:
    """Refuse nonpositive, missing and nonfinite FX marks before inversion.

    Given: a current eligible forex plane with an unusable raw price.
    When: a positive order requests USD exposure.
    Then: fx_price_invalid identifies the failed FX evidence.
    """
    await _seed(repo, _Market("fx", price=price))
    with pytest.raises(PriceUnavailableError, match="fx_price_invalid"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


@pytest.mark.parametrize("leg", ["main", "fx"])
@pytest.mark.parametrize("age,accepted", [(300, True), (301, False), (-5, True), (-6, False)])
async def test_both_legs_obey_inclusive_age_and_future_skew_boundaries(
    repo: SQLAlchemyRepository, leg: str, age: int, accepted: bool
) -> None:
    """Pin the shared five-second skew and 300-second freshness boundaries.

    Given: one leg exactly on or just outside either freshness boundary.
    When: a two-hop order is converted using the final clock.
    Then: both legs use the same inclusive limits and report their own refusal.
    """
    assert MAX_FUTURE_SKEW_SECONDS == 5
    timestamp = _NOW - timedelta(seconds=age)
    await _seed(repo, _Market("fx", timestamp=timestamp if leg == "fx" else _NOW))
    if leg == "main":
        async with repo.session() as session:
            candle = await session.get(Candle, 1)
            assert candle is not None
            candle.open_at = timestamp if age < 0 else timestamp - timedelta(minutes=1)
            await session.commit()
    converter = USDConverter(repo, now=lambda: _NOW)
    if accepted:
        assert await converter.to_usd("main", Decimal(1)) == 125
    else:
        reason = "price_stale" if leg == "main" else "fx_price_stale"
        with pytest.raises(PriceUnavailableError, match=reason):
            await converter.to_usd("main", Decimal(1))


@pytest.mark.parametrize("cached", [False, True])
async def test_fx_read_crossing_main_freshness_boundary_refuses(
    repo: SQLAlchemyRepository, cached: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check main-price age after the FX await even when the main cache hits.

    Given: a main mark aged 299 seconds and an FX query that advances the clock.
    When: the query completes two seconds later on a cold or cached path.
    Then: the now-301-second main mark is refused.
    """
    await _seed(repo, _Market("fx"))
    async with repo.session() as session:
        main = await session.get(Candle, 1)
        assert main is not None
        main.open_at = _NOW - timedelta(seconds=359)
        await session.commit()
    clock = [_NOW]
    converter = USDConverter(repo, now=lambda: clock[0])
    if cached:
        assert await converter.to_usd("main", Decimal(1)) == 125
    original = repo.get_active_usd_fx_candle_candidates

    async def delayed(currency: str) -> list[UsdFxCandleCandidateRow]:
        rows = await original(currency)
        clock[0] += timedelta(seconds=2)
        return rows

    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", delayed)
    with pytest.raises(PriceUnavailableError, match="price_stale"):
        await converter.to_usd("main", Decimal(1))


async def test_fx_query_does_not_hold_the_global_main_cache_lock(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Permit a different instrument's main load while the first FX read is pending.

    Given: an EUR call blocked on its independent FX query and an uncached USD market.
    When: the USD request runs before the FX query is released.
    Then: the global cache lock cannot serialize the requests behind the FX await.
    """
    await _seed(repo, _Market("usd-main", base="BTC", price=50, asset_type="crypto"))
    started = asyncio.Event()
    release = asyncio.Event()
    original = repo.get_active_usd_fx_candle_candidates

    async def blocked(currency: str) -> list[UsdFxCandleCandidateRow]:
        started.set()
        await release.wait()
        return await original(currency)

    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", blocked)
    converter = USDConverter(repo, now=lambda: _NOW)
    fx_task = asyncio.create_task(converter.to_usd("main", Decimal(1)))
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        assert await asyncio.wait_for(converter.to_usd("usd-main", Decimal(1)), timeout=1) == 50
    finally:
        release.set()
    with pytest.raises(PriceUnavailableError, match="fx_snapshot_missing"):
        await fx_task


@pytest.mark.parametrize("trap", [False, True])
async def test_nonfinite_final_usd_is_refused(repo: SQLAlchemyRepository, trap: bool) -> None:
    """Contain trapped overflow and nonfinite results from the final FX multiplication.

    Given: a finite quote notional whose conversion exceeds the Decimal exponent range.
    When: the final FX arithmetic runs with overflow trapping on or off.
    Then: no nonfinite USD result escapes the public oracle.
    """
    await _seed(repo, _Market("fx", price=1000))
    with localcontext() as context:
        context.Emax = 4
        context.traps[Overflow] = trap
        with pytest.raises(PriceUnavailableError, match="fx_price_invalid"):
            await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


@pytest.mark.parametrize("leg", ["main", "fx"])
async def test_naive_candle_timestamps_fail_closed(
    repo: SQLAlchemyRepository, leg: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject naive boundary timestamps rather than comparing incompatible clocks.

    Given: either current candle read returns a naive timestamp at its boundary.
    When: the public converter tries to value an EUR-quoted order.
    Then: a structured refusal identifies the unsupported evidence leg.
    """
    await _seed(repo, _Market("fx"))
    if leg == "main":
        monkeypatch.setattr(
            repo,
            "get_active_latest_1m_candle_price",
            AsyncMock(return_value={"close": 100, "open_at": _NOW.replace(tzinfo=None)}),
        )
    else:
        rows = await repo.get_active_usd_fx_candle_candidates("EUR")
        rows[0]["open_at"] = _NOW.replace(tzinfo=None)
        monkeypatch.setattr(
            repo, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=rows)
        )
    reason = "price_stale" if leg == "main" else "fx_price_stale"
    with pytest.raises(PriceUnavailableError, match=reason):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


@pytest.mark.parametrize("cached", [False, True])
async def test_usd_only_metadata_await_cannot_extend_main_freshness(
    repo: SQLAlchemyRepository, cached: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Validate USD-only returns with the final clock while never fetching FX.

    Given: a USD main price aged 299 seconds and a metadata await lasting two seconds.
    When: the order is valued on a cold or cached main path.
    Then: the now-stale main mark refuses and no FX query has occurred.
    """
    await _seed(
        repo,
        _Market(
            "usd",
            base="BTC",
            asset_type="crypto",
            price=100,
            timestamp=_NOW - timedelta(seconds=299),
        ),
    )
    clock = [_NOW]
    converter = USDConverter(repo, now=lambda: clock[0])
    fx = AsyncMock()
    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", fx)
    if cached:
        assert await converter.to_usd("usd", Decimal(1)) == 100
    original = repo.get_active_instrument_valuation_metadata

    async def delayed(identity: str) -> InstrumentValuationMetadataRow | None:
        metadata = await original(identity)
        clock[0] += timedelta(seconds=2)
        return metadata

    monkeypatch.setattr(repo, "get_active_instrument_valuation_metadata", delayed)
    with pytest.raises(PriceUnavailableError, match="price_stale"):
        await converter.to_usd("usd", Decimal(1))
    fx.assert_not_awaited()


async def test_main_lock_wait_uses_a_fresh_clock_before_return(
    repo: SQLAlchemyRepository,
) -> None:
    """A cold request cannot reuse the clock captured before waiting for another load.

    Given: a main mark aged 299 seconds and an already-held cache lock.
    When: a pending conversion resumes two seconds later.
    Then: the final main mark is refused rather than extending freshness across contention.
    """
    await _seed(
        repo,
        _Market(
            "usd",
            base="BTC",
            asset_type="crypto",
            price=100,
            timestamp=_NOW - timedelta(seconds=299),
        ),
    )
    clock = [_NOW]
    converter = USDConverter(repo, now=lambda: clock[0])
    await converter._cache_lock.acquire()
    task = asyncio.create_task(converter.to_usd("usd", Decimal(1)))
    try:
        await asyncio.sleep(0)
        assert not task.done()
        clock[0] += timedelta(seconds=2)
    finally:
        converter._cache_lock.release()
    with pytest.raises(PriceUnavailableError, match="price_stale"):
        await task


@pytest.mark.parametrize("cached", [False, True])
async def test_cache_does_not_admit_future_main_price(
    repo: SQLAlchemyRepository, cached: bool
) -> None:
    """Recheck main future skew on both cold and cached USD-only returns.

    Given: a USD main mark initially at the allowed five-second future boundary.
    When: the reader clock moves backward by one second before a subsequent lookup.
    Then: the six-second-future evidence refuses even inside the cache TTL.
    """
    await _seed(
        repo,
        _Market(
            "usd", base="BTC", asset_type="crypto", price=100, timestamp=_NOW + timedelta(seconds=5)
        ),
    )
    clock = [_NOW]
    converter = USDConverter(repo, now=lambda: clock[0])
    assert await converter.to_usd("usd", Decimal(1)) == 100
    if not cached:
        converter._invalidate("usd")
    clock[0] -= timedelta(seconds=1)
    with pytest.raises(PriceUnavailableError, match="price_stale"):
        await converter.to_usd("usd", Decimal(1))


@pytest.fixture
async def capped_eur_order(repo: SQLAlchemyRepository) -> TradeCommandSubmission:
    """Create an order for 1 EUR notional with a 1.70 USD daily cap."""
    async with repo.session() as session:
        session.add(
            UserTradingCaps(
                public_id="caps",
                user_public_id="user",
                max_daily_notional_usd=Decimal("1.70"),
                timestamp=_NOW,
                session_id="test",
                sequence_id=1,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    return TradeCommandSubmission(
        execution_exchange="paper",
        user_public_id="user",
        operator_public_id="operator",
        wallet_public_id="wallet",
        instrument_public_id="main",
        command_type="create",
        side="buy",
        order_type="limit",
        quantity=Decimal("0.01"),
        price=Decimal(100),
        source_surface="rest",
        idempotency_key=None,
    )


async def test_admission_stores_cent_usd_and_rolling_cap_never_revalues_it(
    repo: SQLAlchemyRepository, capped_eur_order: TradeCommandSubmission
) -> None:
    """Keep admission persistence and rolling notional in the same USD units.

    Given: Kraken starts at 1.25001 and then moves to 0.50 while Walutomat stays at 1.80.
    When: the first rounded-up admission value is persisted and a second EUR order is checked.
    Then: Kraken's close admits the first order and the cap sums stored 1.26 USD plus new 0.50 USD.
    """
    await _seed(repo, _Market("z-kraken", price=1.25001))
    await _seed(repo, _Market("a-walutomat", price=1.80, exchange="walutomat"))
    clock = [_NOW]
    converter = USDConverter(repo, now=lambda: clock[0])
    enforcer = TradingCapsEnforcer(repo, converter, now=lambda: clock[0])
    async with enforcer.guard(capped_eur_order) as guard:
        assert guard.submitted_notional_usd == 1.26
        async with repo.session() as session:
            session.add(
                TradeCommand(
                    public_id=guard.assigned_public_id,
                    timestamp=_NOW,
                    known_to=KNOWN_TO_MAX,
                    session_id="test",
                    sequence_id=1,
                    command_type="create",
                    shard_key="kraken.BTC-EUR.live",
                    wallet_public_id="wallet",
                    user_public_id="user",
                    exchange="kraken",
                    instrument="BTC-EUR",
                    mode="live",
                    strategy_id="manual",
                    client_order_id="client",
                    venue_client_id="venue",
                    side="buy",
                    order_type="limit",
                    quantity=0.01,
                    price=100,
                    submitted_notional_usd=Decimal(str(guard.submitted_notional_usd)),
                    status="cancelled",
                    created_at=_NOW,
                    correlation_id="correlation",
                )
            )
            await session.commit()
    history = await repo.get_user_recent_submits("user", _NOW - timedelta(hours=24))
    assert [row["submitted_notional_usd"] for row in history] == [1.26]
    async with repo.session() as session:
        candle = await session.get(Candle, 2)
        assert candle is not None
        candle.close = 0.5
        await session.commit()
    with pytest.raises(CapsViolationError, match="max_daily_notional_usd"):
        async with enforcer.guard(capped_eur_order):
            pytest.fail("Stored USD history must consume the configured cap")

    clock[0] += timedelta(seconds=301)
    with pytest.raises(CapsViolationError) as refused:
        async with enforcer.guard(capped_eur_order):
            pytest.fail("Admission must refuse an aged candle")
    assert refused.value.cap_type == "price_unavailable"
    assert "price_stale" in refused.value.detail


async def test_capped_eur_order_requires_candle_then_enforces_its_rate(
    repo: SQLAlchemyRepository, capped_eur_order: TradeCommandSubmission
) -> None:
    """Refuse a capped order on snapshot-only FX and apply the cap to live candle evidence.

    Given: a 1 EUR order, a 1.70 USD cap, and an inverse research snapshot implying 1.25 USD.
    When: admission is attempted before and after an equal-time candle values the order at 1.80 USD.
    Then: admission refuses for missing FX evidence first and for exceeding the cap afterward.
    """
    await _seed(repo, _Market("inverse-research", base="USD", quote="EUR", price=0.8, candle=False))
    converter = USDConverter(repo, now=lambda: _NOW)
    enforcer = TradingCapsEnforcer(repo, converter, now=lambda: _NOW)
    with pytest.raises(CapsViolationError) as refused:
        async with enforcer.guard(capped_eur_order):
            pytest.fail("Research snapshots cannot satisfy pricing admission")
    assert refused.value.cap_type == "price_unavailable"
    assert "fx_snapshot_missing" in refused.value.detail

    await _seed(repo, _Market("over-cap-candle", price=1.80, exchange="walutomat", snapshot=False))
    with pytest.raises(CapsViolationError, match="max_daily_notional_usd"):
        async with enforcer.guard(capped_eur_order):
            pytest.fail("The candle values the order above the cap")


@pytest.mark.parametrize("price", [1e-308, 1e308])
async def test_inverse_normalization_refuses_nonfinite_or_underflowed_rate(
    repo: SQLAlchemyRepository, price: float
) -> None:
    """Reject an unusable reciprocal even when the raw inverse rate is positive finite.

    Given: an extreme inverse raw rate and a constrained Decimal context.
    When: normalization overflows or underflows without trapping.
    Then: the unusable normalized rate cannot value an order.
    """
    await _seed(repo, _Market("inverse", base="USD", quote="EUR", price=price))
    with localcontext() as context:
        context.prec = 4
        context.Emax = 4
        context.Emin = -2
        context.traps[Overflow] = False
        with pytest.raises(PriceUnavailableError, match="fx_price_invalid"):
            await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


@pytest.mark.parametrize("removed", [False, True])
async def test_metadata_change_during_cold_load_refuses_mixed_quote_evidence(
    repo: SQLAlchemyRepository, removed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject a main definition removed or relabeled between its separate reads.

    Given: a valid main quote and candle whose subsequent current metadata differs.
    When: the converter assembles a cold main-price entry.
    Then: no mixed-currency identity enters the cache or produces USD exposure.
    """
    metadata = await repo.get_active_instrument_valuation_metadata("main")
    assert metadata is not None
    metadata["quote"] = "GBP"
    monkeypatch.setattr(
        repo,
        "get_active_instrument_valuation_metadata",
        AsyncMock(return_value=None if removed else metadata),
    )
    with pytest.raises(PriceUnavailableError, match="instrument_not_found"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


async def _seed_fx_candle(
    repo: SQLAlchemyRepository,
    market: _Market,
    *,
    open_at: datetime,
    complete: bool = True,
    snapshot_price: float | None = None,
) -> None:
    """Persist an FX plane with a candle and optionally a same-plane snapshot."""
    await _seed(
        repo,
        replace(market, candle=False, snapshot=snapshot_price is not None, price=snapshot_price),
    )
    async with repo.session() as session:
        session.add(_candle_row(market, open_at=open_at, complete=complete))
        await session.commit()


def _candle_row(market: _Market, *, open_at: datetime, complete: bool) -> Candle:
    """Construct one persisted candle in the FX test plane."""
    price = market.price
    close = 0.0 if price is None or math.isnan(price) else price
    return Candle(
        public_id=f"candle-{market.identity}-{int(open_at.timestamp())}",
        instrument_public_id=market.identity,
        open_at=open_at,
        timeframe="1m",
        open=close,
        high=close,
        low=close,
        close=close,
        volume=1.0,
        vwap=close,
        trades=1,
        source="calculated",
        complete=complete,
        timestamp=open_at,
        known_to=_NOW if market.closed == "candle" else KNOWN_TO_MAX,
        session_id="test",
        sequence_id=1,
    )


@pytest.mark.parametrize(
    "inverse,quote,price,expected", [(False, "EUR", 1.25, "250"), (True, "PLN", 4.0, "50")]
)
async def test_fx_leg_from_candles_in_both_orientations(
    repo: SQLAlchemyRepository,
    inverse: bool,
    quote: str,
    price: float,
    expected: str,
) -> None:
    """Resolve direct EUR-USD and inverse USD-PLN FX planes from 1m candle closes.

    Given: an EUR-quoted instrument with a completed EUR-USD candle or a PLN-quoted
        instrument with a provisional USD-PLN candle opened in the current minute,
    When: two units are converted to USD,
    Then: both direct and inverse 1m candle orientations produce exact USD notional.
    """
    main_id = f"main-{quote.lower()}"
    await _seed(repo, _Market(main_id, base="BTC", quote=quote, price=100, asset_type="crypto"))
    fx_market = (
        _Market("fx-pln", base="USD", quote="PLN", price=price, exchange="walutomat")
        if inverse
        else _Market("fx-eur", base="EUR", quote="USD", price=price, exchange="kraken")
    )
    open_at = _NOW if inverse else _NOW - timedelta(minutes=1)
    await _seed_fx_candle(repo, fx_market, open_at=open_at, complete=not inverse)
    assert await USDConverter(repo, now=lambda: _NOW).to_usd(main_id, Decimal(2)) == Decimal(
        expected
    )


@pytest.mark.parametrize(
    "candle_open_age", [60, STALENESS_THRESHOLD_SECONDS + 60, STALENESS_THRESHOLD_SECONDS + 61]
)
async def test_fx_pricing_ignores_same_and_other_plane_snapshots(
    repo: SQLAlchemyRepository,
    candle_open_age: int,
) -> None:
    """Same-plane snapshots are ignored even when the candle is stale.

    Given: an FX candle and a fresh snapshot for one plane, followed by
        another plane with only a usable snapshot,
    When: EUR exposure is converted to USD,
    Then: the first plane returns the candle rate or raises ``fx_price_stale``.
        The second plane's snapshot does not affect selection.
    """
    await _seed_fx_candle(
        repo,
        _Market("fx-pair", price=1.25, timestamp=_NOW - timedelta(seconds=5)),
        open_at=_NOW - timedelta(seconds=candle_open_age),
        snapshot_price=1.10,
    )
    converter = USDConverter(repo, now=lambda: _NOW)
    if candle_open_age > STALENESS_THRESHOLD_SECONDS + 60:
        with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
            await converter.to_usd("main", Decimal(2))
    else:
        assert await converter.to_usd("main", Decimal(2)) == Decimal("250")
    await _seed(
        repo,
        _Market(
            "fx-snapshot-only",
            candle=False,
            price=1.50,
            timestamp=_NOW + timedelta(seconds=1),
            exchange="walutomat",
        ),
    )
    if candle_open_age > STALENESS_THRESHOLD_SECONDS + 60:
        with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
            await converter.to_usd("main", Decimal(2))
    else:
        assert await converter.to_usd("main", Decimal(2)) == Decimal("250")


async def test_fx_candle_staleness_invalid_and_naive_guards(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FX 1m candles obey identical age, skew, naive, and positivity guards.

    Given: stale, future-skewed, naive, and invalid FX candle candidates,
    When: EUR exposure is converted to USD,
    Then: stale, skewed, and naive timestamps raise ``fx_price_stale`` while
        nonpositive close raises ``fx_price_invalid``.
    """
    await _seed_fx_candle(
        repo,
        _Market("fx-stale", base="EUR", quote="USD", price=1.25),
        open_at=_NOW - timedelta(seconds=STALENESS_THRESHOLD_SECONDS + 61),
        snapshot_price=1.5,
    )
    with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))

    skewed: UsdFxCandleCandidateRow = {
        "candle_public_id": "c-skew",
        "instrument_public_id": "fx-stale",
        "exchange": "kraken",
        "base": "EUR",
        "quote": "USD",
        "close": 1.25,
        "open_at": _NOW + timedelta(seconds=MAX_FUTURE_SKEW_SECONDS + 1),
    }
    monkeypatch.setattr(
        repo, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=[skewed])
    )
    with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))

    naive: UsdFxCandleCandidateRow = {**skewed, "open_at": _NOW.replace(tzinfo=None)}
    monkeypatch.setattr(
        repo, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=[naive])
    )
    with pytest.raises(PriceUnavailableError, match="fx_price_stale"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))

    zero_price: UsdFxCandleCandidateRow = {**skewed, "open_at": _NOW, "close": 0.0}
    monkeypatch.setattr(
        repo, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=[zero_price])
    )
    with pytest.raises(PriceUnavailableError, match="fx_price_invalid"):
        await USDConverter(repo, now=lambda: _NOW).to_usd("main", Decimal(1))


async def test_fx_candles_are_reread_per_call_and_skipped_for_usd(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FX 1m candle evidence is reread on every conversion and skipped for USD quotes.

    Given: a USD-quoted main instrument and an EUR-quoted main instrument,
    When: ``to_usd`` runs once for USD and twice for EUR inside the main cache TTL,
    Then: ``get_active_usd_fx_candle_candidates`` is not awaited for USD and is
        awaited twice for EUR.
    """
    await _seed(repo, _Market("usd-only", base="BTC", quote="USD", price=50, asset_type="crypto"))
    await _seed_fx_candle(
        repo,
        _Market("fx-eur", base="EUR", quote="USD", price=1.25, exchange="kraken"),
        open_at=_NOW - timedelta(seconds=60),
    )
    fx_candles = AsyncMock(wraps=repo.get_active_usd_fx_candle_candidates)
    monkeypatch.setattr(repo, "get_active_usd_fx_candle_candidates", fx_candles)
    converter = USDConverter(repo, now=lambda: _NOW)

    assert await converter.to_usd("usd-only", Decimal(2)) == Decimal("100")
    fx_candles.assert_not_awaited()

    assert await converter.to_usd("main", Decimal(2)) == Decimal("250")
    assert await converter.to_usd("main", Decimal(2)) == Decimal("250")
    assert fx_candles.await_count == 2


def test_inverse_fx_normalization_overflow_is_refused() -> None:
    """Treat a trapped overflow while inverting a USD-based quote as unusable evidence.

    Given: a positive finite USD-based FX price whose inverse exceeds the Decimal exponent range.
    When: the rate is normalized with overflow trapping enabled.
    Then: no rate is produced instead of the exception escaping.
    """
    candidate: UsdFxCandleCandidateRow = {
        "candle_public_id": "candle-overflow",
        "instrument_public_id": "usd-pln",
        "exchange": "walutomat",
        "base": "USD",
        "quote": "PLN",
        "close": 1e-300,
        "open_at": _NOW,
    }
    with localcontext() as context:
        context.Emax = 4
        context.traps[Overflow] = True
        assert _normalized_fx_rate(candidate, _NOW) is None
