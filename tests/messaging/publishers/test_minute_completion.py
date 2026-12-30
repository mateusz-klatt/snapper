"""Tests for minute completion — the flat bar for an observed tradeless minute.

The load-bearing test in this module is
``TestLivenessGate.test_minute_the_feed_was_not_witnessed_across_emits_nothing``:
a flat bar is an ASSERTION that the venue was live and nobody traded, so a
minute the publisher cannot prove it observed must produce no row at all. Every
other refusal test exists for the same reason — degradation is always toward
today's sparse plane, never toward a fabricated bar.
"""

import asyncio
import gc
import time
from collections.abc import AsyncIterator
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import select

from snapper.config.app import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._subscription_health import SubscriptionStatus
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.publishers import base as base_module
from snapper.messaging.publishers.base import _SWEEP_YIELD_EVERY
from snapper.messaging.publishers.base import CompletionClock
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher
from snapper.messaging.publishers.kraken_equities import KrakenEquitiesMarketDataPublisher
from snapper.messaging.publishers.kraken_futures import KrakenFuturesMarketDataPublisher
from snapper.messaging.publishers.minute_completion import EMITTED
from snapper.messaging.publishers.minute_completion import MINUTE_SWEEP_MARGIN_S
from snapper.messaging.publishers.minute_completion import PUBLISH_FAILED
from snapper.messaging.publishers.minute_completion import SKIP_ALREADY_EMITTED
from snapper.messaging.publishers.minute_completion import SKIP_FEED_BREAK
from snapper.messaging.publishers.minute_completion import SKIP_NOT_OBSERVED
from snapper.messaging.publishers.minute_completion import SKIP_UNARMED
from snapper.messaging.publishers.minute_completion import SKIP_UNCONFIRMED
from snapper.messaging.publishers.minute_completion import SKIP_UNSWEPT
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.publishers.minute_completion import build_flat_minute_bar
from snapper.messaging.publishers.minute_completion import confirmed_trade_symbols
from snapper.messaging.publishers.walutomat import WalutomatMarketDataPublisher
from snapper.messaging.schemas.data import CandleData

_SYMBOL = "BTC-USD"
_SETTLE_S = 8.0
_SPOT_SETTLE_S = 20.0
_MINUTE = 60
_BASE = int(datetime(2026, 8, 4, 12, 0, tzinfo=UTC).timestamp())
"""UNIX start of the reference minute every test sweeps."""
_MARK_AT = datetime(2026, 8, 4, 12, 5, 12, tzinfo=UTC)
"""Production time of the completion marks the mark-driven tests sweep."""


class _Roster:
    """Mutable stand-in for the publisher's confirmed-trade-subscription roster."""

    def __init__(self, symbols: set[str]) -> None:
        """Store the initially confirmed symbols.

        Args:
            symbols: Native symbols to report as confirmed.
        """
        self.symbols = symbols

    def __call__(self) -> dict[str, int]:
        """Return the currently confirmed symbols, each live since the epoch.

        Returns:
            The confirmed native symbols mapped to a first live minute of 0.
        """
        return dict.fromkeys(self.symbols, 0)


class _Switch:
    """Mutable stand-in for the DB-backed minute-completion kill switch."""

    def __init__(self, on: bool) -> None:
        """Store the initial switch position.

        Args:
            on: Whether minute completion starts switched on.
        """
        self.on = on

    def __call__(self) -> bool:
        """Return the current switch position.

        Returns:
            True while minute completion is switched on.
        """
        return self.on


class _Recorder:
    """Capture published market-data messages in place of the ZMQ publisher."""

    def __init__(self) -> None:
        """Initialize the empty capture log."""
        self.published: list[tuple[str, CandleData]] = []

    async def __call__(self, topic: str, message: CandleData) -> None:
        """Record one published message.

        Args:
            topic: ZMQ topic the publisher targeted.
            message: Published candle payload.
        """
        self.published.append((topic, message))


class _CompletionSettings:
    """Settings double exposing only the keys the emitter wiring reads."""

    def __init__(
        self,
        *,
        minute_completion: bool = True,
        candle_source: str = "trade_built",
        finalize_grace: int = 12,
    ) -> None:
        """Store the settings the Kraken minute-completion hooks read.

        Args:
            minute_completion: Value of ``candle_minute_completion``.
            candle_source: Value of ``spot_candle_source``.
            finalize_grace: Value of ``trade_built_finalize_grace_seconds``.
        """
        self.candle_minute_completion = minute_completion
        self.spot_candle_source = candle_source
        self.trade_built_finalize_grace_seconds = finalize_grace
        self.candle_identity_window_snapshot = False
        self.spot_completion_follows_consumer = False
        self.trade_built_max_consumer_lag_seconds = 0
        self.candle_identity_deterministic_from = None


async def _resolve_instrument(native_symbol: str) -> str:
    """Resolve any native symbol to a fixed instrument identity.

    Args:
        native_symbol: Native symbol the publisher is resolving.

    Returns:
        A fixed instrument public id.
    """
    del native_symbol
    return "00000000-0000-4000-8000-0000000f0002"


def _make_emitter(
    *,
    roster: Callable[[], dict[str, int]] | None = None,
    switch: _Switch | None = None,
    settle: float = _SETTLE_S,
) -> MinuteCompletionEmitter:
    """Build an emitter wired to test doubles.

    Args:
        roster: Confirmed-subscription roster double; defaults to one symbol.
        switch: Kill-switch double; defaults to switched on.
        settle: Settle slack before a minute is swept.

    Returns:
        A configured emitter with no evidence recorded yet.
    """
    return MinuteCompletionEmitter(
        roster=roster if roster is not None else _Roster({_SYMBOL}),
        enabled=switch if switch is not None else _Switch(True),
        settle_seconds=settle,
        resubscribe_settle_seconds=90.0,
    )


def _witness_minute(emitter: MinuteCompletionEmitter, minute: int) -> None:
    """Record an unbroken stream of frames across one whole minute.

    Args:
        emitter: Emitter receiving the witness frames.
        minute: UNIX start of the minute to witness.
    """
    stamp = float(minute)
    while stamp < minute + _MINUTE:
        emitter.observe_feed_frame(stamp)
        stamp += 4.0


def _witness_live_around(emitter: MinuteCompletionEmitter, minute: int) -> None:
    """Witness the swept minute plus the minute either side of it.

    Args:
        emitter: Emitter receiving the witness frames.
        minute: UNIX start of the minute under test.
    """
    for offset in (-_MINUTE, 0, _MINUTE):
        _witness_minute(emitter, minute + offset)


def _real_bar(
    minute: int,
    *,
    close: float = 105.0,
    vwap: float = 100.0,
    volume: float = 10.0,
    trades: int = 3,
) -> CandleUpdate:
    """Build a real trade-built 1m bar with a fixed 90..110 price envelope.

    Args:
        minute: UNIX start of the bar's minute.
        close: Bar close.
        vwap: Bar volume-weighted average price.
        volume: Bar volume.
        trades: Number of fills in the bar.

    Returns:
        A complete 1m :class:`CandleUpdate`.
    """
    return CandleUpdate(
        symbol=_SYMBOL,
        open=100.0,
        high=110.0,
        low=90.0,
        close=close,
        vwap=vwap,
        trades=trades,
        volume=volume,
        interval_begin=datetime.fromtimestamp(minute, UTC),
        interval=_MINUTE,
        complete=True,
    )


@dataclass(frozen=True)
class _Envelope:
    """Explicit OHLCV envelope for a rollup fixture bar.

    Attributes:
        open_price: Bar open.
        high: Bar high.
        low: Bar low.
        close: Bar close.
        vwap: Bar volume-weighted average price.
        volume: Bar volume.
        trades: Number of fills in the bar.
    """

    open_price: float
    high: float
    low: float
    close: float
    vwap: float
    volume: float
    trades: int


def _shaped_bar(minute: int, envelope: _Envelope) -> CandleUpdate:
    """Build a real 1m bar with an explicit price envelope.

    Args:
        minute: UNIX start of the bar's minute.
        envelope: OHLCV values for the bar.

    Returns:
        A complete 1m :class:`CandleUpdate`.
    """
    return CandleUpdate(
        symbol=_SYMBOL,
        open=envelope.open_price,
        high=envelope.high,
        low=envelope.low,
        close=envelope.close,
        vwap=envelope.vwap,
        trades=envelope.trades,
        volume=envelope.volume,
        interval_begin=datetime.fromtimestamp(minute, UTC),
        interval=_MINUTE,
        complete=True,
    )


def _prime_and_sweep(emitter: MinuteCompletionEmitter, minute: int) -> list[CandleUpdate]:
    """Park the sweep cursor on the previous minute, then sweep ``minute``.

    The first call after construction never emits — the cursor is SEEDED rather
    than re-derived from the clock — so a test that wants ``minute`` swept has to
    step the cursor onto it first.

    Args:
        emitter: Emitter under test, built with the default settle.
        minute: UNIX start of the minute to sweep.

    Returns:
        Flat bars produced for ``minute``.
    """
    emitter.due_flat_bars(float(minute) + _SETTLE_S + 2.0)
    return emitter.due_flat_bars(float(minute) + _MINUTE + _SETTLE_S + 2.0)


def _sweep_at(emitter: MinuteCompletionEmitter, minute: int) -> list[CandleUpdate]:
    """Sweep one minute on an emitter whose cursor is already primed.

    Args:
        emitter: Emitter under test, built with the default settle.
        minute: UNIX start of the minute to sweep.

    Returns:
        Flat bars produced for ``minute``.
    """
    return emitter.due_flat_bars(float(minute) + _MINUTE + _SETTLE_S + 2.0)


def _begin(minute: int) -> datetime:
    """Return the UTC interval-begin for a minute timestamp.

    Args:
        minute: UNIX start of the minute.

    Returns:
        The canonical UTC minute start.
    """
    return datetime.fromtimestamp(minute, UTC)


class TestFlatBarShape:
    """The bar a tradeless minute produces."""

    def test_flat_bar_is_flat_at_the_carried_close_with_zero_volume(self) -> None:
        """A flat minute bar states emptiness exactly as the 5m..1d planes do.

        Given a carried close of 105.0 for a minute the instrument did not trade,
        When the flat bar is built,
        Then every price column is that close, volume is 0.0, trades is 0 and the
            bar is complete — byte-identical in shape to the aggregator's own
            forward-filled higher-timeframe bar, so no new row shape enters the
            corpus.
        """
        bar = build_flat_minute_bar(_SYMBOL, _begin(_BASE), 105.0)
        assert bar.open == 105.0
        assert bar.high == 105.0
        assert bar.low == 105.0
        assert bar.close == 105.0
        assert bar.vwap == 105.0
        assert bar.volume == 0.0
        assert bar.trades == 0
        assert bar.complete is True
        assert bar.interval == 60
        assert bar.interval_begin == _begin(_BASE)
        assert bar.acquired_at is None

    def test_flat_bar_carries_the_author_it_is_given(self) -> None:
        """A flat bar built for a certified minute is authored by its mark.

        Given the production time of the mark that certified the minute,
        When the flat bar is built with it,
        Then the bar carries it as its acquisition time.
        """
        bar = build_flat_minute_bar(_SYMBOL, _begin(_BASE), 105.0, acquired_at=_MARK_AT)
        assert bar.acquired_at == _MARK_AT


class TestTradelessMinute:
    """A witnessed minute in which the instrument did not trade."""

    def test_tradeless_minute_on_a_live_feed_emits_one_flat_bar(self) -> None:
        """The operator's requirement: every minute boundary yields a candle.

        Given a feed witnessed edge to edge across the minute and a symbol whose
            last real bar closed at 105.0 in the preceding minute,
        When the settled minute is swept,
        Then exactly one flat bar is produced for that minute, flat at 105.0 with
            zero volume, zero trades and complete=True.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE, close=105.0))
        bars = _prime_and_sweep(emitter, _BASE)
        assert len(bars) == 1
        assert bars[0].symbol == _SYMBOL
        assert bars[0].interval_begin == _begin(_BASE)
        assert bars[0].close == 105.0
        assert bars[0].volume == 0.0
        assert bars[0].trades == 0
        assert bars[0].complete is True

    def test_run_of_tradeless_minutes_stays_flat_rather_than_drifting(self) -> None:
        """A carried close is copied forward, never recomputed.

        Given a first tradeless minute already filled at the carried close,
        When the following minute is also tradeless and swept,
        Then its bar carries the same close, so a run of empty minutes is a flat
            line rather than a drift.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        _witness_minute(emitter, _BASE + 2 * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE, close=105.0))
        first = _prime_and_sweep(emitter, _BASE)
        second = _sweep_at(emitter, _BASE + _MINUTE)
        assert [bar.close for bar in first] == [105.0]
        assert [bar.close for bar in second] == [105.0]
        assert second[0].interval_begin == _begin(_BASE + _MINUTE)


class TestLivenessGate:
    """The honesty boundary: no live evidence, no assertion."""

    def test_minute_the_feed_was_not_witnessed_across_emits_nothing(self) -> None:
        """Without proof the venue was live, no bar may be written at all.

        Given a symbol with a known close and a feed witnessed in the minutes
            either side but NOT during the minute itself,
        When that minute is swept,
        Then nothing is emitted and the refusal is counted, because the row
            would otherwise assert "the venue was live and nobody traded" about a
            minute the publisher cannot prove it observed.
        """
        emitter = _make_emitter()
        _witness_minute(emitter, _BASE - _MINUTE)
        _witness_minute(emitter, _BASE + _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_NOT_OBSERVED] == 1

    def test_minute_with_an_internal_feed_stall_emits_nothing(self) -> None:
        """A socket that went quiet mid-minute did not witness the whole minute.

        Given frames at both edges of the minute but a 22-second hole in the
            middle,
        When the minute is swept,
        Then nothing is emitted: edge coverage alone would have passed, and a
            reconnect that drops and returns inside a single minute is exactly
            the case edge coverage cannot see.
        """
        emitter = _make_emitter()
        _witness_minute(emitter, _BASE - _MINUTE)
        _witness_minute(emitter, _BASE + _MINUTE)
        for offset in (0.0, 4.0, 8.0, 30.0, 34.0, 56.0):
            emitter.observe_feed_frame(float(_BASE) + offset)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_NOT_OBSERVED] == 1

    def test_minute_whose_predecessor_is_dark_emits_nothing(self) -> None:
        """The connection has to be shown to predate the minute it describes.

        Given a feed witnessed during the minute and the one after but not the
            one before,
        When the minute is swept,
        Then nothing is emitted — this is the first fully-observed minute after a
            connect, and its predecessor's silence is unexplained.
        """
        emitter = _make_emitter()
        _witness_minute(emitter, _BASE)
        _witness_minute(emitter, _BASE + _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []

    def test_minute_whose_successor_is_dark_emits_nothing(self) -> None:
        """A feed that died at the boundary did not survive the minute.

        Given a feed witnessed before and during the minute but silent after it,
        When the minute is swept,
        Then nothing is emitted, because a socket that stopped delivering at the
            boundary may have stopped just inside it.
        """
        emitter = _make_emitter()
        _witness_minute(emitter, _BASE - _MINUTE)
        _witness_minute(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []

    def test_detected_feed_break_bars_every_overlapping_minute(self) -> None:
        """A reconnect the publisher knows about is never papered over.

        Given a live-looking witness across the minute but a feed break marked
            while it was in progress,
        When the minute is swept,
        Then nothing is emitted and the refusal is counted as a feed break — the
            subscription tracker resets its own staleness clock on re-confirm, so
            "looks fresh" is not evidence and the break has to be recorded
            explicitly.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.mark_feed_break(float(_BASE) + 30.0)
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_FEED_BREAK] == 1

    def test_minute_after_the_break_window_closes_is_assertable_again(self) -> None:
        """A break window expires; it does not disable the emitter for good.

        Given a feed break marked long enough before the minute that its settle
            window has closed,
        When the minute is swept,
        Then the flat bar is emitted normally.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.mark_feed_break(float(_BASE) - 200.0)
        assert len(_prime_and_sweep(emitter, _BASE)) == 1


class TestPerSymbolGates:
    """Per-symbol arming: subscription confirmation and an in-session close."""

    def test_symbol_with_no_real_bar_yet_never_gets_a_flat_bar(self) -> None:
        """Before the first print there is no observed price to carry.

        Given a fully witnessed minute and a confirmed subscription but no real
            bar ever seen for the symbol in this process,
        When the minute is swept,
        Then nothing is emitted: the last close is never seeded from the durable
            plane, so a fresh process cannot assert a price it never observed.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[EMITTED] == 0

    def test_symbol_whose_trade_subscription_is_unconfirmed_gets_nothing(self) -> None:
        """Silence on a channel nobody is listening to is not an observation.

        Given a symbol with a known close but absent from the confirmed-trade
            roster (its subscription is pending after a replay, say),
        When the minute is swept,
        Then nothing is emitted for it and the refusal is counted.
        """
        emitter = _make_emitter(roster=_Roster(set()))
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_UNCONFIRMED] == 1

    def test_minute_before_the_first_live_minute_gets_nothing(self) -> None:
        """A stream that became live during a minute certifies only the minutes after it.

        Given a symbol with a close from the minute before, whose stream is live
            from the minute after the swept one,
        When the minute is swept,
        Then nothing is emitted and the refusal is counted.
        """
        emitter = _make_emitter(roster=lambda: {_SYMBOL: _BASE + _MINUTE})
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_UNCONFIRMED] == 1

    def test_a_close_from_before_the_live_stretch_is_not_carried(self) -> None:
        """A price seen before a break is never carried across it.

        Given a symbol whose last real bar is two minutes before its stream
            became live again at the swept minute,
        When the minute is swept,
        Then nothing is emitted, though one real bar in the live stretch would arm it.
        """
        emitter = _make_emitter(roster=lambda: {_SYMBOL: _BASE})
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - 2 * _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_UNCONFIRMED] == 1

    def test_a_close_from_the_minute_the_stream_became_live_is_carried(self) -> None:
        """The partial minute in which the stream returned still shows a valid price.

        Given a symbol live from the swept minute, with a real bar in the minute before,
        When the minute is swept,
        Then one flat bar is emitted at that bar's close.
        """
        emitter = _make_emitter(roster=lambda: {_SYMBOL: _BASE})
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE, close=107.0))
        assert [bar.close for bar in _prime_and_sweep(emitter, _BASE)] == [107.0]

    def test_symbol_rejoining_the_roster_resumes_without_retro_filling(self) -> None:
        """Re-confirmation re-arms the symbol but never back-fills the hole.

        Given a symbol held out of one minute by an unconfirmed subscription,
        When it is back on the roster for the following minute,
        Then only the following minute is emitted — the held-out minute has no
            second chance and stays absent, which is the correct record.
        """
        roster = _Roster(set())
        emitter = _make_emitter(roster=roster)
        _witness_live_around(emitter, _BASE)
        _witness_minute(emitter, _BASE + 2 * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        roster.symbols = {_SYMBOL}
        resumed = _sweep_at(emitter, _BASE + _MINUTE)
        assert [bar.interval_begin for bar in resumed] == [_begin(_BASE + _MINUTE)]


class TestNoDoubleEmit:
    """A minute is asserted at most once, and never over a real bar."""

    def test_real_bar_for_the_swept_minute_suppresses_the_flat_bar(self) -> None:
        """The real bar wins; the two never collide on the same natural key.

        Given a real bar already observed for the minute being swept,
        When the sweep runs,
        Then no flat bar is produced for it, so the SCD2 natural key
            (instrument, '1m', open_at) is never contested by two different
            OHLCV values.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE, close=111.0))
        assert _prime_and_sweep(emitter, _BASE) == []
        assert emitter.counters()[SKIP_ALREADY_EMITTED] == 1

    def test_second_sweep_of_the_same_settled_minute_emits_nothing(self) -> None:
        """The sweep runs many times a second; only the first one asserts.

        Given a minute already swept,
        When the sweep runs again while the same minute is still the newest
            settled one,
        Then nothing further is emitted.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert len(_prime_and_sweep(emitter, _BASE)) == 1
        assert emitter.due_flat_bars(float(_BASE) + _MINUTE + _SETTLE_S + 9.0) == []

    def test_out_of_order_real_bar_does_not_rewind_the_floor(self) -> None:
        """A late correction for an older minute cannot restate a newer one.

        Given a real bar recorded for the minute and then a later-arriving bar
            for the PREVIOUS minute,
        When the following minute is swept,
        Then the carried close is still the newer bar's close.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        _witness_minute(emitter, _BASE + 2 * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE, close=222.0))
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE, close=111.0))
        emitter.due_flat_bars(float(_BASE + _MINUTE) + _SETTLE_S + 2.0)
        bars = _sweep_at(emitter, _BASE + _MINUTE)
        assert [bar.close for bar in bars] == [222.0]


class TestCursorTraps:
    """The Walutomat boundary-cursor traps this sweep inherits.

    The Walutomat per-poll candle loop learned three of these the hard way. Two
    carry over verbatim (a SEEDED cursor, and a backward clock step that stalls
    rather than rewinds); the third INVERTS, because a flat bar is an assertion
    rather than a reconstruction, so Walutomat's unbounded catch-up over every
    elapsed boundary is exactly the wrong behaviour here.
    """

    def test_first_sweep_after_construction_never_emits(self) -> None:
        """The cursor is seeded from state, never re-derived from the clock.

        Given a fresh emitter with full evidence for a settled minute,
        When the very first sweep runs,
        Then nothing is emitted: a cursor derived from the clock on the first
            tick would assert a minute the emitter was not running for.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert emitter.due_flat_bars(float(_BASE) + _MINUTE + _SETTLE_S + 2.0) == []

    def test_backward_clock_step_stalls_instead_of_re_emitting(self) -> None:
        """A clock that goes backwards must not republish a swept minute.

        Given a minute already swept,
        When the wall clock steps back so a much older minute looks settled,
        Then nothing is emitted and the cursor does not rewind — the following
            forward sweep still emits only the next minute, never a re-run of
            the stretch in between.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        _witness_minute(emitter, _BASE + 2 * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert len(_prime_and_sweep(emitter, _BASE)) == 1
        assert emitter.due_flat_bars(float(_BASE) - 120.0) == []
        forward = _sweep_at(emitter, _BASE + _MINUTE)
        assert [bar.interval_begin for bar in forward] == [_begin(_BASE + _MINUTE)]

    def test_long_stall_asserts_only_the_newest_minute_and_never_catches_up(self) -> None:
        """Catch-up is right for reconstruction and wrong for assertion.

        Given a sweep that has not run for five minutes while the feed stayed
            live,
        When it finally runs,
        Then exactly one bar is emitted, for the newest settled minute only. The
            skipped minutes are never back-filled: the sweep considers a single
            minute, so a minute passed over has no second chance by construction.
        """
        emitter = _make_emitter()
        for index in range(-1, 8):
            _witness_minute(emitter, _BASE + index * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.due_flat_bars(float(_BASE) + _SETTLE_S + 2.0)
        bars = _sweep_at(emitter, _BASE + 5 * _MINUTE)
        assert [bar.interval_begin for bar in bars] == [_begin(_BASE + 5 * _MINUTE)]

    def test_switched_off_emitter_advances_its_cursor_without_asserting(self) -> None:
        """Turning the switch back on starts at now, not at a backlog.

        Given the kill switch off across a minute,
        When it is switched back on for the following minute,
        Then only the following minute is emitted, so a long disabled stretch
            cannot flood the plane on re-enable.
        """
        switch = _Switch(False)
        emitter = _make_emitter(switch=switch)
        _witness_live_around(emitter, _BASE)
        _witness_minute(emitter, _BASE + 2 * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        assert _prime_and_sweep(emitter, _BASE) == []
        switch.on = True
        resumed = _sweep_at(emitter, _BASE + _MINUTE)
        assert [bar.interval_begin for bar in resumed] == [_begin(_BASE + _MINUTE)]

    def test_witness_ring_stays_bounded(self) -> None:
        """Witness history is a bounded ring, not a growing log.

        Given far more witnessed minutes than the retention window,
        When they have all been recorded,
        Then only a bounded number of spans is retained.
        """
        emitter = _make_emitter()
        for index in range(400):
            emitter.observe_feed_frame(float(_BASE + index * _MINUTE))
        assert len(emitter._observed) <= 131


def _sweep_mark(
    emitter: MinuteCompletionEmitter, through: int
) -> list[tuple[int, list[CandleUpdate]]]:
    """Consider every minute that one completion mark lets the sweep consider.

    Args:
        emitter: Emitter under test.
        through: UNIX time of the boundary the mark certifies.

    Returns:
        Each minute considered, with its flat bars, in order.
    """
    considered: list[tuple[int, list[CandleUpdate]]] = []
    while (step := emitter.next_flat_minute(float(through), acquired_at=_MARK_AT)) is not None:
        considered.append(step)
    return considered


class TestMarkDrivenSweep:
    """The sweep that follows the consumer's completion marks, one minute at a time."""

    def test_the_first_mark_only_seeds_the_cursor(self) -> None:
        """A fresh emitter asserts no minute it was not running for.

        Given a witnessed minute and a known close,
        When the first mark arrives, and then the same mark again,
        Then neither call considers a minute and the cursor rests before the mark.
        """
        emitter = _make_emitter()
        _witness_live_around(emitter, _BASE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))

        assert emitter.next_flat_minute(float(_BASE + _MINUTE), acquired_at=_MARK_AT) is None
        assert emitter.next_flat_minute(float(_BASE + _MINUTE), acquired_at=_MARK_AT) is None
        assert emitter._swept_through == _BASE

    def test_a_mark_sweeps_one_minute_per_call_authored_by_the_mark(self) -> None:
        """The caller can stop between minutes, and each flat bar names its mark.

        Given a cursor before the reference minute, four witnessed minutes and a
            known close,
        When a mark two minutes later is swept,
        Then two calls each consider one minute with a flat bar authored at the
            mark, and the next call considers nothing.
        """
        emitter = _make_emitter()
        for offset in (-1, 0, 1, 2):
            _witness_minute(emitter, _BASE + offset * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.next_flat_minute(float(_BASE), acquired_at=_MARK_AT)

        steps = _sweep_mark(emitter, _BASE + 2 * _MINUTE)

        assert [
            (minute, [(bar.interval_begin, bar.close, bar.acquired_at) for bar in bars])
            for minute, bars in steps
        ] == [
            (_BASE, [(_begin(_BASE), 105.0, _MARK_AT)]),
            (_BASE + _MINUTE, [(_begin(_BASE + _MINUTE), 105.0, _MARK_AT)]),
        ]
        assert emitter.counters()["last_swept_minute"] == _begin(_BASE + _MINUTE).isoformat()

    def test_a_switched_off_or_unwitnessed_minute_is_considered_without_bars(self) -> None:
        """The cursor moves through minutes that produce nothing.

        Given a seeded cursor, a known close, no witness and the emitter off,
        When a mark sweeps one minute, the emitter is switched on, and a mark
            sweeps the next minute,
        Then both minutes are considered without bars, and only the second
            counts as not observed.
        """
        switch = _Switch(False)
        emitter = _make_emitter(switch=switch)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.next_flat_minute(float(_BASE), acquired_at=_MARK_AT)

        assert _sweep_mark(emitter, _BASE + _MINUTE) == [(_BASE, [])]
        switch.on = True
        assert _sweep_mark(emitter, _BASE + 2 * _MINUTE) == [(_BASE + _MINUTE, [])]
        assert emitter.counters()[SKIP_NOT_OBSERVED] == 1

    def test_a_mark_behind_the_cursor_considers_nothing(self) -> None:
        """A cursor the wall-clock sweep moved ahead never rewinds.

        Given a cursor the wall-clock sweep left on the reference minute,
        When an older mark arrives,
        Then nothing is considered and the cursor stays.
        """
        emitter = _make_emitter()
        _prime_and_sweep(emitter, _BASE)

        assert emitter.next_flat_minute(float(_BASE - _MINUTE), acquired_at=_MARK_AT) is None
        assert emitter._swept_through == _BASE

    def test_minutes_older_than_the_witness_retention_are_passed_over_at_once(self) -> None:
        """A long consumer lag costs one step, not one call per lost minute.

        Given a cursor 200 minutes behind the newest witnessed minute, and the
            oldest assertable minute witnessed with its neighbours,
        When a mark at the newest witnessed minute is swept once,
        Then the expired minutes count as unswept, and the minute considered is
            the oldest assertable one, with its flat bar.
        """
        emitter = _make_emitter()
        emitter.next_flat_minute(float(_BASE), acquired_at=_MARK_AT)
        newest = _BASE + 200 * _MINUTE
        oldest = newest - 129 * _MINUTE
        for minute in (oldest - _MINUTE, oldest, oldest + _MINUTE, newest):
            _witness_minute(emitter, minute)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))

        step = emitter.next_flat_minute(float(newest), acquired_at=_MARK_AT)

        assert step is not None
        minute, bars = step
        assert minute == oldest
        assert [bar.interval_begin for bar in bars] == [_begin(oldest)]
        assert emitter.counters()[SKIP_UNSWEPT] == 71

    def test_a_jump_never_passes_the_mark(self) -> None:
        """Minutes the mark does not certify stay unconsidered.

        Given a cursor far behind, and an oldest assertable minute newer than the
            mark's last minute,
        When the mark is swept,
        Then the cursor stops at the mark's last minute, every minute up to it
            counts as unswept, and nothing is considered.
        """
        emitter = _make_emitter()
        emitter.next_flat_minute(float(_BASE), acquired_at=_MARK_AT)
        _witness_minute(emitter, _BASE + 300 * _MINUTE)

        assert emitter.next_flat_minute(float(_BASE + 10 * _MINUTE), acquired_at=_MARK_AT) is None
        assert emitter._swept_through == _BASE + 9 * _MINUTE
        assert emitter.counters()[SKIP_UNSWEPT] == 10


class TestTradeBreak:
    """A break of the trade-built stream forgets every close and arms a floor."""

    def test_a_trade_break_forgets_every_close_and_bars_the_settle_window(self) -> None:
        """A carried close is stale after any break.

        Given a known close, four witnessed minutes and a seeded cursor,
        When a trade break without a floor is marked at the reference minute,
        Then no close is known, the reference minute is refused as a feed
            break, and no floor is set.
        """
        emitter = _make_emitter()
        for offset in (-1, 0, 1, 2):
            _witness_minute(emitter, _BASE + offset * _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        emitter.next_flat_minute(float(_BASE), acquired_at=_MARK_AT)

        emitter.mark_trade_break(arm_after=None, now=float(_BASE))

        assert emitter.counters()["known_closes"] == 0
        assert _sweep_mark(emitter, _BASE + _MINUTE) == [(_BASE, [])]
        assert emitter.counters()[SKIP_FEED_BREAK] == 1
        assert emitter._arm_floor is None

    def test_a_bar_below_the_arming_floor_arms_no_close(self) -> None:
        """A bar emitted before the break cannot become the newest close.

        Given a trade break whose arming floor is the reference minute,
        When a real bar of the previous minute arrives, then one of the
            reference minute,
        Then the first is counted as unarmed and arms nothing, and the second
            arms its close.
        """
        emitter = _make_emitter()
        emitter.mark_trade_break(arm_after=_BASE, now=float(_BASE))

        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE, close=99.0))
        assert emitter.counters()["known_closes"] == 0
        assert emitter.counters()[SKIP_UNARMED] == 1
        emitter.observe_real_bar(_real_bar(_BASE, close=101.0))
        assert emitter._last_close[_SYMBOL].close == 101.0

    def test_the_arming_floor_only_rises(self) -> None:
        """An older or missing floor never lowers the current one.

        Given a floor one minute after the reference minute,
        When a break with the reference minute and one without a floor follow,
        Then the floor stays where it was.
        """
        emitter = _make_emitter()
        emitter.mark_trade_break(arm_after=_BASE + _MINUTE, now=float(_BASE))
        emitter.mark_trade_break(arm_after=_BASE, now=float(_BASE))
        emitter.mark_trade_break(arm_after=None, now=float(_BASE))

        assert emitter._arm_floor == _BASE + _MINUTE


class TestSweepCounters:
    """Every refusal is legible on the operator surface."""

    def test_counters_name_the_gate_that_refused(self) -> None:
        """A hole in the plane has to be explainable, not merely asserted.

        Given a sweep refused because the minute was not witnessed,
        When the counters are read,
        Then they name that gate and report the eligible-symbol population and
            the last minute considered.
        """
        emitter = _make_emitter()
        _witness_minute(emitter, _BASE - _MINUTE)
        _witness_minute(emitter, _BASE + _MINUTE)
        emitter.observe_real_bar(_real_bar(_BASE - _MINUTE))
        _prime_and_sweep(emitter, _BASE)
        counters = emitter.counters()
        assert counters[SKIP_NOT_OBSERVED] == 1
        assert counters["known_closes"] == 1
        assert counters["last_swept_minute"] == _begin(_BASE).isoformat()


class TestPublisherRosterHooks:
    """The hooks that bind the roster gate to the live subscription tracker.

    The rest of this module exercises ``confirmed_trade_symbols`` directly and
    injects a roster double into the emitter, so without these tests the wiring
    from publisher to tracker — the link the whole liveness argument rests on —
    is never executed. They also cover the base-class defaults, which the
    venue subclasses override but which any future publisher inherits.
    """

    def test_base_publisher_names_nobody(self) -> None:
        """A publisher with no tracker must arm no symbol at all.

        Given the base implementation,
        When the roster is read,
        Then it is empty — a publisher that cannot observe per-symbol
            subscription health has no grounds to assert silence for any
            symbol, so the safe default is to name nobody rather than to
            fall back to the symbol mapper.
        """
        publisher = WalutomatMarketDataPublisher(symbols=[])
        assert publisher._confirmed_trade_roster() == {}

    def test_base_settle_is_the_bare_scheduling_margin(self) -> None:
        """Futures inherits this value, and it is the first venue to be enabled.

        Given the base implementation,
        When the settle slack is read,
        Then it is the bare margin — correct for a venue that finalizes a
            minute the instant it ends, which futures does: its aggregator
            pops completed buckets against an un-graced wall clock.
        """
        publisher = WalutomatMarketDataPublisher(symbols=[])
        assert publisher._minute_sweep_settle_seconds() == MINUTE_SWEEP_MARGIN_S

    def test_spot_settle_adds_the_venues_own_finalize_grace(self) -> None:
        """Spot pops buckets a grace period late, so the sweep must wait longer.

        Given a Spot publisher whose finalize grace is 12 seconds,
        When the settle slack is read,
        Then it is that grace plus the scheduling margin — sweeping earlier
            would race a real bar for the same minute.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(
            AppSettings, _CompletionSettings(candle_source="trade_built", finalize_grace=12)
        )
        assert publisher._minute_sweep_settle_seconds() == 12.0 + MINUTE_SWEEP_MARGIN_S

    def test_spot_roster_is_empty_before_the_client_exists(self) -> None:
        """Startup ordering must not raise, and must not arm anything.

        Given a Spot publisher whose exchange client is not yet built,
        When the roster is read,
        Then it is empty rather than an error.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher._exchange_client = None
        assert publisher._confirmed_trade_roster() == {}

    def test_spot_roster_reads_the_live_tracker(self) -> None:
        """The binding under test: publisher hook to tracker to native symbols.

        Given a Spot client whose tracker holds a confirmed ticker entry and
            an unmappable trade entry,
        When the roster is read,
        Then nothing is armed — the ticker entry because ticker confirmation
            must never arm a symbol, the trade entry because an unmappable
            wire symbol is skipped rather than raised.

        Deliberately asserts a refusal rather than a mapping: the venue hook
        resolves through the DB-backed symbol mapper, so a positive case would
        pin this test to whichever aliases the fixture seeds. What needs
        covering here is the binding itself — the hook reaching a live tracker
        and projecting it — which this exercises end to end.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher._exchange_client = cast(
            KrakenExchangeClient,
            _TrackerStub(
                {
                    ("ticker", "XBT/USD"): _health_entry(channel="ticker"),
                    ("trade", "UNKNOWN/PAIR"): _health_entry(symbol="UNKNOWN/PAIR"),
                }
            ),
        )
        assert publisher._confirmed_trade_roster() == {}

    def test_futures_roster_is_empty_before_the_client_exists(self) -> None:
        """Startup ordering must not raise on the first venue to be enabled.

        Given a Futures publisher whose exchange client is not yet built,
        When the roster is read,
        Then it is empty rather than an error.
        """
        publisher = KrakenFuturesMarketDataPublisher(symbols=[])
        publisher._exchange_client = None
        assert publisher._confirmed_trade_roster() == {}

    def test_futures_roster_reads_the_live_tracker(self) -> None:
        """Futures binds to its own tracker with its own symbol mapping.

        Given a Futures client whose tracker holds a ticker entry and an
            unmappable trade entry,
        When the roster is read,
        Then nothing is armed.

        Scoped the same way as the Spot case above and for the same reason:
        the venue mappers resolve through the DB-backed symbol mapper, so a
        positive assertion here would pin the test to whichever aliases the
        fixture happens to seed. The projection itself is proved symbol by
        symbol in ``TestConfirmedTradeRoster``.
        """
        publisher = KrakenFuturesMarketDataPublisher(symbols=[])
        publisher._exchange_client = cast(
            KrakenFuturesExchangeClient,
            _TrackerStub(
                {
                    ("ticker", "PF_XBTUSD"): _health_entry(channel="ticker", symbol="PF_XBTUSD"),
                    ("trade", "UNKNOWN_PAIR"): _health_entry(symbol="UNKNOWN_PAIR"),
                }
            ),
        )
        assert publisher._confirmed_trade_roster() == {}


class _TrackerStub:
    """Minimal exchange-client stand-in exposing only the health snapshot."""

    def __init__(self, snapshot: dict[tuple[str, str], _SymbolEntry]) -> None:
        """Store the snapshot the publisher hook will read.

        Args:
            snapshot: Tracker rows keyed by ``(channel, wire symbol)``.
        """
        self._snapshot = snapshot

    def subscription_health_snapshot(self) -> dict[tuple[str, str], _SymbolEntry]:
        """Return the stored snapshot.

        Returns:
            Tracker rows keyed by ``(channel, wire symbol)``.
        """
        return self._snapshot


def _health_entry(
    *,
    channel: str = "trade",
    status: SubscriptionStatus = "confirmed",
    quarantined: bool = False,
    ever_confirmed: bool = True,
    symbol: str = "XBT/USD",
) -> _SymbolEntry:
    """Build a subscription-health entry for roster projection tests.

    Args:
        channel: Tracker channel key.
        status: Subscription lifecycle status.
        quarantined: Whether the entry is quarantined.
        ever_confirmed: Lifetime confirmation flag.
        symbol: Wire-format symbol.

    Returns:
        A populated entry.
    """
    return _SymbolEntry(
        channel=channel,
        symbol=symbol,
        status=status,
        requested_at=1.0,
        confirmed_at=2.0,
        quarantined=quarantined,
        ever_confirmed=ever_confirmed,
        live_since=1.0,
    )


def _to_native(wire_symbol: str) -> str:
    """Map a fixture wire symbol to native, rejecting one unmappable value.

    Args:
        wire_symbol: Wire-format symbol.

    Returns:
        The native symbol.

    Raises:
        ValueError: When the wire symbol is the unmappable fixture value.
    """
    if wire_symbol == "UNKNOWN/PAIR":
        raise ValueError(wire_symbol)
    return wire_symbol.replace("XBT", "BTC").replace("/", "-")


class TestConfirmedTradeRoster:
    """Projecting subscription health to an armed symbol set."""

    def test_confirmed_trade_entries_map_to_native_symbols(self) -> None:
        """A confirmed trade subscription arms its symbol.

        Given a confirmed trade entry,
        When the roster is projected,
        Then the native symbol is armed.
        """
        snapshot = {("trade", "XBT/USD"): _health_entry()}
        assert set(confirmed_trade_symbols(snapshot, _to_native)) == {"BTC-USD"}

    def test_ticker_entries_are_ignored(self) -> None:
        """Ticker confirmation must never arm a symbol.

        Given only a confirmed TICKER entry,
        When the roster is projected,
        Then nothing is armed — a reconnect re-seeds the wildcard ticker
            universe as confirmed while trade entries drop back to pending, so
            reading ticker would arm the whole universe on a connection whose
            trade subscriptions have not returned.
        """
        snapshot = {("ticker", "XBT/USD"): _health_entry(channel="ticker")}
        assert confirmed_trade_symbols(snapshot, _to_native) == {}

    def test_entries_awaiting_their_replay_are_ignored(self) -> None:
        """A stream of a broken connection arms nothing until it is replayed.

        Given: BTC/USD confirmed on a healthy connection and ETH/USD still
            confirmed from a connection that broke,
        When: The broken connection's streams await their replay and the roster
            is projected,
        Then: Only BTC-USD is armed, and ETH-USD returns once its ACK arrives.
        """
        tracker = SubscriptionHealthTracker()
        tracker.mark_confirmed("trade", "XBT/USD")
        tracker.mark_confirmed("trade", "ETH/USD")
        tracker.await_replay("trade", ["ETH/USD"])
        assert set(confirmed_trade_symbols(tracker.snapshot(), _to_native)) == {"BTC-USD"}
        tracker.mark_confirmed("trade", "ETH/USD")
        assert set(confirmed_trade_symbols(tracker.snapshot(), _to_native)) == {
            "BTC-USD",
            "ETH-USD",
        }

    def test_pending_entries_are_ignored(self) -> None:
        """A subscription awaiting its ACK arms nothing.

        Given a trade entry still pending after a reconnect replay,
        When the roster is projected,
        Then nothing is armed.
        """
        snapshot = {("trade", "XBT/USD"): _health_entry(status="pending")}
        assert confirmed_trade_symbols(snapshot, _to_native) == {}

    def test_failed_entries_are_ignored(self) -> None:
        """A failed subscription arms nothing.

        Given a trade entry whose subscription failed,
        When the roster is projected,
        Then nothing is armed.
        """
        snapshot = {("trade", "XBT/USD"): _health_entry(status="failed")}
        assert confirmed_trade_symbols(snapshot, _to_native) == {}

    def test_quarantined_entries_are_ignored(self) -> None:
        """A quarantined never-streamer arms nothing.

        Given a trade entry the tracker has quarantined,
        When the roster is projected,
        Then nothing is armed, so a delisted pair drops out of the sweep on its
            own rather than needing a stale-carry timeout.
        """
        snapshot = {("trade", "XBT/USD"): _health_entry(quarantined=True)}
        assert confirmed_trade_symbols(snapshot, _to_native) == {}

    def test_never_confirmed_entries_are_ignored(self) -> None:
        """An entry that has never confirmed in its life arms nothing.

        Given a trade entry with the lifetime confirmation flag unset,
        When the roster is projected,
        Then nothing is armed.
        """
        snapshot = {("trade", "XBT/USD"): _health_entry(ever_confirmed=False)}
        assert confirmed_trade_symbols(snapshot, _to_native) == {}

    def test_unmappable_wire_symbols_are_skipped(self) -> None:
        """An unknown wire symbol is dropped rather than raising.

        Given a confirmed entry whose wire symbol has no native mapping,
        When the roster is projected,
        Then it is skipped and the healthy entry still arms.
        """
        snapshot = {
            ("trade", "UNKNOWN/PAIR"): _health_entry(symbol="UNKNOWN/PAIR"),
            ("trade", "XBT/USD"): _health_entry(),
        }
        assert set(confirmed_trade_symbols(snapshot, _to_native)) == {"BTC-USD"}


class TestHigherTimeframeRollup:
    """Rolling a 5m window that contains flat bars."""

    @staticmethod
    def _aggregator(window_start: int) -> CandleAggregator:
        """Build a 5m aggregator whose live epoch predates the window.

        Args:
            window_start: UNIX start of the 5m window under test.

        Returns:
            A configured aggregator.
        """
        return CandleAggregator(["5m"], live_epoch=_begin(window_start - _MINUTE))

    @staticmethod
    def _close_window(aggregator: CandleAggregator, window_start: int) -> list[CandleUpdate]:
        """Advance the watermark past the window and collect its 5m bars.

        Two further minutes are folded because the aggregator's watermark is the
        START of the last FINALIZED minute, and a minute is finalized only once a
        strictly later one arrives.

        Args:
            aggregator: Aggregator holding the window.
            window_start: UNIX start of the 5m window.

        Returns:
            The 5m bars emitted while closing the window.
        """
        emitted: list[CandleUpdate] = []
        for minute in (window_start + 300, window_start + 360):
            emitted += [candle for _label, candle in aggregator.fold(_real_bar(minute))]
        return emitted

    def test_rollup_keeps_vwap_volume_and_trade_count_exact(self) -> None:
        """Flat bars contribute nothing to the rolled-up volume statistics.

        Given a 5m window of two real minutes (volume 10 at vwap 100, volume 30
            at vwap 200) and three flat minutes,
        When the window closes,
        Then volume is 40.0, trades is 10 and vwap is exactly 175.0 — a
            zero-volume bar adds zero to both the numerator and the denominator
            of the volume-weighted average, so the rollup is arithmetically
            identical to one computed without the flat bars.
        """
        window = _BASE
        aggregator = self._aggregator(window)
        aggregator.fold(
            _shaped_bar(
                window,
                _Envelope(
                    open_price=100.0,
                    high=110.0,
                    low=90.0,
                    close=105.0,
                    vwap=100.0,
                    volume=10.0,
                    trades=3,
                ),
            )
        )
        aggregator.fold(build_flat_minute_bar(_SYMBOL, _begin(window + 60), 105.0))
        aggregator.fold(
            _shaped_bar(
                window + 120,
                _Envelope(
                    open_price=105.0,
                    high=210.0,
                    low=105.0,
                    close=200.0,
                    vwap=200.0,
                    volume=30.0,
                    trades=7,
                ),
            )
        )
        for minute in (window + 180, window + 240):
            aggregator.fold(build_flat_minute_bar(_SYMBOL, _begin(minute), 200.0))
        bars = self._close_window(aggregator, window)
        assert len(bars) == 1
        assert bars[0].volume == 40.0
        assert bars[0].trades == 10
        assert bars[0].vwap == 175.0
        assert bars[0].open == 100.0
        assert bars[0].close == 200.0

    def test_window_opening_on_a_flat_bar_opens_at_the_carried_close(self) -> None:
        """The one real semantic shift, asserted rather than discovered later.

        Given a 5m window whose FIRST minute is tradeless at a carried close of
            200.0 and whose only real minute trades between 240.0 and 260.0,
        When the window closes,
        Then it opens at 200.0 and its low is 200.0 — the flat bar's price is a
            real prior print, so the widened extremes are defensible, but the
            window no longer opens at the first TRADED price, and bars either
            side of the cutover are computed differently.
        """
        window = _BASE
        aggregator = self._aggregator(window)
        aggregator.fold(build_flat_minute_bar(_SYMBOL, _begin(window), 200.0))
        aggregator.fold(
            _shaped_bar(
                window + 60,
                _Envelope(
                    open_price=250.0,
                    high=260.0,
                    low=240.0,
                    close=255.0,
                    vwap=250.0,
                    volume=5.0,
                    trades=2,
                ),
            )
        )
        bars = self._close_window(aggregator, window)
        assert len(bars) == 1
        assert bars[0].open == 200.0
        assert bars[0].low == 200.0
        assert bars[0].high == 260.0

    def test_fully_tradeless_window_prices_its_vwap_at_the_carried_close(self) -> None:
        """The dominant case once completion is on, and the one that was missed.

        Given a 5m window of five flat minutes at a carried close of 200.0,
        When the window closes,
        Then it is flat at 200.0 with volume 0.0, trades 0 and vwap 200.0 —
            never 0.0.

        This is not an edge case. With most instruments trading only a few
        minutes an hour, most higher-TF windows for most instruments are
        fully tradeless, so this path carries the majority of the rolled-up
        corpus once completion is enabled. It also reaches the durable plane
        offline, because the synthesized-candle backfill folds persisted 1m
        rows through this same aggregator.

        Before the volume-guard fallback carried the close, this window
        projected ``vwap=0.0`` while its OHLC named a real level. The existing
        rollup test above could not catch it: every window it builds contains
        at least one real bar, so ``volume > 0`` and the guard never fires.
        """
        window = _BASE
        aggregator = self._aggregator(window)
        for offset in range(0, 300, 60):
            aggregator.fold(build_flat_minute_bar(_SYMBOL, _begin(window + offset), 200.0))
        bars = self._close_window(aggregator, window)
        assert len(bars) == 1
        assert bars[0].volume == 0.0
        assert bars[0].trades == 0
        assert bars[0].vwap == 200.0
        assert bars[0].open == 200.0
        assert bars[0].high == 200.0
        assert bars[0].low == 200.0
        assert bars[0].close == 200.0


class TestVenueOptIn:
    """Which venues may complete their 1m plane, and which may never."""

    def test_kraken_spot_opts_in_only_in_trade_built_mode(self) -> None:
        """Native OHLC mode keeps the venue's own 1m plane untouched.

        Given a Kraken spot publisher,
        When the candle source is trade_built versus native,
        Then only trade_built supports minute completion.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, _CompletionSettings(candle_source="trade_built"))
        assert publisher._supports_minute_completion() is True
        publisher.settings = cast(AppSettings, _CompletionSettings(candle_source="native"))
        assert publisher._supports_minute_completion() is False

    def test_kraken_futures_opts_in(self) -> None:
        """Perpetuals never close, so a tradeless minute is unambiguous.

        Given a Kraken Futures publisher,
        When the venue hook is read,
        Then it supports minute completion.
        """
        publisher = KrakenFuturesMarketDataPublisher(symbols=["BTC-USD-PERP"])
        assert publisher._supports_minute_completion() is True

    def test_session_based_and_polling_venues_never_opt_in(self) -> None:
        """A flat bar on a closed market is a falsehood, not a convenience.

        Given the Kraken equities publisher (session-based, with holidays) and
            the Walutomat publisher (24/5, already emitting one bar per poll),
        When the venue hook is read,
        Then neither supports minute completion, so the global setting can never
            reach them.
        """
        equities = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        walutomat = WalutomatMarketDataPublisher(symbols=[])
        assert equities._supports_minute_completion() is False
        assert walutomat._supports_minute_completion() is False

    def test_switch_off_builds_no_emitter_and_leaves_the_flush_grace_alone(self) -> None:
        """Default off is byte-identical to the behaviour before this change.

        Given a trade-built Kraken spot publisher with the setting off,
        When the emitter is built and the flush grace read,
        Then no emitter exists and the grace is the unchanged default.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, _CompletionSettings(minute_completion=False))
        assert publisher._create_minute_emitter() is None
        assert publisher._candle_flush_grace_seconds() == base_module._CANDLE_FLUSH_GRACE_S

    def test_switch_on_builds_an_emitter_and_widens_the_flush_grace(self) -> None:
        """The higher-TF seal must wait for the last minute of the window.

        Given a trade-built Kraken spot publisher with a 12-second finalize
            grace and the setting on,
        When the emitter is built and the flush grace read,
        Then an emitter exists, the settle is the finalize grace plus the shared
            margin, and the flush grace exceeds that settle — otherwise every
            window would be sealed before its final minute arrived and that
            minute dropped as late.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, _CompletionSettings())
        assert publisher._create_minute_emitter() is not None
        assert publisher._minute_sweep_settle_seconds() == _SPOT_SETTLE_S
        assert publisher._candle_flush_grace_seconds() > _SPOT_SETTLE_S


class TestPublisherSweep:
    """The publisher-level path: publish, persist, and forge nothing."""

    @staticmethod
    def _publisher() -> KrakenMarketDataPublisher:
        """Build a Kraken spot publisher wired for a single sweep.

        Returns:
            A running publisher carrying a live minute-completion emitter.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, _CompletionSettings())
        publisher.running = True
        publisher._minute_emitter = _make_emitter(settle=_SPOT_SETTLE_S)
        repository = MagicMock(spec=Repository)
        repository.get_canonical_candle_public_id = AsyncMock(return_value=None)
        publisher.repository = repository
        return publisher

    @staticmethod
    def _prime(publisher: KrakenMarketDataPublisher, minute: int, *, with_close: bool) -> None:
        """Give the publisher's emitter evidence and park its cursor.

        Args:
            publisher: Publisher under test.
            minute: UNIX start of the minute to make assertable.
            with_close: Whether to record a prior real bar for the symbol.
        """
        emitter = publisher._minute_emitter
        assert emitter is not None
        _witness_live_around(emitter, minute)
        if with_close:
            emitter.observe_real_bar(_real_bar(minute - _MINUTE, close=105.0))
        emitter.due_flat_bars(float(minute) + _SPOT_SETTLE_S + 2.0)

    @staticmethod
    def _sweep_clock(monkeypatch: pytest.MonkeyPatch, minute: int) -> None:
        """Freeze the publisher's wall clock just past ``minute``'s settle.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            minute: UNIX start of the minute the sweep should consider settled.
        """
        settled_at = float(minute) + _MINUTE + _SPOT_SETTLE_S + 2.0
        monkeypatch.setattr(base_module, "wall_clock", lambda: settled_at)

    @pytest.mark.asyncio
    async def test_sweep_publishes_and_persists_a_flat_bar(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The swept minute reaches ZMQ and the writer queue as one bar.

        Given a publisher whose emitter is armed for a settled minute,
        When the sweep runs,
        Then a 1m CandleData is published flat at the carried close with zero
            volume, zero trades and complete=True, and the enqueued row carries
            source='synthesized' — the tag the aggregator's own flat bars have
            used on the 5m..1d planes since forward-fill shipped, so no schema
            change is needed to tell a Snapper-authored bar from a venue one.
        """
        publisher = self._publisher()
        self._prime(publisher, _BASE, with_close=True)
        recorder = _Recorder()
        monkeypatch.setattr(publisher, "_publish_message", recorder)
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert len(recorder.published) == 1
        topic, message = recorder.published[0]
        assert topic.endswith(".candles.1m")
        assert message.timeframe == "1m"
        assert message.open_at == _begin(_BASE)
        assert message.close == 105.0
        assert message.volume == 0.0
        assert message.trades == 0
        assert message.complete is True
        row = publisher._candle_write_queue.get_nowait()
        assert row["source"] == "synthesized"
        assert row["complete"] is True
        assert row["volume"] == 0.0
        assert row["trades"] == 0
        assert row["open"] == 105.0
        assert row["high"] == 105.0
        assert row["low"] == 105.0
        assert row["close"] == 105.0

    @pytest.mark.asyncio
    async def test_sweep_never_forges_feed_liveness(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A self-emitted bar must not satisfy the dark-feed watchdog.

        Given a publisher whose emitter is armed for a settled minute,
        When the sweep publishes a flat bar,
        Then neither the venue message watermark, the candle watermark, nor the
            per-symbol lag timestamps advance. A flat bar every 60 seconds
            refreshing those would make the 60-second dark-feed trigger
            unreachable, declare a WebSocket restart recovered on a dead socket,
            and report a healthy lag for a venue delivering nothing.
        """
        publisher = self._publisher()
        self._prime(publisher, _BASE, with_close=True)
        monkeypatch.setattr(publisher, "_publish_message", _Recorder())
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        self._sweep_clock(monkeypatch, _BASE)
        publisher._last_message_at = 0.0
        publisher._last_candle_msg_at = 0.0
        publisher._last_data_timestamps.clear()
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert publisher._candle_write_queue.qsize() == 1
        assert publisher._last_message_at == 0.0
        assert publisher._last_candle_msg_at == 0.0
        assert publisher._last_data_timestamps == {}

    @pytest.mark.asyncio
    async def test_sweep_folds_the_flat_bar_into_higher_timeframe_synthesis(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Completing the base plane is what makes higher-TF windows whole.

        Given a publisher with a 5m aggregator and an armed emitter,
        When the sweep runs,
        Then the flat minute has been folded into the aggregator, so the
            enclosing 5m window counts it as an observed minute rather than a
            hole.
        """
        publisher = self._publisher()
        aggregator = CandleAggregator(["5m"], live_epoch=_begin(_BASE - _MINUTE))
        publisher._candle_aggregator = aggregator
        self._prime(publisher, _BASE, with_close=True)
        monkeypatch.setattr(publisher, "_publish_message", _Recorder())
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert _BASE in aggregator._open_minutes[_SYMBOL]

    @pytest.mark.asyncio
    async def test_real_candle_frame_still_produces_todays_bar_unchanged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A minute WITH trades behaves exactly as it does today.

        Given a publisher running minute completion,
        When a real trade-built 1m frame is consumed,
        Then the published bar carries the real OHLCV and trade count, the row
            is tagged source='calculated' as before, and both the venue and
            candle liveness watermarks advance — nothing about the traded path
            changes.
        """
        publisher = self._publisher()
        recorder = _Recorder()
        monkeypatch.setattr(publisher, "_publish_message", recorder)
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        publisher._last_message_at = 0.0
        publisher._last_candle_msg_at = 0.0
        real = _real_bar(_BASE, close=105.0, volume=12.5, trades=4)
        consumed = await publisher._handle_candle_stream_item(
            real, ExchangeEnum.KRAKEN, "kraken", "1m"
        )
        assert consumed is True
        assert len(recorder.published) == 1
        _topic, message = recorder.published[0]
        assert message.volume == 12.5
        assert message.trades == 4
        assert message.close == 105.0
        assert message.complete is True
        row = publisher._candle_write_queue.get_nowait()
        assert row["source"] == "calculated"
        assert row["volume"] == 12.5
        assert row["trades"] == 4
        assert publisher._last_message_at > 0.0
        assert publisher._last_candle_msg_at > 0.0

    @pytest.mark.asyncio
    async def test_real_bar_for_the_minute_leaves_the_sweep_with_nothing_to_do(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A traded minute is written once, by the real path only.

        Given a real frame consumed for the settled minute,
        When the sweep for that same minute runs,
        Then it publishes nothing further and the writer queue holds exactly the
            one real row, so the two paths never contest the same SCD2 natural
            key.
        """
        publisher = self._publisher()
        self._prime(publisher, _BASE, with_close=False)
        recorder = _Recorder()
        monkeypatch.setattr(publisher, "_publish_message", recorder)
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._handle_candle_stream_item(
            _real_bar(_BASE, close=105.0), ExchangeEnum.KRAKEN, "kraken", "1m"
        )
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert len(recorder.published) == 1
        assert publisher._candle_write_queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_sweep_is_inert_without_an_emitter(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """With the feature off the sweep is a no-op on every publisher.

        Given a publisher with no emitter,
        When the sweep runs,
        Then nothing is queued for persistence.
        """
        publisher = self._publisher()
        publisher._minute_emitter = None
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert publisher._candle_write_queue.qsize() == 0

    @pytest.mark.asyncio
    async def test_one_failed_bar_does_not_stop_the_sweep(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A raising publish must never take the candle loop down with it.

        Given three armed symbols where the middle one raises on publish,
        When the sweep runs,
        Then the sweep completes, the other two symbols still publish, and
            the failure is counted.

        ``_candle_loop``'s exception handler is TERMINAL — it logs and lets
        the while loop exit — so without the per-bar guard a single raise in
        a sweep of ~1500 symbols would permanently stop 1m candle consumption
        for the whole venue. Trading one lost bar for a dead feed is never the
        right exchange.
        """
        symbols = ("A-USD", "B-USD", "C-USD")
        publisher = self._publisher()
        publisher._minute_emitter = _make_emitter(
            roster=_Roster(set(symbols)), settle=_SPOT_SETTLE_S
        )
        emitter = publisher._minute_emitter
        _witness_live_around(emitter, _BASE)
        for symbol in symbols:
            emitter.observe_real_bar(build_flat_minute_bar(symbol, _begin(_BASE - _MINUTE), 105.0))
        emitter.due_flat_bars(float(_BASE) + _SPOT_SETTLE_S + 2.0)
        published: list[str] = []

        async def _publish(candle: CandleUpdate, *_args: object) -> None:
            if candle.symbol == "B-USD":
                raise RuntimeError("zmq send failed")
            published.append(candle.symbol)

        monkeypatch.setattr(publisher, "_publish_synthesized_candle", _publish)
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert sorted(published) == ["A-USD", "C-USD"]
        assert emitter.counters()[PUBLISH_FAILED] == 1

    @pytest.mark.asyncio
    async def test_a_failed_bars_minute_is_gone_and_says_so(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The loss is permanent, so the counter is the only record of it.

        Given a symbol whose publish raised on the swept minute,
        When the same minute is swept again,
        Then nothing is republished — the floor advanced when the bar was
            BUILT, so the retry is refused as already emitted.

        Pinned rather than fixed: advancing the floor on publish instead of on
        build would need the emitter to hold bars until the publisher confirms
        them. Until that exists, ``publish_failed`` must stay a distinct
        counter and must never be folded into a generic error tally.
        """
        publisher = self._publisher()
        self._prime(publisher, _BASE, with_close=True)

        async def _boom(*_args: object) -> None:
            raise RuntimeError("zmq send failed")

        monkeypatch.setattr(publisher, "_publish_synthesized_candle", _boom)
        self._sweep_clock(monkeypatch, _BASE)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        emitter = publisher._minute_emitter
        assert emitter is not None
        assert emitter.counters()[PUBLISH_FAILED] == 1
        recorder = _Recorder()
        monkeypatch.setattr(publisher, "_publish_message", recorder)
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert recorder.published == []

    @pytest.mark.asyncio
    async def test_sweep_cancellation_still_propagates(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Shutdown must not be swallowed by the per-bar guard.

        Given a publish that raises CancelledError,
        When the sweep runs,
        Then the cancellation propagates rather than being counted as a
            publish failure — a guard that eats CancelledError would make the
            publisher unstoppable.
        """
        publisher = self._publisher()
        self._prime(publisher, _BASE, with_close=True)

        async def _cancelled(*_args: object) -> None:
            raise asyncio.CancelledError

        monkeypatch.setattr(publisher, "_publish_synthesized_candle", _cancelled)
        self._sweep_clock(monkeypatch, _BASE)
        with pytest.raises(asyncio.CancelledError):
            await publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        emitter = publisher._minute_emitter
        assert emitter is not None
        assert PUBLISH_FAILED not in emitter.counters()

    def test_sdk_reconnect_attempt_opens_a_feed_break(self) -> None:
        """The SDK reconnects internally; this hook is where we learn of it.

        Given a publisher with an armed emitter,
        When the patched SDK reports a reconnect attempt,
        Then a feed break is opened, so no minute overlapping the reconnect is
            asserted.
        """
        publisher = self._publisher()
        emitter = publisher._minute_emitter
        assert emitter is not None
        before = emitter._feed_break_until
        publisher._on_sdk_reconnect_attempt()
        assert emitter._feed_break_until > before

    def test_heartbeat_carries_the_sweep_ledger(self) -> None:
        """A hole in the plane must be explainable from the operator surface.

        Given a publisher with an emitter,
        When its venue feed health is read,
        Then the heartbeat meta carries the minute-completion counters.
        """
        publisher = self._publisher()
        health = publisher._venue_feed_health()
        assert "minute_completion" in health.meta
        assert health.degraded is False

    def test_heartbeat_is_unchanged_without_an_emitter(self) -> None:
        """Publishers that do not complete minutes contribute no completion ledger.

        Given a Kraken spot publisher with no emitter,
        When its venue feed health is read,
        Then the meta carries only the candle identity ledger, which the spot
            publisher reports whether or not it completes minutes.
        """
        publisher = self._publisher()
        publisher._minute_emitter = None
        health = publisher._venue_feed_health()
        assert set(health.meta) == {"candle_identity"}
        assert health.degraded is False


class _StubOwedEmitter:
    """Emitter double that owes a fixed set of flat bars on the next sweep."""

    def __init__(self, symbols: list[str]) -> None:
        """Record the symbols this double will produce a bar for.

        Args:
            symbols: Native symbols to owe one flat bar each.
        """
        self._symbols = symbols
        self.publish_failures = 0
        self.witnessed = 0

    def due_flat_bars(self, _now: float) -> list[CandleUpdate]:
        """Return one flat bar per configured symbol.

        Args:
            _now: Sweep wall clock, unused by the double.

        Returns:
            One flat bar per symbol, in configuration order.
        """
        minute = datetime.fromtimestamp(float(_BASE), tz=UTC)
        return [build_flat_minute_bar(symbol, minute, 100.0) for symbol in self._symbols]

    def observe_feed_frame(self, now: float | None = None) -> None:
        """Count a witnessed inbound frame.

        Args:
            now: Receipt time, unused by the double.
        """
        self.witnessed += 1

    def mark_publish_failed(self) -> None:
        """Count a publish failure the way the real emitter does."""
        self.publish_failures += 1


class TestPublisherEmitterWiring:
    """The three publisher methods that drive the emitter during a live feed.

    Everything else in this module builds a :class:`MinuteCompletionEmitter`
    and calls it directly, which leaves the publisher's own wiring — the code
    that actually runs in production — unexecuted. That is the same gap the
    roster hooks had, and it is why these three lines carried no coverage when
    the feature branch was measured against its own modules rather than
    against ``publishers/base``.
    """

    def test_every_inbound_frame_witnesses_the_venue(self) -> None:
        """The message hook is what feeds the witness gate its evidence.

        Given a publisher with an emitter attached,
        When an inbound frame is marked,
        Then the emitter is told, once per frame.

        This is the whole basis of the "we were listening" claim. Without the
        forward from publisher to emitter the witness ring stays empty, every
        minute fails the observation gate, and the feature silently emits
        nothing at all rather than failing loudly. The forward itself is what
        is asserted, because the forward is what was untested.
        """
        publisher = WalutomatMarketDataPublisher(symbols=[])
        emitter = _StubOwedEmitter([])
        publisher._minute_emitter = cast(MinuteCompletionEmitter, emitter)
        publisher._mark_feed_message()
        publisher._mark_feed_message()
        assert emitter.witnessed == 2

    @pytest.mark.asyncio
    async def test_the_sweep_publishes_every_bar_the_emitter_owes(self) -> None:
        """The sweep drains the emitter rather than taking only the first bar.

        Given an emitter owing flat bars for several symbols,
        When the 1m sweep runs,
        Then one bar is published per symbol, in order.

        A partial drain would leave part of the venue's plane incomplete on
        exactly the minutes the feature exists to complete, and would do it
        silently. Sized past ``_SWEEP_YIELD_EVERY`` so the cooperative yield
        actually fires: a real sweep spans roughly 1500 symbols and would
        otherwise hold the event loop for the whole venue, and a handful of
        symbols never reaches that branch.
        """
        publisher = WalutomatMarketDataPublisher(symbols=[])
        published: list[CandleUpdate] = []

        async def _capture(flat: CandleUpdate, _exchange: object, _emitter: object) -> None:
            published.append(flat)

        symbols = [f"SYM{index}-USD" for index in range(_SWEEP_YIELD_EVERY + 2)]
        emitter = _StubOwedEmitter(symbols)
        publisher._minute_emitter = cast(MinuteCompletionEmitter, emitter)
        publisher._publish_one_flat_bar = _capture
        await publisher._sweep_completed_minute(ExchangeEnum.WALUTOMAT, "1m")
        assert [bar.symbol for bar in published] == symbols

    @pytest.mark.asyncio
    async def test_flat_minutes_are_folded_into_the_rollup_they_close(self) -> None:
        """Flat bars are folded and published, not published raw.

        Given a publisher with a 5m aggregator and an attached emitter,
        When seven consecutive flat minutes are published,
        Then all seven 1m bars go out AND the 5m window they close is
            published from the same fold.

        Publishing the 1m row without folding would leave the rollups to
        diverge from the plane they are derived from — the dual-source hazard
        the rest of the candle work exists to close. Seven minutes rather than
        one because a rollup only appears once a bar arrives PAST the window
        end — the 12:00 window closes on the 12:06 bar, not the 12:05 one —
        and that closing publish is the half a single-bar test never reaches.
        """
        publisher = WalutomatMarketDataPublisher(symbols=[])
        publisher._candle_aggregator = CandleAggregator(["5m"])
        emitter = _StubOwedEmitter([])
        sent: list[tuple[CandleUpdate, str]] = []

        async def _record(candle: CandleUpdate, _exchange: object, timeframe: str) -> None:
            sent.append((candle, timeframe))

        publisher._publish_synthesized_candle = _record
        for step in range(7):
            minute = datetime.fromtimestamp(float(_BASE + step * _MINUTE), tz=UTC)
            await publisher._publish_one_flat_bar(
                build_flat_minute_bar("BTC-USD", minute, 100.0),
                ExchangeEnum.WALUTOMAT,
                cast(MinuteCompletionEmitter, emitter),
            )
        timeframes = [timeframe for _candle, timeframe in sent]
        assert timeframes.count("1m") == 7
        assert "5m" in timeframes
        assert all(candle.symbol == "BTC-USD" for candle, _timeframe in sent)


_PRODUCER_TASK = "_trade_built_candle_aggregator"
"""Name of the client's producer coroutine, replaced by the stream rig."""

_POP = "pop_completed"
"""Name of the builder method the stream rig scripts per tick."""


async def _idle_producer() -> None:
    """Stand in for the producer task; the rig runs every producer tick itself."""
    await asyncio.Event().wait()


class _StreamSettings(_CompletionSettings):
    """Settings double for a trade-built Spot publisher and its client."""

    def __init__(self, *, follows: bool, lag_bound: int = 0) -> None:
        """Store trade-built settings with minute completion on.

        Args:
            follows: Value of ``spot_completion_follows_consumer``.
            lag_bound: Value of ``trade_built_max_consumer_lag_seconds``.
        """
        super().__init__()
        self.spot_completion_follows_consumer = follows
        self.trade_built_max_consumer_lag_seconds = lag_bound


class _StreamRig:
    """A Spot publisher consuming a real trade-built stream in its real candle loop.

    The producer's ticks are run by the test with scripted bars, so the queue
    holds exactly the marks and bars the real producer enqueues for them.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        follows: bool,
        aggregator: CandleAggregator | None = None,
        lag_bound: int = 0,
    ) -> None:
        """Wire a real client, emitter and candle loop.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            follows: Whether completion follows the consumer.
            aggregator: Higher-timeframe aggregator, if any.
            lag_bound: Consumer lag bound in seconds.
        """
        self._monkeypatch = monkeypatch
        settings = _StreamSettings(follows=follows, lag_bound=lag_bound)
        client = KrakenExchangeClient.__new__(KrakenExchangeClient)
        client.settings = cast(AppSettings, settings)
        client._trade_built_candle_builder = TradeCandleBuilder(interval_seconds=60)
        client._trade_built_candle_queue = asyncio.Queue()
        client._trade_built_candle_aggregator_task = None
        client._trade_built_candles_enabled = False
        client._trade_candle_generation = 0
        client._trade_candle_marked_through = None
        client._trade_candle_popped_through = None
        client._trade_candle_overflow = None
        client._trade_candle_pending_break = None
        client._trade_candle_reset_listener = None
        client._trade_candle_last_tick_at = None
        client._trade_candle_overflows = 0
        client._trade_candle_discards = 0
        client._trade_candle_lost_bars = 0
        client._trade_candle_producer_restarts = 0
        monkeypatch.setattr(client, _PRODUCER_TASK, _idle_producer)
        self.client = client
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, settings)
        publisher.running = True
        publisher._exchange_client = client
        repository = MagicMock(spec=Repository)
        repository.get_canonical_candle_public_id = AsyncMock(return_value=None)
        publisher.repository = repository
        publisher._candle_aggregator = aggregator
        self.emitter = MinuteCompletionEmitter(
            roster=lambda: {"S1-EUR": 0, "S2-EUR": 0},
            enabled=lambda: True,
            settle_seconds=_SPOT_SETTLE_S,
            resubscribe_settle_seconds=90.0,
        )
        publisher._minute_emitter = self.emitter
        self.recorder = _Recorder()
        monkeypatch.setattr(publisher, "_publish_message", self.recorder)
        monkeypatch.setattr(publisher, "_ensure_instrument", _resolve_instrument)
        self.publisher = publisher

    def witness(self, first: int, last: int) -> None:
        """Witness the feed live across a range of minutes.

        Args:
            first: UNIX start of the first witnessed minute.
            last: UNIX start of the last witnessed minute.
        """
        for minute in range(first, last + _MINUTE, _MINUTE):
            _witness_minute(self.emitter, minute)

    def tick(self, at: int, bars: list[CandleUpdate]) -> None:
        """Run one producer tick that pops exactly these bars.

        Args:
            at: UNIX time of the tick.
            bars: Bars the builder pops at this tick.
        """
        self._monkeypatch.setattr(
            self.client._trade_built_candle_builder, _POP, lambda _cutoff: bars
        )
        self.client._produce_trade_candle_tick(datetime.fromtimestamp(at, UTC))

    async def consume(self, *, wall_flush: bool = False) -> None:
        """Run the candle loop until the queue is drained.

        Args:
            wall_flush: Whether one wall-clock flush tick runs after every item,
                as the periodic flush task may.
        """
        publisher = self.publisher
        sweep = publisher._sweep_completed_minute
        consume_item = publisher._consume_candle_stream_item
        client = self.client

        async def _consume_then_flush(*args: Any) -> bool:
            """Run one stream item and then simulate a concurrent wall-clock flush tick."""
            keep_going = await consume_item(*args)
            await self._wall_flush_tick()
            return keep_going

        async def _sweep_then_stop(exchange: ExchangeEnum, timeframe: str) -> None:
            """Sweep as the loop does, optionally flush, and stop once drained.

            Args:
                exchange: Data exchange of the loop.
                timeframe: Timeframe of the loop.
            """
            await sweep(exchange, timeframe)
            if wall_flush:
                await self._wall_flush_tick()
            if client._trade_built_candle_queue.empty() and client._trade_candle_overflow is None:
                publisher.running = False

        if wall_flush:
            self._monkeypatch.setattr(publisher, "_consume_candle_stream_item", _consume_then_flush)
        self._monkeypatch.setattr(publisher, "_sweep_completed_minute", _sweep_then_stop)
        await asyncio.wait_for(publisher._candle_loop(["*"], "1m"), timeout=10.0)

    async def _wall_flush_tick(self) -> None:
        """Run the body of one periodic flush tick at the real wall clock."""
        publisher = self.publisher
        aggregator = publisher._candle_aggregator
        if aggregator is None or not publisher._wall_clock_flush_due():
            return
        flushed = aggregator.flush(datetime.now(UTC))
        publisher._drain_aggregator_repair_signals()
        for tf_label, synth in flushed:
            await publisher._publish_synthesized_candle(synth, ExchangeEnum.KRAKEN, tf_label)

    def published(self, timeframe: str = "1m") -> list[tuple[str, datetime, int, float, datetime]]:
        """Return the published candles of one timeframe, in order.

        Args:
            timeframe: Timeframe to select.

        Returns:
            Symbol, opening, trades, close and author of each message.
        """
        return [
            (message.instrument, message.open_at, message.trades, message.close, message.timestamp)
            for topic, message in self.recorder.published
            if topic.endswith(f".candles.{timeframe}")
        ]


_INSTRUMENT_S1 = "00000000-0000-7000-8000-0000000000a1"
_INSTRUMENT_S2 = "00000000-0000-7000-8000-0000000000a2"


async def _instrument_per_symbol(native_symbol: str) -> str:
    """Resolve each rig symbol to its own instrument identity.

    Args:
        native_symbol: Native symbol the publisher is resolving.

    Returns:
        A distinct instrument public id per symbol.
    """
    return _INSTRUMENT_S1 if native_symbol == "S1-EUR" else _INSTRUMENT_S2


def _bar(symbol: str, minute: int, close: float) -> CandleUpdate:
    """Build a real trade-built bar of one symbol and minute.

    Args:
        symbol: Native symbol.
        minute: UNIX start of the minute.
        close: Bar close.

    Returns:
        A complete 1m bar with one trade.
    """
    return CandleUpdate(
        symbol=symbol,
        open=close,
        high=close,
        low=close,
        close=close,
        vwap=close,
        trades=1,
        volume=1.0,
        interval_begin=datetime.fromtimestamp(minute, UTC),
        interval=_MINUTE,
        complete=True,
    )


def _recent_minute(*, minutes_ago: int = 40, align: int = _MINUTE) -> int:
    """Return a minute far enough behind the wall clock to model a lagging consumer.

    Args:
        minutes_ago: How far behind the wall clock the data runs.
        align: Alignment of the returned boundary in seconds.

    Returns:
        UNIX start of an aligned minute that many minutes ago.
    """
    return int((time.time() - minutes_ago * _MINUTE) // align) * align


def _at(second: int) -> datetime:
    """Return the UTC instant of a UNIX second.

    Args:
        second: UNIX time.

    Returns:
        The UTC datetime.
    """
    return datetime.fromtimestamp(second, UTC)


class TestCompletionFollowsTheConsumer:
    """The real stream iterator with the real candle loop, 40 minutes behind."""

    @pytest.mark.asyncio
    async def test_a_tradeless_symbol_gets_its_flat_bar_before_a_later_real_bar(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Sparse symbols: the sweep follows the queue, not the wall clock.

        Given closes for S1 and S2, then a tick with no bars, then a tick with
            S1's bar for the following minute,
        When the consumer drains the queue,
        Then both symbols get their flat bar for the tradeless minute before
            S1's next real bar is observed, S2 gets the next flat bar after it,
            every flat bar carries its symbol's close, and each is authored by
            the mark that swept it.
        """
        rig = _StreamRig(monkeypatch, follows=True)
        m = _recent_minute()
        rig.witness(m - 3 * _MINUTE, m + 4 * _MINUTE)
        rig.tick(m + 13, [_bar("S1-EUR", m - _MINUTE, 101.0), _bar("S2-EUR", m - _MINUTE, 201.0)])
        rig.tick(m + 73, [])
        rig.tick(m + 133, [_bar("S1-EUR", m + _MINUTE, 102.0)])

        await rig.consume()

        assert rig.published() == [
            ("S1-EUR", _at(m - _MINUTE), 1, 101.0, _at(m + 13)),
            ("S2-EUR", _at(m - _MINUTE), 1, 201.0, _at(m + 13)),
            ("S1-EUR", _at(m), 0, 101.0, _at(m + 73)),
            ("S2-EUR", _at(m), 0, 201.0, _at(m + 73)),
            ("S1-EUR", _at(m + _MINUTE), 1, 102.0, _at(m + 133)),
            ("S2-EUR", _at(m + _MINUTE), 0, 201.0, _at(m + 133)),
        ]
        assert rig.publisher._completion_clock is CompletionClock.PROGRESS
        assert rig.publisher._completion_through == _at(m + 2 * _MINUTE)

    @pytest.mark.asyncio
    async def test_every_minute_is_swept_once_in_order_across_a_jump(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Consecutive marks and a tick that jumps three minutes sweep each minute once.

        Given a close for S1, a tick without bars, and a tick three minutes later,
        When the consumer drains the queue,
        Then S1 gets exactly one flat bar for each of the four minutes, in order.
        """
        rig = _StreamRig(monkeypatch, follows=True)
        m = _recent_minute()
        rig.witness(m - 3 * _MINUTE, m + 6 * _MINUTE)
        rig.tick(m + 13, [_bar("S1-EUR", m - _MINUTE, 101.0)])
        rig.tick(m + 73, [])
        rig.tick(m + 253, [])

        await rig.consume()

        flats = [(opened, close) for _s, opened, trades, close, _a in rig.published() if not trades]
        assert flats == [(_at(m + n * _MINUTE), 101.0) for n in range(4)]

    @pytest.mark.asyncio
    async def test_a_window_is_sealed_only_by_the_mark_that_passes_its_end(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A higher-timeframe window waits for its last minute's bars.

        Given five traded minutes of a 5m window, each popped by its own tick,
        When the consumer drains the queue,
        Then the window is published after its last minute's bar, complete,
            with all five minutes, authored by the mark that passed its end.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 6 * _MINUTE)
        for n in range(5):
            rig.tick(w + (n + 1) * _MINUTE + 13, [_bar("S1-EUR", w + n * _MINUTE, 100.0 + n)])

        await rig.consume()

        order = [
            (topic.rsplit(".", 1)[1], message.open_at) for topic, message in rig.recorder.published
        ]
        assert order.index(("5m", _at(w))) == order.index(("1m", _at(w + 4 * _MINUTE))) + 1
        window = [message for topic, message in rig.recorder.published if topic.endswith(".5m")]
        assert [(m.open_at, m.volume, m.close, m.complete) for m in window] == [
            (_at(w), 5.0, 104.0, True)
        ]
        assert window[0].timestamp == _at(w + 5 * _MINUTE + 13)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("follows", [True, False])
    async def test_the_2026_11_10_lag_produces_no_late_drop_when_completion_follows(
        self, monkeypatch: pytest.MonkeyPatch, follows: bool
    ) -> None:
        """Regression: a lagging consumer with a running flush.

        Given real bars of two symbols for six minutes, consumed 40 minutes
            late while a wall-clock flush tick runs after every item,
        When completion follows the consumer,
        Then no late drop is recorded, no symbol and minute gets both a flat
            and a real bar, and the flat bars carry the right closes; on the
            wall clock the same lag drops real bars as late, as before.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            follows: Whether completion follows the consumer.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=follows, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 8 * _MINUTE)
        traded = {0: ("S1-EUR", "S2-EUR"), 1: ("S1-EUR",), 2: ("S1-EUR", "S2-EUR")}
        traded |= {3: ("S1-EUR",), 4: ("S1-EUR",), 5: ("S1-EUR", "S2-EUR")}
        for n in range(6):
            bars = [_bar(s, w + n * _MINUTE, 100.0 + n) for s in traded[n]]
            rig.tick(w + (n + 1) * _MINUTE + 13, bars)
        rig.tick(w + 7 * _MINUTE + 13, [])

        await rig.consume(wall_flush=True)

        if not follows:
            assert aggregator.late_rolls_after_close > 0
            return
        assert aggregator.late_rolls_after_close == 0
        real = {(s, opened) for s, opened, trades, _c, _a in rig.published() if trades}
        flats = {
            (s, opened): close for s, opened, trades, close, _a in rig.published() if not trades
        }
        assert not real & set(flats)
        assert flats == {
            ("S2-EUR", _at(w + _MINUTE)): 100.0,
            ("S2-EUR", _at(w + 3 * _MINUTE)): 102.0,
            ("S2-EUR", _at(w + 4 * _MINUTE)): 102.0,
            ("S1-EUR", _at(w + 6 * _MINUTE)): 105.0,
            ("S2-EUR", _at(w + 6 * _MINUTE)): 105.0,
        }


class TestStreamBreaksInTheLoop:
    """Breaks of the real stream reach the real loop's discard path."""

    @pytest.mark.asyncio
    async def test_an_overflow_publishes_no_window_spanning_the_lost_minute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An overflow evicts nothing, and its lost minute completes no window.

        Given a queue of three items that refuses the bars of the window's third
            minute,
        When the consumer drains the queue,
        Then it handles one overflow break and the window is never published
            as complete.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.client._trade_built_candle_queue = asyncio.Queue(maxsize=3)
        rig.witness(w - 2 * _MINUTE, w + 8 * _MINUTE)
        rig.tick(w + _MINUTE + 13, [_bar("S1-EUR", w, 100.0)])
        rig.tick(w + 2 * _MINUTE + 13, [_bar("S1-EUR", w + _MINUTE, 101.0)])

        await rig.consume()
        rig.publisher.running = True
        for n in range(2, 6):
            rig.tick(w + (n + 1) * _MINUTE + 13, [_bar("S1-EUR", w + n * _MINUTE, 100.0 + n)])
        await rig.consume()

        assert rig.client._trade_candle_overflows >= 1
        assert rig.client._trade_candle_lost_bars >= 1
        windows = [m for topic, m in rig.recorder.published if topic.endswith(".5m")]
        assert not [m for m in windows if m.open_at == _at(w) and m.complete]

    @pytest.mark.asyncio
    async def test_a_lag_beyond_the_bound_discards_and_the_mark_in_hand_is_stale(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A2: an old-generation mark in the loop's hands moves nothing.

        Given a bound of one second and a queue 40 minutes behind,
        When the consumer takes its first item, a mark,
        Then the backlog is discarded with a lag break, the mark in hand is
            ignored as stale, the state waits, and no discarded bar is
            published.
        """
        rig = _StreamRig(monkeypatch, follows=True, lag_bound=1)
        m = _recent_minute()
        rig.tick(m + 13, [_bar("S1-EUR", m - _MINUTE, 101.0)])

        await rig.consume()

        assert rig.client._trade_candle_discards == 1
        assert rig.client._trade_candle_lost_bars == 1
        assert rig.publisher._stale_trade_candle_marks == 1
        assert rig.publisher._completion_clock is CompletionClock.WAITING
        assert rig.published() == []
        await rig.publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        await rig._wall_flush_tick()
        assert rig.publisher._completion_clock is CompletionClock.WAITING
        assert rig.recorder.published == []


class TestCompletionStatesInTheLoop:
    """Waiting and late real bars through the real candle loop."""

    @pytest.mark.asyncio
    async def test_at_startup_nothing_moves_until_the_first_mark(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A fresh publisher waits for its first mark, however far the wall clock is ahead.

        Given a fresh consumer-driven publisher with a known close, a witnessed
            feed, a forward-filling aggregator holding a window 40 minutes old,
            and no producer tick,
        When the minute sweep and a flush tick run,
        Then the state waits and nothing is published.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        aggregator.fold(_bar("S1-EUR", w, 100.0))
        aggregator.fold(_bar("S1-EUR", w + _MINUTE, 101.0))
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 4 * _MINUTE)
        rig.emitter.observe_real_bar(_bar("S1-EUR", w, 100.0))

        await rig.publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        await rig._wall_flush_tick()

        assert rig.publisher._completion_clock is CompletionClock.WAITING
        assert rig.recorder.published == []

    @pytest.mark.asyncio
    async def test_after_a_reconnect_nothing_moves_until_a_new_mark(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A reconnect waits for the new generation, however far the wall clock is ahead.

        Given a progressing consumer with a forward-filling aggregator and the
            wall clock 40 minutes ahead of its data,
        When the feed reconnects and no producer tick follows, while the
            wall-clock sweep and flush both run,
        Then the state waits and nothing more is published.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 4 * _MINUTE)
        rig.tick(w + _MINUTE + 13, [_bar("S1-EUR", w, 100.0)])
        await rig.consume()
        assert rig.publisher._completion_clock is CompletionClock.PROGRESS
        published = len(rig.recorder.published)

        rig.publisher._suspend_candle_synthesis_across_break()
        await rig.publisher._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        await rig._wall_flush_tick()

        assert rig.publisher._completion_clock is CompletionClock.WAITING
        assert rig.client.trade_candle_generation() == 1
        assert len(rig.recorder.published) == published

    @pytest.mark.asyncio
    async def test_late_trades_supersede_the_flat_bar_and_the_first_emission(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Trades beyond the grace: a late first emission and a correction both persist.

        Given closes for two symbols, a tradeless minute swept with flat bars,
            then a late first emission of S2 for that minute and a correction of
            S1's earlier minute,
        When the consumer drains the queue and every queued row is written in
            order to a real repository,
        Then S2's real bar follows and replaces its flat bar, S1's correction
            replaces its first emission, each is authored at its own later
            acquisition, and S2's real close is armed.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            tmp_path: Pytest temporary directory.
        """
        rig = _StreamRig(monkeypatch, follows=True)
        monkeypatch.setattr(rig.publisher, "_ensure_instrument", _instrument_per_symbol)
        m = _recent_minute()
        rig.witness(m - 3 * _MINUTE, m + 4 * _MINUTE)
        rig.tick(m + 13, [_bar("S1-EUR", m - _MINUTE, 101.0), _bar("S2-EUR", m - _MINUTE, 201.0)])
        rig.tick(m + 73, [])
        rig.tick(m + 95, [_bar("S2-EUR", m, 202.0)])
        rig.tick(m + 100, [_bar("S1-EUR", m - _MINUTE, 101.5)])

        await rig.consume()

        s2 = [
            (opened, trades, close, author)
            for s, opened, trades, close, author in rig.published()
            if s == "S2-EUR"
        ]
        assert s2[-2:] == [(_at(m), 0, 201.0, _at(m + 73)), (_at(m), 1, 202.0, _at(m + 95))]
        assert rig.emitter._last_close["S2-EUR"].close == 202.0
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'late.db'}")
        await repo.create_all()
        try:
            queue = rig.publisher._candle_write_queue
            while not queue.empty():
                await repo.upsert_candles([queue.get_nowait()])
            async with repo.session() as session:
                active = (
                    await session.execute(
                        select(
                            Candle.instrument_public_id,
                            Candle.open_at,
                            Candle.close,
                            Candle.timestamp,
                        ).where(Candle.known_to == KNOWN_TO_MAX)
                    )
                ).all()
        finally:
            await repo.engine.dispose()
        current = {
            (instrument, opened.replace(tzinfo=UTC)): (close, author.replace(tzinfo=UTC))
            for instrument, opened, close, author in active
        }
        assert current[(_INSTRUMENT_S1, _at(m - _MINUTE))] == (101.5, _at(m + 100))
        assert current[(_INSTRUMENT_S2, _at(m))] == (202.0, _at(m + 95))


class TestClientDetectedResetInTheLoop:
    """A reset the client detects on its own socket stops progress like any break."""

    @pytest.mark.asyncio
    async def test_a_drained_traded_minute_gets_no_flat_bar_and_completes_no_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The evidence a reset discards is never replaced by a flat bar.

        Given a progressing consumer with a forward-filling aggregator, a queued
            positive-volume bar of the window's third minute, the client's own
            socket close that drains it, and marks of the new generation,
        When the consumer drains the queue,
        Then it waits through the reset, no flat bar is published for the
            drained minute, and the window is never published as complete.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 8 * _MINUTE)
        rig.tick(w + _MINUTE + 13, [_bar("S1-EUR", w, 100.0)])
        rig.tick(w + 2 * _MINUTE + 13, [_bar("S1-EUR", w + _MINUTE, 101.0)])
        await rig.consume()
        rig.publisher.running = True
        rig.tick(w + 3 * _MINUTE + 13, [_bar("S1-EUR", w + 2 * _MINUTE, 102.0)])
        rig.client._ws_client = MagicMock(close=AsyncMock())
        rig.client._ws_connected = True
        await rig.client._close_ws_client()
        for n in range(4, 7):
            rig.tick(w + n * _MINUTE + 13, [])

        await rig.consume()

        assert rig.publisher._completion_clock is CompletionClock.PROGRESS
        assert rig.client.trade_candle_generation() == 2
        flats = [(s, opened) for s, opened, trades, _c, _a in rig.published() if not trades]
        assert ("S1-EUR", _at(w + 2 * _MINUTE)) not in flats
        windows = [m for topic, m in rig.recorder.published if topic.endswith(".5m")]
        assert not [m for m in windows if m.open_at == _at(w) and m.complete]


async def _until(predicate: Callable[[], bool]) -> None:
    """Yield to the loop until a condition holds.

    Args:
        predicate: Condition to wait for.

    Raises:
        AssertionError: When the condition does not hold within five seconds.
    """
    for _attempt in range(500):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


def _builder_holding(symbol: str, minute: int) -> TradeCandleBuilder:
    """Build a trade candle builder that holds one positive trade of a minute.

    The builder withholds the first minute in which it observes a symbol, so a
    trade of the previous minute establishes the symbol's history first.

    Args:
        symbol: Native symbol of the trades.
        minute: UNIX start of the minute the builder must hold.

    Returns:
        A builder retaining exactly one bucket, for ``minute``.
    """
    builder = TradeCandleBuilder(interval_seconds=60)
    for at in (minute - _MINUTE + 5, minute + 30):
        builder.update(
            TradeUpdate(symbol, "buy", 1.0, 102.0, "market", _at(at)), observed_at=_at(at)
        )
    assert builder.retained_buckets == 1
    return builder


class TestResetWhileTheLoopWaits:
    """A reset while the candle loop is already waiting for its next item."""

    @pytest.mark.asyncio
    async def test_the_reset_is_handled_before_the_new_generation_mark(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A minute held by the replaced builder never gets a flat bar.

        Given a progressing loop waiting on an empty queue, with a forward-filling
            aggregator and a known close, and a trade of the current minute held
            only by the builder,
        When the client's own socket close resets the stream and the producer
            then ticks once in the new generation,
        Then the loop handles the reset first, publishes no flat bar for the
            held minute and no complete window spanning it, and progresses with
            the new generation's mark.
        """
        w = _recent_minute(align=300)
        aggregator = CandleAggregator(["5m"], live_epoch=_at(w - 300), forward_fill=True)
        rig = _StreamRig(monkeypatch, follows=True, aggregator=aggregator)
        rig.witness(w - 2 * _MINUTE, w + 8 * _MINUTE)
        rig.tick(w + _MINUTE + 13, [_bar("S1-EUR", w, 100.0)])
        rig.tick(w + 2 * _MINUTE + 13, [_bar("S1-EUR", w + _MINUTE, 101.0)])
        loop = asyncio.create_task(rig.publisher._candle_loop(["*"], "1m"))
        queue = rig.client._trade_built_candle_queue
        await _until(
            lambda: queue.empty() and rig.publisher._completion_through == _at(w + 2 * _MINUTE)
        )
        builder = _builder_holding("S1-EUR", w + 2 * _MINUTE)
        rig.client._trade_built_candle_builder = builder
        rig.client._ws_client = MagicMock(close=AsyncMock())
        rig.client._ws_connected = True

        await rig.client._close_ws_client()
        rig.tick(w + 4 * _MINUTE + 13, [])
        await _until(lambda: rig.publisher._completion_through == _at(w + 4 * _MINUTE))
        rig.publisher.running = False
        await asyncio.wait_for(loop, timeout=5.0)

        flats = [(s, opened) for s, opened, trades, _c, _a in rig.published() if not trades]
        assert ("S1-EUR", _at(w + 2 * _MINUTE)) not in flats
        windows = [m for topic, m in rig.recorder.published if topic.endswith(".5m")]
        assert not [m for m in windows if m.open_at == _at(w) and m.complete]
        assert rig.client.trade_candle_generation() == 2


class TestResetInWallMode:
    """The client's own reset reaches a wall-clock consumer before its next sweep."""

    @pytest.mark.asyncio
    async def test_the_idle_wall_sweep_never_flattens_a_minute_the_reset_discarded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No stale close is carried into a minute whose retained trade a reset discarded.

        Given a wall-clock loop waiting on an empty queue with a known close, a
            witnessed minute M, a trade of M retained only by the builder, and a
            sweep cursor just before M,
        When the client's own socket close resets the stream with no producer
            tick after it, and the wall clock then passes M's settle,
        Then the idle sweep considers M and refuses it, and no flat bar is
            published for M.
        """
        m = _recent_minute()
        rig = _StreamRig(monkeypatch, follows=False)
        rig.witness(m - 3 * _MINUTE, m + 2 * _MINUTE)
        clock = [float(m) + _SPOT_SETTLE_S + 2.0]
        monkeypatch.setattr(base_module, "wall_clock", lambda: clock[0])
        rig.tick(m + 13, [_bar("S1-EUR", m - _MINUTE, 101.0)])
        loop = asyncio.create_task(rig.publisher._candle_loop(["*"], "1m"))
        queue = rig.client._trade_built_candle_queue
        await _until(lambda: queue.empty() and "S1-EUR" in rig.emitter._last_close)
        builder = _builder_holding("S1-EUR", m)
        rig.client._trade_built_candle_builder = builder
        rig.client._ws_client = MagicMock(close=AsyncMock())
        rig.client._ws_connected = True

        await rig.client._close_ws_client()
        clock[0] = float(m) + _MINUTE + _SPOT_SETTLE_S + 2.0
        await _until(lambda: rig.emitter.counters()["last_swept_minute"] == _at(m).isoformat())
        rig.publisher.running = False
        await asyncio.wait_for(loop, timeout=5.0)

        flats = [(s, opened) for s, opened, trades, _c, _a in rig.published() if not trades]
        assert ("S1-EUR", _at(m)) not in flats
        refused = rig.emitter.counters()[SKIP_FEED_BREAK]
        assert isinstance(refused, int)
        assert refused >= 1
        assert rig.publisher._completion_clock is CompletionClock.WALL

    @pytest.mark.asyncio
    async def test_finite_candle_stream_under_sweep_runs_final_sweep_while_running(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Natural stream completion triggers one final sweep when still running.

        Given: A finite wall-mode stream whose consumer ends while ``running`` is True,
        When: ``_run_candle_stream_with_sweep`` observes ``consume_task`` finish first,
        Then: ``_sweep_completed_minute`` runs once on exit after stopping the periodic sweep.
        """
        m = _recent_minute()
        rig = _StreamRig(monkeypatch, follows=False)
        rig.witness(m - _MINUTE, m + 2 * _MINUTE)
        swept = False
        orig_sweep = rig.publisher._sweep_completed_minute

        async def _count_sweep(exchange: ExchangeEnum, timeframe: str) -> None:
            """Delegate to the real sweep and mark that a final sweep executed."""
            nonlocal swept
            await orig_sweep(exchange, timeframe)
            swept = True

        async def _one_bar_stream(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            """Yield one closed bar then exit naturally while running remains True."""
            yield _bar("S1-EUR", m, 100.0)

        monkeypatch.setattr(rig.publisher, "_sweep_completed_minute", _count_sweep)
        monkeypatch.setattr(rig.publisher, "_subscribe_candle_stream", _one_bar_stream)
        await asyncio.wait_for(rig.publisher._candle_loop(["*"], "1m"), timeout=5.0)
        assert swept is True

    @pytest.mark.asyncio
    async def test_finite_candle_stream_normal_eof_completes_paused_sweep_publish(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Normal EOF lets an active sweep finish publishing its already-dequeued flat bar.

        Given: A wall-mode sweep that has popped a due flat bar for minute M and paused
            inside ``await publish``,
        When: The finite candle stream completes with normal EOF while ``running`` is True,
        Then: ``_run_candle_stream_with_sweep`` awaits the active sweep instead of cancelling
            it, and releasing publication persists minute M without dropping it.
        """
        m = _recent_minute()
        rig = _StreamRig(monkeypatch, follows=False)
        rig.witness(m - 2 * _MINUTE, m + 3 * _MINUTE)
        clock = [float(m) + _SPOT_SETTLE_S + 2.0]
        monkeypatch.setattr(base_module, "wall_clock", lambda: clock[0])
        rig.emitter.observe_real_bar(_bar("S1-EUR", m - _MINUTE, 100.0))
        assert rig.emitter.due_flat_bars(float(m) + _SPOT_SETTLE_S + 2.0) == []

        publish_started = asyncio.Event()
        release_publish = asyncio.Event()
        orig_publish = rig.publisher._publish_synthesized_candle

        async def _paused_publish(
            candle: CandleUpdate, exchange: MarketDataExchange, timeframe: str
        ) -> int | None:
            """Pause flat-bar publication until the test lets EOF proceed."""
            publish_started.set()
            await release_publish.wait()
            return await orig_publish(candle, exchange, timeframe)

        stream_gate = asyncio.Event()

        async def _eof_after_sweep(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            """Wait until the periodic sweep advances the floor and pauses in publish."""
            await publish_started.wait()
            await stream_gate.wait()
            for empty_bar in cast(tuple[CandleUpdate, ...], ()):
                yield empty_bar

        monkeypatch.setattr(rig.publisher, "_publish_synthesized_candle", _paused_publish)
        monkeypatch.setattr(rig.publisher, "_subscribe_candle_stream", _eof_after_sweep)

        clock[0] = float(m) + _MINUTE + _SPOT_SETTLE_S + 2.0
        loop = asyncio.create_task(rig.publisher._candle_loop(["*"], "1m"))
        await asyncio.wait_for(publish_started.wait(), timeout=2.0)

        stream_gate.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not loop.done()

        release_publish.set()
        await asyncio.wait_for(loop, timeout=2.0)
        flats = [(s, opened) for s, opened, trades, _c, _a in rig.published() if not trades]
        assert ("S1-EUR", _at(m)) in flats

    @pytest.mark.asyncio
    async def test_outer_cancellation_interrupts_active_sweep_after_stream_eof(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Outer task cancellation interrupts an in-flight post-EOF sweep immediately.

        Given: A paused periodic sweep after a finite stream exited with normal EOF,
        When: The caller cancels the outer candle loop task,
        Then: ``CancelledError`` cancels the active sweep and propagates without waiting.
        """
        m = _recent_minute()
        rig = _StreamRig(monkeypatch, follows=False)
        rig.witness(m - 2 * _MINUTE, m + 3 * _MINUTE)
        clock = [float(m) + _MINUTE + _SPOT_SETTLE_S + 2.0]
        monkeypatch.setattr(base_module, "wall_clock", lambda: clock[0])
        rig.emitter.observe_real_bar(_bar("S1-EUR", m - _MINUTE, 100.0))
        assert rig.emitter.due_flat_bars(float(m) + _SPOT_SETTLE_S + 2.0) == []

        publish_started = asyncio.Event()
        never_released = asyncio.Event()

        async def _stalled_publish(
            candle: CandleUpdate, exchange: MarketDataExchange, timeframe: str
        ) -> int | None:
            """Hold the sweep lock indefinitely once publication starts."""
            del candle, exchange, timeframe
            publish_started.set()
            await never_released.wait()
            return None

        async def _immediate_eof(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            """Wait for sweep entry then close normally."""
            await publish_started.wait()
            for empty_bar in cast(tuple[CandleUpdate, ...], ()):
                yield empty_bar

        monkeypatch.setattr(rig.publisher, "_publish_synthesized_candle", _stalled_publish)
        monkeypatch.setattr(rig.publisher, "_subscribe_candle_stream", _immediate_eof)

        loop = asyncio.create_task(rig.publisher._candle_loop(["*"], "1m"))
        await asyncio.wait_for(publish_started.wait(), timeout=2.0)
        await asyncio.sleep(0)
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(loop, timeout=2.0)

    @pytest.mark.asyncio
    async def test_outer_cancellation_interrupts_sibling_cleanup_without_final_sweep(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Outer cancellation during sibling teardown propagates without running final sweep.

        Given: A periodic sweep task paused inside asynchronous cancellation cleanup while
            not holding ``sweep_lock``,
        When: The candle stream ends and the caller cancels the outer task during
            ``_stop_sibling_candle_tasks``,
        Then: ``CancelledError`` propagates instead of finishing normally and running the
            post-loop ``_sweep_completed_minute``.
        """
        rig = _StreamRig(monkeypatch, follows=False)
        cleanup_started = asyncio.Event()
        cleanup_release = asyncio.Event()
        sweep_calls = 0

        async def _count_sweep(_exchange: MarketDataExchange, _timeframe: str) -> None:
            """Count unexpected post-loop sweeps."""
            nonlocal sweep_calls
            sweep_calls += 1

        async def _slow_cleanup_sweep(
            _exchange: MarketDataExchange,
            _timeframe: str,
            _sweep_lock: asyncio.Lock,
            _stop_requested: Callable[[], bool],
        ) -> None:
            """Pause inside teardown after sibling cancellation arrives."""
            try:
                await asyncio.Future()
            finally:
                cleanup_started.set()
                await cleanup_release.wait()

        async def _immediate_eof(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            """Complete at once so the runner stops the idle sweep sibling."""
            await asyncio.sleep(0)
            for empty_bar in cast(tuple[CandleUpdate, ...], ()):
                yield empty_bar

        monkeypatch.setattr(rig.publisher, "_sweep_completed_minute", _count_sweep)
        monkeypatch.setattr(rig.publisher, "_periodic_candle_sweep", _slow_cleanup_sweep)
        monkeypatch.setattr(rig.publisher, "_subscribe_candle_stream", _immediate_eof)

        loop = asyncio.create_task(rig.publisher._candle_loop(["*"], "1m"))
        await asyncio.wait_for(cleanup_started.wait(), timeout=2.0)
        await asyncio.sleep(0)
        loop.cancel()
        cleanup_release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(loop, timeout=2.0)
        assert sweep_calls == 0

    @pytest.mark.asyncio
    async def test_concurrent_sibling_failures_retrieve_both_exceptions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Concurrently failing consume and sweep tasks leave no unretrieved task exception.

        Given: Both ``_subscribe_candle_stream`` and ``_periodic_candle_sweep`` fail
            before ``FIRST_COMPLETED`` resumes,
        When: ``_candle_loop`` stops and joins both tasks,
        Then: The primary exception propagates and garbage collection observes zero
            unretrieved task exceptions.
        """
        rig = _StreamRig(monkeypatch, follows=False)
        both_started = 0
        fail_gate = asyncio.Event()

        async def _failing_stream(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            """Raise once both sibling tasks have entered execution."""
            nonlocal both_started
            both_started += 1
            if both_started == 2:
                fail_gate.set()
            await fail_gate.wait()
            raise RuntimeError("stream boom")
            for empty_bar in cast(tuple[CandleUpdate, ...], ()):
                yield empty_bar

        async def _failing_sweep(
            _exchange: MarketDataExchange,
            _timeframe: str,
            _sweep_lock: asyncio.Lock,
            _stop_requested: Callable[[], bool],
        ) -> None:
            """Raise concurrently with the failing stream."""
            nonlocal both_started
            both_started += 1
            if both_started == 2:
                fail_gate.set()
            await fail_gate.wait()
            raise RuntimeError("sweep boom")

        monkeypatch.setattr(rig.publisher, "_subscribe_candle_stream", _failing_stream)
        monkeypatch.setattr(rig.publisher, "_periodic_candle_sweep", _failing_sweep)

        event_loop = asyncio.get_running_loop()
        previous_handler = event_loop.get_exception_handler()
        unretrieved: list[dict[str, object]] = []
        event_loop.set_exception_handler(lambda _loop, context: unretrieved.append(context))
        try:
            with pytest.raises(RuntimeError, match="stream boom"):
                await asyncio.wait_for(
                    rig.publisher._run_candle_stream_with_sweep(
                        _failing_stream(["*"], "1m"),
                        rig.publisher._get_data_exchange(),
                        "x",
                        "1m",
                    ),
                    timeout=2.0,
                )
            gc.collect()
            await asyncio.sleep(0)
            assert unretrieved == []
        finally:
            event_loop.set_exception_handler(previous_handler)
