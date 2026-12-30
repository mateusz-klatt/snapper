"""Passively record aligned Kraken quote and funding observations."""

import asyncio
import math
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from time import monotonic
from typing import Final

from loguru import logger

from snapper.data.market_quote_funding_samples import QuoteFundingSample
from snapper.data.market_quote_funding_samples import prune_quote_funding_samples
from snapper.data.market_quote_funding_samples import write_quote_funding_samples
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import TickerUpdate

_MINUTE: Final = timedelta(minutes=1)
_CAPTURE_GRACE: Final = timedelta(seconds=2)
_RETENTION: Final = timedelta(days=90)
_RETENTION_AT: Final = time(3, 17, tzinfo=UTC)
_WRITE_TIMEOUT_SECONDS: Final = 0.25
_DIAGNOSTIC_LOG_INTERVAL_SECONDS: Final = 60.0
_SPOT_SYMBOLS: Final = {"BTC-USD": "BTC", "ETH-USD": "ETH"}
_PERPETUAL_SYMBOLS: Final = {"BTC-USD-PERP": "BTC", "ETH-USD-PERP": "ETH"}


@asynccontextmanager
async def _capture_repository(repository: Repository) -> AsyncIterator[Repository]:
    """Keep recorder transactions out of the live PostgreSQL connection pool."""
    if not isinstance(repository, SQLAlchemyRepository) or repository.dialect_name != "postgresql":
        yield repository
        return
    dedicated = SQLAlchemyRepository(
        repository.db_url, application_name="snapper-quote-funding", caller_disposes=True
    )
    try:
        yield dedicated
    finally:
        await dedicated.engine.dispose()


@dataclass(frozen=True, slots=True)
class _Observation:
    """One native message and its own clocks."""

    received_at: datetime
    venue_at: datetime | None
    ticker: TickerUpdate


@dataclass(slots=True)
class _MinuteLeg:
    """Independently fresh book and funding observations for one asset and venue."""

    book: _Observation | None = None
    forecast: _Observation | None = None


def _minute_start(at: datetime) -> datetime:
    """Round a UTC receipt timestamp down to its minute."""
    return at.replace(second=0, microsecond=0)


def _positive_number(value: float) -> float | None:
    """Represent invalid or unavailable prices as absent."""
    return value if math.isfinite(value) and value > 0 else None


def _quantity(value: float | None) -> float | None:
    """Preserve zero reported quantity and keep unavailable quantity absent."""
    return value if value is not None and math.isfinite(value) and value >= 0 else None


def _freshness_key(observation: _Observation) -> tuple[bool, datetime, datetime]:
    """Prefer a known native clock, falling back to receipt among undated updates."""
    venue = observation.venue_at
    return (venue is not None, venue or observation.received_at, observation.received_at)


def _newer(retained: _Observation | None, incoming: _Observation) -> _Observation:
    """Choose one observation without letting reordered frames replace newer evidence."""
    if retained is None or _freshness_key(incoming) >= _freshness_key(retained):
        return incoming
    return retained


class KrakenQuoteFundingCapture:
    """Hold only recent WebSocket observations and write one leg per minute.

    Spot and perpetual publishers run independently. Each contributes its
    own fields to a shared minute row in a short, best-effort transaction.
    No trade, candle, or tick consumer awaits this writer.
    """

    def __init__(self, repository: Repository, *, is_perpetual: bool) -> None:
        """Bind one existing publisher leg to its optional sampler."""
        self._repository = repository
        self._is_perpetual = is_perpetual
        self._symbols = _PERPETUAL_SYMBOLS if is_perpetual else _SPOT_SYMBOLS
        self._label = "perpetual" if is_perpetual else "spot"
        self._buckets: dict[datetime, dict[str, _MinuteLeg]] = {}
        self._reset_at: datetime | None = None
        self._closed_through: datetime | None = None
        self._last_prune_at: datetime | None = None
        self._diagnostic_counts: Counter[str] = Counter()
        self._pending_diagnostic: str | None = None
        self._next_diagnostic_log = -math.inf

    @property
    def dropped_writes(self) -> int:
        """Track failed snapshot writes.

        Returns:
            Number of failed write attempts since the sampler started.
        """
        return self._diagnostic_counts["dropped_writes"]

    @property
    def dropped_rows(self) -> int:
        """Track asset observations lost by failed writes.

        Returns:
            Number of lost rows since the sampler started.
        """
        return self._diagnostic_counts["dropped_rows"]

    @property
    def write_timeouts(self) -> int:
        """Track cancelled writes that reach the deadline.

        Returns:
            Number of timed-out writes since the sampler started.
        """
        return self._diagnostic_counts["write_timeouts"]

    def reset(self, at: datetime) -> None:
        """Discard pending data and reject older frames left in the live queue.

        Args:
            at: UTC timestamp when the feed break was detected.
        """
        self._buckets.clear()
        self._reset_at = at

    def observe(self, ticker: TickerUpdate, received_at: datetime) -> None:
        """Keep book and funding independently in at most two recent minutes.

        Args:
            ticker: Quote or forecast from the existing Kraken feed.
            received_at: UTC receipt time recorded before the frame was queued.
        """
        try:
            self._observe(ticker, received_at)
        except Exception as exc:
            self._diagnostic_counts["observation_failures"] += 1
            self._pending_diagnostic = f"observation_{type(exc).__name__}"

    def _observe(self, ticker: TickerUpdate, received_at: datetime) -> None:
        """Select recent observations without performing I/O on the ticker path."""
        asset = self._symbols.get(ticker.symbol)
        if asset is None or ticker.is_delayed or not self._has_valid_venue_clock(ticker):
            return
        if self._reset_at is not None and received_at < self._reset_at:
            return
        minute_at = _minute_start(received_at)
        if self._closed_through is not None and minute_at <= self._closed_through:
            return
        cutoff = minute_at + _MINUTE
        venue_at = ticker.quote_venue_timestamp if self._is_perpetual else ticker.venue_timestamp
        if venue_at is not None and not minute_at <= venue_at < cutoff:
            return
        has_book = ticker.quote_book_present is not False
        has_forecast = self._is_perpetual and self._forecast_covers_cutoff(ticker, cutoff)
        if not (has_book or has_forecast):
            return
        leg = self._buckets.setdefault(minute_at, {}).setdefault(asset, _MinuteLeg())
        observation = _Observation(received_at=received_at, venue_at=venue_at, ticker=ticker)
        if has_book:
            leg.book = _newer(leg.book, observation)
        if has_forecast:
            leg.forecast = _newer(leg.forecast, observation)
        if len(self._buckets) > 2:
            del self._buckets[min(self._buckets)]

    def _has_valid_venue_clock(self, ticker: TickerUpdate) -> bool:
        """Record malformed supplied timestamp evidence without logging on ingress."""
        if ticker.quote_invalid_funding_time:
            self._diagnostic_counts["invalid_funding_times"] += 1
            self._pending_diagnostic = "invalid_funding_time"
        if ticker.quote_invalid_venue_time:
            self._diagnostic_counts["invalid_venue_times"] += 1
            self._pending_diagnostic = "invalid_venue_time"
        return not ticker.quote_invalid_venue_time

    @staticmethod
    def _forecast_covers_cutoff(ticker: TickerUpdate, cutoff: datetime) -> bool:
        """Check that the finite forecast settles at or after this minute's cutoff."""
        rate = ticker.predicted_relative_funding
        next_funding_at = ticker.next_funding_at
        return (
            not ticker.quote_invalid_funding_time
            and rate is not None
            and math.isfinite(rate)
            and next_funding_at is not None
            and next_funding_at >= cutoff
        )

    async def run(self) -> None:
        """Own the recorder connection pool and contain failures within this task."""
        live_repository = self._repository
        try:
            async with _capture_repository(live_repository) as repository:
                self._repository = repository
                await self._run()
        except Exception as exc:
            logger.warning(
                "Kraken {} quote snapshot task stopped: {}", self._label, type(exc).__name__
            )
        finally:
            self._repository = live_repository

    async def _run(self) -> None:
        """Allow two seconds for old ingress frames before writing the original cutoff."""
        cutoff = _minute_start(datetime.now(UTC)) + _MINUTE
        while True:
            wake_at = cutoff + _CAPTURE_GRACE
            delay = (wake_at - datetime.now(UTC)).total_seconds()
            await asyncio.sleep(max(0.0, delay))
            now = datetime.now(UTC)
            if now < cutoff - _MINUTE or now >= cutoff + _MINUTE:
                cutoff = _minute_start(now) + _MINUTE
                continue
            if now < wake_at:
                continue
            await self._write_previous_minute(cutoff)
            await self._prune_if_due(cutoff)
            self._report_diagnostics()
            cutoff += _MINUTE

    async def _write_previous_minute(self, now: datetime) -> None:
        """Consume only the just-closed minute, dropping older buckets and failures."""
        current_minute = _minute_start(now)
        minute_at = current_minute - _MINUTE
        if self._closed_through is not None and minute_at <= self._closed_through:
            return
        self._closed_through = minute_at
        observations = self._buckets.pop(minute_at, {})
        for stale_minute in tuple(self._buckets):
            if stale_minute < current_minute:
                del self._buckets[stale_minute]
        if not observations:
            return
        try:
            samples = [
                self._build_sample(asset, minute_at, leg) for asset, leg in observations.items()
            ]
            async with asyncio.timeout(_WRITE_TIMEOUT_SECONDS):
                await write_quote_funding_samples(self._repository, samples)
        except Exception as exc:
            self._diagnostic_counts["dropped_writes"] += 1
            self._diagnostic_counts["dropped_rows"] += len(observations)
            if isinstance(exc, TimeoutError):
                self._diagnostic_counts["write_timeouts"] += 1
            self._pending_diagnostic = f"write_{type(exc).__name__}"

    async def _prune_if_due(self, cutoff: datetime) -> None:
        """Schedule one bounded daily prune in the existing Spot publisher only."""
        if self._is_perpetual or cutoff.timetz() != _RETENTION_AT:
            return
        if self._last_prune_at is not None and cutoff <= self._last_prune_at:
            return
        self._last_prune_at = cutoff
        await self._prune(cutoff)

    async def _prune(self, now: datetime) -> None:
        """Expire old rows independently of the current minute's transaction."""
        try:
            async with asyncio.timeout(_WRITE_TIMEOUT_SECONDS):
                await prune_quote_funding_samples(self._repository, now - _RETENTION)
        except Exception as exc:
            self._diagnostic_counts["retention_failures"] += 1
            self._pending_diagnostic = f"retention_{type(exc).__name__}"

    def _report_diagnostics(self) -> None:
        """Emit cumulative, throttled diagnostics outside the tick path."""
        if self._pending_diagnostic is None:
            return
        now = monotonic()
        if now < self._next_diagnostic_log:
            return
        logger.warning(
            "Kraken {} quote snapshot diagnostics ({}): {}",
            self._label,
            self._pending_diagnostic,
            dict(self._diagnostic_counts),
        )
        self._pending_diagnostic = None
        self._next_diagnostic_log = now + _DIAGNOSTIC_LOG_INTERVAL_SECONDS

    def _build_sample(self, asset: str, minute_at: datetime, leg: _MinuteLeg) -> QuoteFundingSample:
        """Preserve distinct quote and forecast identities in one stored update."""
        book, forecast = leg.book, leg.forecast
        bid, bid_size, ask, ask_size = self._book_values(book)
        return QuoteFundingSample(
            asset=asset,
            minute_at=minute_at,
            is_perpetual=self._is_perpetual,
            received_at=book.received_at if book is not None else None,
            venue_at=book.venue_at if book is not None else None,
            bid=bid,
            bid_size=bid_size,
            ask=ask,
            ask_size=ask_size,
            predicted_relative_funding=(
                forecast.ticker.predicted_relative_funding if forecast is not None else None
            ),
            next_funding_at=forecast.ticker.next_funding_at if forecast is not None else None,
            funding_received_at=forecast.received_at if forecast is not None else None,
            funding_venue_at=forecast.venue_at if forecast is not None else None,
        )

    @staticmethod
    def _book_values(
        book: _Observation | None,
    ) -> tuple[float | None, float | None, float | None, float | None]:
        """Represent unusable quotes and quantities explicitly without sentinel prices."""
        if book is None:
            return None, None, None, None
        ticker = book.ticker
        bid = _positive_number(ticker.bid)
        ask = _positive_number(ticker.ask)
        if bid is not None and ask is not None and bid > ask:
            return None, None, None, None
        return (
            bid,
            _quantity(ticker.quote_bid_size) if bid is not None else None,
            ask,
            _quantity(ticker.quote_ask_size) if ask is not None else None,
        )
