"""Passively record aligned Kraken quote and funding observations."""

import asyncio
import math
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.data.market_quote_funding_samples import QuoteFundingSample
from snapper.data.market_quote_funding_samples import prune_quote_funding_samples
from snapper.data.market_quote_funding_samples import write_quote_funding_samples
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges.contracts import TickerUpdate

_MINUTE: Final = timedelta(minutes=1)
_PRUNE_INTERVAL: Final = timedelta(days=1)
_RETENTION: Final = timedelta(days=90)
_WRITE_TIMEOUT_SECONDS: Final = 0.25
_SPOT_SYMBOLS: Final = {"BTC-USD": "BTC", "ETH-USD": "ETH"}
_PERPETUAL_SYMBOLS: Final = {"BTC-USD-PERP": "BTC", "ETH-USD-PERP": "ETH"}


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
    """Represent invalid or unavailable prices and quantities as absent."""
    return value if math.isfinite(value) and value > 0 else None


def _newer(retained: _Observation | None, incoming: _Observation) -> _Observation:
    """Keep the freshest receiver clock, even when frames drain out of order."""
    return (
        incoming if retained is None or incoming.received_at >= retained.received_at else retained
    )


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
        asset = self._symbols.get(ticker.symbol)
        if asset is None or ticker.is_delayed:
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

    @staticmethod
    def _forecast_covers_cutoff(ticker: TickerUpdate, cutoff: datetime) -> bool:
        """Check that the finite forecast refers to a settlement after this minute."""
        rate = ticker.predicted_relative_funding
        next_funding_at = ticker.next_funding_at
        return (
            rate is not None
            and math.isfinite(rate)
            and next_funding_at is not None
            and next_funding_at > cutoff
        )

    async def run(self) -> None:
        """Wait for UTC minute boundaries and write each completed bucket once."""
        next_prune_at = datetime.now(UTC)
        while True:
            now = datetime.now(UTC)
            wake_at = _minute_start(now) + _MINUTE
            await asyncio.sleep((wake_at - now).total_seconds())
            now = datetime.now(UTC)
            if now < wake_at:
                continue
            await self._write_previous_minute(now)
            if now >= next_prune_at:
                await self._prune(now)
                next_prune_at = now + _PRUNE_INTERVAL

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
            logger.warning(
                "Kraken {} quote snapshot dropped for {} ({})",
                self._label,
                minute_at,
                type(exc).__name__,
            )

    async def _prune(self, now: datetime) -> None:
        """Expire old rows independently of the current minute's transaction."""
        try:
            async with asyncio.timeout(_WRITE_TIMEOUT_SECONDS):
                await prune_quote_funding_samples(self._repository, now - _RETENTION)
        except Exception as exc:
            logger.warning(
                "Kraken {} quote snapshot retention skipped ({})",
                self._label,
                type(exc).__name__,
            )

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
            _positive_number(ticker.bid_qty) if bid is not None else None,
            ask,
            _positive_number(ticker.ask_qty) if ask is not None else None,
        )
