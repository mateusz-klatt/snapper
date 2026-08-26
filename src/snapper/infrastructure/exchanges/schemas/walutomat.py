"""Pydantic schemas for Walutomat FX exchange REST API data.

This module provides Pydantic models for validating and parsing Walutomat
exchange API responses. Walutomat is a Polish FX exchange specializing
in currency trading pairs like EUR/PLN, USD/PLN, etc.

Market Data:
    - WalutomatBestOffer: Current best bid/ask prices with forex rate
    - WalutomatLastExchange: Recent exchange transaction record
    - WalutomatDayExchange: Daily exchange volume summary
    - WalutomatMarketPair: Complete market pair data with offers and history
    - WalutomatMarketResponse: API response containing all market pairs

Note: Walutomat provides REST API only (no WebSocket) with polling-based
price updates. The schemas handle timestamp parsing and provide factory
methods for converting API responses to typed objects.
"""

from datetime import datetime
from typing import Any

from pydantic import Field
from pydantic import field_validator

from snapper.infrastructure.exchanges.schemas.base import ExchangeResponse


class WalutomatBestOffer(ExchangeResponse):
    """Current best bid/ask prices from Walutomat."""

    bid_now: float | None = Field(default=None, description="Current best bid price")
    ask_now: float | None = Field(default=None, description="Current best ask price")
    forex_now: float | None = Field(
        default=None,
        description=(
            "Venue-published external reference rate. NOT the bid/ask mid - "
            "the repo's own fixture has bid 4.2161 / ask 4.2199 (mid 4.2180) "
            "with forex_now 4.2190, and in production 2026-07-25 15:58 it "
            "stood ABOVE the ask. Not a traded price. Parsed for "
            "completeness; never used as a price."
        ),
    )
    bid_old: float | None = Field(default=None, description="Previous best bid price")
    ask_old: float | None = Field(default=None, description="Previous best ask price")
    forex_old: float | None = Field(default=None, description="Previous forex rate")
    ask_trend: str | None = Field(default=None, description="Ask price trend")
    bid_trend: str | None = Field(default=None, description="Bid price trend")
    forex_trend: str | None = Field(default=None, description="Forex rate trend")


class WalutomatLastExchange(ExchangeResponse):
    """Recent exchange transaction record from Walutomat."""

    ts: datetime = Field(description="Timestamp of the exchange")
    price: float = Field(description="Exchange price")
    volume: float = Field(description="Volume exchanged")

    @field_validator("ts", mode="before")
    @classmethod
    def parse_ts(cls, v: object) -> datetime:
        """Parse timestamp string to datetime.

        Args:
            v: ISO format timestamp string or datetime.

        Returns:
            Parsed datetime object.

        Raises:
            ValueError: If the value is neither a datetime nor a string —
                rejected here so a wrong-typed payload surfaces as a
                ``ValidationError`` instead of an ``AttributeError``.
        """
        if isinstance(v, datetime):
            return v
        if not isinstance(v, str):
            msg = "ts must be an ISO timestamp string or datetime"
            raise ValueError(msg)
        return datetime.fromisoformat(v.replace("Z", "+00:00"))


class WalutomatDayExchange(ExchangeResponse):
    """Daily exchange volume summary from Walutomat."""

    day: datetime = Field(description="Day as datetime")
    volume: float = Field(description="Total volume for the day")

    @field_validator("day", mode="before")
    @classmethod
    def parse_day(cls, v: object) -> datetime:
        """Parse day string to datetime.

        Args:
            v: ISO format date string or datetime.

        Returns:
            Parsed datetime object.

        Raises:
            ValueError: If the value is neither a datetime nor a string —
                rejected here so a wrong-typed payload surfaces as a
                ``ValidationError`` instead of an ``AttributeError``.
        """
        if isinstance(v, datetime):
            return v
        if not isinstance(v, str):
            msg = "day must be an ISO date string or datetime"
            raise ValueError(msg)
        return datetime.fromisoformat(v.replace("Z", "+00:00"))


class WalutomatMarketPair(ExchangeResponse):
    """Complete market pair data with offers and exchange history."""

    pair: str = Field(description="Currency pair in Walutomat format (EUR_PLN)")
    best_offers: WalutomatBestOffer = Field(
        alias="bestOffers", description="Current best bid/ask offers"
    )
    last_exchanges: list[WalutomatLastExchange] = Field(
        default_factory=list,
        alias="lastExchanges",
        description="Recent exchange transactions",
    )
    day_exchanges: list[WalutomatDayExchange] = Field(
        default_factory=list,
        alias="dayExchanges",
        description="Daily exchange summary",
    )


class WalutomatMarketResponse(ExchangeResponse):
    """API response containing all Walutomat market pairs."""

    pairs: list[WalutomatMarketPair] = Field(
        default_factory=list, description="List of all market pairs"
    )

    @classmethod
    def from_api_response(cls, data: list[dict[str, Any]]) -> WalutomatMarketResponse:
        """Create response from raw API data.

        Args:
            data: List of market pair dictionaries from API.

        Returns:
            Validated WalutomatMarketResponse instance.
        """
        all_pairs = [WalutomatMarketPair.model_validate(item) for item in data]
        pairs = [
            p
            for p in all_pairs
            if p.best_offers.bid_now is not None and p.best_offers.ask_now is not None
        ]
        return cls(pairs=pairs)

    def to_dict(self) -> dict[str, WalutomatMarketPair]:
        """Convert to dictionary keyed by pair name.

        Returns:
            Dictionary mapping pair names to WalutomatMarketPair objects.
        """
        return {pair.pair: pair for pair in self.pairs}
