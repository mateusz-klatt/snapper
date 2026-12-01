"""Retry transport failures within the executor's initial catalog load."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable

import ccxt
import httpx
import requests
from loguru import logger

from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.network.egress_context import current_egress_identity


class EmptyMarketCatalogError(ConnectionError):
    """The venue responded successfully but supplied no trading pairs."""


async def load_market_catalog[CatalogT](load: Callable[[], Awaitable[CatalogT]]) -> CatalogT:
    """Keep transient catalog failures inside executor startup.

    Only the catalog call is retried. Authentication and subsequent private
    connection setup retain their existing error handling. One-shot callers
    receive the original failure.

    Args:
        load: Venue-specific catalog operation.

    Returns:
        The loaded catalog result.

    Raises:
        Exception: A nonretryable error, or any error for a one-shot caller.
    """
    identity = current_egress_identity()
    if identity is None or identity.owner != "executor" or identity.operation != "client_lifecycle":
        return await load()
    while True:
        try:
            return await load()
        except (
            CircuitBreakerOpenError,
            ConnectionError,
            TimeoutError,
            ccxt.NetworkError,
            httpx.TransportError,
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as exc:
            logger.warning(
                "{} executor catalog unavailable ({}), retrying in 5s",
                identity.exchange,
                type(exc).__name__,
            )
            await asyncio.sleep(5)
