"""Retry transport failures within the executor's initial catalog load."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable

import ccxt
import httpx
import requests
from loguru import logger

from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.network.egress_context import EgressIdentity
from snapper.infrastructure.network.egress_context import current_egress_identity

CATALOG_RETRY_DELAY_SECONDS = 5
_catalog_retry_sleep = asyncio.sleep


class EmptyMarketCatalogError(ConnectionError):
    """The venue responded successfully but supplied no trading pairs."""


def executor_catalog_startup_identity() -> EgressIdentity | None:
    """Identify a long-running executor's catalog load.

    Returns:
        The executor startup identity, or None for publishers and one-shots.
    """
    identity = current_egress_identity()
    if (
        identity is not None
        and identity.owner == "executor"
        and identity.operation == "client_lifecycle"
    ):
        return identity
    return None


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
    identity = executor_catalog_startup_identity()
    if identity is None:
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
                "{} executor catalog unavailable ({}), retrying in {}s",
                identity.exchange,
                type(exc).__name__,
                CATALOG_RETRY_DELAY_SECONDS,
            )
            await _catalog_retry_sleep(CATALOG_RETRY_DELAY_SECONDS)
