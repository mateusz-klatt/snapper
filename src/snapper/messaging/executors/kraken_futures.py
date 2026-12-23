"""Kraken Futures exchange order executor.

This module provides an order execution service for the Kraken Futures
exchange. It receives order requests via ZMQ, executes them through
Kraken Futures authenticated API, and publishes execution results.

The executor supports WebSocket execution streaming for real-time fill
notifications via authenticated ``fills`` and ``open_orders`` channels.

Classes
-------
KrakenFuturesOrderExecutor
    RegisterableProcess for Kraken Futures order execution.

Configuration
-------------
Requires a ``wallet_credentials`` row with
``exchange="kraken_futures"``, ``credential_type="api_key_secret"``,
and a Fernet-encrypted envelope ``{"api_key": "...", "api_secret":
"...", "environment": "production"}``. The optional environment is
strictly ``production`` or ``demo``; an absent field preserves legacy
production routing. Loaded at executor startup via ``CredentialResolver``.
``wallet_credentials`` is the single source of truth for Kraken
Futures API credentials.
"""

from collections.abc import Mapping
from datetime import timedelta
from typing import ClassVar
from typing import Literal
from typing import cast

from snapper.application.process_manager.registry import register_process
from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import OrderRequestData


def _credential_environment(credentials: Mapping[str, object]) -> Literal["production", "demo"]:
    """Read explicit routing without trimming, case folding or coercing credential values."""
    environment = credentials.get("environment", "production")
    if type(environment) is not str or environment not in {"production", "demo"}:
        raise ValueError("Kraken Futures credential environment must be production or demo")
    return cast(Literal["production", "demo"], environment)


@register_process(
    "executor_kraken_futures",
    description="Kraken Futures order executor",
    priority=30,
    role=ProcessRoleEnum.CORE,
    tags=("execution", "orders", "kraken_futures"),
    enabled=False,
    mode=ProcessModeEnum.THREAD,
)
class KrakenFuturesOrderExecutor(ExchangeExecutorService[KrakenFuturesExchangeClient]):
    """Kraken Futures exchange order execution service.

    Executes orders on Kraken Futures via authenticated API. Supports
    WebSocket execution streaming for real-time fill notifications.

    Topics Subscribed:
        - orders.commands.kraken_futures.{instrument}.submit
        - orders.commands.kraken_futures.{instrument}.cancel
        - orders.commands.kraken_futures.{instrument}.replace
        - system.symbol_aliases
        - system.settings

    Topics Published:
        - orders.events.kraken_futures.{instrument}.submitted
        - orders.events.kraken_futures.{instrument}.accepted
        - orders.events.kraken_futures.{instrument}.executed
        - orders.events.kraken_futures.{instrument}.cancelled
        - orders.events.kraken_futures.{instrument}.unknown
        - orders.events.kraken_futures.{instrument}.rejected
        - system.heartbeats.executor.kraken_futures[.{wallet_short}]

    Attributes:
        Inherits all attributes from ExchangeExecutorService.
        LATE_ACCEPTANCE_S: Kraken accepts an order until the deadline sent with it.
            The rest covers a difference between Kraken's clock and ours, as on spot.
    """

    LATE_ACCEPTANCE_S: ClassVar[float] = (
        ORDER_DEADLINE + timedelta(seconds=MIN_SETTLEMENT_DELAY_SECONDS)
    ).total_seconds()

    def _late_acceptance_s(self, order: OrderRequestData) -> float:
        """Return how long Kraken may still accept an order whose answer got lost.

        Args:
            order: The order that was sent.

        Returns:
            One minute, or zero for a reduce-only order. That one is sent without a
            deadline, so waiting proves nothing, and a second one can't open a position.
            A lost close is therefore repeated without delay.
        """
        return 0.0 if order.reduce_only else self.LATE_ACCEPTANCE_S

    def _create_exchange_client(self) -> KrakenFuturesExchangeClient:
        """Create authenticated Kraken Futures client.

        Reads ``api_key`` / ``api_secret`` from the per-wallet
        ``wallet_credentials`` envelope resolved by the base-class
        ``_resolve_credentials`` call during ``start()``.

        Returns:
            KrakenFuturesExchangeClient with API credentials.
        """
        if self._credentials is None:
            raise RuntimeError(
                "KrakenFuturesOrderExecutor: credentials not resolved. "
                "Ensure wallet_public_id is set and wallet_credentials "
                "contains a row for exchange='kraken_futures', or inject "
                "self._credentials directly in tests before calling start()."
            )
        environment = _credential_environment(self._credentials)
        repository = get_repository(self.settings.db_url)
        return KrakenFuturesExchangeClient(
            api_key=self._credentials["api_key"],
            api_secret=self._credentials["api_secret"],
            repository=repository,
            sandbox=environment == "demo",
        )

    def _get_exchange_name(self) -> OrderExchange:
        """Get exchange identifier.

        Returns:
            "kraken_futures" exchange name.
        """
        return ExchangeEnum.KRAKEN_FUTURES
