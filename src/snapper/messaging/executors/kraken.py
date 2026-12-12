"""Kraken exchange order executor.

This module provides an order execution service for the Kraken exchange.
It receives order requests via ZMQ, executes them through Kraken's
authenticated API, and publishes execution results.

The executor supports WebSocket execution streaming for real-time fill
notifications.

Classes
-------
KrakenOrderExecutor
    RegisterableProcess for Kraken order execution.

Configuration
-------------
Requires a ``wallet_credentials`` row with ``exchange="kraken"``,
``credential_type="api_key_secret"``, and a Fernet-encrypted envelope
``{"api_key": "...", "api_secret": "..."}``. Loaded at executor
startup via ``CredentialResolver``. ``wallet_credentials`` is the
single source of truth for Kraken API credentials.

The process manager spawns per-wallet instances with
``wallet_public_id`` so credentials resolve before the exchange
client is created.
"""

import asyncio
from datetime import UTC
from datetime import datetime

from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.process_manager.registry import register_process
from snapper.application.trade.live_loss_sampler import LiveLossSampler
from snapper.config.credentials import CredentialVersion
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors.base import ExchangeExecutorService


@register_process(
    "executor_kraken",
    description="Kraken order executor",
    priority=30,
    role=ProcessRoleEnum.CORE,
    tags=("execution", "orders", "kraken"),
    enabled=False,
    mode=ProcessModeEnum.THREAD,
)
class KrakenOrderExecutor(ExchangeExecutorService[KrakenExchangeClient]):
    """Kraken exchange order execution service.

    Executes orders on Kraken via authenticated API. Supports WebSocket
    execution streaming for real-time fill notifications.

    Topics Subscribed:
        - orders.commands.kraken.{instrument}.submit
        - orders.commands.kraken.{instrument}.cancel
        - orders.commands.kraken.{instrument}.replace
        - system.symbol_aliases
        - system.settings

    Topics Published:
        - orders.events.kraken.{instrument}.submitted
        - orders.events.kraken.{instrument}.accepted
        - orders.events.kraken.{instrument}.executed
        - orders.events.kraken.{instrument}.cancelled
        - orders.events.kraken.{instrument}.unknown
        - orders.events.kraken.{instrument}.rejected
        - system.heartbeats.executor.kraken[.{wallet_short}]

    Attributes:
        Inherits all attributes from ExchangeExecutorService.

    Direct construction with an empty ``wallet_public_id`` is for
    tests that inject ``self._credentials`` before ``start()``.
    """

    def _create_supervised_tasks(self, supports_ws: bool) -> list[asyncio.Task[None]]:
        """Supervise round-trip evidence and the loss samples on the credentialed executor."""
        tasks = super()._create_supervised_tasks(supports_ws)
        revision = self.loaded_credential_revision()
        repository = self.repository
        if revision is not None and isinstance(repository, SQLAlchemyRepository):
            client = self._require_exchange_client()
            tasks.append(
                asyncio.create_task(
                    self._supervise_loop(
                        "oneshot_venue",
                        lambda: self._oneshot_venue_loop(repository, client, revision),
                    )
                )
            )
            sampler = LiveLossSampler(
                repository,
                client,
                revision.wallet_public_id,
                lambda: self._margin_ledger_reads_paused(client),
            )
            tasks.append(
                asyncio.create_task(
                    self._supervise_loop("live_loss", lambda: sampler.run(lambda: self.running))
                )
            )
        return tasks

    async def _oneshot_venue_loop(
        self,
        repository: SQLAlchemyRepository,
        client: KrakenExchangeClient,
        revision: CredentialVersion,
    ) -> None:
        """Refresh evidence while a journaled leg is awaiting exit or completion."""
        while self.running:
            await refresh_venue_evidence(repository, client, revision, datetime.now(UTC))
            await asyncio.sleep(1)

    def _create_exchange_client(self) -> KrakenExchangeClient:
        """Create authenticated Kraken client.

        Reads ``api_key`` / ``api_secret`` from the per-wallet
        ``wallet_credentials`` envelope resolved by the base-class
        ``_resolve_credentials`` call during ``start()``. Tests that
        instantiate ``KrakenOrderExecutor()`` with an empty
        ``wallet_public_id`` must inject ``self._credentials``
        directly before calling ``start()``.

        Returns:
            KrakenExchangeClient with API credentials.

        Raises:
            CredentialNotFound: Propagated from ``_resolve_credentials``
                when the wallet has no active Kraken credential row.
            KeyError: If ``self._credentials`` is missing the
                ``api_key`` / ``api_secret`` keys (malformed envelope).
        """
        repository = get_repository(self.settings.db_url)
        if self._credentials is None:
            raise RuntimeError(
                "KrakenOrderExecutor: credentials not resolved. Ensure "
                "wallet_public_id is set and wallet_credentials contains "
                "a row for exchange='kraken', or inject self._credentials "
                "directly in tests before calling start()."
            )
        return KrakenExchangeClient(
            api_key=self._credentials["api_key"],
            api_secret=self._credentials["api_secret"],
            repository=repository,
        )

    def _get_exchange_name(self) -> OrderExchange:
        """Get exchange identifier.

        Returns:
            "kraken" exchange name.
        """
        return ExchangeEnum.KRAKEN
