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

Futures target keeper
---------------------
The executor also runs the loop of
:mod:`snapper.application.futures_keeper.loop`, which holds what a paper
strategy decided. The loop reads its switch from the database in every
pass. As long as the switch is off and nothing is open, it asks Kraken
nothing and sends nothing.
"""

import asyncio
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import ClassVar
from typing import Final
from typing import Literal
from typing import cast

from loguru import logger

from snapper.application.futures_keeper.database import DATABASE_PATIENCE
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.process_manager.registry import register_process
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.futures_keeper_halt_store import resolve_credential_binding
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_futures_keeper_venue import KrakenFuturesKeeperVenue
from snapper.infrastructure.exchanges.prepared_private_key import PreparedKeyProofReference
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import OrderRequestData

_KEEPER_PASS_LIMIT: Final[timedelta] = timedelta(minutes=5)
"""Age of the futures loop's last pass from which the heartbeat warns.

Without any answer from Kraken a pass takes about three minutes, and the next one begins a
minute later at the latest."""


def _our_clock() -> datetime:
    """Return the current time."""
    return datetime.now(UTC)


def _credential_environment(credentials: Mapping[str, object]) -> Literal["production", "demo"]:
    """Read explicit routing without trimming, case folding or coercing credential values."""
    environment = credentials.get("environment", "production")
    if type(environment) is not str or environment not in {"production", "demo"}:
        raise ValueError("Kraken Futures credential environment must be production or demo")
    return cast(Literal["production", "demo"], environment)


def _binding_from_proof_reference(ref: PreparedKeyProofReference) -> KeeperAccountBinding | None:
    """Project a startup-prepared key proof reference into a :class:`KeeperAccountBinding`."""
    selected = ref.client_selection
    if (
        selected.environment not in ("production", "demo")
        or selected.credential_public_id is None
        or selected.credential_timestamp is None
    ):
        return None
    return KeeperAccountBinding(
        wallet_public_id=selected.wallet_public_id,
        native_account_id=ref.account_uid,
        environment=selected.environment,
        credential_public_id=selected.credential_public_id,
        credential_timestamp=selected.credential_timestamp,
        identity_proof_public_id=ref.public_id,
        identity_proof_digest=ref.content_digest,
    )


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

    _futures_keeper: FuturesTargetKeeper | None = None
    _keeper_binding: KeeperAccountBinding | None = None

    async def _resolve_credentials(self, exchange_name: OrderExchange) -> None:
        """Resolve wallet credentials and capture the loaded key's verified account binding."""
        await super()._resolve_credentials(exchange_name)
        self._keeper_binding = None
        loaded = self.loaded_credential_revision()
        if (
            loaded is None
            or not self.wallet_public_id
            or not self._credentials
            or self.repository is None
        ):
            return
        environment = _credential_environment(self._credentials)
        credential = KeeperCredential(environment, loaded.public_id, loaded.timestamp)
        try:
            async with asyncio.timeout(DATABASE_PATIENCE), self.repository.session() as session:
                self._keeper_binding = await resolve_credential_binding(
                    session, self.wallet_public_id, credential
                )
        except Exception as exc:
            logger.warning(
                "Futures keeper: loaded key binding unavailable at startup: {}",
                type(exc).__name__,
            )

    def _prepared_keeper_binding(
        self, wallet: str, credential: KeeperCredential | None
    ) -> KeeperAccountBinding | None:
        """Return the exact startup-verified binding for the loaded credential revision."""
        if credential is None:
            return None
        client = self.exchange_client
        if isinstance(client, KrakenFuturesExchangeClient):
            proof_ref = client.prepared_private_owner_proof()
            if proof_ref is not None:
                prepared = _binding_from_proof_reference(proof_ref)
                if (
                    prepared is not None
                    and prepared.wallet_public_id == wallet
                    and prepared.credential == credential
                ):
                    return prepared
        if (
            self._keeper_binding is not None
            and self._keeper_binding.wallet_public_id == wallet
            and self._keeper_binding.credential == credential
        ):
            return self._keeper_binding
        return None

    def _create_supervised_tasks(self, supports_ws: bool) -> list[asyncio.Task[None]]:
        """Also supervise the futures loop, with a connection of its own to the same account.

        The task inherits the executor's private egress identity, because ``start()`` calls
        this inside of it.
        """
        tasks = super()._create_supervised_tasks(supports_ws)
        credentials, repository = self._credentials, self.repository
        settings, wallet = self._settings_service, self.wallet_public_id
        if wallet and credentials and repository is not None and settings is not None:
            environment = _credential_environment(credentials)
            venue = KrakenFuturesKeeperVenue(
                credentials["api_key"],
                credentials["api_secret"],
                sandbox=environment == "demo",
            )
            tables = KeeperTables(repository, settings)
            loaded = self.loaded_credential_revision()
            loaded_credential = (
                None
                if loaded is None
                else KeeperCredential(environment, loaded.public_id, loaded.timestamp)
            )
            handover = self._prepared_keeper_binding(wallet, loaded_credential)
            credential: KeeperCredential | KeeperAccountBinding | None = (
                handover if handover is not None else loaded_credential
            )
            self._futures_keeper = FuturesTargetKeeper(
                tables,
                venue,
                wallet,
                _our_clock,
                credential=credential,
            )
            tasks.append(asyncio.create_task(self._keep_futures(self._futures_keeper, venue)))
        return tasks

    async def stop(self) -> None:
        """End the futures loop first, then the executor.

        The launcher may stop an executor whose task it can't cancel any more, and start the
        next one. Two loops must not work on one position.
        """
        if self._futures_keeper is not None:
            self._futures_keeper.stop()
        await super().stop()

    async def _keep_futures(
        self, keeper: FuturesTargetKeeper, venue: KrakenFuturesKeeperVenue
    ) -> None:
        """Run the futures loop until the executor stops, and give its thread back then.

        After an error the same keeper goes on. It may remember orders that the database
        doesn't have yet.
        """
        try:
            await self._supervise_loop("futures_keeper", keeper.run)
        finally:
            venue.close()

    def _heartbeat_warning_reasons(
        self,
        recon_age: float,
        inflight_age: float,
        active_streaks: dict[str, float],
    ) -> list[str]:
        """Also show what keeps the futures loop from its work.

        Its position is no warning, and a heartbeat isn't private. So it isn't shown here.
        """
        reasons = super()._heartbeat_warning_reasons(recon_age, inflight_age, active_streaks)
        keeper = self._futures_keeper
        if keeper is None:
            return reasons
        age = _our_clock() - keeper.passed_at
        if age >= _KEEPER_PASS_LIMIT:
            reasons.append(f"futures keeper: last pass {age.total_seconds():.0f}s ago")
        reasons.extend(f"futures keeper: {problem}" for problem in keeper.problems)
        return reasons

    def _schedule_unmatched_fill_page(
        self, exchange_order_id: str, expired: list[ExecutionUpdate]
    ) -> None:
        """Leave out the orders of the futures loop.

        They go past this executor, so it finds no order for their fills. The loop has
        records of them, and its own alarm and the drift check watch the position.
        """
        keeper = self._futures_keeper
        if keeper is not None:
            expired = [frame for frame in expired if not keeper.knows(frame.cl_ord_id)]
        super()._schedule_unmatched_fill_page(exchange_order_id, expired)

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
