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

Another task, :mod:`snapper.application.futures_keeper.funding`, reads what
Kraken has booked as funding for the live rounds. It sends no order, and the
loop never waits for it.
"""

import asyncio
import contextlib
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import ClassVar
from typing import Final
from typing import Literal
from typing import cast

from loguru import logger

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.funding import KeeperFundingReader
from snapper.application.futures_keeper.funding import KrakenFundingSource
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.process_manager.registry import register_process
from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.errors import VenueUnavailableError
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.exchanges.kraken_futures_keeper_venue import KrakenFuturesKeeperVenue
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import OrderRequestData

_FIRST_PASS_PATIENCE_S: Final = 10.0
"""Longest time that commands wait for the first pass of the futures loop.

A command may leave only within seconds of its signal, so this can't be much longer."""

_STOP_POLL_S: Final = 0.1
"""Pause in which a handler that must not begin looks whether the executor is down."""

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
        UNFINISHED_START_RISK: Without this executor the futures loop can't close a
            position at its time.
    """

    LATE_ACCEPTANCE_S: ClassVar[float] = (
        ORDER_DEADLINE + timedelta(seconds=MIN_SETTLEMENT_DELAY_SECONDS)
    ).total_seconds()
    UNFINISHED_START_RISK: ClassVar[str] = ". A timed close can be overdue"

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
    _commands_overtook_loop = False
    _futures_funding: KeeperFundingReader | None = None

    def _create_supervised_tasks(self, supports_ws: bool) -> list[asyncio.Task[None]]:
        """Also supervise the futures loop, and read its funding in a task of its own.

        Both have their own connections to the same account. The tasks inherit the executor's
        private egress identity, because ``start()`` calls this inside of it.
        """
        tasks = super()._create_supervised_tasks(supports_ws)
        credentials, repository = self._credentials, self.repository
        settings, wallet = self._settings_service, self.wallet_public_id
        if wallet and credentials and repository is not None and settings is not None:
            environment = _credential_environment(credentials)
            key, secret = credentials["api_key"], credentials["api_secret"]
            venue = KrakenFuturesKeeperVenue(key, secret, sandbox=environment == "demo")
            client = self.exchange_client
            selection = (
                client.execution_client_selection()
                if isinstance(client, KrakenFuturesExchangeClient)
                else None
            )
            tables = KeeperTables(repository, settings, selection=selection)
            self._futures_keeper = FuturesTargetKeeper(tables, venue, wallet, _our_clock)
            tasks.append(asyncio.create_task(self._keep_futures(self._futures_keeper, venue)))
            source = KrakenFundingSource(
                KrakenHistoryCredential(KrakenHistoryEnvironment(environment), key, secret),
                tables.read_account_digest,
            )
            self._futures_funding = KeeperFundingReader(repository, wallet, source, _our_clock)
            tasks.append(asyncio.create_task(self._futures_funding.run()))
        return tasks

    async def _prepare_connected_execution_source(self, exchange_name: OrderExchange) -> None:
        """Page for a changed account even when the existing native startup guard refuses it.

        A venue that is away says nothing about the account, so the start only waits for it.
        """
        try:
            await super()._prepare_connected_execution_source(exchange_name)
        except VenueUnavailableError:
            raise
        except Exception:
            repository, settings, client = (
                self.repository,
                self._settings_service,
                self.exchange_client,
            )
            if (
                repository is not None
                and settings is not None
                and isinstance(client, KrakenFuturesExchangeClient)
            ):
                with contextlib.suppress(Exception):
                    tables = KeeperTables(
                        repository, settings, selection=client.execution_client_selection()
                    )
                    await tables.note_startup_account_mismatch(_our_clock())
            raise

    async def _order_handler(self) -> None:
        """Let the futures loop make its first pass before any command, if it is quick.

        While the executor was away, the loop couldn't close a position at its time. That
        close goes before new orders. A pass that couldn't read a position doesn't count.
        This is best effort: a loop that gets no answer doesn't hold up the commands for
        long, because one of them can be an exit. Then new orders go before the close too.

        A stop ends the wait, and no command is carried out after it. The handler only
        waits for the end of the executor then, so that nobody starts it again.
        """
        keeper = self._futures_keeper
        if keeper is not None and not await keeper.wait_for_first_pass(_FIRST_PASS_PATIENCE_S):
            while self.running:
                await asyncio.sleep(_STOP_POLL_S)
            return
        self._commands_overtook_loop = keeper is not None and not keeper.has_made_a_pass
        if self._commands_overtook_loop:
            logger.warning(
                f"[kraken_futures] After {_FIRST_PASS_PATIENCE_S:g}s the futures loop has not made a "
                "complete pass yet. Commands go on now, also before an overdue close"
            )
        await super()._order_handler()

    async def stop(self) -> None:
        """End the futures loop first, then the executor.

        The launcher may stop an executor whose task it can't cancel any more, and start the
        next one. Two loops must not work on one position.
        """
        if self._futures_keeper is not None:
            self._futures_keeper.stop()
        if self._futures_funding is not None:
            self._futures_funding.stop()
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
        if self._commands_overtook_loop and not keeper.has_made_a_pass:
            reasons.append("futures keeper: no complete pass yet, commands don't wait for it")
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
