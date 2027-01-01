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
import time
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import ClassVar
from uuid import UUID

from loguru import logger

from snapper.application.oneshot_roundtrip.venue import keep_venue_evidence
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.process_manager.registry import register_process
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_loss_sampler import LiveLossSampler
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors.base import _DISPATCHED_VERIFY_MIN_AGE_S
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData

_END_UNSENT_TIMEOUT_S = 15.0
"""Bound on a frame's own closure and on a whole pass of the sweep.

A held wallet fence can use up a pass. The orders behind it wait for the next one.
"""

_NEVER_SENT_ERROR = "command was never sent to Kraken"
_UNSENT_EXIT_GUIDANCE = "Check whether the position is still open before submitting another close"
_NOT_SENT_BECAUSE = {
    LIVE_WALLET_EXIT_CONTESTED: (
        "an earlier order for this quantity is not settled yet."
        " Check whether it was filled before you try again"
    ),
    LIVE_WALLET_EXPOSURE_UNVERIFIABLE: (
        f"Snapper could not verify the account ({LIVE_WALLET_EXPOSURE_UNVERIFIABLE})"
    ),
}

_UNSENT_PAGE_AFTER_S = 600.0
"""How long the closure of one unsent order may keep failing before its owner is paged.

The time runs on the monotonic clock and only in memory. A restart starts it again.
"""

_UNSENT_PAGE_READ_TIMEOUT_S = 5.0
"""Bound on the ledger reads of one cycle that confirm such orders before the page."""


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
        LATE_ACCEPTANCE_S: Kraken can keep a request waiting and accept it until
            the deadline sent with it. The rest covers a difference between
            Kraken's clock and ours, as in the wallet's reservations.
        CANCEL_REFUSAL_IS_PROVEN: The client reports a cancel that may have
            reached Kraken as ambiguous. Any other error is Kraken's refusal
            or a request that was never sent.

    Direct construction with an empty ``wallet_public_id`` is for
    tests that inject ``self._credentials`` before ``start()``.
    """

    LATE_ACCEPTANCE_S: ClassVar[float] = (
        ORDER_DEADLINE + timedelta(seconds=MIN_SETTLEMENT_DELAY_SECONDS)
    ).total_seconds()
    CANCEL_REFUSAL_IS_PROVEN: ClassVar[bool] = True

    def _create_supervised_tasks(self, supports_ws: bool) -> list[asyncio.Task[None]]:
        """Supervise round-trip evidence and the loss samples on the credentialed executor."""
        tasks = super()._create_supervised_tasks(supports_ws)
        revision = self.loaded_credential_revision()
        repository = self.repository
        if revision is not None and isinstance(repository, SQLAlchemyRepository):
            client = self._require_exchange_client()
            sampler = LiveLossSampler(
                repository,
                client,
                revision,
                lambda: self._order_inflight_started is not None or client.private_rest_busy(),
            )
            tasks.append(
                asyncio.create_task(
                    self._supervise_loop(
                        "oneshot_venue",
                        lambda: keep_venue_evidence(
                            lambda: refresh_venue_evidence(
                                repository, client, revision, datetime.now(UTC)
                            ),
                            lambda: sampler.valid_samples,
                            lambda: self.running,
                        ),
                    )
                )
            )
            tasks.append(
                asyncio.create_task(
                    self._supervise_loop("live_loss", lambda: sampler.run(lambda: self.running))
                )
            )
        return tasks

    async def _read_order_after_cancel(self, cancel: OrderCancelData) -> ExchangeOrderSnapshot:
        """Use the client's read for this case, which also frees the connection in time."""
        client = self._require_exchange_client()
        return await client.get_order_after_cancel(cancel.exchange_order_id, cancel.instrument)

    async def _resolve_ambiguous_cancel(
        self,
        cancel: OrderCancelData,
        exchange_name: OrderExchange,
        error: AmbiguousOrderCancelError,
    ) -> None:
        """Report an unresolved cancel and leave its durable command for reconciliation."""
        reason = str(error)
        logger.warning(
            "[{}] Cancel {} outcome unknown for {}: {}",
            exchange_name,
            cancel.command_public_id,
            cancel.exchange_order_id,
            reason,
        )
        await self._publish_cancel_event(cancel, OrderEventEnum.UNKNOWN, reason=reason)

    async def _reject_if_stale(
        self, order: OrderRequestData, *, pending: PendingOrderState | None = None
    ) -> bool:
        """Reject a stale frame that was never claimed without asking Kraken.

        The base gate needs Kraken to confirm that the order is absent, and it
        drops the frame when Kraken doesn't answer. Nobody then learns that the
        order never left. A missing send claim proves it locally. The base gate
        still decides about every other frame.

        Args:
            order: The incoming order request.
            pending: The original pending state when rechecking a held frame.

        Returns:
            True when the command was consumed here, False when it may be sent.
        """
        ttl = self._resolve_dispatch_ttl()
        stale = (
            ttl > 0
            and order.signaled_at is not None
            and (datetime.now(UTC) - order.signaled_at).total_seconds() > ttl
        )
        if stale and await self._end_unsent_order(order, pending=pending):
            return True
        return await super()._reject_if_stale(order, pending=pending)

    async def _reconcile_with_exchange_unlocked(self) -> bool:
        """End orders that provably never left, then reconcile with Kraken.

        The first step asks Kraken nothing, so an outage there can't keep the
        capacity of an unsent order reserved or hold back a covered exit.

        Returns:
            Whether the venue answered, see the base class.
        """
        await self._end_unsent_orders()
        return await super()._reconcile_with_exchange_unlocked()

    async def _end_unsent_orders(self) -> None:
        """End every aged dispatched order whose send was never claimed.

        This holds at any age, with the dispatch TTL disabled and while Kraken
        is down, where a lookup that finds nothing proves nothing. The whole
        pass is bounded, because the live halt and every venue read of this
        cycle wait for it. Orders it doesn't reach wait for the next cycle.

        A pass that fails as a whole tells nothing about single orders. It
        neither starts nor resets the time that leads to the owner's page, see
        :meth:`_close_unsent`. The page is decided after every pass, also after
        a failed one. Its ledger reads have their own short bound on top.
        """
        try:
            async with asyncio.timeout(_END_UNSENT_TIMEOUT_S):
                commands = await self._aged_dispatched_commands()
                self._forget_closures_except(commands)
                for command in commands:
                    if command["client_order_id"] not in self.pending_orders:
                        await self._end_abandoned_command(command)
        except Exception as exc:
            logger.warning("Unsent Kraken orders wait for the next cycle: {!r}", exc)
        await self._page_unended_orders()

    def _forget_closures_except(self, commands: list[TradeCommandRow]) -> None:
        """Forget the failing closure of every order that this step no longer handles.

        An order that is no longer listed has ended some other way. A tracked
        order belongs to its frame. Without this the memory would grow.
        """
        handled = {
            command["client_order_id"]
            for command in commands
            if command["client_order_id"] not in self.pending_orders
        }
        for client_id in tuple(self._unsent_closure_failing_since):
            if client_id not in handled:
                del self._unsent_closure_failing_since[client_id]

    async def _page_unended_orders(self) -> None:
        """Page the owner about each unsent order whose closure failed for too long.

        A failed closure doesn't tell whether the order was claimed for sending.
        So the ledger is read before the page, without the wallet fence. A
        claimed order, or one that Kraken has shown, is forgotten here: only
        Kraken can tell what became of it, and other code watches it. An order
        whose reservation is closed blocks nothing and is forgotten too. An
        order that its frame holds may be on its way, so it waits. If the
        ledger can't be read, nobody is paged in this cycle. The notice goes out
        in every cycle while the closure keeps failing, because a notice can get
        lost. Notify turns the repeats into one alert per order.
        """
        due_since = time.monotonic() - _UNSENT_PAGE_AFTER_S
        due = [
            client_id
            for client_id, since in self._unsent_closure_failing_since.items()
            if since < due_since and client_id not in self.pending_orders
        ]
        try:
            async with asyncio.timeout(_UNSENT_PAGE_READ_TIMEOUT_S):
                for client_id in due:
                    if await self._unsent_order_blocks_wallet(client_id):
                        self._schedule_wallet_safety_page(WalletSafetyIssue(client_id, unsent=True))
                    else:
                        self._unsent_closure_failing_since.pop(client_id, None)
        except Exception as exc:
            logger.warning("Cannot confirm the unsent Kraken orders {}: {!r}", due, exc)

    async def _unsent_order_blocks_wallet(self, client_id: str) -> bool:
        """Read without the wallet fence whether an unsent order still has an open reservation."""
        repository = self._require_sqlalchemy_repository()
        async with repository.session() as session:
            store = LiveWalletStore(session, str(UUID(self.wallet_public_id)))
            return await store.never_sent(client_id) and not await store.has_closed_fact(client_id)

    async def _aged_dispatched_commands(self) -> list[TradeCommandRow]:
        """Read the unresolved orders that left the outbox too long ago to be on their way."""
        repository = self.repository
        if not isinstance(repository, SQLAlchemyRepository):
            return []
        min_age_s = max(_DISPATCHED_VERIFY_MIN_AGE_S, self._resolve_dispatch_ttl() * 2)
        cutoff = datetime.now(UTC) - timedelta(seconds=min_age_s)
        commands = await repository.get_unresolved_dispatched_commands(
            self._get_exchange_name(), self.wallet_public_id, cutoff
        )
        return [
            command
            for command in commands
            if (command["dispatched_at"] or command["created_at"]) < cutoff
        ]

    async def _end_abandoned_command(self, command: TradeCommandRow) -> None:
        """End one untracked order, or only free its capacity when its terms are unusable."""
        client_id = command["client_order_id"]
        order = self._reconstruct_dispatched_order(command, client_id, self._get_exchange_name())
        if order is None:
            await self._close_unsent(client_id)
        else:
            await self._end_unsent_order(order, command=command)

    async def _end_unsent_order(
        self,
        order: OrderRequestData,
        *,
        pending: PendingOrderState | None = None,
        command: TradeCommandRow | None = None,
    ) -> bool:
        """Close an unsent order's reservation, then give the order its final status.

        The closure comes first. It frees the capacity even when the order's
        stored terms are unusable, and it stops a late frame. The final status
        comes last, because it ends the search for this command: an interrupted
        attempt starts over in the next cycle. A fired protective order gets
        its own retirement, which lets its plan send a replacement. If the plan
        can't take it back, the order stays unresolved and every pass says so.

        Args:
            order: Order that nobody is about to send.
            pending: The pending state owned by a held frame, if any.
            command: The durable command when the caller has it.

        Returns:
            Whether the order provably never left. Otherwise only Kraken can tell.
        """
        client_id = order.client_order_id
        if not await self._close_unsent(client_id):
            return False
        if self.pending_orders.get(client_id) is not pending or await self._is_refused(client_id):
            return True
        if await self._refuse_inconsistent_command_material(order):
            return True
        if not await self._disposition_stale_protective_child(
            order, pending=pending, command=command
        ):
            await self._reject_unsent_order(order, pending)
        elif not await self._is_refused(client_id):
            logger.warning(
                "Protective Kraken order {} never left, but its plan can't take it back", client_id
            )
        return True

    async def _is_refused(self, client_id: str) -> bool:
        """Check whether an unsent order already has a recorded refusal.

        A late frame can get one while the closure waits for the wallet fence.
        A second refusal of another kind would contradict it and keep the order
        guard closed until its owner resets it. If the events can't be read, the
        order counts as refused and the next pass decides.
        """
        repository = self._require_sqlalchemy_repository()
        key = self._delivery_identity(client_id)
        try:
            return await repository.has_order_submit_evidence(
                key
            ) or await repository.has_venue_event(key, "order_rejected")
        except Exception as exc:
            logger.warning("Cannot read the events of Kraken order {}: {!r}", client_id, exc)
            return True

    async def _close_unsent(self, client_id: str) -> bool:
        """Close one reservation that was never claimed. A failure is retried later.

        False has two meanings. The ledger answered that the order was claimed
        or shown by Kraken, or the closure itself failed. Only the second starts
        the time that leads to the owner's page, and any answer of the ledger
        ends it. A closure that the bound of the whole pass cancels counts as
        failed too, because it is known which order waited.
        """
        admission = self._kraken_wallet_admission(self.exchange_client)
        answered = False
        try:
            if admission is None:
                return False
            async with asyncio.timeout(_END_UNSENT_TIMEOUT_S):
                unsent = await admission.close_unsent(client_id)
            answered = True
            return unsent
        except Exception as exc:
            logger.warning("Cannot close unsent Kraken order {}: {!r}", client_id, exc)
            return False
        finally:
            if answered:
                self._unsent_closure_failing_since.pop(client_id, None)
            else:
                self._unsent_closure_failing_since.setdefault(client_id, time.monotonic())

    def _unsent_rejection_reason(
        self, order: OrderRequestData, pending: PendingOrderState | None
    ) -> str:
        """Build the rejection text for an order that provably never left Snapper."""
        held_because = None if pending is None else pending.held_because
        reason = _NEVER_SENT_ERROR
        if held_because is not None:
            cause = _NOT_SENT_BECAUSE.get(held_because, held_because)
            reason = f"{reason}: {cause}"
        if held_because != LIVE_WALLET_EXIT_CONTESTED and may_only_reduce(
            self._live_halt_order(order, self._get_exchange_name())
        ):
            reason = f"{reason}. {_UNSENT_EXIT_GUIDANCE}"
        return reason

    async def _reject_unsent_order(
        self, order: OrderRequestData, pending: PendingOrderState | None
    ) -> None:
        """Release the engine's intent, and record the rejection once that is published.

        The owner reads the reason in the alert and next to the order. If the
        order was held, it also says why and what to do.
        """
        client_id = order.client_order_id
        reason = self._unsent_rejection_reason(order, pending)
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED, reason=reason):
            logger.warning("Rejection of unsent Kraken order {} is not published yet", client_id)
            return
        try:
            await self._record_venue_event(
                {
                    "event_type": "order_rejected",
                    "exchange_name": self._get_exchange_name(),
                    "instrument": order.instrument,
                    "client_order_id": client_id,
                    "side": order.side,
                    "error": reason,
                    "strategy_tag": order.strategy_tag,
                }
            )
        except Exception as exc:
            logger.warning(
                "Rejection of unsent Kraken order {} is not recorded yet: {}", client_id, exc
            )
            return
        self._dispatched_absence_counts.pop(client_id, None)
        logger.warning("Rejected Kraken order {}: {}", client_id, reason)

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
        client = KrakenExchangeClient(
            api_key=self._credentials["api_key"],
            api_secret=self._credentials["api_secret"],
            repository=repository,
        )
        client.use_api_level(self.settings.kraken_spot_api_levels.get(self.wallet_public_id))
        return client

    def _get_exchange_name(self) -> OrderExchange:
        """Get exchange identifier.

        Returns:
            "kraken" exchange name.
        """
        return ExchangeEnum.KRAKEN
