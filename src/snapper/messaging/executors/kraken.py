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
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from uuid import UUID

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.notify.live_wallet_paging import REJECTION_BACKLOG_PAGE_AFTER_MINUTES
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.process_manager.registry import register_process
from snapper.application.trade.live_wallet_reconciliation import WalletDispatchState
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialChangedError
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository_types import RecordVenueEventParams
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors.base import _ADOPTED_REARM_REASON
from snapper.messaging.executors.base import _DISPATCHED_VERIFY_MIN_AGE_S
from snapper.messaging.executors.base import AbsenceRecorder
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import OrderRequestData

_NEVER_SENT_ERROR = "dispatched command was never sent to the venue"
_MATERIAL_PAGE_AFTER = timedelta(minutes=10)
_ABSENCE_PUBLISH_TIMEOUT_S = 1.0
"""Limit how long a stalled broker can hold up one reconciliation pass."""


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
        """Supervise private round-trip evidence on the credentialed executor."""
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

    def _uses_kraken_wallet(self) -> bool:
        """Report whether this executor governs a live Kraken wallet ledger."""
        return isinstance(self.exchange_client, KrakenExchangeClient) and isinstance(
            self.repository, SQLAlchemyRepository
        )

    async def _process_order(self, order: OrderRequestData) -> None:
        """Drop late or unbound frames before stale verification or a SUBMITTED event.

        The duplicate check still repairs interrupted interlock and breaker
        dispositions. A negative duplicate check cannot revive a spent claim.
        """
        if self._uses_kraken_wallet():
            admission = self._kraken_wallet_admission(self.exchange_client)
            if admission is None:
                await self._is_duplicate_submit(order)
                logger.warning(
                    "Ignoring Kraken frame {} without a bound wallet credential",
                    order.client_order_id,
                )
                return
            try:
                claimable = await admission.can_claim(order.client_order_id)
            except Exception:
                logger.exception("Cannot verify Kraken reservation {}", order.client_order_id)
                return
            if not claimable:
                await self._is_duplicate_submit(order)
                logger.warning("Ignoring unclaimable Kraken frame {}", order.client_order_id)
                return
        await super()._process_order(order)

    async def _reject_if_stale(self, order: OrderRequestData) -> bool:
        """Reject a stale Kraken frame only after closing its unsent reservation under the fence.

        A frame whose reservation cannot be closed as unsent is dropped without a
        venue lookup and left to the fenced reconciliation sweep.
        """
        if not self._uses_kraken_wallet():
            return await super()._reject_if_stale(order)
        ttl = self._resolve_dispatch_ttl()
        if ttl <= 0 or order.signaled_at is None:
            return False
        age_s = (datetime.now(UTC) - order.signaled_at).total_seconds()
        if age_s <= ttl:
            return False
        if not await self._close_unsent_before_rejection(order.client_order_id):
            return True
        if await self._hold_unproven_unsent(order):
            return True
        await self._publish_and_record_unsent_rejection(
            order, f"stale command: age {age_s:.1f}s exceeds dispatch TTL {ttl:.1f}s"
        )
        return True

    async def _close_unsent_before_rejection(self, client_id: str) -> bool:
        """Close an unclaimed reservation under the send fence or leave it to the sweep."""
        if not self._uses_kraken_wallet():
            return True
        admission = self._kraken_wallet_admission(self.exchange_client)
        if admission is None:
            logger.warning(
                "Dropping Kraken frame {} without a bound wallet credential",
                client_id,
            )
            return False
        try:
            closed = await admission.close_unsent(client_id)
        except Exception as exc:
            logger.warning(
                "Dropping Kraken frame {} because wallet close failed: {}",
                client_id,
                exc,
            )
            return False
        if not closed:
            logger.warning(
                "Dropping Kraken frame {} without closing an unsent reservation",
                client_id,
            )
        return closed

    @asynccontextmanager
    async def _absence_guard(
        self, order: OrderRequestData
    ) -> AsyncIterator[AbsenceRecorder | None]:
        """Commit a wallet rejection under the fence and publish it after the fence is released.

        The writer that ruled out acceptance commits ``order_rejected`` first,
        so an adopter waiting on the fence sees it and gets a later event ID.
        REJECTED then goes out with no lock held, decided by what is durable:
        a commit whose reply was lost still publishes, a rolled-back one does
        not. A failed publish keeps the committed rejection queued for
        reconciliation, and nothing rolls back.
        """
        if not self._uses_kraken_wallet():
            yield self._record_venue_event
            return
        admission = self._kraken_wallet_admission(self.exchange_client)
        if admission is None:
            yield None
            return
        async with admission.guard_absence(order.client_order_id) as session:
            yield None if session is None else partial(self._commit_rejection, order, session)
        if order.client_order_id in self._unpublished_rejections:
            await self._publish_committed_rejection(order.client_order_id)

    async def _commit_rejection(
        self, order: OrderRequestData, session: AsyncSession, params: RecordVenueEventParams
    ) -> None:
        """Remember the order, then commit the fenced rejection and its queued publication.

        The order is remembered first, so a commit whose reply is lost still
        reaches the durable check after the fence is released.
        """
        self._unpublished_rejections[order.client_order_id] = order
        await self._record_venue_event(params, rejection_session=session)

    async def _publish_absence_rejection(self, order: OrderRequestData) -> bool:
        """Leave a wallet rejection's publication until after its fenced commit."""
        if self._uses_kraken_wallet():
            return True
        return await super()._publish_absence_rejection(order)

    async def _retry_unpublished_rejections(self) -> None:
        """Publish every durably queued rejection, including those queued before a restart."""
        if not self._uses_kraken_wallet():
            return
        try:
            durable = await self._queued_rejections(None)
        except Exception as exc:
            logger.warning("Cannot read queued Kraken rejections: {}", exc)
            return
        for client_id in dict.fromkeys((*durable, *self._unpublished_rejections)):
            await self._publish_committed_rejection(client_id)

    async def _page_rejection_backlog(self) -> None:
        """Page each queued rejection older than the backlog age, once per executor.

        Such a rejection waits on a Kraken read that keeps failing, so the
        engine keeps its intent and the wallet keeps the reservation until an
        operator looks. An unreadable queue is logged and retried next cycle.
        """
        if not self._uses_kraken_wallet():
            return
        cutoff = datetime.now(UTC) - timedelta(minutes=REJECTION_BACKLOG_PAGE_AFTER_MINUTES)
        try:
            async with self._require_sqlalchemy_repository().session() as session:
                store = LiveWalletStore(session, self._wallet_key())
                stale = await store.unpublished_rejections(queued_before=cutoff)
        except Exception as exc:
            logger.warning("Cannot read the Kraken rejection backlog: {}", exc)
            return
        for client_id in stale:
            if client_id in self._rejection_backlog_paged:
                continue
            self._rejection_backlog_paged.add(client_id)
            logger.error(
                "The rejection of Kraken order {} has waited more than {} minutes; "
                "reconciliation could not read all Kraken evidence",
                client_id,
                REJECTION_BACKLOG_PAGE_AFTER_MINUTES,
            )
            self._schedule_wallet_safety_page(
                WalletSafetyIssue(client_id, kind="rejection_backlog")
            )

    async def _publish_committed_rejection(self, client_id: str) -> None:
        """Publish a durably queued rejection unless acceptance has been recorded since.

        Only the ``reject_queued`` fact decides: a rolled-back commit has none
        and a delivered one is marked published, so both leave nothing to send.
        The fenced rejection found no acceptance. Any venue ID read now arrived
        later, so the engine gets the adopted ACCEPTED re-arm instead, unless
        the order is already terminal. Duplicate REJECTED and ACCEPTED
        publishes are idempotent for the engine.

        Args:
            client_id: Client order ID whose rejection may have committed.
        """
        try:
            if not await self._queued_rejections(client_id):
                self._unpublished_rejections.pop(client_id, None)
                return
            order = await self._rejected_order(client_id)
            delivered = order is not None and await self._deliver_rejection(order)
        except Exception as exc:
            logger.warning("Cannot publish the Kraken rejection of {}: {}", client_id, exc)
            return
        if not delivered:
            return
        try:
            await LiveWalletStore.record_rejection_published(
                self._require_sqlalchemy_repository(), self._wallet_key(), client_id
            )
        except Exception as exc:
            logger.warning("Cannot mark the Kraken rejection of {} published: {}", client_id, exc)
            return
        self._unpublished_rejections.pop(client_id, None)

    async def _deliver_rejection(self, order: OrderRequestData) -> bool:
        """Send REJECTED, or the re-arm for a venue ID that arrived after the rejection.

        An acceptance that this executor holds only in memory, because its
        write has not succeeded yet, holds the rejection queued: REJECTED would
        release the intent of a live order. Once the acceptance is stored, the
        retry sends the re-arm instead.
        """
        client_id = order.client_order_id
        venue_id = await self._venue_id_since_rejection(client_id)
        if venue_id is None and self._holds_unstored_acceptance(client_id):
            logger.warning(
                "Rejected Kraken order {} has an acceptance that is not stored yet; "
                "its rejection stays queued",
                client_id,
            )
            return False
        if venue_id is None:
            rejected = self._publish_order_status(order, OrderEventEnum.REJECTED)
            if not await self._publish_bounded(client_id, rejected):
                return False
            venue_id = await self._venue_id_since_rejection(client_id)
        if venue_id is None:
            return True
        if await self._has_terminal_report(client_id):
            logger.critical(
                "Rejected Kraken order {} was accepted as {} and is already terminal. "
                "No re-arm is sent; reconcile its fills with the operator release.",
                client_id,
                venue_id,
            )
            self._schedule_wallet_safety_page(WalletSafetyIssue(client_id, kind="late_acceptance"))
            return True
        accepted = self._publish_order_status(
            order, OrderEventEnum.ACCEPTED, venue_id, reason=_ADOPTED_REARM_REASON
        )
        return await self._publish_bounded(client_id, accepted)

    def _holds_unstored_acceptance(self, client_id: str) -> bool:
        """Check this executor's memory for a Kraken acceptance awaiting its write."""
        pending = self.pending_orders.get(client_id)
        return (
            client_id in self._unhealed_accept_events
            or client_id in self._pending_kraken_order_ids
            or (pending is not None and pending.exchange_order_id is not None)
        )

    async def _acceptance_follows_rejection(self, client_order_id: str) -> bool:
        """Check whether this order was rejected before its acceptance was stored.

        An unreadable answer counts as rejected: the re-arm is harmless for a live
        order, and a plain ACCEPTED cannot restore an intent that REJECTED released.
        """
        try:
            return await self._require_sqlalchemy_repository().has_venue_event(
                client_order_id, "order_rejected"
            )
        except Exception as exc:
            logger.warning("Cannot read the rejection of Kraken order {}: {}", client_order_id, exc)
            return True

    async def _rejected_order(self, client_id: str) -> OrderRequestData | None:
        """Use the remembered order, or rebuild it from its command after a restart."""
        order = self._unpublished_rejections.get(client_id)
        if order is not None:
            return order
        exchange_name = self._get_exchange_name()
        command = await self._require_sqlalchemy_repository().get_active_create_command_by_client_order_id(
            client_id, exchange_name
        )
        if command is None:
            logger.error("Queued Kraken rejection {} has no command to publish", client_id)
            return None
        return self._reconstruct_dispatched_order(command, client_id, exchange_name)

    def _wallet_key(self) -> str:
        """Return the canonical wallet ID that keys the wallet ledger."""
        return str(UUID(self.wallet_public_id))

    async def _queued_rejections(self, client_id: str | None) -> list[str]:
        """Read durably queued rejections that are not yet published."""
        async with self._require_sqlalchemy_repository().session() as session:
            store = LiveWalletStore(session, self._wallet_key())
            return await store.unpublished_rejections(client_id)

    async def _has_terminal_report(self, client_id: str) -> bool:
        """Read whether Kraken already finished the order."""
        async with self._require_sqlalchemy_repository().session() as session:
            return await LiveWalletStore(session, self._wallet_key()).has_terminal_report(client_id)

    async def _venue_id_since_rejection(self, client_id: str) -> str | None:
        """Read a venue ID recorded for an order after its fenced rejection."""
        async with self._require_sqlalchemy_repository().session() as session:
            store = LiveWalletStore(session, self._wallet_key())
            return await store.venue_order_id(client_id)

    async def _publish_bounded(self, client_id: str, publication: Awaitable[bool]) -> bool:
        """Treat a stalled broker as an unconfirmed publish so reconciliation moves on."""
        try:
            async with asyncio.timeout(_ABSENCE_PUBLISH_TIMEOUT_S):
                return await publication
        except TimeoutError:
            logger.warning("Timed out publishing Kraken order status for {}", client_id)
            return False

    async def _can_count_ambiguous_absence(self, order: OrderRequestData) -> bool:
        """Hold Kraken ambiguous-submit absence rejection until the claim expires."""
        if not self._uses_kraken_wallet():
            return True
        admission = self._kraken_wallet_admission(self.exchange_client)
        if admission is None:
            return False
        try:
            return await admission.claim_allows_absence(order.client_order_id)
        except Exception as exc:
            logger.warning(
                "Cannot verify Kraken claim expiry for ambiguous order {}: {}",
                order.client_order_id,
                exc,
            )
            return False

    async def _verify_one_dispatched_command(
        self, cmd: TradeCommandRow, *, allow_reject: bool = True, venue_available: bool = True
    ) -> None:
        """End a command that was never sent, or verify it against venue truth.

        A command without a wallet send claim needs no venue lookup. Its
        reservation closes first, which stops any late frame, and it is then
        rejected at any age and with the dispatch TTL disabled. An expired,
        unaccepted claim on the current account is just as final: its only
        send is spent, so no late frame can place it, and its absence may
        reject it with the dispatch TTL disabled as well.

        Args:
            cmd: The unresolved dispatched command row.
            allow_reject: Whether venue absence alone may reject the command.
            venue_available: Whether the open-order read succeeded this cycle.
        """
        client_id = cmd["client_order_id"]
        if client_id in self._unsent_material_conflicts:
            self._page_material_conflict(client_id)
            return
        state = await self._close_never_sent_command(cmd)
        count_absence = state is WalletDispatchState.CLAIM_EXPIRED
        if not count_absence:
            self._dispatched_absence_counts.pop(client_id, None)
        if state is WalletDispatchState.UNSENT:
            await self._reject_never_sent_command(cmd)
            return
        if state is WalletDispatchState.UNRESERVED:
            self._report_unreserved_command(client_id)
        await self._verify_dispatched_at_venue(
            cmd,
            allow_reject=allow_reject or count_absence,
            count_absence=count_absence,
            venue_available=venue_available,
        )

    def _report_unreserved_command(self, client_id: str) -> None:
        """Log CRITICAL once and page operators for an unreserved Kraken command."""
        if client_id not in self._unreserved_commands_reported:
            self._unreserved_commands_reported.add(client_id)
            logger.critical(
                "Dispatched Kraken command {} has no wallet reservation; venue absence"
                " cannot auto-reject it. Verify Kraken state and reconcile it manually.",
                client_id,
            )
        self._schedule_wallet_safety_page(WalletSafetyIssue(client_id, kind="unreserved_command"))

    async def _hold_unproven_unsent(
        self, order: OrderRequestData, *, page_if_unavailable: bool = False
    ) -> bool:
        """Retry unavailable proof even after the dispatch sweep starts paging operators."""
        client_id = order.client_order_id
        if client_id not in self._unsent_material_conflicts:
            try:
                await self._require_consistent_command_material(order)
            except TradeCommandMaterialChangedError as exc:
                logger.critical(
                    "Unsent Kraken order {} has conflicting material: {}", client_id, exc
                )
                self._unsent_material_conflicts.add(client_id)
            except TradeCommandMaterialUnavailableError as exc:
                logger.warning("Cannot verify unsent Kraken order {} yet: {}", client_id, exc)
                if page_if_unavailable:
                    self._schedule_wallet_safety_page(
                        WalletSafetyIssue(client_id, kind="material_unavailable")
                    )
                return True
            else:
                return False
        self._page_material_conflict(client_id)
        return True

    def _page_material_conflict(self, client_id: str) -> None:
        """Retry the notice independently and let the sidecar deduplicate durable pages."""
        self._schedule_wallet_safety_page(WalletSafetyIssue(client_id, kind="conflicting_material"))

    async def _close_never_sent_command(self, cmd: TradeCommandRow) -> WalletDispatchState:
        """Close the wallet reservation of a command that was never sent.

        The age counts from the dispatch, so a command that waited in the outbox
        keeps its normal delivery. A venue lookup can always find a real order,
        but absence is evidence only after the send deadline and settlement delay.

        Args:
            cmd: The unresolved dispatched command row.

        Returns:
            The dispatch and claim evidence available before any venue lookup.
        """
        min_age_s = max(_DISPATCHED_VERIFY_MIN_AGE_S, self._resolve_dispatch_ttl() * 2)
        age = datetime.now(UTC) - (cmd["dispatched_at"] or cmd["created_at"])
        if age.total_seconds() < min_age_s:
            return WalletDispatchState.TOO_YOUNG
        admission = self._kraken_wallet_admission(self.exchange_client)
        if admission is None:
            return WalletDispatchState.UNAVAILABLE
        try:
            return await admission.resolve_dispatch(cmd["client_order_id"])
        except Exception as exc:
            logger.warning(
                "Cannot close unsent live wallet order {}: {}", cmd["client_order_id"], exc
            )
            return WalletDispatchState.UNAVAILABLE

    async def _reject_never_sent_command(self, cmd: TradeCommandRow) -> None:
        """Release the engine's intent and the order status as any rejection does.

        The durable event follows a confirmed publish only. Otherwise the next
        cycle finds the command again and repeats both.

        Args:
            cmd: Command whose reservation is already closed as never sent.
        """
        exchange_name = self._get_exchange_name()
        client_id = cmd["client_order_id"]
        order = self._reconstruct_dispatched_order(cmd, client_id, exchange_name)
        if order is None:
            return
        age = datetime.now(UTC) - (cmd["dispatched_at"] or cmd["created_at"])
        if await self._hold_unproven_unsent(order, page_if_unavailable=age >= _MATERIAL_PAGE_AFTER):
            return
        await self._publish_and_record_unsent_rejection(order, _NEVER_SENT_ERROR)

    async def _publish_and_record_unsent_rejection(
        self, order: OrderRequestData, error: str
    ) -> None:
        """Publish REJECTED and record ``order_rejected`` for a proven unsent order."""
        exchange_name = self._get_exchange_name()
        client_id = order.client_order_id
        if not await self._publish_order_status(order, OrderEventEnum.REJECTED):
            logger.warning("Rejection of unsent order {} is not published yet", client_id)
            return
        try:
            await self._record_venue_event(
                {
                    "event_type": "order_rejected",
                    "exchange_name": exchange_name,
                    "instrument": order.instrument,
                    "client_order_id": client_id,
                    "side": order.side,
                    "error": error,
                    "strategy_tag": order.strategy_tag,
                }
            )
        except Exception as exc:
            logger.warning("Rejection of unsent order {} is not recorded yet: {}", client_id, exc)
            return
        logger.warning("Rejected order {}: {}", client_id, error)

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
