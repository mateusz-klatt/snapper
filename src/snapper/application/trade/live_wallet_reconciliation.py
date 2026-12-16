"""Observe a Kraken account, settle wallet reservations and place claimed orders."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from contextlib import AsyncExitStack
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from enum import Enum
from enum import auto
from typing import Literal
from uuid import UUID

import ccxt
from kraken import exceptions as sdk
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.live_wallet_admission import reserve_wallet_order
from snapper.application.trade.live_wallet_admission import wallet_limit_price
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderReport
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletAccountChangedError
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import KrakenOrderNotSentError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient

_VENUE_READ_TIMEOUT_S = 15
_REMEMBER_TIMEOUT_S = 5

_DEFINITIVE_SUBMIT_REFUSALS = (
    CircuitBreakerOpenError,
    KrakenOrderNotSentError,
    OrderLimitPriceUnconfirmedError,
    OrderNotionalWireBoundError,
    ccxt.AuthenticationError,
    ccxt.BadRequest,
    ccxt.InvalidOrder,
    ccxt.InsufficientFunds,
    ccxt.RateLimitExceeded,
    sdk.KrakenAuthenticationFailedError,
    sdk.KrakenInvalidAPIKeyError,
    sdk.KrakenInvalidSignatureError,
    sdk.KrakenInvalidNonceError,
    sdk.KrakenPermissionDeniedError,
    sdk.KrakenTemporaryLockoutError,
    sdk.KrakenApiLimitExceededError,
    sdk.KrakenRateLimitExceededError,
    sdk.KrakenBadRequestError,
    sdk.KrakenRequiredArgumentMissingError,
    sdk.KrakenInvalidArgumentsError,
    sdk.KrakenInvalidArgumentsIndexUnavailableError,
    sdk.KrakenInvalidArgumentsStartTimeError,
    sdk.KrakenInvalidArgumentsExpireTimeError,
    sdk.KrakenInvalidArgumentBelowMinError,
    sdk.KrakenUnknownAssetPairError,
    sdk.KrakenInvalidOrderError,
    sdk.KrakenInvalidPriceError,
    sdk.KrakenTickSizeInvalidCheckError,
    sdk.KrakenOrderMinimumNotMetError,
    sdk.KrakenCostMinimumNotMetError,
    sdk.KrakenOrderLimitsExceededError,
    sdk.KrakenPositionLimitExceededError,
    sdk.KrakenCannotOpenPositionError,
    sdk.KrakenMarginAllowedExceededError,
    sdk.KrakenMarginLevelToLowError,
    sdk.KrakenMarginPositionSizeExceededError,
    sdk.KrakenInsufficientMarginError,
    sdk.KrakenInsufficientFundsError,
    sdk.KrakenMarketInOnlyCancelModeError,
    sdk.KrakenMarketInOnlyPostModeError,
)
"""Local no-send failures and typed Kraken Spot AddOrder refusals.

CCXT maps invalid key and session to AuthenticationError, and user lockout
to its AccountSuspended subclass. Both rule out placement and may also
prevent authenticated verification. Transport failures, deadline expiry
and unreadable responses provide no such proof.

``ccxt.DDoSProtection`` is deliberately absent. The pinned CCXT raises it for
Kraken's ``EAPI:Rate limit exceeded``, ``EOrder:Rate limit exceeded``,
``EGeneral:Temporary lockout`` and ``EGeneral:Too many requests``, but also for
HTTP 429 and proxy or DDoS pages that carry no Kraken answer at all. It is a
``NetworkError``, so ``_submit_ccxt_order`` sends it to the ambiguous path, and
that client classifies by type, never by venue text. Nothing on this path can
prove which of the two produced it, so it stays ambiguous: the order parks as
UNKNOWN and is verified by client ID before its reservation can close.
"""
_UNPROVEN_SUBMIT_REFUSALS = (ccxt.DuplicateOrderId, ccxt.OrderNotFound)
"""Typed ``InvalidOrder`` refusals that do not rule out a live order.

A duplicate client ID can collide with an order that is resting on Kraken, and
an order lookup error says nothing about the order just sent.
"""
_PROBE_SETTLEMENT_WAIT_S = 90


class WalletDispatchState(Enum):
    """Authority of the wallet ledger for a dispatched command."""

    TOO_YOUNG = auto()
    UNSENT = auto()
    CLAIM_PROTECTED = auto()
    CLAIM_EXPIRED = auto()
    UNRESERVED = auto()
    UNAVAILABLE = auto()


class WalletReleaseRefusedError(Exception):
    """An operator release cannot proceed on the current evidence."""


class WalletReportUnusableError(ValueError):
    """Kraken answered about an order, but the answer cannot settle its reservation.

    The read succeeded, so it is no gap in the cycle's evidence: the
    reservation stays and the stalled-fill page covers it.
    """


type WalletSafetyKind = Literal[
    "credential_changed",
    "unstored_order_id",
    "unreserved_command",
    "conflicting_material",
    "material_unavailable",
    "claim_account_mismatch",
    "late_acceptance",
    "fill_history_blocked",
    "rejection_backlog",
]


@dataclass(frozen=True)
class WalletSafetyIssue:
    """One live wallet condition that requires operator attention."""

    client_id: str | None = None
    kind: WalletSafetyKind | None = None


@dataclass(frozen=True)
class KrakenWalletAdmission:
    """Guard one live wallet through the Kraken client that trades for it."""

    repository: SQLAlchemyRepository
    client: KrakenExchangeClient
    credential: CredentialVersion
    on_safety_issue: Callable[[WalletSafetyIssue], None] | None = None
    pending_order_ids: dict[str, str] = field(
        default_factory=dict, kw_only=True, repr=False, compare=False
    )
    """Venue IDs awaiting a successful ledger write, shared across executor refreshes."""

    @property
    def _wallet_id(self) -> str:
        """Return the canonical wallet identity that names the fence."""
        return str(UUID(self.credential.wallet_public_id))

    async def can_claim(self, client_id: str) -> bool:
        """Screen late frames before staleness lookups or submission events.

        Args:
            client_id: Client order ID from the frame.

        Returns:
            Whether a claim is still possible. The fenced claim checks again.
        """
        async with self.repository.session() as session:
            store = LiveWalletStore(session, self._wallet_id)
            return await store.has_claimable_reservation(client_id)

    async def submit(
        self,
        request: ExchangeOrderRequest,
        *,
        probe: bool = False,
        on_claim: Callable[[], None] | None = None,
        on_definitive_refusal: Callable[[], None] | None = None,
    ) -> ExchangeOrderSnapshot:
        """Claim and place one order, keeping its reservation on any unknown outcome.

        The request goes out with the claimed wire quantity and deadline. Only a
        definitive refusal, or a failure before the transport, closes the
        reservation here.

        Args:
            request: Prepared venue order, including its wallet and client identities.
            probe: Reserve in the same transaction for the direct operator probe.
            on_claim: Mark the owning executor attempt after the claim commits.
            on_definitive_refusal: Identify a refusal of this caller's own committed claim.

        Returns:
            The authenticated venue answer for the claimed order.
        """
        quantity = self.client.wallet_wire_quantity(request)
        try:
            if str(UUID(request.wallet_public_id)) != self._wallet_id:
                raise ValueError("Live order wallet differs from the selected account")
            terms = WalletOrderTerms(
                request.symbol,
                request.side.value,
                request.type.value,
                quantity,
                wallet_limit_price(request.type.value, request.price),
                request.leverage,
                request.reduce_only,
            )
        except ValueError as exc:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc
        send = WalletSendRequest(request.client_order_id, terms)
        deadline = await self._claim(send, probe=probe)
        if on_claim is not None:
            on_claim()
        try:
            placed = await self.client.create_order(
                replace(request, amount=float(quantity), venue_deadline=deadline)
            )
        except _DEFINITIVE_SUBMIT_REFUSALS as exc:
            if isinstance(exc, _UNPROVEN_SUBMIT_REFUSALS):
                raise
            await self._close_rejected(request.client_order_id)
            if on_definitive_refusal is not None:
                on_definitive_refusal()
            raise
        if placed.id:
            await self._remember_order(request.client_order_id, placed.id)
        return placed

    async def refresh(self) -> bool:
        """Snapshot the account, then ask Kraken about every order still in doubt.

        The questions run after the snapshot committed and without the fence, so
        a slow or failing lookup can neither block nor invalidate it.

        Returns:
            Whether the snapshot and every question succeeded. A failed one
            leaves the evidence incomplete, so no queued rejection may rely on it.
        """
        await self.remember_pending_orders()
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await self._open_current(session)
                snapshot = await self._observe(store)
                doubtful = _doubtful_sends(await store.reservations(), snapshot)
                await session.commit()
        except Exception as exc:
            logger.warning("Kraken wallet snapshot unavailable: {}", exc)
            return False
        complete = True
        for client_id, send in doubtful.items():
            try:
                await self._resolve_send(client_id, send)
            except WalletReportUnusableError as exc:
                logger.warning("Kraken order {} stays reserved: {}", client_id, exc)
            except Exception as exc:
                logger.warning("Kraken order {} stays reserved: {}", client_id, exc)
                complete = False
        return complete

    async def remember_pending_orders(self) -> None:
        """Retry storing each placed order's Kraken ID whose earlier write failed.

        A failure keeps the ID queued; see :meth:`_remember_order`.
        """
        for client_id, exchange_id in tuple(self.pending_order_ids.items()):
            await self._remember_order(client_id, exchange_id)

    async def close_unsent(self, client_id: str) -> bool:
        """Return the capacity of an order that was never claimed for sending.

        This uses no venue evidence, so it works while Kraken cannot be read.

        Args:
            client_id: Client order ID of a command that no delivery is pending for.

        Returns:
            Whether the order provably never left and never can.
        """
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            try:
                store = await self._open_current(session)
            except WalletCredentialChangedError:
                return False
            if not await store.close_unsent(client_id):
                return False
            await session.commit()
            return True

    async def resolve_dispatch(self, client_id: str) -> WalletDispatchState:
        """Close a proven unsent order or classify its permanent claim under one fence.

        Args:
            client_id: Client order ID past the delivery window.

        Returns:
            Only an expired, unacknowledged claim on the current account permits
            counting venue absence.
        """
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            try:
                store = await self._open_current(session)
            except WalletCredentialChangedError:
                return WalletDispatchState.UNAVAILABLE
            if await store.close_unsent(client_id):
                await session.commit()
                return WalletDispatchState.UNSENT
            state, account_id = await self._expired_claim_account(store, client_id)
        if account_id is None:
            return state
        return await self._verify_claim_account(client_id, account_id)

    async def claim_allows_absence(self, client_id: str) -> bool:
        """Report whether a claimed order may count venue absence now.

        Never closes a reservation; used before counting absence for a parked
        ambiguous submit.

        Args:
            client_id: Client order ID of the claimed ambiguous submit.

        Returns:
            True only when the claim is expired, unacknowledged, and belongs to
            this client's current Kraken account.
        """
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            try:
                store = await self._open_current(session)
            except WalletCredentialChangedError:
                return False
            _, account_id = await self._expired_claim_account(store, client_id)
        if account_id is None:
            return False
        state = await self._verify_claim_account(client_id, account_id)
        return state is WalletDispatchState.CLAIM_EXPIRED

    @asynccontextmanager
    async def guard_absence(self, client_id: str) -> AsyncIterator[AsyncSession | None]:
        """Fence the negative lookup through the rejection commit.

        The client caches its immutable account. Resolve it before entering the
        writer so no venue read can stall acceptance. The caller must complete
        material proof before entry and commit the rejection in this session so
        a waiting adopter receives a later venue event ID. REJECTED is published
        only after this writer is released, so no broker I/O holds the fence.

        Args:
            client_id: Previously eligible claim whose lookup returned no order.

        Yields:
            The guarded writer, or None when this absence cannot count.
        """
        async with AsyncExitStack() as stack:
            try:
                async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
                    account_id = await self.client.read_wallet_account_id()
                session = await stack.enter_async_context(
                    self.repository.live_wallet_writer(self._wallet_id)
                )
                store = await self._open_current(session)
                _, expected = await self._expired_claim_account(store, client_id)
                eligible = expected is not None and self._same_claim_account(
                    client_id, expected, account_id
                )
            except Exception as exc:
                logger.warning("Cannot confirm Kraken absence for {}: {}", client_id, exc)
                eligible = False
            if not eligible:
                await stack.aclose()
                yield None
                return
            yield session

    @staticmethod
    async def _expired_claim_account(
        store: LiveWalletStore, client_id: str
    ) -> tuple[WalletDispatchState, str | None]:
        """Classify a send claim inside the wallet fence before reading the account."""
        send = await store.send_claim(client_id)
        if send is None:
            return WalletDispatchState.UNRESERVED, None
        earliest = send.deadline + await store.settlement_delay()
        if datetime.now(UTC) < earliest or await store.has_acceptance(client_id):
            return WalletDispatchState.CLAIM_PROTECTED, None
        return WalletDispatchState.CLAIM_EXPIRED, send.account_id

    async def _verify_claim_account(
        self, client_id: str, expected_account_id: str
    ) -> WalletDispatchState:
        """Confirm that the current client reads the same Kraken account as the claim."""
        try:
            async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
                account_id = await self.client.read_wallet_account_id()
        except Exception as exc:
            logger.warning("Cannot verify Kraken account for expired send claim: {}", exc)
            return WalletDispatchState.UNAVAILABLE
        if self._same_claim_account(client_id, expected_account_id, account_id):
            return WalletDispatchState.CLAIM_EXPIRED
        return WalletDispatchState.CLAIM_PROTECTED

    def _same_claim_account(self, client_id: str, expected: str, actual: str) -> bool:
        """Protect the reservation and alert operators if the account changed."""
        if expected == actual:
            return True
        logger.warning("Claimed Kraken order {} belongs to a different account", client_id)
        self._signal(WalletSafetyIssue(client_id, kind="claim_account_mismatch"))
        return False

    async def reconcile_probe(self, client_id: str) -> bool:
        """Try to settle a probe order and report whether it still uses capacity.

        Args:
            client_id: Client order ID assigned by this probe.

        Returns:
            Whether the reservation has closed.
        """
        await self.refresh()
        async with self.repository.session() as session:
            store = LiveWalletStore(session, self._wallet_id)
            reservation = (await store.reservations()).get(client_id)
            if reservation is None or reservation.terminal is None:
                return reservation is None
            earliest = reservation.terminal.received_at + await store.settlement_delay()
        remaining = (earliest - datetime.now(UTC)).total_seconds()
        if remaining > _PROBE_SETTLEMENT_WAIT_S:
            return False
        await asyncio.sleep(max(0, remaining))
        await self.refresh()
        await self.refresh()
        async with self.repository.session() as session:
            return client_id not in await LiveWalletStore(session, self._wallet_id).reservations()

    async def release(
        self,
        session: AsyncSession,
        client_id: str,
        *,
        account_lost: bool = False,
        dry_run: bool = False,
    ) -> JsonObject:
        """Stage the operator's release of one reservation that cannot settle by itself.

        The caller holds the wallet fence, authorizes the operator and commits
        the audit row in the same transaction. Kraken is read here, and any
        failed read refuses the release.

        Args:
            session: Fenced wallet transaction.
            client_id: Client order ID of the stuck reservation.
            account_lost: The operator's explicit statement that the Kraken
                account of this order is unreachable. It is required for an
                order of another account and refused for any other order,
                because nothing can be verified there.
            dry_run: Leave newly observed terminal evidence uncommitted.

        Returns:
            What Kraken reported about the order at the moment of release.

        Raises:
            WalletReleaseRefusedError: If the reservation is not releasable yet.
        """
        try:
            store = await self._open_current(session)
        except WalletCredentialChangedError as exc:
            raise WalletReleaseRefusedError(str(exc)) from exc
        reservation = (await store.reservations(include_late=True)).get(client_id)
        if reservation is None:
            raise WalletReleaseRefusedError("no such unreleased reservation in this wallet")
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            account_id = await self.client.read_wallet_account_id()
            elsewhere = reservation.send is not None and reservation.send.account_id != account_id
            report = None if elsewhere else await self.client.read_wallet_order_report(client_id)
        if elsewhere and not account_lost:
            raise WalletReleaseRefusedError("the order was sent to another Kraken account")
        if account_lost and not elsewhere:
            raise WalletReleaseRefusedError("the order does not belong to another Kraken account")
        if report is not None and report.working:
            raise WalletReleaseRefusedError("Kraken still shows the order open")
        if report is not None and self._record_terminal(store, reservation, report):
            await store.record_venue_order(client_id, report.exchange_id)
            if not dry_run:
                await session.commit()
            raise WalletReleaseRefusedError("the settlement delay of this order has not passed")
        return await self._release_after_delay(store, reservation, report, elsewhere)

    @staticmethod
    async def _release_after_delay(
        store: LiveWalletStore,
        reservation: WalletReservation,
        report: WalletOrderReport | None,
        elsewhere: bool,
    ) -> JsonObject:
        """Close the reservation once its deadline and last report are old enough."""
        cutoff = datetime.now(UTC) - await store.settlement_delay()
        boundaries = (
            reservation.send.deadline if reservation.send is not None else None,
            reservation.terminal.received_at if reservation.terminal is not None else None,
            reservation.unusable_report_at,
        )
        if any(boundary is not None and boundary > cutoff for boundary in boundaries):
            raise WalletReleaseRefusedError("the settlement delay of this order has not passed")
        evidence: JsonObject = {
            "basis": "operator",
            "venue": "account_unreachable" if elsewhere else "absent",
        }
        if report is not None:
            filled = None if report.filled is None else str(report.filled)
            evidence |= {"venue": "terminal", "exchange_id": report.exchange_id, "filled": filled}
        fact = (
            "late_resolved" if await store.has_late_acceptance(reservation.client_id) else "closed"
        )
        store.record_fact(reservation.client_id, fact, evidence)
        return evidence

    async def _open_current(self, session: AsyncSession) -> LiveWalletStore:
        """Bind venue writes to the still-current client revision under the wallet fence."""
        try:
            return await LiveWalletStore.open(session, self._wallet_id, credential=self.credential)
        except WalletCredentialChangedError:
            self._signal(WalletSafetyIssue())
            raise

    def _signal(self, issue: WalletSafetyIssue) -> None:
        """Hand off an alert without ever changing the trading outcome."""
        if self.on_safety_issue is not None:
            try:
                self.on_safety_issue(issue)
            except Exception:
                logger.exception("Could not schedule live wallet safety alert")

    async def _claim(self, send: WalletSendRequest, *, probe: bool) -> datetime:
        """Commit a fresh snapshot and, when the order fits, its once-only send claim."""
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await self._open_current(session)
                if await store.has_send_claim(send.client_id):
                    raise LiveWalletSubmitAlreadyStartedError(send.client_id)
                if not probe and not await store.has_claimable_reservation(send.client_id):
                    raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
                snapshot = await self._observe(store)
                try:
                    async with session.begin_nested():
                        if probe:
                            await reserve_wallet_order(
                                self.repository,
                                store,
                                send.client_id,
                                send.terms,
                                snapshot.evidence,
                            )
                            await session.flush()
                        deadline = await self._claim_observed(store, send, snapshot)
                finally:
                    await session.commit()
                return deadline
        except (LiveSubmitRefusalError, LiveWalletSubmitAlreadyStartedError):
            raise
        except WalletCredentialChangedError as exc:
            raise LiveSubmitRefusalError(str(exc)) from exc
        except Exception as exc:
            logger.warning("Cannot claim live wallet order {}: {}", send.client_id, exc)
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    async def _claim_observed(
        self, store: LiveWalletStore, send: WalletSendRequest, snapshot: WalletSnapshot
    ) -> datetime:
        """Stage the claim under a live trading mode read in the same transaction."""
        deadline = await claim_wallet_send(self.repository, store, send, snapshot)
        if await store.setting("live_trading_mode") != "enabled":
            raise LiveSubmitRefusalError("live_trading_mode_blocks_submit")
        return deadline

    async def _observe(self, store: LiveWalletStore) -> WalletSnapshot:
        """Record one attempt to read the account and move reservations it confirms.

        A failed or partial read is recorded as a failed attempt, which also
        breaks the sequence of consecutive snapshots. An attempt interrupted by
        a crash leaves no record. That is safe, because both snapshots of a pair
        were still complete and requested late enough.
        """
        requested_at = datetime.now(UTC)
        try:
            async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
                snapshot = await self._read_account(store, requested_at)
            await self.repository._acquire_execution_fence_lock(store.session, snapshot.account_id)
            await store.require_sole_account(snapshot.account_id)
            await store.require_resolved_account(snapshot.account_id)
        except Exception as exc:
            if isinstance(exc, WalletAccountChangedError):
                for client_id in exc.client_ids:
                    self._signal(WalletSafetyIssue(client_id, kind="claim_account_mismatch"))
            store.record_snapshot(requested_at, None)
            await store.session.commit()
            raise
        snapshot = replace(snapshot, spent=await self._settle(store, snapshot))
        store.record_snapshot(requested_at, snapshot)
        await store.session.flush()
        return snapshot

    async def _read_account(self, store: LiveWalletStore, requested_at: datetime) -> WalletSnapshot:
        """Read open orders before positions, so a fill in between counts twice, not never.

        The order IDs are stored at once, so they survive a later failed read.
        """
        account_id = await self.client.read_wallet_account_id()
        orders = await self.client.read_wallet_open_orders()
        for order in orders:
            if order.client_id is not None:
                await store.record_venue_order(order.client_id, order.exchange_id)
        spot = await self.client.read_wallet_spot_totals()
        margin = await self.client.read_wallet_margin_sizes()
        evidence = WalletEvidence(spot.held, margin, orders, spot.unresolved)
        return WalletSnapshot(requested_at, account_id, evidence)

    @staticmethod
    async def _previous_unspent_snapshot(store: LiveWalletStore) -> WalletSnapshot | None:
        """Read the previous observation, breaking the pair fail-closed if undecodable or spent."""
        try:
            previous = await store.last_snapshot()
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning(
                "Ignoring undecodable prior wallet snapshot for {}: {}", store.wallet_id, exc
            )
            return None
        return None if previous is None or previous.spent else previous

    @staticmethod
    async def _settle(store: LiveWalletStore, snapshot: WalletSnapshot) -> bool:
        """Advance every reservation that this snapshot, or its command, resolves.

        At most one filled reservation closes, the one Kraken reported first
        among those whose positions agree. The others need further pairs. An
        order without a fill needs no pair and is not limited. An undecodable
        prior observation breaks the snapshot pair fail-closed so the fresh
        observation still records and the wallet does not wedge.

        Returns:
            Whether the snapshot closed a filled reservation and is spent.
        """
        delay = await store.settlement_delay()
        previous = await KrakenWalletAdmission._previous_unspent_snapshot(store)
        spent = False
        for client_id, reservation in _oldest_report_first(await store.reservations()):
            if reservation.send is None:
                if await store.command_failed_before_send(client_id):
                    store.record_fact(client_id, "closed", {"basis": "never_sent"})
                continue
            fact = reservation.next_fact(previous, snapshot, delay)
            closes_fill = fact == "closed" and reservation.settled
            if fact is None or (closes_fill and spent):
                continue
            spent = spent or closes_fill
            store.record_fact(client_id, fact, {"basis": "snapshot"})
        return spent

    async def _resolve_send(self, client_id: str, send: WalletSend) -> None:
        """Record Kraken's terminal report, or the proven absence of an expired send."""
        requested_at = datetime.now(UTC)
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            report = await self.client.read_wallet_order_report(client_id)
        received_at = datetime.now(UTC)
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            store = await self._open_current(session)
            reservation = (await store.reservations()).get(client_id)
            if reservation is None or reservation.terminal is not None:
                return
            if report is None:
                if requested_at < send.deadline + await store.settlement_delay():
                    return
                if reservation.accepted or await store.has_venue_order(client_id):
                    raise WalletReportUnusableError(
                        "Kraken accepted this order and no longer lists it"
                    )
                store.record_fact(client_id, "closed", {"basis": "never_accepted"})
                await session.commit()
                return
            await store.record_venue_order(client_id, report.exchange_id)
            self._record_terminal(store, reservation, report, received_at)
            await session.commit()
            if report.filled is None or report.filled > reservation.counted:
                raise WalletReportUnusableError("Kraken did not state a usable executed quantity")

    @staticmethod
    def _record_terminal(
        store: LiveWalletStore,
        reservation: WalletReservation,
        report: WalletOrderReport,
        received_at: datetime | None = None,
    ) -> bool:
        """Append the first report of each terminal evidence kind."""
        if reservation.terminal is not None or report.working:
            return False
        if report.filled is None or report.filled > reservation.counted:
            if reservation.unusable_report_at is not None:
                return False
            store.record_fact(reservation.client_id, "unusable_report", recorded_at=received_at)
            return True
        store.record_fact(
            reservation.client_id,
            "terminal",
            {"exchange_id": report.exchange_id, "filled": str(report.filled)},
            recorded_at=received_at,
        )
        return True

    async def _remember_order(self, client_id: str, exchange_id: str) -> None:
        """Store the order ID of a placed order without failing the placement.

        The next snapshot and the executor's own order row see the same ID.
        """
        try:
            async with (
                asyncio.timeout(_REMEMBER_TIMEOUT_S),
                self.repository.live_wallet_writer(self._wallet_id) as session,
            ):
                store = await LiveWalletStore.open(session, self._wallet_id)
                await store.record_venue_order(client_id, exchange_id)
                await session.commit()
        except Exception as exc:
            logger.warning("Cannot store the Kraken ID of order {}: {}", client_id, exc)
            self.pending_order_ids[client_id] = exchange_id
            self._signal(WalletSafetyIssue(client_id))
        else:
            self.pending_order_ids.pop(client_id, None)

    async def _close_rejected(self, client_id: str) -> None:
        """Close a claimed send after a definitive refusal. Failure leaves it reserved."""
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await self._open_current(session)
                store.record_fact(client_id, "closed", {"basis": "rejected"})
                await session.commit()
        except Exception as exc:
            logger.warning("Cannot close rejected live wallet order: {}", exc)


def _oldest_report_first(
    reservations: dict[str, WalletReservation],
) -> list[tuple[str, WalletReservation]]:
    """Order reservations by when Kraken reported them, so no fill waits forever."""
    latest = datetime.max.replace(tzinfo=UTC)
    return sorted(
        reservations.items(),
        key=lambda item: latest if item[1].terminal is None else item[1].terminal.received_at,
    )


def _doubtful_sends(
    reservations: dict[str, WalletReservation], snapshot: WalletSnapshot
) -> dict[str, WalletSend]:
    """Select sent orders of this account that are neither open nor reported terminal."""
    working = {order.client_id for order in snapshot.evidence.orders}
    return {
        client_id: item.send
        for client_id, item in reservations.items()
        if item.send is not None
        and item.terminal is None
        and item.send.account_id == snapshot.account_id
        and client_id not in working
    }
