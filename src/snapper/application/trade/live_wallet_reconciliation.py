"""Observe a Kraken account, settle wallet reservations and place claimed orders."""

import asyncio
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from uuid import UUID

import ccxt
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
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import KrakenOrderNotSentError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient

_VENUE_READ_TIMEOUT_S = 15


class WalletReleaseRefusedError(Exception):
    """An operator release cannot proceed on the current evidence."""


@dataclass(frozen=True)
class KrakenWalletAdmission:
    """Guard one live wallet through the Kraken client that trades for it."""

    repository: SQLAlchemyRepository
    client: KrakenExchangeClient
    credential: CredentialVersion

    @property
    def _wallet_id(self) -> str:
        """Return the canonical wallet identity that names the fence."""
        return str(UUID(self.credential.wallet_public_id))

    async def submit(
        self, request: ExchangeOrderRequest, *, probe: bool = False
    ) -> ExchangeOrderSnapshot:
        """Claim and place one order, keeping its reservation on any unknown outcome.

        The request goes out with the claimed wire quantity and deadline. Only a
        definitive refusal, or a failure before the transport, closes the
        reservation here.

        Args:
            request: Prepared venue order, including its wallet and client identities.
            probe: Reserve in the same transaction for the direct operator probe.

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
            )
        except ValueError as exc:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc
        send = WalletSendRequest(request.client_order_id, terms, request.reduce_only)
        deadline = await self._claim(send, probe=probe)
        try:
            return await self.client.create_order(
                replace(request, amount=float(quantity), venue_deadline=deadline)
            )
        except (
            ccxt.BadRequest,
            ccxt.InvalidOrder,
            ccxt.InsufficientFunds,
            ccxt.PermissionDenied,
            ccxt.RateLimitExceeded,
            CircuitBreakerOpenError,
            KrakenOrderNotSentError,
            OrderLimitPriceUnconfirmedError,
            OrderNotionalWireBoundError,
        ):
            await self._close_rejected(request.client_order_id)
            raise

    async def refresh(self) -> None:
        """Snapshot the account, then ask Kraken about every order still in doubt.

        The questions run after the snapshot committed and without the fence, so
        a slow or failing lookup can neither block nor invalidate it.
        """
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await LiveWalletStore.open(session, self._wallet_id)
                snapshot = await self._observe(store)
                doubtful = _doubtful_sends(await store.reservations(), snapshot)
                await session.commit()
        except Exception as exc:
            logger.warning("Kraken wallet snapshot unavailable: {}", exc)
            return
        for client_id, send in doubtful.items():
            try:
                await self._resolve_send(client_id, send)
            except Exception as exc:
                logger.warning("Kraken order {} stays reserved: {}", client_id, exc)

    async def release(self, session: AsyncSession, client_id: str) -> JsonObject:
        """Stage the operator's release of one reservation that cannot settle by itself.

        The caller holds the wallet fence, authorizes the operator and commits
        the audit row in the same transaction. Kraken is read here, and any
        failed read refuses the release.

        Args:
            session: Fenced wallet transaction.
            client_id: Client order ID of the stuck reservation.

        Returns:
            What Kraken reported about the order at the moment of release.

        Raises:
            WalletReleaseRefusedError: If the reservation is not releasable yet.
        """
        store = await LiveWalletStore.open(session, self._wallet_id)
        reservation = (await store.reservations()).get(client_id)
        if reservation is None:
            raise WalletReleaseRefusedError("no such unreleased reservation in this wallet")
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            account_id = await self.client.read_wallet_account_id()
            report = await self.client.read_wallet_order_report(client_id)
        if reservation.send is not None and reservation.send.account_id != account_id:
            raise WalletReleaseRefusedError("the order was sent to another Kraken account")
        if report is not None and report.working:
            raise WalletReleaseRefusedError("Kraken still shows the order open")
        cutoff = datetime.now(UTC) - await store.settlement_delay()
        if (reservation.send is not None and reservation.send.deadline > cutoff) or (
            reservation.terminal is not None and reservation.terminal.received_at > cutoff
        ):
            raise WalletReleaseRefusedError("the settlement delay of this order has not passed")
        evidence: JsonObject = {"basis": "operator", "venue": "absent"}
        if report is not None:
            filled = None if report.filled is None else str(report.filled)
            evidence |= {"venue": "terminal", "exchange_id": report.exchange_id, "filled": filled}
        store.record_fact(client_id, "closed", evidence)
        return evidence

    async def _claim(self, send: WalletSendRequest, *, probe: bool) -> datetime:
        """Commit a fresh snapshot and, when the order fits, its once-only send claim."""
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await LiveWalletStore.open(session, self._wallet_id)
                if await store.has_send_claim(send.client_id):
                    raise LiveWalletSubmitAlreadyStartedError(send.client_id)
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
        except Exception as exc:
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
        breaks the sequence of consecutive snapshots.
        """
        requested_at = datetime.now(UTC)
        try:
            async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
                snapshot = await self._read_account(requested_at)
            await self.repository._acquire_execution_fence_lock(store.session, snapshot.account_id)
            await store.require_sole_account(snapshot.account_id)
        except Exception:
            store.record_snapshot(requested_at, None)
            await store.session.commit()
            raise
        await self._settle(store, snapshot)
        store.record_snapshot(requested_at, snapshot)
        await store.session.flush()
        return snapshot

    async def _read_account(self, requested_at: datetime) -> WalletSnapshot:
        """Read open orders before positions, so a fill in between counts twice, not never."""
        account_id = await self.client.read_wallet_account_id()
        orders = await self.client.read_wallet_open_orders()
        inventory = await self.client.read_wallet_spot_totals()
        margin = await self.client.read_wallet_margin_sizes()
        return WalletSnapshot(requested_at, account_id, WalletEvidence(inventory, margin, orders))

    @staticmethod
    async def _settle(store: LiveWalletStore, snapshot: WalletSnapshot) -> None:
        """Advance every reservation that this snapshot, or its command, resolves."""
        delay = await store.settlement_delay()
        previous = await store.last_snapshot()
        for client_id, reservation in (await store.reservations()).items():
            if reservation.send is None:
                if await store.command_failed_before_send(client_id):
                    store.record_fact(client_id, "closed", {"basis": "never_sent"})
                continue
            fact = reservation.next_fact(previous, snapshot, delay)
            if fact is not None:
                store.record_fact(client_id, fact, {"basis": "snapshot"})

    async def _resolve_send(self, client_id: str, send: WalletSend) -> None:
        """Record Kraken's terminal report, or the proven absence of an expired send."""
        requested_at = datetime.now(UTC)
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            report = await self.client.read_wallet_order_report(client_id)
        received_at = datetime.now(UTC)
        if report is not None and report.working:
            return
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            store = await LiveWalletStore.open(session, self._wallet_id)
            reservation = (await store.reservations()).get(client_id)
            if reservation is None or reservation.terminal is not None:
                return
            if report is None:
                if requested_at < send.deadline + await store.settlement_delay():
                    return
                if await store.has_venue_order(client_id):
                    raise ValueError("Kraken accepted this order and no longer lists it")
                store.record_fact(client_id, "closed", {"basis": "never_accepted"})
            elif report.filled is None or report.filled > reservation.counted:
                raise ValueError("Kraken did not state a usable executed quantity")
            else:
                store.record_fact(
                    client_id,
                    "terminal",
                    {"exchange_id": report.exchange_id, "filled": str(report.filled)},
                    recorded_at=received_at,
                )
            await session.commit()

    async def _close_rejected(self, client_id: str) -> None:
        """Close a claimed send after a definitive refusal. Failure leaves it reserved."""
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await LiveWalletStore.open(session, self._wallet_id)
                store.record_fact(client_id, "closed", {"basis": "rejected"})
                await session.commit()
        except Exception as exc:
            logger.warning("Cannot close rejected live wallet order: {}", exc)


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
