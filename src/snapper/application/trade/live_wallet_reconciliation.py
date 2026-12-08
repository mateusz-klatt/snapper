"""Reconcile wallet reservations against authenticated Kraken account evidence."""

import asyncio
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import UUID

import ccxt
from loguru import logger

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.live_wallet_admission import reserve_wallet_order
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderIntent
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletReservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Order
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import KrakenOrderNotSentError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_OBSERVATION_TIMEOUT_S = 15
_VENUE_TERMINALS = frozenset({ExchangeOrderStatusEnum.CANCELED, ExchangeOrderStatusEnum.EXPIRED})
_FULL_FILL = frozenset({ExchangeOrderStatusEnum.CLOSED, ExchangeOrderStatusEnum.FILLED})


@dataclass(frozen=True)
class KrakenWalletAdmission:
    """Use a selected Kraken client and its credential revision for the wallet fence."""

    repository: SQLAlchemyRepository
    client: KrakenExchangeClient
    credential: CredentialVersion

    async def submit(
        self, request: ExchangeOrderRequest, *, probe: bool = False
    ) -> ExchangeOrderSnapshot:
        """Claim and place the exact request, retaining claims on ambiguous failures.

        Args:
            request: Prepared venue order, including its wallet and client identities.
            probe: Allow admission in this transaction for the direct operator probe.

        Returns:
            The authenticated venue answer for the claimed order.
        """
        try:
            intent = WalletOrderIntent(
                request.wallet_public_id,
                request.client_order_id,
                request.symbol,
                request.side.value,
                request.type.value,
                request.amount,
                request.price,
                request.leverage,
                request.reduce_only,
            )
        except ValueError as exc:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc
        await self._refresh_and_claim(intent, probe=probe)
        try:
            return await self.client.create_order(request)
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
            await self._record_rejection(intent)
            raise

    async def refresh(self) -> None:
        """Refresh durable admission evidence without interrupting order reconciliation."""
        try:
            await self._refresh_and_claim(None)
        except LiveSubmitRefusalError as exc:
            logger.warning("Kraken wallet exposure observation unavailable: {}", exc.__cause__)

    async def _refresh_and_claim(
        self, intent: WalletOrderIntent | None, *, probe: bool = False
    ) -> None:
        """Commit refreshed evidence and, if requested, the once-only send claim."""
        try:
            wallet_id = str(UUID(self.credential.wallet_public_id))
            async with self.repository.live_wallet_writer(wallet_id) as session:
                store = await LiveWalletStore.open(session, wallet_id)
                store.require_credential(self.credential.public_id, self.credential.timestamp)
                if intent is not None:
                    await self._require_unused_claim(store, intent)
                await self._observe_and_commit(store, intent, probe=probe)
        except (LiveSubmitRefusalError, LiveWalletSubmitAlreadyStartedError):
            raise
        except Exception as exc:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    @staticmethod
    async def _require_unused_claim(store: LiveWalletStore, intent: WalletOrderIntent) -> None:
        """Keep a duplicate delivery from refusing or reconciling its in-flight original."""
        if await store.has_send_claim(intent.client_id):
            raise LiveWalletSubmitAlreadyStartedError(intent.client_id)

    async def _observe_and_commit(
        self, store: LiveWalletStore, intent: WalletOrderIntent | None, *, probe: bool
    ) -> None:
        """Append evidence even when placement is refused, then propagate the refusal."""
        observed_at = datetime.now(UTC)
        try:
            async with asyncio.timeout(_OBSERVATION_TIMEOUT_S):
                evidence = await self._capture(store)
        except Exception:
            store.record_observation(observed_at, None)
            await store.session.commit()
            raise
        store.record_observation(observed_at, evidence)
        await store.session.flush()
        if intent is not None:
            await self._admit_or_commit_observation(store, intent, evidence, probe=probe)
        await store.session.commit()

    async def _admit_or_commit_observation(
        self,
        store: LiveWalletStore,
        intent: WalletOrderIntent,
        evidence: WalletEvidence,
        *,
        probe: bool
    ) -> None:
        """Keep observations but roll back any failed placement staging."""
        try:
            async with store.session.begin_nested():
                if intent.wallet_id != store.wallet_id:
                    raise ValueError("Live order wallet differs from the selected account")
                if probe:
                    await reserve_wallet_order(self.repository, store, intent)
                    await store.session.flush()
                await claim_wallet_send(self.repository, store, intent, evidence)
                if decrypt_if_encrypted(*await store.setting("live_trading_mode")) != "enabled":
                    raise LiveSubmitRefusalError("live_trading_mode_blocks_submit")
        except Exception:
            await store.session.commit()
            raise

    async def _capture(self, store: LiveWalletStore) -> WalletEvidence:
        """Bracket balances and margin with identical native order identities and fills."""
        await store.require_reserved_commands()
        reservations = await store.reservations()
        local = await store.local_orders()
        before = await self.client.read_wallet_open_orders()
        working = _working_remainders(before, local, reservations)
        await store.require_reserved_local_orders(local)
        finished = await self._confirmed_releases(store, reservations, local, working)
        inventory = await self.client.read_wallet_spot_totals()
        margin = await self.client.read_wallet_margin_sizes()
        if before != await self.client.read_wallet_open_orders():
            raise ValueError("Kraken working orders changed during the account observation")
        fills = {order.client_id: order.filled for order in before.values()} | finished
        evidence = WalletEvidence(inventory, margin, working, fills)
        await _require_fills_reflected(store, reservations, evidence)
        for client_id in finished:
            store.record_fact(client_id, "released")
        return evidence

    async def _confirmed_releases(
        self,
        store: LiveWalletStore,
        reservations: dict[str, WalletReservation],
        local: dict[str, Order],
        working: dict[str, Decimal],
    ) -> dict[str, Decimal]:
        """Collect final cumulative fills before verifying their balance effects."""
        confirmed: dict[str, Decimal] = {}
        by_client = {order.client_order_id: exchange_id for exchange_id, order in local.items()}
        for client_id, reservation in reservations.items():
            row = reservation.row
            store.require_credential(row.credential_id, row.credential_at)
            if client_id not in working:
                filled = await self._terminal_fill(store, reservation, by_client.get(client_id))
                if filled is not None:
                    confirmed[client_id] = filled
        return confirmed

    async def _terminal_fill(
        self, store: LiveWalletStore, reservation: WalletReservation, exchange_id: str | None
    ) -> Decimal | None:
        """Use a positive terminal response with cumulative size, even for cancels."""
        row = reservation.row
        if not reservation.started:
            if exchange_id is None and await store.command_failed_before_send(row.client_id):
                return Decimal(0)
            return None
        native = str(row.intent["instrument"])
        if exchange_id is None:
            order = await self.client.find_order_by_client_id(row.client_id, native)
            if order is None:
                return None
        else:
            order = await self.client.get_order(exchange_id, native)
            if order.id != exchange_id:
                raise ValueError("Kraken terminal query returned a different venue order")
        return _require_terminal_fill(order, row)

    async def _record_rejection(self, intent: WalletOrderIntent) -> None:
        """Release a claimed send only when the caller has a definitive refusal."""
        try:
            async with self.repository.live_wallet_writer(intent.wallet_id) as session:
                store = await LiveWalletStore.open(session, intent.wallet_id)
                store.require_credential(self.credential.public_id, self.credential.timestamp)
                reservation = (await store.reservations()).get(intent.client_id)
                if (
                    reservation is not None
                    and reservation.started
                    and reservation.row.intent == intent.document()
                ):
                    store.record_fact(intent.client_id, "released")
                    await session.commit()
        except Exception as exc:
            logger.warning("Cannot record definitive live wallet rejection: {}", exc)


def _working_remainders(
    venue: dict[str, WalletVenueOrder],
    local: dict[str, Order],
    reservations: dict[str, WalletReservation],
) -> dict[str, Decimal]:
    """Bind every venue order to its local identity and exactly one started reservation."""
    working: dict[str, Decimal] = {}
    for exchange_id, order in venue.items():
        local_order = local.get(exchange_id)
        reservation = reservations.get(order.client_id)
        if local_order is None or reservation is None or not reservation.started:
            raise ValueError("Kraken working order is missing local exposure evidence")
        _require_matching_working(order, local_order, reservation.row)
        if order.client_id in working:
            raise ValueError("Kraken client identity matches multiple working orders")
        working[order.client_id] = order.quantity - order.filled
    return working


def _require_matching_working(
    order: WalletVenueOrder, local: Order, reservation: LiveWalletReservation
) -> None:
    """Refuse altered size, side, instrument or local client linkage."""
    if local.client_order_id != order.client_id or order.quantity != wallet_decimal(local.size):
        raise ValueError("Kraken working order differs from its local order")
    intent = reservation.intent
    if (order.instrument, order.side, order.quantity) != (
        intent["instrument"],
        intent["side"],
        wallet_decimal(intent["quantity"]),
    ):
        raise ValueError("Kraken working order differs from its reservation")
    if not 0 <= order.filled < order.quantity:
        raise ValueError("Kraken working remainder is inconsistent")
    _require_matching_venue_terms(order, intent)


def _require_matching_venue_terms(order: WalletVenueOrder, intent: JsonObject) -> None:
    """Detect changes to order material that can increase the authorized notional."""
    if (order.order_type, order.leverage) != (intent["order_type"], intent["leverage"]):
        raise ValueError("Kraken working order type or leverage differs from its reservation")
    if order.order_type == "limit" and (
        order.price is None or not 0 < order.price <= wallet_decimal(intent["price"])
    ):
        raise ValueError("Kraken working limit differs from its reserved price bound")


def _require_terminal_fill(
    order: ExchangeOrderSnapshot, reservation: LiveWalletReservation
) -> Decimal:
    """Recognize an exact cancellation, expiry or complete fill for this intent."""
    intent = reservation.intent
    quantity = wallet_decimal(intent["quantity"])
    amount = wallet_decimal(order.amount_decimal or order.amount)
    filled = wallet_decimal(order.filled_decimal or order.filled)
    if (order.client_order_id, order.symbol, order.side.value, amount) != (
        reservation.client_id,
        intent["instrument"],
        intent["side"],
        quantity,
    ) or filled > quantity:
        raise ValueError("Venue terminal does not match the live wallet reservation")
    if order.status in _VENUE_TERMINALS or (order.status in _FULL_FILL and filled == quantity):
        return filled
    raise ValueError("Missing or inconsistent Kraken terminal confirmation")


async def _require_fills_reflected(
    store: LiveWalletStore, reservations: dict[str, WalletReservation], evidence: WalletEvidence
) -> None:
    """Move fills into position exposure only when the same account read proves their effect."""
    started = [reservation.row for reservation in reservations.values() if reservation.started]
    if not started:
        return
    prior = await store.verified_observation()
    bases = {native: base for _, native, base, _ in await store.instruments()}
    deltas: dict[tuple[str, bool], list[Decimal]] = defaultdict(list)
    for row in started:
        before = prior.fills.get(row.client_id, Decimal(0))
        after = evidence.fills.setdefault(row.client_id, before)
        if after < before:
            raise ValueError("Kraken cumulative fill regressed")
        instrument = str(row.intent["instrument"])
        margin = row.intent["leverage"] is not None
        key = (instrument if margin else bases[instrument], margin)
        size = after - before
        deltas[key].append(size if row.intent["side"] == "buy" else -size)
    for (asset, margin), changes in deltas.items():
        change = sum(changes, Decimal(0))
        if abs(change) != sum(map(abs, changes), Decimal(0)):
            raise ValueError("Opposing Kraken fills cannot be verified from net account balances")
        if (
            _account_quantity(evidence, asset, margin) - _account_quantity(prior, asset, margin)
            != change
        ):
            raise ValueError("Kraken fill is not reflected in the same wallet observation")


def _account_quantity(evidence: WalletEvidence, asset: str, margin: bool) -> Decimal:
    """Compare native spot balances or signed margin size against fill direction."""
    if margin:
        position = evidence.margin.get(asset, WalletMarginSize())
        return position.long - position.short
    return evidence.inventory.get(asset, Decimal(0))
