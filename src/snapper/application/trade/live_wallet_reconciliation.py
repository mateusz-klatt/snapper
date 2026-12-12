"""Reconcile wallet reservations against authenticated Kraken account evidence."""

import asyncio
from collections import defaultdict
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import UUID

import ccxt
from loguru import logger

from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.live_wallet_admission import reserve_wallet_order
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginPosition
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderIntent
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.live_wallet_risk import wallet_margin_sizes
from snapper.core.types import ExchangeEnum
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
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletFillQuery
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletMarginClose
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletPosting
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletTrade
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_OBSERVATION_TIMEOUT_S = 15
_VENUE_TERMINALS = frozenset({ExchangeOrderStatusEnum.CANCELED, ExchangeOrderStatusEnum.EXPIRED})
_FULL_FILL = frozenset({ExchangeOrderStatusEnum.CLOSED, ExchangeOrderStatusEnum.FILLED})


@dataclass(frozen=True)
class _ObservedFill:
    """The venue order identity and cumulative executed quantity in this observation."""

    exchange_id: str
    quantity: Decimal


@dataclass(frozen=True)
class _MarginFill:
    """A proved margin trade and the order terms attributed to it."""

    query: KrakenWalletFillQuery
    trade: KrakenWalletTrade


@dataclass
class _FillProof:
    """New trade-linked account changes and the durable watermarks they advance."""

    prior: WalletEvidence
    fills: dict[str, Decimal]
    trade_ids: dict[str, tuple[str, ...]] = field(default_factory=dict)
    cash: dict[str, list[KrakenWalletPosting]] = field(default_factory=lambda: defaultdict(list))
    margin: dict[str, list[Decimal]] = field(default_factory=lambda: defaultdict(list))
    margin_fills: dict[str, _MarginFill] = field(default_factory=dict)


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
                await require_fenced_live_halt_admission(
                    store.session,
                    LiveHaltOrder(
                        exchange=ExchangeEnum.KRAKEN.value,
                        wallet_public_id=intent.wallet_id,
                        side=intent.side,
                        quantity=intent.quantity,
                        native_instrument=intent.instrument,
                        client_order_id=intent.client_id,
                        leverage=intent.leverage,
                        reduce_only=intent.reduce_only,
                    ),
                )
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
        fills = {
            order.client_id: _ObservedFill(order.exchange_id, order.filled)
            for order in before.values()
        } | finished
        proof = await self._read_fill_proof(store, reservations, fills)
        closing_ids = tuple(sorted(_closing_fills(proof)))
        closures = await self.client.read_wallet_margin_closures(closing_ids) if closing_ids else {}
        inventory = await self.client.read_wallet_spot_totals()
        positions = await self.client.read_wallet_margin_positions()
        if before != await self.client.read_wallet_open_orders():
            raise ValueError("Kraken working orders changed during the account observation")
        evidence = WalletEvidence(
            inventory,
            wallet_margin_sizes(positions.values()),
            working,
            proof.fills,
            proof.trade_ids,
            positions,
        )
        _require_fills_reflected(proof, evidence, closures)
        for client_id in finished:
            store.record_fact(client_id, "released")
        return evidence

    async def _read_fill_proof(
        self,
        store: LiveWalletStore,
        reservations: dict[str, WalletReservation],
        observed: dict[str, _ObservedFill],
    ) -> _FillProof:
        """Locate new order postings before reading the balances they must explain."""
        started = [reservation.row for reservation in reservations.values() if reservation.started]
        fills = {client_id: fill.quantity for client_id, fill in observed.items()}
        prior, floors = await store.reconciliation_baseline(required=bool(started))
        proof = _FillProof(prior, fills)
        pairs = {native: (base, quote) for _, native, base, quote in await store.instruments()}
        for row in started:
            await self._attribute_order_fills(proof, row, observed, pairs)
        if any(
            client_id not in proof.trade_ids or proof.fills[client_id] < floor
            for client_id, floor in floors.items()
        ):
            raise ValueError("Kraken fill does not reach the unproved wallet watermark")
        return proof

    async def _attribute_order_fills(
        self,
        proof: _FillProof,
        row: LiveWalletReservation,
        observed: dict[str, _ObservedFill],
        pairs: dict[str, tuple[str, str]],
    ) -> None:
        """Keep old credits and attribute only the new cumulative quantity to this order."""
        client_id = row.client_id
        before = proof.prior.fills.get(client_id, Decimal(0))
        after = proof.fills.setdefault(client_id, before)
        old_ids = proof.prior.fill_trade_ids.get(client_id, ())
        if after < before:
            raise ValueError("Kraken cumulative fill regressed")
        instrument = str(row.intent["instrument"])
        leveraged = row.intent["leverage"] is not None
        base, quote = pairs[instrument]
        proof.cash.setdefault(quote, [])
        if leveraged:
            proof.margin.setdefault(instrument, [])
        else:
            proof.cash.setdefault(base, [])
        proof.trade_ids[client_id] = old_ids
        if after > before:
            side = str(row.intent["side"])
            query = KrakenWalletFillQuery(
                observed[client_id].exchange_id, instrument, side, after, leveraged
            )
            trades = await self.client.read_wallet_fill_postings(query)
            new = _new_trade_postings(trades, old_ids, before, after)
            proof.trade_ids[client_id] = tuple(sorted(trades))
            if leveraged:
                _attribute_margin_fills(proof, query, new)
                proof.margin[instrument].append(
                    (after - before) if side == "buy" else (before - after)
                )
            for trade in new.values():
                for posting in trade.postings:
                    proof.cash[posting.asset].append(posting)

    async def _confirmed_releases(
        self,
        store: LiveWalletStore,
        reservations: dict[str, WalletReservation],
        local: dict[str, Order],
        working: dict[str, Decimal],
    ) -> dict[str, _ObservedFill]:
        """Collect final cumulative fills before verifying their balance effects."""
        confirmed: dict[str, _ObservedFill] = {}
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
    ) -> _ObservedFill | None:
        """Use a positive terminal response with cumulative size, even for cancels."""
        row = reservation.row
        if not reservation.started:
            if exchange_id is None and await store.command_failed_before_send(row.client_id):
                return _ObservedFill("", Decimal(0))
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
        return _ObservedFill(order.id, _require_terminal_fill(order, row))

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


def _new_trade_postings(
    trades: dict[str, KrakenWalletTrade], old_ids: tuple[str, ...], before: Decimal, after: Decimal
) -> dict[str, KrakenWalletTrade]:
    """Ensure successive cumulative lookups include the exact previously credited trades."""
    old = set(old_ids)
    if old - trades.keys() or sum((trades[key].quantity for key in old), Decimal(0)) != before:
        raise ValueError("Previously credited Kraken trades are missing or changed")
    new = {key: trade for key, trade in trades.items() if key not in old}
    if sum((trade.quantity for trade in new.values()), Decimal(0)) != after - before:
        raise ValueError("Attributed Kraken trades do not match the new fill quantity")
    return new


def _attribute_margin_fills(
    proof: _FillProof, query: KrakenWalletFillQuery, trades: dict[str, KrakenWalletTrade]
) -> None:
    """Retain the order and trade identities of every new leveraged fill."""
    if proof.margin_fills.keys() & trades.keys():
        raise ValueError("Kraken margin trade was attributed to multiple orders")
    proof.margin_fills.update(
        {trade_id: _MarginFill(query, trade) for trade_id, trade in trades.items()}
    )


def _closing_fills(proof: _FillProof) -> dict[str, dict[str, _MarginFill]]:
    """Group closing trades by the exact opening trade they closed."""
    closing: dict[str, dict[str, _MarginFill]] = defaultdict(dict)
    for trade_id, fill in proof.margin_fills.items():
        if fill.trade.closes_position is not None:
            closing[fill.trade.closes_position][trade_id] = fill
    return closing


def _require_fills_reflected(
    proof: _FillProof, evidence: WalletEvidence, closures: dict[str, KrakenWalletMarginClose]
) -> None:
    """Require both posted account changes and a matching observation before crediting fills."""
    for asset, postings in proof.cash.items():
        before = proof.prior.inventory.get(asset, Decimal(0))
        after = evidence.inventory.get(asset, Decimal(0))
        change = _require_matching_change(after - before, [posting.change for posting in postings])
        direction = -1 if change < 0 else 1
        for posting in sorted(postings, key=lambda row: (direction * row.balance, not row.change)):
            before += posting.change
            if before != posting.balance:
                raise ValueError(
                    "Attributed Kraken ledger postings do not span the observed balance"
                )
    _require_margin_fills_reflected(proof, evidence, closures)
    for native, deltas in proof.margin.items():
        after = _signed_margin(evidence, native)
        before = _signed_margin(proof.prior, native)
        _require_matching_change(after - before, deltas)


def _require_margin_fills_reflected(
    proof: _FillProof, evidence: WalletEvidence, closures: dict[str, KrakenWalletMarginClose]
) -> None:
    """Verify the exact open or closed volume for every attributed margin fill."""
    for trade_id, fill in proof.margin_fills.items():
        if fill.trade.closes_position is None:
            _require_margin_open(proof.prior, evidence, trade_id, fill)
    for position_id, fills in _closing_fills(proof).items():
        before = proof.prior.margin_positions.get(position_id)
        after = evidence.margin_positions.get(position_id)
        if before is None:
            raise ValueError("Kraken closing fill lacks a previously observed opening trade")
        _require_margin_close(before, after, fills, closures[position_id])


def _require_margin_open(
    prior: WalletEvidence, evidence: WalletEvidence, trade_id: str, fill: _MarginFill
) -> None:
    """Require the opening trade to appear at the exact order, side and size."""
    query = fill.query
    expected = WalletMarginPosition(
        query.order_id, query.instrument, query.side, fill.trade.quantity, Decimal(0)
    )
    if trade_id in prior.margin_positions or evidence.margin_positions.get(trade_id) != expected:
        raise ValueError("Kraken opening fill does not match its observed margin position")


def _require_margin_close(
    before: WalletMarginPosition,
    after: WalletMarginPosition | None,
    fills: dict[str, _MarginFill],
    closure: KrakenWalletMarginClose,
) -> None:
    """Require opening trade evidence and the same exact closed-volume change in positions."""
    if any(
        (fill.query.instrument != before.instrument or fill.query.side == before.side)
        for fill in fills.values()
    ):
        raise ValueError("Kraken closing fill does not match its opening pair or side")
    quantity = before.closed + sum((fill.trade.quantity for fill in fills.values()), Decimal(0))
    if quantity != closure.quantity or fills.keys() - set(closure.trade_ids):
        raise ValueError("Kraken opening trade does not attribute its closed volume to these fills")
    expected = replace(before, closed=quantity)
    if after != expected and (after is not None or expected.remaining):
        raise ValueError("Kraken closed volume does not match its observed margin position")


def _require_matching_change(observed: Decimal, changes: list[Decimal]) -> Decimal:
    """Require exact agreement without treating offsetting movements as proof."""
    change = sum(changes, Decimal(0))
    if abs(change) != sum(map(abs, changes), Decimal(0)):
        raise ValueError("Opposing Kraken fills cannot be verified from net account balances")
    if observed != change:
        raise ValueError("Attributed Kraken postings differ from the observed account change")
    return change


def _signed_margin(evidence: WalletEvidence, native: str) -> Decimal:
    """Read signed base units for one margin pair."""
    position = evidence.margin.get(native, WalletMarginSize())
    return position.long - position.short
