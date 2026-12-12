"""Bind wallet reservations to executable intent and fresh EUR exposure evidence."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_cap_exemption import exempt_reduction
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import current_live_notional_eur
from snapper.application.trade.live_notional import marked_kraken_notional
from snapper.application.trade.live_notional import marked_usd_cash_eur
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderIntent
from snapper.core.live_wallet_risk import WalletWorkingOrder
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.live_wallet_risk import wallet_exposure_eur
from snapper.core.types import ExchangeEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletReservation
from snapper.data.models import LiveWalletReservation
from snapper.data.repository import Repository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_VALUATION_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)


class LiveWalletSubmitAlreadyStartedError(Exception):
    """The reservation already has an irrevocable send claim."""


async def insert_wallet_admitted_command(
    repository: Repository, row: TradeCommandInsertRow
) -> tuple[int, str]:
    """Use the common command writer and report wallet failures through the caps contract.

    Args:
        repository: Durable trade command writer.
        row: Executable and attributed order command.

    Returns:
        Physical and public command identities for the committed order.
    """
    admission = wallet_command_admission(repository, row)
    if admission is None:
        return await repository.insert_trade_command(row, ownership=None)
    try:
        return await repository.insert_trade_command(
            row, ownership=None, wallet_admission=admission
        )
    except LiveSubmitRefusalError as exc:
        raise CapsViolationError(exc.refusal_reason) from exc


def wallet_command_admission(
    repository: Repository, row: TradeCommandInsertRow
) -> Callable[[AsyncSession], Awaitable[None]] | None:
    """Create the reservation write for a live Kraken command's own transaction.

    Args:
        repository: Current settings, instrument catalog and market evidence.
        row: Executable command that will commit in the same transaction.

    Returns:
        A staged admission write for Kraken submits, otherwise None.
    """
    if row.get("exchange") != ExchangeEnum.KRAKEN or row.get("command_type") == "cancel":
        return None

    async def admit(session: AsyncSession) -> None:
        """Reserve the exact durable terms under the caller's wallet fence."""
        try:
            intent = WalletOrderIntent(
                row["wallet_public_id"],
                row["client_order_id"],
                row["instrument"],
                row["side"],
                row["order_type"],
                float(row["quantity"]),
                row.get("price"),
                row.get("leverage"),
                row.get("reduce_only", False),
            )
            async with asyncio.timeout(5):
                store = await LiveWalletStore.open(session, intent.wallet_id)
                await reserve_wallet_order(repository, store, intent)
        except LiveSubmitRefusalError:
            raise
        except Exception as exc:
            logger.warning("Cannot reserve live wallet command: {}", exc)
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    return admit


async def reserve_wallet_order(
    repository: Repository, store: LiveWalletStore, intent: WalletOrderIntent
) -> None:
    """Check and reserve an order without leaving the caller's wallet transaction.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        intent: Exact material to reserve.
    """
    await store.require_reserved_commands()
    evidence = await store.observation()
    reservations = await store.reservations()
    upper_eur = await _require_exposure(repository, store, intent, evidence, reservations)
    store.session.add(
        LiveWalletReservation(
            wallet_id=store.wallet_id,
            client_id=intent.client_id,
            credential_id=store.credential[0],
            credential_at=store.credential[1],
            intent=intent.document(),
            upper_eur=str(upper_eur),
        )
    )


async def claim_wallet_send(
    repository: Repository,
    store: LiveWalletStore,
    intent: WalletOrderIntent,
    evidence: WalletEvidence,
) -> None:
    """Revalidate the exact reservation and claim its only venue send.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        intent: Actual material the executor intends to submit.
        evidence: Fresh account observation collected under this fence.
    """
    reservations = await store.reservations()
    reservation = reservations.get(intent.client_id)
    if reservation is None or reservation.row.intent != intent.document():
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    if reservation.started:
        raise LiveWalletSubmitAlreadyStartedError(intent.client_id)
    store.require_credential(reservation.row.credential_id, reservation.row.credential_at)
    prior = wallet_decimal(reservation.row.upper_eur)
    bound = await _require_exposure(repository, store, intent, evidence, reservations)
    if bound > prior:
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    store.record_fact(intent.client_id, "started")


async def _require_exposure(
    repository: Repository,
    store: LiveWalletStore,
    intent: WalletOrderIntent,
    evidence: WalletEvidence,
    reservations: dict[str, WalletReservation],
) -> Decimal:
    """Value the total wallet from the same observation plus still-committed intent."""
    catalog = {
        native: (instrument_id, base, quote)
        for instrument_id, native, base, quote in await store.instruments()
    }
    instrument_id = catalog[intent.instrument][0]
    order = LiveHaltOrder(
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=intent.wallet_id,
        side=intent.side,
        quantity=intent.quantity,
        native_instrument=intent.instrument,
        client_order_id=intent.client_id,
        leverage=intent.leverage,
        reduce_only=intent.reduce_only,
    )
    terms = _reserved_terms(intent.document(), instrument_id)
    try:
        upper_eur = await require_live_order_notional(repository, terms)
    except LiveSubmitRefusalError as refusal:
        await exempt_reduction(store.session, order, refusal)
        upper_eur = await current_live_notional_eur(repository, terms)
    if upper_eur is None:
        raise ValueError("Missing live order notional")
    upper_eur = await _margin_opening_bound(
        repository,
        intent.document(),
        instrument_id,
        upper_eur,
        evidence.margin.get(intent.instrument),
    )
    working = await _working_orders(repository, store, evidence, reservations, catalog)
    candidate = _working_order(
        intent.document(), upper_eur, wallet_decimal(intent.quantity), catalog
    )
    working[intent.client_id] = candidate
    gross = await _gross_positions(repository, evidence, catalog)
    cap = parse_live_risk_setting(
        LIVE_WALLET_MAX_EXPOSURE_EUR,
        decrypt_if_encrypted(*await store.setting(LIVE_WALLET_MAX_EXPOSURE_EUR)),
    )
    if wallet_exposure_eur(gross, evidence, working.values()) > cap:
        await exempt_reduction(
            store.session, order, LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)
        )
    return upper_eur


async def _working_orders(
    repository: Repository,
    store: LiveWalletStore,
    evidence: WalletEvidence,
    reservations: dict[str, WalletReservation],
    catalog: dict[str, tuple[str, str, str]],
) -> dict[str, WalletWorkingOrder]:
    """Charge confirmed remainders once and keep unresolved submits fully reserved."""
    if evidence.working.keys() - reservations.keys():
        raise ValueError("Unreserved order in wallet observation")
    orders: dict[str, WalletWorkingOrder] = {}
    for client_id, reservation in reservations.items():
        row = reservation.row
        store.require_credential(row.credential_id, row.credential_at)
        remainder = evidence.working.get(client_id, wallet_decimal(row.intent["quantity"]))
        native = str(row.intent["instrument"])
        instrument_id = catalog[native][0]
        order_terms = _reserved_terms(row.intent, instrument_id)
        current_bound = await current_live_notional_eur(repository, order_terms)
        current_bound = await _margin_opening_bound(
            repository, row.intent, instrument_id, current_bound, evidence.margin.get(native)
        )
        bound = max(current_bound, wallet_decimal(row.upper_eur))
        orders[client_id] = _working_order(row.intent, bound, remainder, catalog)
    return orders


def _reserved_terms(intent: JsonObject, instrument_id: str) -> LiveOrderTerms:
    """Recover the executable limit and native quantity for valuation at current FX."""
    price = intent["price"]
    return LiveOrderTerms(
        ExchangeEnum.KRAKEN,
        instrument_id,
        str(intent["order_type"]),
        wallet_decimal(intent["quantity"]),
        None if price is None else wallet_decimal(price),
        str(intent["side"]),
    )


async def _margin_opening_bound(
    repository: Repository,
    intent: JsonObject,
    instrument_id: str,
    bound: Decimal,
    position: WalletMarginSize | None,
) -> Decimal:
    """Price uncredited closing size at the mark and keep regular buy limits at their limits."""
    if intent["leverage"] is None or position is None:
        return bound
    opposing = position.short if intent["side"] == "buy" else position.long
    if not opposing:
        return bound
    marked = await marked_kraken_notional(
        repository, instrument_id, wallet_decimal(intent["quantity"])
    )
    return max(bound, marked)


def _working_order(
    intent: JsonObject,
    upper_eur: Decimal,
    remainder: Decimal,
    catalog: dict[str, tuple[str, str, str]],
) -> WalletWorkingOrder:
    """Resolve reducing inventory by base asset across EUR and USD pairs."""
    quantity = wallet_decimal(intent["quantity"])
    if not 0 <= remainder <= quantity or quantity == 0 or upper_eur == 0:
        raise ValueError("Wallet order quantity or notional is inconsistent")
    native = str(intent["instrument"])
    reduction = _reduction_key(intent, native, catalog[native][1])
    return WalletWorkingOrder(quantity, remainder, upper_eur, reduction)


def _reduction_key(intent: JsonObject, native: str, base: str) -> tuple[str, str] | None:
    """Bind every reduction to a spot asset or the opposing side of its margin pair."""
    if intent["leverage"] is not None:
        return native, "short" if intent["side"] == "buy" else "long"
    if intent["side"] == "sell":
        return base, "spot"
    return None


async def _gross_positions(
    repository: Repository, evidence: WalletEvidence, catalog: dict[str, tuple[str, str, str]]
) -> Decimal:
    """Mark spot assets and gross margin quantities using current EUR valuation."""
    cash_marks = {(base, quote): instrument_id for instrument_id, base, quote in catalog.values()}
    with localcontext(_VALUATION_CONTEXT):
        gross = Decimal(0)
        for asset, quantity in evidence.inventory.items():
            if not quantity or asset == "EUR":
                continue
            if asset == "USD":
                gross += await marked_usd_cash_eur(repository, quantity)
                continue
            mark_id = cash_marks.get((asset, "EUR")) or cash_marks[(asset, "USD")]
            gross += await marked_kraken_notional(repository, mark_id, quantity)
        for native, position in evidence.margin.items():
            quantity = position.long + position.short
            if quantity:
                gross += await marked_kraken_notional(repository, catalog[native][0], quantity)
        return gross
