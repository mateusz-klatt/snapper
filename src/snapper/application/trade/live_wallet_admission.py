"""Reserve wallet exposure with each live command and recheck it before the send."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from uuid import UUID

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_notional import LiveMarkUnavailableError
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import current_live_notional_eur
from snapper.application.trade.live_notional import marked_kraken_notional
from snapper.application.trade.live_notional import marked_usd_cash_eur
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletPendingOrder
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import pending_quantities
from snapper.core.live_wallet_risk import uncovered_quantity
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.live_wallet_risk import wallet_exposure_eur
from snapper.core.types import ExchangeEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveWalletReservation
from snapper.data.repository import Repository
from snapper.data.repository_types import TradeCommandInsertRow

_VALUATION_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)

_CASH_QUOTE = "USD"
"""The one cash balance besides the settlement currency that counts at FX."""

type _Catalog = dict[str, tuple[str, str, str]]


class LiveWalletSubmitAlreadyStartedError(Exception):
    """The reservation already has an irrevocable send claim."""


@dataclass(frozen=True)
class WalletSendRequest:
    """One order at the send boundary, after precision rounding."""

    client_id: str
    terms: WalletOrderTerms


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
        raise CapsViolationError(exc.refusal_reason, detail=exc.detail) from exc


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
            terms = WalletOrderTerms(
                row["instrument"],
                row["side"],
                row["order_type"],
                wallet_decimal(float(row["quantity"])),
                wallet_limit_price(row["order_type"], row.get("price")),
                row.get("leverage"),
                bool(row.get("reduce_only")),
            )
            async with asyncio.timeout(5):
                store = await LiveWalletStore.open(session, str(UUID(row["wallet_public_id"])))
                snapshot = await store.fresh_snapshot()
                await reserve_wallet_order(
                    repository, store, row["client_order_id"], terms, snapshot.evidence
                )
        except LiveSubmitRefusalError:
            raise
        except Exception as exc:
            logger.warning("Cannot reserve live wallet command: {}", exc)
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    return admit


def wallet_limit_price(order_type: str, price: float | Decimal | None) -> Decimal | None:
    """Keep the price of a limit order only, as the exact value the executor sends.

    Args:
        order_type: Wire order type.
        price: Price of the command or request, when it has one.

    Returns:
        The limit price, or None for every other order type.
    """
    if order_type != "limit":
        return None
    return wallet_decimal(None if price is None else float(price))


async def reserve_wallet_order(
    repository: Repository,
    store: LiveWalletStore,
    client_id: str,
    terms: WalletOrderTerms,
    evidence: WalletEvidence,
) -> None:
    """Check and reserve an order without leaving the caller's wallet transaction.

    An exit larger than the last snapshot shows is counted as new exposure here,
    because that snapshot may predate the fill it wants to close. The send claim
    repeats the check on a fresh snapshot.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        client_id: Client order ID that identifies the reservation.
        terms: Exact material to reserve.
        evidence: Account quantities to check against.
    """
    await _require_no_late_acceptance(store)
    reservations = await store.reservations()
    upper_eur = await _require_exposure(repository, store, terms, evidence, reservations.values())
    store.session.add(
        LiveWalletReservation(
            wallet_id=store.wallet_id,
            client_id=client_id,
            intent=terms.document(),
            upper_eur=str(upper_eur),
        )
    )


async def claim_wallet_send(
    repository: Repository,
    store: LiveWalletStore,
    request: WalletSendRequest,
    snapshot: WalletSnapshot,
) -> datetime:
    """Recheck the cap on a fresh snapshot and claim the only venue send.

    The caller has already refused a client ID that holds a claim, under the
    same fence.

    The claim stores the quantity that goes on the wire, so the reservation
    counts exactly what Kraken receives. A higher mark than at insert is fine
    while the recomputed total fits the cap. A cash sell and a reduce-only order
    can only close something, so they must be covered in full.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        request: Order the executor will send.
        snapshot: Account snapshot read under this fence.

    Returns:
        The deadline Kraken must enforce on this order.
    """
    await _require_no_late_acceptance(store)
    client_id, terms = request.client_id, request.terms
    reservations = await store.reservations()
    reservation = reservations.pop(client_id, None)
    if reservation is None or not reservation.terms.covers(terms):
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    others = reservations.values()
    closing = terms.reduce_only or (terms.leverage is None and terms.reduces is not None)
    counted = [order for order, _ in pending_quantities(snapshot.evidence, others)]
    if closing and uncovered_quantity(snapshot.evidence, terms, counted):
        raise _refusal(
            LIVE_WALLET_EXIT_NOT_COVERED,
            _unresolved(snapshot.evidence, (terms.reduces or ("", ""))[0]),
        )
    await _require_exposure(repository, store, terms, snapshot.evidence, others)
    deadline = (datetime.now(UTC) + ORDER_DEADLINE).replace(microsecond=0)
    store.record_fact(
        client_id,
        "started",
        {
            "account_id": snapshot.account_id,
            "quantity": str(terms.quantity),
            "deadline": deadline.isoformat(),
        },
    )
    return deadline


async def _require_no_late_acceptance(store: LiveWalletStore) -> None:
    """Block new claims until an operator reconciles a premature closure."""
    if await store.has_late_acceptance():
        raise _refusal(
            LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
            "Kraken late acceptance requires operator resolution",
        )


async def _require_exposure(
    repository: Repository,
    store: LiveWalletStore,
    terms: WalletOrderTerms,
    evidence: WalletEvidence,
    reservations: Iterable[WalletReservation],
) -> Decimal:
    """Admit an exit covered by held inventory, or an order whose total fits the cap.

    Every read goes through the caller's fenced session, so admission needs one
    database connection. An order is budgeted at the larger of its own price and
    the mark that will value the position it opens.

    Coverage is decided on quantities alone, before any other order is valued.
    An unsettled reservation, a full wallet or a missing mark on another pair
    therefore cannot trap a position.
    """
    reads = repository.within(store.session)
    catalog = {
        native: (instrument_id, base, quote)
        for instrument_id, native, base, quote in await store.instruments()
    }
    try:
        upper_eur = await require_live_order_notional(reads, _live_terms(terms, catalog))
    except LiveSubmitRefusalError as exc:
        if not exc.detail:
            raise
        raise _refusal(exc.refusal_reason, f"{terms.instrument}: {exc.detail}") from exc
    if upper_eur is None:
        raise ValueError("Missing live order notional")
    counted = pending_quantities(evidence, reservations)
    if not uncovered_quantity(evidence, terms, [order for order, _ in counted]):
        return upper_eur
    upper_eur = await _marked_order_bound(reads, terms, catalog, upper_eur)
    pending = [WalletPendingOrder(terms, upper_eur)]
    for order, reservation in counted:
        bound = await _marked_order_bound(reads, order, catalog)
        if reservation is not None:
            with localcontext(_VALUATION_CONTEXT):
                share = reservation.upper_eur * order.quantity / reservation.terms.quantity
            bound = max(bound, share)
        pending.append(WalletPendingOrder(order, bound))
    gross = await _gross_positions(reads, evidence, catalog)
    cap = parse_live_risk_setting(
        LIVE_WALLET_MAX_EXPOSURE_EUR, await store.setting(LIVE_WALLET_MAX_EXPOSURE_EUR)
    )
    if wallet_exposure_eur(gross, evidence, pending) > cap:
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)
    return upper_eur


def _unresolved(evidence: WalletEvidence, *only: str) -> str:
    """Name the assets without a usable balance, or the given ones among them."""
    names = only or tuple(evidence.unresolved)
    return ", ".join(
        f"{name}: {evidence.unresolved[name]}" for name in names if name in evidence.unresolved
    )


def _refusal(reason: str, detail: str) -> LiveSubmitRefusalError:
    """Build a refusal, and log the asset it names."""
    if detail:
        logger.warning("Live wallet refuses an order with {}: {}", reason, detail)
    return LiveSubmitRefusalError(reason, detail)


def _live_terms(terms: WalletOrderTerms, catalog: _Catalog) -> LiveOrderTerms:
    """Express wallet terms for the shared EUR valuation."""
    return LiveOrderTerms(
        ExchangeEnum.KRAKEN,
        catalog[terms.instrument][0],
        terms.order_type,
        terms.quantity,
        terms.price,
        terms.side,
    )


async def _marked_order_bound(
    repository: Repository,
    terms: WalletOrderTerms,
    catalog: _Catalog,
    notional: Decimal | None = None,
) -> Decimal:
    """Name the affected order when either its price or its position mark is stale."""
    try:
        if notional is None:
            notional = await current_live_notional_eur(repository, _live_terms(terms, catalog))
        return max(notional, await _position_mark(repository, terms, catalog))
    except LiveMarkUnavailableError as exc:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, f"{terms.instrument}: {exc}") from exc


async def _position_mark(
    repository: Repository, terms: WalletOrderTerms, catalog: _Catalog
) -> Decimal:
    """Value the full order the way the position it opens will be valued.

    A cash order on BTC-USD, for example, becomes a BTC balance that counts at
    the BTC-EUR mark. A trade in the settlement currency becomes a USD balance,
    which counts at the same FX as the order itself, so it needs no other mark.
    """
    if terms.leverage is not None:
        mark_id = catalog[terms.instrument][0]
    elif terms.asset == _CASH_QUOTE:
        return Decimal(0)
    else:
        mark_id = _cash_mark_id(terms.asset, catalog)
    return await marked_kraken_notional(repository, mark_id, terms.quantity)


def _cash_mark_id(asset: str, catalog: _Catalog) -> str:
    """Select the instrument that values a spot balance, in EUR when it trades there."""
    marks = {(base, quote): instrument_id for instrument_id, base, quote in catalog.values()}
    mark_id = marks.get((asset, SETTLEMENT_CURRENCY)) or marks.get((asset, _CASH_QUOTE))
    if mark_id is None:
        raise LiveMarkUnavailableError(f"{asset} has no EUR or USD pair on Kraken")
    return mark_id


async def _cash_value(
    repository: Repository, asset: str, quantity: Decimal, catalog: _Catalog
) -> Decimal:
    """Value one spot balance, and refuse by name what has no current value."""
    try:
        if asset == _CASH_QUOTE:
            return await marked_usd_cash_eur(repository, quantity)
        return await marked_kraken_notional(repository, _cash_mark_id(asset, catalog), quantity)
    except LiveMarkUnavailableError as exc:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, f"{asset}: {exc}") from exc


async def _margin_value(
    repository: Repository, native: str, quantity: Decimal, catalog: _Catalog
) -> Decimal:
    """Value one gross margin position, and refuse by pair when its mark is unavailable."""
    try:
        instrument = catalog.get(native)
        if instrument is None:
            raise LiveMarkUnavailableError(f"{native} has no EUR or USD pair on Kraken")
        return await marked_kraken_notional(repository, instrument[0], quantity)
    except LiveMarkUnavailableError as exc:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, f"{native}: {exc}") from exc


async def _gross_positions(
    repository: Repository, evidence: WalletEvidence, catalog: _Catalog
) -> Decimal:
    """Mark spot assets and gross margin quantities using current EUR valuation."""
    if evidence.unresolved:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, _unresolved(evidence))
    with localcontext(_VALUATION_CONTEXT):
        gross = Decimal(0)
        for asset, quantity in evidence.inventory.items():
            if quantity:
                gross += await _cash_value(repository, asset, quantity, catalog)
        for native, position in evidence.margin.items():
            quantity = position.long + position.short
            if quantity:
                gross += await _margin_value(repository, native, quantity, catalog)
        return gross
