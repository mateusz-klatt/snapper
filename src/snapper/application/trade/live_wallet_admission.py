"""Reserve wallet exposure with each live command and recheck it before the send."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from typing import Final
from uuid import UUID

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_cap_exemption import audit_cap_exemption
from snapper.application.trade.live_cap_exemption import verify_reduction_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_loss_gate import live_loss_refusal
from snapper.application.trade.live_loss_gate import require_live_loss_admission
from snapper.application.trade.live_notional import LiveMarkUnavailableError
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import current_live_notional_eur
from snapper.application.trade.live_notional import marked_kraken_notional
from snapper.application.trade.live_notional import marked_usd_cash_eur
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.application.trade.margin_residual_close import MarginResidualCheckInput
from snapper.application.trade.margin_residual_close import (
    persist_margin_residual_refusal_if_applicable,
)
from snapper.application.trade.margin_residual_close import verify_below_min_margin_close
from snapper.application.trade.spot_financing_admission import SpotFinancingContext
from snapper.application.trade.spot_financing_admission import require_spot_financing_admission
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
from snapper.core.live_margin_residual import BelowMinMarginClosePin
from snapper.core.live_order_risk import LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletExitClaim
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletPendingOrder
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import exit_claims
from snapper.core.live_wallet_risk import pending_quantities
from snapper.core.live_wallet_risk import spot_valuation_asset
from snapper.core.live_wallet_risk import uncovered_quantity
from snapper.core.live_wallet_risk import wallet_exposure_eur
from snapper.core.strategy_order_cap import CloseInventoryOwner
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.live_halt_store import ORDER_COMMAND_TYPES
from snapper.data.live_halt_store import wallet_reservation_claims
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveWalletReservation
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_dispatch import require_wallet_dispatch_guard
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import current_creates
from snapper.data.plan_settlement_reads import lock_active_execution_plans
from snapper.data.protective_plan_recovery import PROTECTIVE_PLAN_TYPES
from snapper.data.protective_plan_recovery import _is_current_child
from snapper.data.protective_plan_recovery import _is_live_protective_plan
from snapper.data.protective_plan_recovery import _matches_unacknowledged_child
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_open_version
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity

_ADMISSION_TIMEOUT_SECONDS: Final[float] = 5.0
"""Bound on one wallet reservation, so a stuck database can't hold the command."""

_VALUATION_CONTEXT = Context(prec=50, rounding=ROUND_CEILING)

_CASH_QUOTE = "USD"
"""The one cash balance besides the settlement currency that counts at FX."""

type _Catalog = dict[str, tuple[str, str, str]]


class LiveWalletSubmitAlreadyStartedError(Exception):
    """The reservation already has an irrevocable send claim."""


@dataclass(frozen=True)
class WalletSendRequest:
    """One order at reservation or after wire precision rounding at the send boundary."""

    client_id: str
    terms: WalletOrderTerms
    user_public_id: str | None = None
    plan_public_id: str | None = None
    cap_exemption: PendingCapExemption | None = None
    strategy_id: str | None = None


@dataclass(frozen=True, slots=True)
class WalletSendClaim:
    """Committed once-only send claim and optional verified below-minimum close mode."""

    deadline: datetime
    close_remaining_margin: bool = False


@dataclass(frozen=True)
class _ReservationClaims:
    """Reservations counted towards exposure and additional exit claims awaiting confirmation."""

    counted: list[WalletReservation]
    unconfirmed: list[WalletReservation]
    contradicted_ids: frozenset[str] = frozenset()

    def exits(self, evidence: WalletEvidence) -> list[WalletExitClaim]:
        """Return full exit claims from held reservations and unreserved open orders."""
        return exit_claims(evidence, [*self.counted, *self.unconfirmed])

    def financing_context(self, evidence: WalletEvidence) -> SpotFinancingContext:
        """Build the shard financing-admission context from sibling reservations and venue state."""
        return SpotFinancingContext(
            [*self.counted, *self.unconfirmed],
            evidence,
            self.contradicted_ids,
        )


async def _reservation_claims(
    store: LiveWalletStore, reservations: dict[str, WalletReservation], candidate: str
) -> _ReservationClaims:
    """Apply late contradictions to the counted reservations, excluding the current order."""
    contradicted, unconfirmed = await wallet_reservation_claims(store.session, store.wallet_id)
    counted = reservations | contradicted
    counted.pop(candidate, None)
    return _ReservationClaims(
        list(counted.values()),
        [item for item in unconfirmed if item.client_id != candidate],
        frozenset(contradicted),
    )


async def insert_wallet_admitted_command(
    repository: Repository,
    row: TradeCommandInsertRow,
    *,
    cap_exemption: PendingCapExemption | None = None,
) -> tuple[int, str]:
    """Use the common command writer and report wallet failures through the caps contract.

    Args:
        repository: Durable trade command writer.
        row: Executable and attributed order command.
        cap_exemption: Proven cap exemption to audit atomically in the command's transaction.

    Returns:
        Physical and public command identities for the committed order.
    """
    admission = wallet_command_admission(repository, row, cap_exemption=cap_exemption)
    try:
        if admission is None:
            return await repository.insert_trade_command(row, ownership=None)
        return await repository.insert_trade_command(
            row, ownership=None, wallet_admission=admission
        )
    except LiveSubmitRefusalError as exc:
        await persist_margin_residual_refusal_if_applicable(repository, row, exc)
        raise CapsViolationError(exc.refusal_reason, detail=exc.detail) from exc
    except OrderResolutionRefusalError as exc:
        raise CapsViolationError(exc.refusal_reason, detail=exc.detail) from exc


def wallet_command_admission(
    repository: Repository,
    row: TradeCommandInsertRow,
    *,
    close_inventory_owner: CloseInventoryOwner | None = None,
    cap_exemption: PendingCapExemption | None = None,
) -> Callable[[AsyncSession], Awaitable[None]] | None:
    """Create the reservation write for a live Kraken command's own transaction.

    Args:
        repository: Current settings, instrument catalog and market evidence.
        row: Executable command that will commit in the same transaction.
        close_inventory_owner: Verified inventory owner for a capped strategy sale.
        cap_exemption: Proven cap exemption to audit inside the command's transaction.

    Returns:
        A staged admission write for Kraken submits or exempted live submits, otherwise None.
    """
    if row.get("command_type") == "cancel":
        return None
    if row.get("exchange") != ExchangeEnum.KRAKEN:
        if cap_exemption is None:
            return None
        enriched = cap_exemption.merged(
            client_order_id=row["client_order_id"],
            user_public_id=row.get("user_public_id"),
            plan_public_id=row.get("plan_public_id"),
        )

        async def audit_only(session: AsyncSession) -> None:
            """Re-verify the exemption and stage its audit row in the command's transaction."""
            await _verify_deferred_exemption(session, enriched.order, enriched)
            audit_cap_exemption(session, enriched)

        return audit_only

    async def admit(session: AsyncSession) -> None:
        """Reserve the exact durable terms under the caller's wallet fence."""
        try:
            terms = command_wallet_terms(row)
            async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
                store = await LiveWalletStore.open(session, str(UUID(row["wallet_public_id"])))
                snapshot = await store.fresh_snapshot()
                request = WalletSendRequest(
                    row["client_order_id"],
                    terms,
                    user_public_id=row.get("user_public_id"),
                    plan_public_id=row.get("plan_public_id"),
                    cap_exemption=cap_exemption,
                    strategy_id=row.get("strategy_id"),
                )
                await reserve_wallet_order(
                    repository, store, request, snapshot, close_inventory_owner
                )
        except LiveSubmitRefusalError:
            raise
        except Exception as exc:
            logger.warning("Cannot reserve live wallet command: {} {}", type(exc).__name__, exc)
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    return admit


async def _require_owned_close(
    store: LiveWalletStore,
    terms: WalletOrderTerms,
    owner: CloseInventoryOwner,
    claims: list[WalletExitClaim],
) -> None:
    """Check a capped cash sale against unclaimed ownership at reservation and send.

    Outflows and pending exits can consume the strategy's lot while the wallet
    still covers the sale. Apply the same asset claims to its booked share.
    Ownership follows the entry reviews or stored entry signals. A rule-based
    close needs neither a new review nor an already persisted exit signal.

    An unreadable order proves nothing about the strategy's lot, and this refusal
    is final. It is left to the checks of the whole wallet, which let the exit
    wait until that order is gone.
    """
    scope = StrategyInventoryScope(
        strategy_public_id=owner.strategy_public_id,
        wallet_public_id=store.wallet_id,
        exchange=ExchangeEnum.KRAKEN,
        instrument=terms.instrument,
        strategy_name=owner.strategy_name,
        require_reviewed_entry=owner.strategy_public_id is not None,
    )
    owned = await load_open_owned_quantity(store.session, scope, datetime.now(UTC))
    stated = [claim for claim in claims if isinstance(claim, WalletOrderTerms)]
    if uncovered_quantity(WalletEvidence({terms.asset: owned}, {}), terms, stated):
        raise LiveSubmitRefusalError(LIVE_WALLET_EXIT_NOT_COVERED)


async def _counted_reservations(store: LiveWalletStore) -> dict[str, WalletReservation]:
    """Read the orders that claim a share, and close those that ended before they were sent.

    An order can expire on its way to the executor. The next account reading closes
    its reservation too, but it comes only once a minute. Until then the dead order
    would keep its room, and it would hold back the exit that replaces it.
    """
    return {
        client_id: item
        for client_id, item in (await store.reservations()).items()
        if not await store.retire_failed_command(item)
    }


async def reserve_wallet_order(
    repository: Repository,
    store: LiveWalletStore,
    request: WalletSendRequest,
    snapshot: WalletSnapshot,
    close_inventory_owner: CloseInventoryOwner | None = None,
) -> None:
    """Check and reserve an order without leaving the caller's wallet transaction.

    An exit larger than the last snapshot shows is counted as new exposure here,
    because that snapshot may predate the fill it wants to close. The send claim
    repeats the check on a fresh snapshot. While latched, the reservation
    and the command commit with the episode that admitted this reduction.
    Its sweep can then distinguish the order from earlier in-flight sends.

    The loss rules are read only after the shared halt fence is held. A loss
    sample takes the writer side of that fence, so a first blocking sample
    either commits before this read and refuses the reservation, or waits
    until the reservation has committed and the send claim checks it again.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        request: Client order ID and exact material to reserve.
        snapshot: Account quantities to check against, with their account.
        close_inventory_owner: Inventory owner resolved from the enabled strategy policy.
    """
    reservations = await _counted_reservations(store)
    client_id, terms = request.client_id, request.terms
    halt_order = _halt_order(store, request)
    episode = await require_fenced_live_halt_admission(store.session, halt_order)
    await require_live_loss_admission(store.session, halt_order, snapshot.account_id)
    evidence = snapshot.evidence
    intent = terms.document()
    if episode is not None:
        intent["halt_episode_id"] = episode
    claims = await _reservation_claims(store, reservations, client_id)
    await require_spot_financing_admission(
        store, client_id, terms, claims.financing_context(evidence)
    )
    if episode is not None or await _loss_stops_contested_exit(
        store, halt_order, snapshot, terms, claims
    ):
        _require_covered_exit(terms, evidence, claims, latched=True, contested_only=True)
    if (
        close_inventory_owner is not None
        and terms.side == TradeSideEnum.SELL
        and terms.leverage is None
        and terms.reduces is not None
    ):
        await _require_owned_close(store, terms, close_inventory_owner, claims.exits(evidence))
        if close_inventory_owner.strategy_public_id is not None:
            intent["close_inventory_strategy_public_id"] = close_inventory_owner.strategy_public_id
        else:
            intent["close_inventory_name"] = close_inventory_owner.strategy_name
    expected_strategy_id = request.strategy_id or (
        None if close_inventory_owner is None else close_inventory_owner.strategy_name
    )
    residual = await verify_below_min_margin_close(
        store.session,
        MarginResidualCheckInput(
            wallet_id=store.wallet_id,
            client_id=client_id,
            terms=terms,
            snapshot=snapshot,
            sibling_reservations=[*claims.counted, *claims.unconfirmed],
            contradicted_ids=claims.contradicted_ids,
            expected_strategy_id=expected_strategy_id,
        ),
    )
    if residual.outcome == "refused":
        raise LiveSubmitRefusalError(
            residual.reason or LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
            residual.detail,
        )
    if residual.use_venue_volume_zero:
        assert residual.verified_opening_ordertxid is not None
        pin = BelowMinMarginClosePin(
            opening_ordertxid=residual.verified_opening_ordertxid,
            account_id=snapshot.account_id,
            owner_strategy_id=residual.verified_owner_strategy_id,
        )
        intent["below_min_margin_close"] = True
        intent["verified_opening_ordertxid"] = pin.opening_ordertxid
        intent["below_min_margin_pin"] = pin.document()
    upper_eur = await _require_exposure(repository, store, request, evidence, claims)
    store.session.add(
        LiveWalletReservation(
            wallet_id=store.wallet_id,
            client_id=client_id,
            intent=intent,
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

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        request: Order the executor will send.
        snapshot: Account snapshot read under this fence.

    Returns:
        The deadline Kraken must enforce on this order.
    """
    return (await claim_wallet_send_with_plan(repository, store, request, snapshot)).deadline


async def claim_wallet_send_with_plan(
    repository: Repository,
    store: LiveWalletStore,
    request: WalletSendRequest,
    snapshot: WalletSnapshot,
    *,
    venue_volume_zero_supported: bool = False,
) -> WalletSendClaim:
    """Recheck all wallet, halt, financing, and residual invariants and claim the send.

    The caller has checked the reservation before observing the venue under
    the same fence. The observation can record new evidence for that client ID.

    The claim stores the quantity that goes on the wire, so the reservation
    counts exactly what Kraken receives. A higher mark than at insert is fine
    while the recomputed total fits the cap. A cash sell and a reduce-only order
    can only close something, so they must be covered in full, beside the full
    quantity every other reservation claims until it closes, see
    :func:`snapper.core.live_wallet_risk.exit_claims`. Under the latch, an exit
    that the held quantity covers but another reservation still claims is
    deferred as an unproven reduction, which a protective caller retries once
    that reservation closes.

    Args:
        repository: Market and instrument evidence for EUR valuation.
        store: Fenced wallet transaction.
        request: Order the executor will send.
        snapshot: Account snapshot read under this fence.
        venue_volume_zero_supported: True only when the venue adapter supports
            both per-position ``OpenPositions`` capture and sending ``volume="0"``.

    Returns:
        The committed deadline and whether a verified below-minimum margin close
        should send Kraken's ``volume="0"``.
    """
    client_id, terms = request.client_id, request.terms
    if terms.reduce_only:
        await _require_current_protective_replacement(store, client_id)
    reservations = await store.reservations()
    reservation = reservations.pop(client_id, None)
    if reservation is None or not reservation.terms.covers(terms):
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    halt_order = _halt_order(store, request)
    episode = await require_fenced_live_halt_admission(store.session, halt_order)
    await require_live_loss_admission(store.session, halt_order, snapshot.account_id)
    claims = await _reservation_claims(store, reservations, client_id)
    await require_spot_financing_admission(
        store, client_id, terms, claims.financing_context(snapshot.evidence)
    )
    pin = reservation.below_min_margin_pin
    if reservation.below_min_margin_close != (pin is not None):
        raise LiveSubmitRefusalError(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            "below-minimum margin close reservation disagrees with its verified opening pin",
        )
    residual = await verify_below_min_margin_close(
        store.session,
        MarginResidualCheckInput(
            wallet_id=store.wallet_id,
            client_id=client_id,
            terms=terms,
            snapshot=snapshot,
            sibling_reservations=[*claims.counted, *claims.unconfirmed],
            contradicted_ids=claims.contradicted_ids,
            expected_account_id=None if pin is None else pin.account_id,
            expected_strategy_id=(
                None
                if pin is not None or reservation.close_inventory_owner is None
                else reservation.close_inventory_owner.strategy_name
            ),
            expected_opening_ordertxid=None if pin is None else pin.opening_ordertxid,
            expected_owner_strategy=None if pin is None else (pin.owner_strategy_id,),
            explicit_below_min=pin is not None,
            venue_volume_zero_supported=venue_volume_zero_supported,
        ),
    )
    if residual.outcome == "refused":
        raise LiveSubmitRefusalError(
            residual.reason or LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
            residual.detail,
        )
    if residual.use_venue_volume_zero != (pin is not None):
        raise LiveSubmitRefusalError(
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            "current margin close mode differs from the verified reservation",
        )
    if not await store.has_claimable_reservation(client_id):
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    stopped = episode is not None or await _loss_stops_contested_exit(
        store, halt_order, snapshot, terms, claims
    )
    _require_covered_exit(terms, snapshot.evidence, claims, latched=stopped)
    if reservation.close_inventory_owner is not None:
        await _require_owned_close(
            store, terms, reservation.close_inventory_owner, claims.exits(snapshot.evidence)
        )
    await _require_exposure(repository, store, request, snapshot.evidence, claims)
    key = GuardKey(store.wallet_id, ExchangeEnum.KRAKEN, client_id)
    await require_wallet_dispatch_guard(
        store.session, repository.dialect_name, key, terms, covered_exit=_closes_only(terms)
    )
    deadline = (datetime.now(UTC) + ORDER_DEADLINE).replace(microsecond=0)
    started_detail: dict[str, str | bool] = {
        "account_id": snapshot.account_id,
        "quantity": str(terms.quantity),
        "deadline": deadline.isoformat(),
    }
    if residual.use_venue_volume_zero:
        started_detail["close_remaining_margin"] = True
    store.record_fact(client_id, "started", dict(started_detail))
    return WalletSendClaim(deadline=deadline, close_remaining_margin=residual.use_venue_volume_zero)


async def _require_current_protective_replacement(store: LiveWalletStore, client_id: str) -> None:
    """Keep a cancelled or superseded replacement from taking its first send claim.

    The wallet fence serializes a cancellation transition with this check.
    Take the command and plan row locks in the same order as recovery, so
    other durable revisions are excluded until the claim commits as well.
    Initial protective dispatch can still precede its parent's activation.
    """
    command = (
        await store.session.execute(
            select(TradeCommand)
            .where(
                TradeCommand.wallet_public_id == store.wallet_id,
                TradeCommand.client_order_id == client_id,
                TradeCommand.exchange == ExchangeEnum.KRAKEN,
                TradeCommand.mode == ExecutionModeEnum.LIVE,
                TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
                TradeCommand.strategy_id.in_(PROTECTIVE_PLAN_TYPES),
                TradeCommand.reduce_only.is_(True),
                TradeCommand.supersedes_command_id.is_not(None),
                where_open_version(TradeCommand),
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if command is None:
        return
    plan_id = command.plan_public_id
    if plan_id is None:
        raise LiveSubmitRefusalError(LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT)
    parent = (await lock_active_execution_plans(store.session, plan_public_ids=[plan_id])).get(
        plan_id
    )
    if parent is None:
        raise LiveSubmitRefusalError(LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT)
    plan = SQLAlchemyRepository._plan_row_to_dict(parent)
    if not (
        _is_live_protective_plan(plan)
        and _is_current_child(plan, client_id)
        and _matches_unacknowledged_child(plan, SQLAlchemyRepository._trade_command_to_row(command))
    ):
        raise LiveSubmitRefusalError(LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT)


def _closes_only(terms: WalletOrderTerms) -> bool:
    """Return whether the order can only close: a reduce-only order or a cash sell."""
    return terms.reduce_only or (terms.leverage is None and terms.reduces is not None)


async def _loss_stops_contested_exit(
    store: LiveWalletStore,
    order: LiveHaltOrder,
    snapshot: WalletSnapshot,
    terms: WalletOrderTerms,
    claims: _ReservationClaims,
) -> bool:
    """Treat a contested exit as stopped while the loss rules forbid new exposure.

    The loss gate lets a proven reduction through without reading loss state.
    When that exit is fully held but another reservation still claims part of
    it, the loss stop must defer it like the latch does, as a retryable
    unproven reduction, instead of failing the only way out for good. Only a
    contested exit reads loss state here.

    Args:
        store: Fenced wallet transaction.
        order: Order about to be reserved or claimed, with its wallet.
        snapshot: Account snapshot read under the caller's fence.
        terms: Exact order terms.
        claims: What every other reservation of the wallet claims.

    Returns:
        Whether the exit is contested while the loss rules refuse new exposure.
    """
    evidence = snapshot.evidence
    contested = (
        _closes_only(terms)
        and bool(uncovered_quantity(evidence, terms, claims.exits(evidence)))
        and not uncovered_quantity(evidence, terms, [])
    )
    if not contested:
        return False
    return await live_loss_refusal(store.session, order, snapshot.account_id) is not None


def _require_covered_exit(
    terms: WalletOrderTerms,
    evidence: WalletEvidence,
    claims: _ReservationClaims,
    *,
    latched: bool,
    contested_only: bool = False,
) -> None:
    """Refuse an exit the wallet can't cover, and tell a passing cause from a lasting one.

    An exit that the wallet holds in full, while other orders claim part of it,
    is refused with a retryable code, because those claims end. An exit larger
    than the holding is refused for good.

    Args:
        terms: Exact terms of the order.
        evidence: Holdings the exit is checked against.
        claims: What every other reservation of the wallet claims.
        latched: Whether a stop holds the order. Its refusal then counts as
            evidence of the stop.
        contested_only: Leave an exit larger than the holding to a later check.
    """
    if not _closes_only(terms) or not uncovered_quantity(evidence, terms, claims.exits(evidence)):
        return
    if not uncovered_quantity(evidence, terms, []):
        raise LiveSubmitRefusalError(
            LIVE_HALT_REDUCTION_UNPROVEN if latched else LIVE_WALLET_EXIT_CONTESTED
        )
    if not contested_only:
        raise LiveSubmitRefusalError(LIVE_WALLET_EXIT_NOT_COVERED)


async def _require_exposure(
    repository: Repository,
    store: LiveWalletStore,
    request: WalletSendRequest,
    evidence: WalletEvidence,
    claims: _ReservationClaims,
) -> Decimal:
    """Admit an exit covered by held inventory, or an order whose total fits the cap.

    Every read goes through the caller's fenced session, so admission needs one
    database connection. An order is budgeted at the larger of its own price and
    the mark that will value the position it opens.

    Coverage is decided from the holding and sibling claims before any other
    order is valued. A covered exit skips valuation of unrelated exposure.
    """
    reads = repository.within(store.session)
    terms = request.terms
    catalog = {
        native: (instrument_id, base, quote)
        for instrument_id, native, base, quote in await store.instruments()
    }
    counted = pending_quantities(evidence, claims.counted)
    covered = not uncovered_quantity(evidence, terms, claims.exits(evidence))
    upper_eur, bound_exempt = await _order_bound(reads, store, request, catalog, covered=covered)
    exempted_caps = [bound_exempt] if bound_exempt is not None else []
    if covered:
        await _audit_request_exemptions(store, request, exempted_caps)
        return upper_eur
    upper_eur = max(upper_eur, await _position_mark(reads, terms, catalog))
    pending = [WalletPendingOrder(terms, upper_eur)]
    for order, reservation in counted:
        bound = await current_live_notional_eur(reads, _live_terms(order, catalog))
        bound = max(bound, await _position_mark(reads, order, catalog))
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
        await verify_reduction_exemption(
            store.session,
            _halt_order(store, request),
            LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED),
        )
        exempted_caps.append(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)
    await _audit_request_exemptions(store, request, exempted_caps)
    return upper_eur


async def _verify_deferred_exemption(
    session: AsyncSession,
    order: LiveHaltOrder,
    exemption: PendingCapExemption | None,
    already_verified: Sequence[str] = (),
) -> None:
    """Re-verify a pre-transaction cap exemption inside the fenced write transaction."""
    if exemption is None or already_verified:
        return
    await verify_reduction_exemption(
        session,
        order,
        LiveSubmitRefusalError(exemption.caps[0]),
    )


async def _audit_request_exemptions(
    store: LiveWalletStore, request: WalletSendRequest, exempted_caps: list[str]
) -> None:
    """Re-verify any deferred exemption under the wallet fence, then stage one audit row."""
    await _verify_deferred_exemption(
        store.session, _halt_order(store, request), request.cap_exemption, exempted_caps
    )
    await _stage_request_exemption_audit(store, request, exempted_caps)


async def _lookup_command_attribution(
    session: AsyncSession, wallet_id: str, client_order_id: str
) -> tuple[str | None, str | None]:
    """Read user and plan ids from the wallet's unique live Kraken create command."""
    matches = await current_creates(
        session, GuardKey(wallet_id, ExchangeEnum.KRAKEN.value, client_order_id)
    )
    if len(matches) != 1:
        return None, None
    command = matches[0]
    return command.user_public_id, command.plan_public_id


async def _stage_request_exemption_audit(
    store: LiveWalletStore, request: WalletSendRequest, exempted_caps: list[str]
) -> None:
    """Write one combined exemption audit row in ``store.session`` when any cap was exempted."""
    if request.cap_exemption is None and not exempted_caps:
        return
    user_id = request.user_public_id or (
        request.cap_exemption.user_public_id if request.cap_exemption is not None else None
    )
    plan_id = request.plan_public_id or (
        request.cap_exemption.plan_public_id if request.cap_exemption is not None else None
    )
    if user_id is None or plan_id is None:
        stored_user, stored_plan = await _lookup_command_attribution(
            store.session, store.wallet_id, request.client_id
        )
        user_id = user_id or stored_user
        plan_id = plan_id or stored_plan
    if request.cap_exemption is not None:
        combined = request.cap_exemption.merged(
            exempted_caps,
            client_order_id=request.client_id,
            user_public_id=user_id,
            plan_public_id=plan_id,
        )
        audit_cap_exemption(store.session, combined)
        return
    audit_cap_exemption(
        store.session,
        PendingCapExemption(
            order=_halt_order(store, request),
            caps=tuple(dict.fromkeys(exempted_caps)),
            user_public_id=user_id,
            plan_public_id=plan_id,
        ),
    )


async def _order_bound(
    reads: Repository,
    store: LiveWalletStore,
    request: WalletSendRequest,
    catalog: _Catalog,
    *,
    covered: bool,
) -> tuple[Decimal, str | None]:
    """Keep a reservation value even for an exempt, fully covered limit sale.

    Only that sale may retain an aged mark. Any later order that could add
    exposure must reprice all pending quantities with fresh marks.
    """
    terms = _live_terms(request.terms, catalog)
    try:
        upper = await require_live_order_notional(reads, terms)
    except LiveSubmitRefusalError as refusal:
        await verify_reduction_exemption(store.session, _halt_order(store, request), refusal)
        bound = await current_live_notional_eur(reads, terms, covered_limit_exit=covered)
        return bound, refusal.refusal_reason
    if upper is None:
        raise ValueError("Missing live order notional")
    return upper, None


def _halt_order(store: LiveWalletStore, request: WalletSendRequest) -> LiveHaltOrder:
    """Use the exact reserved or wire terms for the latch and reduction proof."""
    terms = request.terms
    return LiveHaltOrder(
        exchange=ExchangeEnum.KRAKEN.value,
        wallet_public_id=store.wallet_id,
        side=terms.side,
        quantity=terms.quantity,
        native_instrument=terms.instrument,
        client_order_id=request.client_id,
        leverage=terms.leverage,
        reduce_only=terms.reduce_only,
    )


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


def _refusal(reason: str, detail: str) -> LiveSubmitRefusalError:
    """Build a named wallet refusal and log the affected asset."""
    logger.warning("Live wallet refuses an order with {}: {}", reason, detail)
    return LiveSubmitRefusalError(reason, detail)


def _unknown_detail(evidence: WalletEvidence) -> str:
    """Name every balance row and open order of unknown size for the operator."""
    orders = {f"order {item.exchange_id}": item.reason for item in evidence.unreadable_orders}
    return ", ".join(f"{name}: {reason}" for name, reason in (evidence.unresolved | orders).items())


async def _cash_value(
    repository: Repository, asset: str, quantity: Decimal, catalog: _Catalog
) -> Decimal:
    """Value one spot or Earn balance, refusing by name what has no current value."""
    underlying = spot_valuation_asset(asset)
    if underlying == SETTLEMENT_CURRENCY:
        return Decimal(0)
    try:
        if underlying == _CASH_QUOTE:
            return await marked_usd_cash_eur(repository, quantity)
        return await marked_kraken_notional(
            repository, _cash_mark_id(underlying, catalog), quantity
        )
    except LiveMarkUnavailableError as exc:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, f"{asset}: {exc}") from exc


async def _gross_positions(
    repository: Repository, evidence: WalletEvidence, catalog: _Catalog
) -> Decimal:
    """Mark spot assets, Earn balances and gross margin quantities using current EUR valuation.

    The sum means nothing beside a balance or an open order of unknown size.
    """
    if evidence.unresolved or evidence.unreadable_orders:
        raise _refusal(LIVE_WALLET_EXPOSURE_UNVERIFIABLE, _unknown_detail(evidence))
    with localcontext(_VALUATION_CONTEXT):
        gross = Decimal(0)
        for asset, quantity in evidence.inventory.items():
            if quantity:
                gross += await _cash_value(repository, asset, quantity, catalog)
        for native, position in evidence.margin.items():
            quantity = position.long + position.short
            if quantity:
                gross += await marked_kraken_notional(repository, catalog[native][0], quantity)
        return gross
