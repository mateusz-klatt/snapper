"""Fail-closed admission of live orders against the durable halt latch.

While the latch is set, an order passes only when durable evidence proves that
it strictly reduces the live position, see
:func:`snapper.core.live_halt_risk.reduction_verdict`. Admission runs when a
command is written and again in the executor right before the venue call. A
venue that commits a durable send claim checks a third time inside that claim,
see :func:`require_fenced_live_halt_admission`.

The proof reads the latch, positions, venue events and order commands. A
sibling order keeps its full claim until its wallet reservation closes, so the
proof also reads which reservations closed.
"""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from typing import Final

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LIVE_HALT_UNFENCED_VENUE
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import ReductionEvidence
from snapper.core.live_halt_risk import ReductionVerdict
from snapper.core.live_halt_risk import reduction_verdict
from snapper.core.live_wallet_risk import is_settlement_currency_base
from snapper.core.types import ExchangeEnum
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_halt_store import instrument_identity
from snapper.data.live_halt_store import live_position_quantity
from snapper.data.live_halt_store import position_product
from snapper.data.repository import Repository

_ADMISSION_TIMEOUT_SECONDS: Final[float] = 2.0
"""Bound on one admission read, matching the executor's live mode read."""


@dataclass(frozen=True, slots=True)
class LiveHaltOrder:
    """Order terms the latch needs to decide whether an order only reduces.

    Attributes:
        exchange: Execution venue.
        wallet_public_id: Wallet that would place the order.
        side: ``buy`` or ``sell``.
        quantity: Executable quantity in base units.
        instrument_public_id: Instrument public id, when known.
        native_instrument: Native venue symbol, when known.
        client_order_id: The order's own client id, when already stored.
        leverage: Margin leverage, or None for a cash or futures order.
        reduce_only: Whether the order carries the venue's reduce-only flag.
    """

    exchange: str
    wallet_public_id: str | None
    side: str | None
    quantity: float | Decimal | None
    instrument_public_id: str | None = None
    native_instrument: str | None = None
    client_order_id: str | None = None
    leverage: int | None = None
    reduce_only: bool = False


def may_only_reduce(order: LiveHaltOrder) -> bool:
    """Return whether the order's terms alone allow it to be a pure reduction.

    Where the venue enforces reduce-only, the order must ask for it. Cash has
    no such flag, and only an unlevered sell can shrink cash inventory. A sell
    of the settlement currency buys the other one, so it adds exposure.

    Args:
        order: Executable order terms.

    Returns:
        True when the order can be a reduction. The position still decides.
    """
    if venue_supports_reduce_only(order.exchange, leverage=order.leverage):
        return order.reduce_only
    if order.side != "sell" or order.leverage is not None:
        return False
    return not _sells_settlement_currency(order.exchange, order.native_instrument)


def _sells_settlement_currency(exchange: str, instrument: str | None) -> bool:
    """Return whether a cash sell of this pair pays with the wallet's settlement currency."""
    return (
        exchange == ExchangeEnum.KRAKEN
        and instrument is not None
        and is_settlement_currency_base(instrument)
    )


def require_fenced_venue(exchange: str) -> None:
    """Restrict live submissions to venues with a transactional latch check.

    Args:
        exchange: Live exchange selected for execution.

    Raises:
        LiveSubmitRefusalError: The venue has no fenced send claim.
    """
    if exchange != ExchangeEnum.KRAKEN:
        raise LiveSubmitRefusalError(LIVE_HALT_UNFENCED_VENUE)


async def require_live_halt_admission(repository: Repository, order: LiveHaltOrder) -> bool:
    """Admit a live order unless the latch is set and the order is no proven reduction.

    Paper orders always pass. Any failure to read the latch refuses the order.

    Args:
        repository: Repository for the configured database.
        order: Executable order terms.

    Returns:
        True when a latched halt admits a proven reduction.

    Raises:
        LiveSubmitRefusalError: ``live_halt_latched`` for an order that does
            not only reduce, ``live_halt_reduction_unproven`` when a possible
            reduction cannot be proven yet, or ``live_halt_state_unavailable``.
    """
    if order.exchange == ExchangeEnum.PAPER:
        return False
    require_fenced_venue(order.exchange)
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                state = await read_live_halt(session)
                verdict = await order_verdict(session, order) if state.latched else None
    except Exception as exc:
        logger.error("Live halt latch unreadable, refusing live order: {}", type(exc).__name__)
        raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE) from exc
    _require_reduction(order, verdict)
    return state.latched


async def require_fenced_live_halt_admission(
    session: AsyncSession, order: LiveHaltOrder
) -> str | None:
    """Order a durable reservation or send claim against every stop.

    The shared latch lock serializes both stages with a stop. A reservation
    proven under a stop records its episode. The send claim must still
    prove the reduction independently.

    Args:
        session: Transaction that holds the reservation or claim. It must commit before
            the order is sent.
        order: Exact order about to be sent.

    Returns:
        The episode that proved the reduction, or None when no halt applies.

    Raises:
        LiveSubmitRefusalError: With the codes of :func:`require_live_halt_admission`.
    """
    if order.exchange == ExchangeEnum.PAPER:
        return None
    require_fenced_venue(order.exchange)
    try:
        state = await read_fenced_live_halt(session)
        verdict = await order_verdict(session, order) if state.latched else None
    except Exception as exc:
        raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE) from exc
    _require_reduction(order, verdict)
    return state.episode_id if state.latched else None


def _require_reduction(order: LiveHaltOrder, verdict: ReductionVerdict | None) -> None:
    """Refuse every verdict of a set latch except a proven reduction."""
    if verdict in (None, "reduces"):
        return
    logger.warning(
        "Live halt latch refused {} {} on {}: {}",
        order.side,
        order.quantity,
        order.exchange,
        verdict,
    )
    raise LiveSubmitRefusalError(
        LIVE_HALT_REDUCTION_UNPROVEN if verdict == "unproven" else LIVE_HALT_LATCHED
    )


async def require_live_halt_released(repository: Repository) -> None:
    """Refuse every live order while the latch is set or unreadable.

    Used by direct operator probes that cannot prove a reduction.

    Args:
        repository: Repository for the configured database.

    Raises:
        LiveSubmitRefusalError: ``live_halt_latched`` or ``live_halt_state_unavailable``.
    """
    try:
        async with asyncio.timeout(_ADMISSION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                state = await read_live_halt(session)
    except Exception as exc:
        raise LiveSubmitRefusalError(LIVE_HALT_STATE_UNAVAILABLE) from exc
    if state.latched:
        raise LiveSubmitRefusalError(LIVE_HALT_LATCHED)


async def proves_reduction(session: AsyncSession, order: LiveHaltOrder) -> bool:
    """Return whether durable evidence proves that an order only reduces, whatever the latch.

    Args:
        session: Session that reads the evidence.
        order: Executable order terms.

    Returns:
        True only for a proven reduction. Missing evidence is False.
    """
    return await order_verdict(session, order) == "reduces"


async def order_verdict(session: AsyncSession, order: LiveHaltOrder) -> ReductionVerdict:
    """Judge an order from durable positions, fills and sibling orders.

    Missing, ambiguous or unreadable evidence is ``unproven``, never a pass. The
    reads run in a savepoint. PostgreSQL refuses every further statement of a
    transaction after an error, so without it the caller could not store the
    refusal.

    Args:
        session: Session that reads the evidence.
        order: Executable order terms.

    Returns:
        The verdict of :func:`snapper.core.live_halt_risk.reduction_verdict`.
    """
    quantity = _positive_decimal(order.quantity)
    wallet, side = order.wallet_public_id, order.side
    if quantity is None or not wallet or side is None or not may_only_reduce(order):
        return "increases"
    derivative = venue_supports_reduce_only(order.exchange)
    product: PositionProduct = "margin" if derivative or order.leverage is not None else "cash"
    try:
        async with session.begin_nested():
            instrument_id, native = await instrument_identity(
                session, order.exchange, order.instrument_public_id, order.native_instrument
            )
            if product == "cash" and _sells_settlement_currency(order.exchange, native):
                return "increases"
            market = (order.exchange, native)
            position = await live_position_quantity(session, wallet, instrument_id, market)
            evidence = ReductionEvidence(
                position=position.quantity,
                product=(
                    "margin"
                    if derivative
                    else await position_product(session, wallet, market, position.quantity)
                ),
                committed_same_side=await committed_same_side_quantity(
                    session,
                    SiblingScope(wallet, market, side, order.client_order_id, product=product),
                ),
            )
    except Exception as exc:
        logger.warning("Live halt reduction unproven: {}", type(exc).__name__)
        return "unproven"
    return reduction_verdict(side, quantity, product, evidence)


def _positive_decimal(value: float | Decimal | None) -> Decimal | None:
    """Return a finite positive decimal, or None."""
    if value is None:
        return None
    parsed = Decimal(str(value))
    return parsed if parsed.is_finite() and parsed > 0 else None
