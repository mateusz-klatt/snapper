"""Allow proven sells and reduce-only short covers to exceed live size caps.

The opt-in is off by default. It covers the EUR cap per order, the strategy's
``max_order_base_qty`` and the wallet exposure cap, with or without a live halt.
The entire order must fit the current position after booked fees and other
same-side commitments. A spot buy cannot qualify. Admission and the send
claim each require their own proof when a cap would refuse the order.

The proof is the one the halt latch uses, see
:mod:`snapper.application.trade.live_halt_admission`. It runs only after a cap
has refused the order. An order without the proof keeps the refusal. Every
exemption writes one audit row in the transaction that grants it.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from typing import Final

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import proves_reduction
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.repository import where_open_setting
from snapper.messaging.infrastructure.publisher import SequenceTracker

LIVE_CAP_EXEMPT_REDUCTION: Final = "live_cap_exempt_reduction"
"""Audit reason code of an order that passed a cap because it only reduces."""

_EXEMPTION_TIMEOUT_SECONDS: Final[float] = 2.0
"""Bound on one proof and its audit write."""

_TRACKER: Final = SequenceTracker()


async def reduction_cap_exemption_enabled(session: AsyncSession) -> bool:
    """Read the explicit opt-in from the current transaction and fail closed.

    Args:
        session: Transaction that will decide the exemption.

    Returns:
        Whether the current setting is explicitly enabled.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            result = await session.execute(
                select(Setting.value, Setting.is_encrypted).where(
                    *where_open_setting(LIVE_CAP_REDUCTION_EXEMPTION)
                )
            )
            return result.one_or_none() == ("true", False)
    except Exception as exc:
        logger.error("Live cap exemption setting unavailable: {}", type(exc).__name__)
        return False


async def read_reduction_cap_exemption(repository: Repository) -> bool:
    """Read the current opt-in for strategy sizing without a write transaction.

    Args:
        repository: Configured settings database.

    Returns:
        Whether the current setting is explicitly enabled.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                return await reduction_cap_exemption_enabled(session)
    except Exception as exc:
        logger.error("Live cap exemption setting unavailable: {}", type(exc).__name__)
        return False


async def exempt_reduction(
    session: AsyncSession, order: LiveHaltOrder, refusal: LiveSubmitRefusalError
) -> None:
    """Replace a cap refusal with an audited exemption, or raise the refusal.

    Args:
        session: Transaction that reads the proof and stores the audit row.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.

    Raises:
        LiveSubmitRefusalError: The given refusal, unless the order is proven
            to only reduce the position.
    """
    if not await reduction_cap_exemption_enabled(session) or not await proves_reduction(
        session, order
    ):
        raise refusal
    logger.warning(
        "Live cap {} not applied to proven reduction {} {} on {}",
        refusal.refusal_reason,
        order.side,
        order.quantity,
        order.exchange,
    )
    audit_live_halt(
        session,
        "live-cap-exemption",
        {
            "reason_code": LIVE_CAP_EXEMPT_REDUCTION,
            "cap": refusal.refusal_reason,
            "exchange": str(order.exchange),
            "wallet_public_id": order.wallet_public_id,
            "instrument_public_id": order.instrument_public_id,
            "instrument": order.native_instrument,
            "client_order_id": order.client_order_id,
            "side": order.side,
            "quantity": str(order.quantity),
        },
        HaltWrite(LiveHaltActor("system", "live-caps", "system"), datetime.now(UTC), _TRACKER),
    )


async def commit_exemption(
    repository: Repository, order: LiveHaltOrder, refusal: LiveSubmitRefusalError
) -> None:
    """Grant an exemption in its own committed transaction, or raise the refusal.

    Args:
        repository: Repository for the configured database.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.

    Raises:
        LiveSubmitRefusalError: The given refusal, also when the proof or its
            audit row cannot be stored.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                await exempt_reduction(session, order, refusal)
                await session.commit()
    except LiveSubmitRefusalError:
        raise
    except Exception as exc:
        logger.error("Live cap exemption failed: {}", type(exc).__name__)
        raise refusal from exc


async def require_live_notional_or_reduction(
    repository: Repository,
    terms: LiveOrderTerms,
    order: LiveHaltOrder,
    session: AsyncSession | None = None,
) -> None:
    """Apply the EUR cap per order to everything except a proven reduction.

    Args:
        repository: Settings, instrument catalog and price evidence.
        terms: Executable order terms the cap values.
        order: The same order as the reduction proof needs it.
        session: Open write transaction of the caller. Without one, the
            exemption commits its own.

    Raises:
        LiveSubmitRefusalError: When the order does not fit the cap and is no
            proven reduction.
    """
    try:
        await require_live_order_notional(repository, terms)
    except LiveSubmitRefusalError as refusal:
        if session is None:
            await commit_exemption(repository, order, refusal)
        else:
            await exempt_reduction(session, order, refusal)
