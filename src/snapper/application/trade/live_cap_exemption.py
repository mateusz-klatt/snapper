"""Allow proven sells and reduce-only short covers to exceed live size caps.

The opt-in is off by default. It covers the EUR cap per order, the strategy's
``max_order_base_qty`` and the wallet exposure cap, with or without a live halt.
The close of a bracket or trailing-stop plan may also exceed the limits of the
user who created the plan.
The entire order must fit the current position after booked fees and other
same-side commitments. A spot buy cannot qualify. Admission and the send
claim each require their own proof when a cap would refuse the order.

The proof is the one the halt latch uses, see
:mod:`snapper.application.trade.live_halt_admission`. It runs only after a cap
has refused the order. An order that is no reduction keeps the refusal. A
possible reduction whose opt-in or proof cannot be read, or is not proven yet,
gets the retryable ``live_cap_reduction_unproven`` instead, because every
caller treats the cap's own code as final. Nothing is sent in either case.
Every granted exemption writes one audit row in the transaction that stores
the order or send claim, naming the acting user, plan, order and every cap
that was exempted.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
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
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_halt_admission import order_verdict
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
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


@dataclass(frozen=True, slots=True)
class PendingCapExemption:
    """Proven cap exemption waiting to commit inside the order's write transaction.

    Attributes:
        order: Exact order terms that passed the reduction proof.
        caps: Deduplicated refusal codes of every cap exempted for this order.
        user_public_id: Acting or plan-creator user id, if known.
        plan_public_id: Owning execution plan id, if known.
    """

    order: LiveHaltOrder
    caps: tuple[str, ...]
    user_public_id: str | None = None
    plan_public_id: str | None = None

    def merged(
        self,
        extra_caps: Sequence[str] = (),
        *,
        client_order_id: str | None = None,
        user_public_id: str | None = None,
        plan_public_id: str | None = None,
    ) -> PendingCapExemption:
        """Merge additional exempted caps and populate missing order, user or plan ids.

        Args:
            extra_caps: Additional exempted cap codes from the same admission.
            client_order_id: Client order id from the durable command row.
            user_public_id: Acting or creator user id from the command row.
            plan_public_id: Owning plan id from the command row.

        Returns:
            A combined :class:`PendingCapExemption` with deduplicated cap order.
        """
        combined = tuple(dict.fromkeys((*self.caps, *extra_caps)))
        order = (
            replace(self.order, client_order_id=client_order_id)
            if client_order_id and not self.order.client_order_id
            else self.order
        )
        return PendingCapExemption(
            order=order,
            caps=combined,
            user_public_id=self.user_public_id or user_public_id,
            plan_public_id=self.plan_public_id or plan_public_id,
        )


def pending_exemption_for(
    order: LiveHaltOrder,
    exempted_cap: object,
    *,
    user_public_id: str | None = None,
    plan_public_id: str | None = None,
) -> PendingCapExemption | None:
    """Wrap an exempted cap code into a deferred audit record when present.

    Args:
        order: Exact order terms that passed the reduction proof.
        exempted_cap: Refusal code returned by a deferred cap check, or None.
        user_public_id: Optional acting or plan-creator user id.
        plan_public_id: Optional owning execution plan id.

    Returns:
        A :class:`PendingCapExemption` when ``exempted_cap`` is a cap code string.
    """
    if not isinstance(exempted_cap, str):
        return None
    return PendingCapExemption(
        order=order,
        caps=(exempted_cap,),
        user_public_id=user_public_id,
        plan_public_id=plan_public_id,
    )


async def _read_opt_in(session: AsyncSession) -> bool:
    """Read the opt-in and let a failed read raise."""
    async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
        result = await session.execute(
            select(Setting.value, Setting.is_encrypted).where(
                *where_open_setting(LIVE_CAP_REDUCTION_EXEMPTION)
            )
        )
        return result.one_or_none() == ("true", False)


def _unreadable(order: LiveHaltOrder, refusal: LiveSubmitRefusalError) -> LiveSubmitRefusalError:
    """Choose the refusal of an order whose opt-in or proof is missing."""
    if may_only_reduce(order):
        return LiveSubmitRefusalError(LIVE_CAP_REDUCTION_UNPROVEN)
    return refusal


async def reduction_cap_exemption_enabled(session: AsyncSession) -> bool:
    """Read the explicit opt-in from the current transaction and fail closed.

    Args:
        session: Transaction that will decide the exemption.

    Returns:
        Whether the current setting is explicitly enabled.
    """
    try:
        return await _read_opt_in(session)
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


async def verify_reduction_exemption(
    session: AsyncSession, order: LiveHaltOrder, refusal: LiveSubmitRefusalError
) -> None:
    """Verify the opt-in and reduction proof in ``session`` without writing an audit row.

    Args:
        session: Transaction that reads the opt-in and reduction proof.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.

    Raises:
        LiveSubmitRefusalError: The given refusal when the opt-in is off or the
            order is no reduction, or ``live_cap_reduction_unproven`` when a
            possible reduction cannot be proven yet.
    """
    try:
        enabled = await _read_opt_in(session)
    except Exception as exc:
        logger.error("Live cap exemption setting unavailable: {}", type(exc).__name__)
        raise _unreadable(order, refusal) from exc
    verdict = await order_verdict(session, order) if enabled else None
    if verdict == "unproven":
        raise _unreadable(order, refusal)
    if verdict != "reduces":
        raise refusal
    logger.warning(
        "Live cap {} not applied to proven reduction {} {} on {}",
        refusal.refusal_reason,
        order.side,
        order.quantity,
        order.exchange,
    )


async def prove_reduction_exemption(
    repository: Repository, order: LiveHaltOrder, refusal: LiveSubmitRefusalError
) -> None:
    """Prove a reduction exemption in a bounded read session without committing an audit row.

    Callers that persist an order command afterwards stage the audit row inside
    the command's own transaction via :func:`audit_cap_exemption`, so refused
    or retried submissions never leave orphan audit rows behind.

    Args:
        repository: Repository for the configured database.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.

    Raises:
        LiveSubmitRefusalError: As :func:`verify_reduction_exemption`. A proof
            that fails or times out counts as not proven yet.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                await verify_reduction_exemption(session, order, refusal)
    except LiveSubmitRefusalError:
        raise
    except Exception as exc:
        logger.error("Live cap exemption failed: {}", type(exc).__name__)
        raise _unreadable(order, refusal) from exc


def audit_cap_exemption(session: AsyncSession, exemption: PendingCapExemption) -> None:
    """Stage one enriched ``live-cap-exemption`` control row in ``session``.

    Args:
        session: Caller-owned write transaction committing the order or send claim.
        exemption: Proven exemption naming the order, user, plan and every exempted cap.
    """
    order = exemption.order
    caps: list[JsonValue] = list(exemption.caps)
    document: JsonObject = {
        "reason_code": LIVE_CAP_EXEMPT_REDUCTION,
        "cap": exemption.caps[0],
        "caps": caps,
        "exchange": str(order.exchange),
        "wallet_public_id": order.wallet_public_id,
        "instrument_public_id": order.instrument_public_id,
        "instrument": order.native_instrument,
        "client_order_id": order.client_order_id,
        "user_public_id": exemption.user_public_id,
        "plan_public_id": exemption.plan_public_id,
        "side": order.side,
        "quantity": str(order.quantity),
    }
    audit_live_halt(
        session,
        "live-cap-exemption",
        document,
        HaltWrite(LiveHaltActor("system", "live-caps", "system"), datetime.now(UTC), _TRACKER),
    )


async def commit_pending_exemption(repository: Repository, exemption: PendingCapExemption) -> None:
    """Commit a deferred exemption audit row in its own bounded transaction.

    Used only when a caller exits a cap guard cleanly without persisting a
    durable command row through an atomic admission callback.

    Args:
        repository: Repository for the configured database.
        exemption: Proven exemption ready to audit.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                audit_cap_exemption(session, exemption)
                await session.commit()
    except Exception as exc:
        logger.error("Live cap exemption audit failed: {}", type(exc).__name__)
        raise _unreadable(exemption.order, LiveSubmitRefusalError(exemption.caps[0])) from exc


async def exempt_reduction(
    session: AsyncSession,
    order: LiveHaltOrder,
    refusal: LiveSubmitRefusalError,
    *,
    user_public_id: str | None = None,
    plan_public_id: str | None = None,
) -> None:
    """Replace a cap refusal with an audited exemption in ``session``, or raise the refusal.

    Args:
        session: Transaction that reads the proof and stores the audit row.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.
        user_public_id: Optional acting or creator user id for audit attribution.
        plan_public_id: Optional owning execution plan id for audit attribution.

    Raises:
        LiveSubmitRefusalError: The given refusal when the opt-in is off or the
            order is no reduction, or ``live_cap_reduction_unproven`` when a
            possible reduction cannot be proven yet.
    """
    await verify_reduction_exemption(session, order, refusal)
    audit_cap_exemption(
        session,
        PendingCapExemption(
            order=order,
            caps=(refusal.refusal_reason,),
            user_public_id=user_public_id,
            plan_public_id=plan_public_id,
        ),
    )


async def commit_exemption(
    repository: Repository,
    order: LiveHaltOrder,
    refusal: LiveSubmitRefusalError,
    *,
    user_public_id: str | None = None,
    plan_public_id: str | None = None,
) -> None:
    """Grant an exemption in its own committed transaction, or raise the refusal.

    Args:
        repository: Repository for the configured database.
        order: Exact order the cap refused.
        refusal: Refusal of the cap.
        user_public_id: Optional acting or creator user id for audit attribution.
        plan_public_id: Optional owning execution plan id for audit attribution.

    Raises:
        LiveSubmitRefusalError: As :func:`exempt_reduction`. A proof or audit row
            that fails or takes too long counts as not proven yet.
    """
    try:
        async with asyncio.timeout(_EXEMPTION_TIMEOUT_SECONDS):
            async with repository.session() as session:
                await exempt_reduction(
                    session,
                    order,
                    refusal,
                    user_public_id=user_public_id,
                    plan_public_id=plan_public_id,
                )
                await session.commit()
    except LiveSubmitRefusalError:
        raise
    except Exception as exc:
        logger.error("Live cap exemption failed: {}", type(exc).__name__)
        raise _unreadable(order, refusal) from exc


async def require_live_notional_or_reduction(
    repository: Repository,
    terms: LiveOrderTerms,
    order: LiveHaltOrder,
    session: AsyncSession | None = None,
    *,
    defer_audit: bool = False,
) -> str | None:
    """Apply the EUR cap per order to everything except a proven reduction.

    Args:
        repository: Settings, instrument catalog and price evidence.
        terms: Executable order terms the cap values.
        order: The same order as the reduction proof needs it.
        session: Open write transaction of the caller. Without one, the
            exemption commits its own unless ``defer_audit`` is True.
        defer_audit: When True and ``session`` is None, verify the reduction
            proof without committing a standalone audit row so the caller can
            write one combined audit row inside the order's transaction.

    Returns:
        The exempted cap refusal reason when an exemption was granted, else None.

    Raises:
        LiveSubmitRefusalError: When the order does not fit the cap and is no
            proven reduction, with the codes of :func:`exempt_reduction`.
    """
    try:
        await require_live_order_notional(repository, terms)
    except LiveSubmitRefusalError as refusal:
        if defer_audit:
            if session is not None:
                await verify_reduction_exemption(session, order, refusal)
            else:
                await prove_reduction_exemption(repository, order, refusal)
        elif session is not None:
            await exempt_reduction(session, order, refusal)
        else:
            await commit_exemption(repository, order, refusal)
        return refusal.refusal_reason
    return None
