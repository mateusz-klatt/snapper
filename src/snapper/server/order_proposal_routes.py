"""The owner decides here what becomes of an order that an assistant proposed.

``POST /api/order-proposals/{id}/confirm`` is the only way from a proposal to an order. It
makes the order through :func:`create_order`, as the owner, so every check and limit of an
order by hand applies again. The ID of the proposal is the idempotency key of the plan, so a
double click or a crash can't make a second order.

Only the web-app session of a person who holds ``create:orders`` and ``manage:ai_integration``
gets in. Every request with an ``Authorization`` header is refused, and so are delegates and
assistants. Whoever has the owner's password or session cookies counts as the owner, as
everywhere in the web app.

``confirmed`` is stored only when the command of the order exists. When a timeout or an error
leaves that open, the proposal stays ``confirming``, and the next access after the lease looks
again.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from typing import Final
from typing import Literal
from typing import cast
from uuid import UUID
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from fastapi import status
from fastapi.responses import Response
from loguru import logger
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.api.schemas.order_proposals import OrderProposalListResponse
from snapper.api.schemas.order_proposals import OrderProposalResponse
from snapper.api.schemas.order_proposals import OrderProposalView
from snapper.api.schemas.orders import CreateOrderBody
from snapper.api.schemas.orders import CreateOrderCommand
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.models import OAuthGrant
from snapper.data.models import OrderProposal
from snapper.data.models import User
from snapper.data.models import where_current_revision
from snapper.data.order_proposal_store import Outcome
from snapper.data.order_proposal_store import claim_proposal
from snapper.data.order_proposal_store import find_outcome
from snapper.data.order_proposal_store import list_proposals
from snapper.data.order_proposal_store import reject_proposal
from snapper.data.order_proposal_store import settle_claim
from snapper.data.repository import Repository
from snapper.mcp.oauth.scopes import SNAPPER_PROPOSE
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.dependencies import get_repository_dependency
from snapper.server.order_routes import create_order

router = APIRouter(prefix="/order-proposals", tags=["orders"])

_REST_STREAM = "rest.order_proposals"
MAX_PRICE_MOVE: Final[float] = 0.01
"""How far the price may have moved since the proposal, as a share of it."""
_PASSING_REFUSALS: Final[frozenset[str]] = frozenset({"no_reference_price", "price_unavailable"})
"""Refusals that only mean that there is no price at the moment."""
_ORDER_TIMEOUT_SECONDS: Final[float] = 60.0
"""Well below the lease of a confirmation, so that a second one can't overlap the first."""


def _person(
    request: Request,
    principal: Annotated[AuthPrincipal, Depends(require_permission(Permission.CREATE_ORDERS))],
    _ai_owner: Annotated[
        AuthPrincipal, Depends(require_permission(Permission.MANAGE_AI_INTEGRATION))
    ],
) -> AuthPrincipal:
    """Admit only a person who is signed in to the web app.

    Args:
        request: Request, whose headers show how the caller signed in.
        principal: Caller with ``CREATE_ORDERS``.
        _ai_owner: Verification that the caller also holds ``MANAGE_AI_INTEGRATION``.

    Returns:
        The caller.

    Raises:
        HTTPException: 403 for a bearer token, a delegate and any caller without
            both ``CREATE_ORDERS`` and ``MANAGE_AI_INTEGRATION``.
    """
    if "authorization" in request.headers or principal.delegate_public_id is not None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Only a signed-in person can decide this"
        )
    return principal


async def _price_now(caps: TradingCapsEnforcer, row: OrderProposal) -> float | None:
    """Value one unit in USD, in the same way as the proposal did."""
    value = await caps.value_now_usd(
        TradeCommandSubmission(
            user_public_id=row.owner_user_public_id,
            operator_public_id=None,
            wallet_public_id=row.wallet_public_id,
            instrument_public_id=row.instrument_public_id,
            command_type="create",
            side=row.side,
            order_type=row.order_type,
            quantity=Decimal(str(row.quantity)),
            price=None,
            source_surface="rest",
            idempotency_key=None,
            execution_exchange=row.exchange,
            round_to_lot=True,
        )
    )
    return None if value is None else value / row.quantity


def _view(row: OrderProposal, price_now: float | None = None) -> OrderProposalView:
    """Show a stored proposal to its owner."""
    return OrderProposalView(
        proposal_public_id=row.public_id,
        reference_price_usd=row.reference_price,
        price_now_usd=price_now,
        **{
            name: getattr(row, name)
            for name in OrderProposalView.model_fields
            if name not in {"proposal_public_id", "reference_price_usd", "price_now_usd"}
        },
    )


def _response(request: Request, row: OrderProposal) -> OrderProposalResponse:
    """Wrap one proposal for the web app."""
    tracker: SequenceTracker = request.app.state.rest_tracker
    return OrderProposalResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=_view(row),
    )


def _not_waiting() -> HTTPException:
    """Give one answer for unknown, foreign and decided proposals."""
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT, detail={"error_code": "proposal_not_waiting"}
    )


async def _is_still_approved(session: AsyncSession, row: OrderProposal) -> bool:
    """Check that the assistant is active and may still propose for this owner."""
    granted = await session.scalars(
        select(OAuthGrant.scopes)
        .join(User, User.public_id == OAuthGrant.delegate_user_public_id)
        .where(
            OAuthGrant.owner_user_public_id == row.owner_user_public_id,
            OAuthGrant.delegate_user_public_id == row.proposed_by_user_public_id,
            OAuthGrant.client_id == row.client_id,
            OAuthGrant.revoked_at.is_(None),
            where_current_revision(User.known_to),
            User.is_active.is_(True),
        )
    )
    return any(SNAPPER_PROPOSE in scopes for scopes in granted)


class _TryAgainError(Exception):
    """No order was made for a passing reason, so the proposal can wait again."""


def _refusal_code(error: HTTPException) -> str:
    """Name the check that refused the order, short enough for the table."""
    detail: object = error.detail
    if not isinstance(detail, dict):
        return "order_refused"
    return str(detail.get("cap_type") or detail.get("error_code") or "order_refused")[:64]


async def _refusal(repo: Repository, caps: TradingCapsEnforcer, row: OrderProposal) -> str | None:
    """Compare the proposal with the world of this moment.

    Args:
        repo: Repository of the call.
        caps: Enforcer, which knows the price that the limits use.
        row: Reserved proposal.

    Returns:
        The code of a refusal, or None when the order can be made.

    Raises:
        _TryAgainError: There is no price now.
    """
    if row.mode != "paper":
        return "proposal_live_not_supported"
    known = await repo.get_instrument_public_id_by_symbol(
        row.instrument, row.exchange, datetime.now(UTC)
    )
    if known != row.instrument_public_id:
        return "instrument_identity_mismatch"
    price_now = await _price_now(caps, row)
    if price_now is None:
        raise _TryAgainError
    has_moved = abs(price_now - row.reference_price) > MAX_PRICE_MOVE * row.reference_price
    return "proposal_price_moved" if has_moved else None


def _command(row: OrderProposal, tracker: SequenceTracker) -> CreateOrderCommand:
    """Turn the stored proposal into the order of the owner, term by term."""
    return CreateOrderCommand(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=CreateOrderBody(
            instrument=row.instrument,
            instrument_public_id=row.instrument_public_id,
            exchange=row.exchange,
            mode="paper",
            side=cast(Literal["buy", "sell"], row.side),
            order_type=cast(Literal["market", "limit", "stop", "stop_limit"], row.order_type),
            quantity=row.quantity,
            price=row.price,
            stop_price=row.stop_price,
            post_only=row.post_only,
            leverage=row.leverage,
            reduce_only=row.reduce_only,
            wallet_public_id=row.wallet_public_id,
            idempotency_key=row.public_id,
        ),
    )


@router.api_route("", methods=["HEAD"], include_in_schema=False)
async def refuse_order_proposals_head() -> Response:
    """Reject HEAD without running the proposal settlement in GET.

    Returns:
        An empty method refusal that allows GET.
    """
    return Response(status_code=status.HTTP_405_METHOD_NOT_ALLOWED, headers={"Allow": "GET"})


@router.get("")
async def get_order_proposals(
    request: Request,
    principal: Annotated[AuthPrincipal, Depends(_person)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    caps: Annotated[TradingCapsEnforcer, Depends(get_caps_enforcer_dependency)],
) -> OrderProposalListResponse:
    """List the newest proposals of the caller's assistants.

    Args:
        request: Incoming request, carrying the REST tracker on app state.
        principal: The signed-in owner.
        repo: Repository dependency.
        caps: Enforcer, which values waiting proposals at the present price.

    Returns:
        At most 50 proposals, the newest first.
    """
    async with repo.session() as session:
        rows = await list_proposals(session, principal.user_public_id)
        await session.commit()
    views = [
        _view(row, await _price_now(caps, row) if row.status == "waiting" else None) for row in rows
    ]
    tracker: SequenceTracker = request.app.state.rest_tracker
    return OrderProposalListResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=views,
        count=len(views),
    )


@router.post("/{proposal_public_id}/reject")
async def reject_order_proposal(
    proposal_public_id: UUID,
    principal: Annotated[AuthPrincipal, Depends(_person)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    request: Request,
) -> OrderProposalResponse:
    """Say no to a waiting proposal.

    Args:
        proposal_public_id: The proposal.
        principal: The signed-in owner.
        _csrf: CSRF token validation.
        repo: Repository dependency.
        request: Incoming request, carrying the REST tracker on app state.

    Returns:
        The rejected proposal.

    Raises:
        HTTPException: 409 when it doesn't wait for this user.
    """
    async with repo.session() as session:
        is_rejected = await reject_proposal(
            session, str(proposal_public_id), principal.user_public_id
        )
        row = await session.scalar(
            select(OrderProposal).where(OrderProposal.public_id == str(proposal_public_id))
        )
        await session.commit()
    if not is_rejected or row is None:
        raise _not_waiting()
    return _response(request, row)


async def _claim(repo: Repository, public_id: str, owner: str) -> OrderProposal:
    """Reserve the proposal in its own transaction, or refuse it if its grant has ended."""
    async with repo.session() as session:
        row = await claim_proposal(session, public_id, owner)
        if row is not None and not await _is_still_approved(session, row):
            row = await settle_claim(session, row, Outcome(refusal_code="proposal_grant_ended"))
        await session.commit()
    if row is None:
        raise _not_waiting()
    return row


async def _make_order(
    request: Request,
    principal: AuthPrincipal,
    repo: Repository,
    caps: TradingCapsEnforcer,
    row: OrderProposal,
) -> str | None:
    """Check the proposal against this moment and make its order.

    Returns:
        Why no order was made, or None when the database has to tell.

    Raises:
        _TryAgainError: No order was made for a passing reason.
        HTTPException: A server error. An order may have been made.
    """
    refusal = await _refusal(repo, caps, row)
    if refusal is not None:
        return refusal
    try:
        command = _command(row, request.app.state.rest_tracker)
    except ValidationError:
        return "order_refused"
    try:
        await create_order(request, principal, None, command, repo, caps)
    except HTTPException as error:
        code = _refusal_code(error)
        if code in _PASSING_REFUSALS:
            raise _TryAgainError from error
        if error.status_code >= status.HTTP_500_INTERNAL_SERVER_ERROR:
            raise
        return None if error.status_code == status.HTTP_409_CONFLICT else code
    return None


async def _settle(repo: Repository, row: OrderProposal, refusal_code: str | None) -> OrderProposal:
    """Store why there is no order, or what the database says about it."""
    async with repo.session() as session:
        outcome = Outcome(refusal_code=refusal_code)
        if refusal_code is None:
            outcome = await find_outcome(session, row)
        settled = await settle_claim(session, row, outcome)
        await session.commit()
    return settled


async def _release(repo: Repository, row: OrderProposal) -> None:
    """Let the proposal wait again."""
    async with repo.session() as session:
        await settle_claim(session, row, Outcome())
        await session.commit()


@router.post("/{proposal_public_id}/confirm")
async def confirm_order_proposal(
    proposal_public_id: UUID,
    request: Request,
    principal: Annotated[AuthPrincipal, Depends(_person)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    caps: Annotated[TradingCapsEnforcer, Depends(get_caps_enforcer_dependency)],
) -> OrderProposalResponse:
    """Make the proposed order in the name of its owner.

    Args:
        proposal_public_id: The proposal.
        request: Incoming request, carrying the REST tracker on app state.
        principal: The signed-in owner.
        _csrf: CSRF token validation.
        repo: Repository dependency.
        caps: Enforcer of the owner's limits.

    Returns:
        The proposal: ``confirmed`` with its plan, ``refused`` with the reason, or still
        ``confirming`` when it isn't known yet whether the order was made.

    Raises:
        HTTPException: 409 when it doesn't wait for this user, 503 when no order was made
            for a passing reason. The proposal waits again then.
    """
    row = await _claim(repo, str(proposal_public_id), principal.user_public_id)
    if row.status != "confirming":
        return _response(request, row)
    try:
        async with asyncio.timeout(_ORDER_TIMEOUT_SECONDS):
            refusal = await _make_order(request, principal, repo, caps, row)
        return _response(request, await _settle(repo, row, refusal))
    except _TryAgainError as error:
        await _release(repo, row)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"error_code": "proposal_try_again"},
        ) from error
    except Exception as error:
        logger.error("Outcome of proposal {} is open: {!r}", row.public_id, error)
    return _response(request, row)
