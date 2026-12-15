"""Status and admin actions of the automatic live loss halt.

Status requires ``stop:live_trading``. Every action requires
``reset:live_halt``, which only a human owner role holds, and a CSRF token.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from decimal import Decimal
from functools import partial
from typing import Annotated
from typing import Literal
from uuid import UUID

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from pydantic import Field
from pydantic import field_validator
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.api.schemas.base import StrictBody
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_loss_admin import LiveLossStatus
from snapper.application.trade.live_loss_admin import LossAdminRequest
from snapper.application.trade.live_loss_admin import confirm_funding
from snapper.application.trade.live_loss_admin import live_loss_status
from snapper.application.trade.live_loss_admin import re_anchor
from snapper.application.trade.live_loss_admin import seal_anchor
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.live_loss_risk import LIVE_LOSS_STATE_UNAVAILABLE
from snapper.data.live_loss_store import LiveLossClockError
from snapper.data.repository import Repository
from snapper.data.repository import TemporalVersionConflictError
from snapper.server.dependencies import get_repository_dependency

router = APIRouter(prefix="/live-loss", tags=["live-loss"])

_ReadPrincipal = Annotated[AuthPrincipal, Depends(require_permission(Permission.STOP_LIVE_TRADING))]
_AdminPrincipal = Annotated[AuthPrincipal, Depends(require_permission(Permission.RESET_LIVE_HALT))]
_Repository = Annotated[Repository, Depends(get_repository_dependency)]
_Amount = Annotated[str, Field(max_length=40, pattern=r"^-?\d+(\.\d+)?$")]


class _LossRequest(StrictBody):
    """Common identity and audit fields for an administrator."""

    wallet_public_id: UUID = Field(strict=False)
    reason: str = Field(min_length=1, max_length=256)


class LiveLossSealRequest(_LossRequest):
    """Anchor the current equity after independent withdrawal review."""

    confirm_no_pending_withdrawals: Literal[True] = Field(
        description="Confirm in Kraken that no withdrawals are pending"
    )

    @field_validator("confirm_no_pending_withdrawals", mode="before")
    @classmethod
    def _settled(cls, value: object) -> Literal[True]:
        """Require the JSON boolean after an independent settlement check."""
        if value is not True:
            raise ValueError("Confirm that there are no pending withdrawals with true")
        return True


class LiveLossReanchorRequest(LiveLossSealRequest):
    """Replace the reviewed anchor and grant a new loss budget."""

    anchor_id: UUID = Field(strict=False, description="Anchor returned by the live loss status")
    confirm_new_budget: Literal[True] = Field(
        description="Must be true. The accumulated loss is forgotten"
    )

    @field_validator("confirm_new_budget", mode="before")
    @classmethod
    def _explicit_confirmation(cls, value: object) -> Literal[True]:
        """Accept only the JSON boolean. Literal equality also accepts the number one."""
        if value is not True:
            raise ValueError("Confirm the new budget with true")
        return True


class LiveLossFundingRequest(_LossRequest):
    """Confirm the signed EUR value of pending ledger entries."""

    anchor_id: UUID = Field(strict=False, description="Anchor returned by the live loss status")
    amounts_eur: dict[str, _Amount] = Field(
        min_length=1, description="Signed EUR amount by ledger ID. Outgoing funds are negative"
    )


async def _run(
    repository: Repository,
    action: Callable[[AsyncSession, LossAdminRequest], Awaitable[LiveLossStatus]],
    body: _LossRequest,
    principal: AuthPrincipal,
) -> LiveLossStatus:
    """Commit one admin action and translate its refusals."""
    if not principal.is_active or principal.delegate_public_id is not None:
        raise HTTPException(
            403, detail="Only an active human administrator can change the loss budget"
        )
    actor = LiveHaltActor("owner", principal.user_public_id or principal.username, "rest")
    request = LossAdminRequest(
        str(body.wallet_public_id),
        body.reason,
        actor,
        isinstance(body, LiveLossSealRequest) and body.confirm_no_pending_withdrawals,
    )
    try:
        return await commit_live_halt_write(repository, lambda session: action(session, request))
    except LiveHaltRequestError as exc:
        raise HTTPException(409, detail={"error_code": exc.code, "message": str(exc)}) from exc
    except (
        SQLAlchemyError,
        LiveHaltStateError,
        LiveLossClockError,
        TemporalVersionConflictError,
    ) as exc:
        raise _unavailable(exc) from exc


def _unavailable(exc: Exception) -> HTTPException:
    """Report unreadable or unwritable loss evidence without its internals."""
    return HTTPException(
        503, detail={"error_code": LIVE_LOSS_STATE_UNAVAILABLE, "message": type(exc).__name__}
    )


@router.get("/status")
async def get_live_loss_status(
    repository: _Repository, _principal: _ReadPrincipal
) -> list[LiveLossStatus]:
    """Return anchor, equity, loss, limit, outage and pending funding of every live wallet.

    Args:
        repository: Configured repository for the loss evidence.

    Returns:
        One status per live Kraken wallet.
    """
    try:
        async with repository.session() as session:
            return await live_loss_status(session)
    except SQLAlchemyError as exc:
        raise _unavailable(exc) from exc


@router.post("/seal", dependencies=[Depends(validate_csrf_token)])
async def seal_live_loss_anchor(
    body: LiveLossSealRequest, repository: _Repository, principal: _AdminPrincipal
) -> LiveLossStatus:
    """Seal the first anchor while ``live_trading_mode`` is ``halted``.

    Args:
        body: Wallet and reason.
        repository: Configured repository for the transaction.
        principal: Authenticated holder of the owner-only permission.

    Returns:
        The wallet's status with its new anchor.
    """
    return await _run(repository, seal_anchor, body, principal)


@router.post("/confirm-funding", dependencies=[Depends(validate_csrf_token)])
async def confirm_live_loss_funding(
    body: LiveLossFundingRequest,
    repository: _Repository,
    principal: _AdminPrincipal,
    request: Request,
) -> LiveLossStatus:
    """Move the anchor by confirmed funding. The accumulated loss stays.

    Args:
        body: Wallet, reason, reviewed anchor and EUR amount per ledger entry.
        request: Optional X-Confirm-Unpriced-Episode header for owner recovery.
        repository: Configured repository for the transaction.
        principal: Authenticated holder of the owner-only permission.

    Returns:
        The wallet's status with the moved anchor.
    """
    amounts = {ledger_id: Decimal(text) for ledger_id, text in body.amounts_eur.items()}
    action = partial(
        confirm_funding,
        amounts=amounts,
        anchor_id=str(body.anchor_id),
        unpriced_episode_id=request.headers.get("X-Confirm-Unpriced-Episode"),
    )
    return await _run(repository, action, body, principal)


@router.post("/re-anchor", dependencies=[Depends(validate_csrf_token)])
async def replace_live_loss_anchor(
    body: LiveLossReanchorRequest, repository: _Repository, principal: _AdminPrincipal
) -> LiveLossStatus:
    """Replace the anchor and grant a new loss budget while trading is ``halted``.

    Args:
        body: Wallet, reason, reviewed anchor and the explicit confirmation.
        repository: Configured repository for the transaction.
        principal: Authenticated holder of the owner-only permission.

    Returns:
        The wallet's status with its new anchor.
    """
    action = partial(re_anchor, anchor_id=str(body.anchor_id))
    return await _run(repository, action, body, principal)
