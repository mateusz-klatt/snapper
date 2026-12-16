"""Stop, status and owner reset of the wallet-wide live halt.

Stop and status require ``stop:live_trading``. Reset requires
``reset:live_halt``, which only a human owner role holds.
"""

from functools import partial
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from pydantic import Field
from sqlalchemy.exc import SQLAlchemyError

from snapper.api.schemas.base import StrictBody
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_sweep import stop_live_trading
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.data.repository import Repository
from snapper.server.dependencies import get_repository_dependency

router = APIRouter(prefix="/live-halt", tags=["live-halt"])

_StopPrincipal = Annotated[AuthPrincipal, Depends(require_permission(Permission.STOP_LIVE_TRADING))]
_ResetPrincipal = Annotated[AuthPrincipal, Depends(require_permission(Permission.RESET_LIVE_HALT))]
_Repository = Annotated[Repository, Depends(get_repository_dependency)]


class LiveHaltStopRequest(StrictBody):
    """Record why live trading stops."""

    reason: str = Field(min_length=1, max_length=256)


class LiveHaltResetRequest(StrictBody):
    """Record why the owner releases one reviewed stop."""

    reason: str = Field(min_length=1, max_length=256)
    override_unresolved: bool = Field(
        default=False, strict=True, description="Acknowledge and audit unresolved stop targets"
    )
    episode_id: str = Field(
        min_length=1, max_length=64, description="Episode returned by the live halt status"
    )
    release_anchor_ids: list[UUID] = Field(
        default_factory=list,
        max_length=16,
        strict=False,
        description=(
            "Anchor IDs of loss budgets that a live wallet still holds on another Kraken "
            "account, reviewed by the owner and to be closed by this reset"
        ),
    )


def _actor(principal: AuthPrincipal) -> LiveHaltActor:
    """Record the authenticated human as the actor."""
    return LiveHaltActor("owner", principal.user_public_id or principal.username, "rest")


def _unavailable(exc: Exception) -> HTTPException:
    """Report an unreadable or unwritable latch without its internals."""
    return HTTPException(
        503, detail={"error_code": LIVE_HALT_STATE_UNAVAILABLE, "message": type(exc).__name__}
    )


@router.get("/status")
async def get_live_halt_status(
    repository: _Repository, _principal: _StopPrincipal
) -> LiveHaltSweepReport:
    """Return the active episode and the cancel outcome of its working orders.

    Args:
        repository: Configured repository for latch and cancel reads.

    Returns:
        Current latch state and the latest cancel outcome for each working order.
    """
    try:
        async with repository.session() as session:
            return await live_halt_status(session)
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise _unavailable(exc) from exc


@router.post("/stop", dependencies=[Depends(validate_csrf_token)])
async def stop_live_orders(
    body: LiveHaltStopRequest, repository: _Repository, principal: _StopPrincipal
) -> LiveHaltSweepReport:
    """Commit the stop, then request cancels for every working live order.

    Repeating the stop keeps the episode and retries refused cancels.

    Args:
        body: Stop reason.
        repository: Configured repository for the stop.
        principal: Authenticated holder of the stop permission.

    Returns:
        Committed latch state and cancel sweep results.
    """
    try:
        return await stop_live_trading(repository, body.reason, _actor(principal))
    except LiveHaltRequestError as exc:
        raise HTTPException(422, detail={"error_code": exc.code, "message": str(exc)}) from exc
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise _unavailable(exc) from exc


@router.post("/reset", dependencies=[Depends(validate_csrf_token)])
async def reset_live_trading(
    body: LiveHaltResetRequest, repository: _Repository, principal: _ResetPrincipal
) -> LiveHaltState:
    """Release the reviewed stop while ``live_trading_mode`` stays halted.

    Args:
        body: Owner's reason and the episode returned by status.
        repository: Configured repository for the reset transaction.
        principal: Authenticated holder of the owner-only reset permission.

    Returns:
        The committed released latch state.
    """
    if not principal.is_active or principal.delegate_public_id is not None:
        raise HTTPException(403, detail="Only an active human administrator can reset the halt")
    try:
        return await commit_live_halt_write(
            repository,
            partial(
                reset_live_halt,
                reason=body.reason,
                actor=_actor(principal),
                episode_id=body.episode_id,
                acknowledged=LiveHaltResetAcknowledgement(
                    body.override_unresolved,
                    frozenset(str(anchor_id) for anchor_id in body.release_anchor_ids),
                ),
            ),
        )
    except LiveHaltRequestError as exc:
        raise HTTPException(409, detail={"error_code": exc.code, "message": str(exc)}) from exc
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise _unavailable(exc) from exc
