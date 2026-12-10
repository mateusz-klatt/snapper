"""Owner controls and cancel status for the wallet-wide live halt."""

from functools import partial
from typing import Annotated

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from pydantic import Field
from sqlalchemy.exc import SQLAlchemyError

from snapper.api.schemas.base import StrictBody
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import LiveHaltSweepReport
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import live_halt_status
from snapper.application.trade.live_halt import reset_live_halt
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings import get_bootstrap_settings
from snapper.data.repository import Repository
from snapper.server.dependencies import get_repository_dependency

router = APIRouter(prefix="/live-halt", tags=["live-halt"])


class LiveHaltRequest(StrictBody):
    """Record the owner's reason for a stop or reset."""

    reason: str = Field(min_length=1, max_length=256)


def _owner(
    principal: Annotated[AuthPrincipal, Depends(require_permission(Permission.CONFIGURE_SYSTEM))],
) -> LiveHaltActor:
    """Require the deployment's named owner and system configuration permission."""
    owner_public_id = get_bootstrap_settings().live_halt_owner_public_id
    if (
        principal.role != UserRole.ADMIN
        or not owner_public_id
        or principal.user_public_id != owner_public_id
    ):
        raise HTTPException(403, detail={"error_code": "live_halt_owner_only"})
    return LiveHaltActor("owner", principal.user_public_id, "rest")


_Owner = Annotated[LiveHaltActor, Depends(_owner)]
_Repository = Annotated[Repository, Depends(get_repository_dependency)]


@router.get("/status", dependencies=[Depends(_owner)])
async def get_live_halt_status(repository: _Repository) -> LiveHaltSweepReport:
    """Return the active episode and cancel outcomes for its working orders.

    Args:
        repository: Configured repository for latch and cancel reads.

    Returns:
        Current latch state and the latest cancel outcome for each working order.
    """
    try:
        async with repository.session() as session:
            return await live_halt_status(session)
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise HTTPException(503, detail={"error_code": "live_halt_state_unavailable"}) from exc


@router.post("/stop", dependencies=[Depends(validate_csrf_token)])
async def stop_live_trading(
    body: LiveHaltRequest, repository: _Repository, owner: _Owner
) -> LiveHaltSweepReport:
    """Set the latch and request cancels, or retry cancels for the existing episode.

    Args:
        body: Owner's stop reason.
        repository: Configured repository for the stop transaction.
        owner: Authenticated owner bound to the deployment.

    Returns:
        Committed latch and cancel sweep results.
    """
    try:
        return await commit_live_halt_write(
            repository, partial(latch_live_halt, reason=body.reason, actor=owner)
        )
    except LiveHaltRequestError as exc:
        raise HTTPException(422, detail={"error_code": exc.code, "message": str(exc)}) from exc
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise HTTPException(503, detail={"error_code": "live_halt_state_unavailable"}) from exc


@router.post("/reset", dependencies=[Depends(validate_csrf_token)])
async def reset_live_trading(
    body: LiveHaltRequest, repository: _Repository, owner: _Owner
) -> LiveHaltState:
    """Release the owner's latch with a recorded reason while live mode stays halted.

    Args:
        body: Owner's reason for clearing the latch.
        repository: Configured repository for the reset transaction.
        owner: Authenticated owner bound to the deployment.

    Returns:
        The committed released latch state.
    """
    try:
        return await commit_live_halt_write(
            repository, partial(reset_live_halt, reason=body.reason, actor=owner)
        )
    except LiveHaltRequestError as exc:
        raise HTTPException(409, detail={"error_code": exc.code, "message": str(exc)}) from exc
    except (SQLAlchemyError, LiveHaltStateError) as exc:
        raise HTTPException(503, detail={"error_code": "live_halt_state_unavailable"}) from exc
