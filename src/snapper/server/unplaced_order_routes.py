"""REST read for orders that were not placed at a venue.

``GET /api/orders/not-placed`` lists orders that were refused or expired before
a venue gave them an ID, each with its reason. They have no row in ``orders``, so
``GET /api/orders`` can't show them. Both reads need the same permission and
cover the same wallets.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Annotated
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Query
from fastapi import Request

from snapper.api.schemas.unplaced_orders import UnplacedOrder
from snapper.api.schemas.unplaced_orders import UnplacedOrderListResponse
from snapper.auth.dependencies import require_permission
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.data.unplaced_orders import list_unplaced_orders
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_repository_dependency
from snapper.server.scoping import resolve_readable_wallets

router = APIRouter(prefix="/not-placed")

_REST_STREAM = "rest.orders_not_placed"


async def _readable_wallets(
    auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_ORDERS))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
    wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
) -> list[str] | None:
    """Return the wallets whose orders the caller may read.

    Args:
        auth: Authenticated principal with ``READ_ORDERS``.
        repo: Repository dependency.
        operator_public_id: Optional operator scope (403 if foreign).
        wallet_public_id: Optional wallet scope (403 if inaccessible).

    Returns:
        The wallets, or None for a caller who may read all of them.
    """
    return await resolve_readable_wallets(auth, repo, operator_public_id, wallet_public_id)


@router.get("")
async def get_unplaced_orders(
    request: Request,
    wallets: Annotated[list[str] | None, Depends(_readable_wallets)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    hours: Annotated[int, Query(ge=1, le=168, description="How far back to look")] = 24,
    limit: Annotated[int, Query(ge=1, le=100, description="Maximum number of orders")] = 20,
) -> UnplacedOrderListResponse:
    """Return the newest orders that were refused or expired before a venue took them.

    Args:
        request: Incoming request, carrying the REST tracker on app state.
        wallets: Wallets the caller may read, None for all.
        repo: Repository dependency.
        hours: How far back to look, by the time the order was given.
        limit: Maximum number of orders.

    Returns:
        The orders, newest first, each with its stored reason.
    """
    now = datetime.now(UTC)
    rows = await list_unplaced_orders(repo, wallets, now - timedelta(hours=hours), limit)
    tracker: SequenceTracker = request.app.state.rest_tracker
    return UnplacedOrderListResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=now,
        payload=[UnplacedOrder(**row) for row in rows],
        count=len(rows),
    )
