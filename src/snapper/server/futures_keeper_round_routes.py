"""REST read for the rounds of the futures target keeper.

``GET /api/orders/futures-keeper-rounds`` lists what the futures loop traded, one row per
round, from its own journal. The loop creates no trade commands, so ``GET /api/orders``
can't show these orders. The read needs the same permission and covers the same wallets as
``GET /api/orders``. It only reads: a round can't be canceled or changed through it.
"""

from dataclasses import asdict
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import Literal
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Query
from fastapi import Request

from snapper.api.schemas.futures_keeper_rounds import FuturesKeeperRound
from snapper.api.schemas.futures_keeper_rounds import FuturesKeeperRoundListResponse
from snapper.application.futures_keeper.round_view import KeeperRoundQuery
from snapper.application.futures_keeper.round_view import list_keeper_rounds
from snapper.auth.dependencies import require_permission
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_repository_dependency
from snapper.server.scoping import resolve_readable_wallets

router = APIRouter(prefix="/futures-keeper-rounds")

_REST_STREAM = "rest.futures_keeper_rounds"


async def _readable_wallets(
    auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_ORDERS))],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
    wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
) -> list[str] | None:
    """Return the wallets whose orders the caller may read, exactly as ``GET /api/orders``.

    Args:
        auth: Authenticated principal with ``READ_ORDERS``.
        repo: Repository dependency.
        operator_public_id: Optional operator scope (403 if foreign).
        wallet_public_id: Optional wallet scope (403 if inaccessible).

    Returns:
        The wallets, or None for a caller who may read all of them.
    """
    return await resolve_readable_wallets(auth, repo, operator_public_id, wallet_public_id)


@dataclass(frozen=True, slots=True)
class _Filters:
    """Optional filters of the list.

    Attributes:
        mode: Only live or only dry_run rounds, or both.
        days: How far back a round may have begun, by its trading day.
        limit: Maximum number of rounds.
    """

    mode: Literal["live", "dry_run"] | None
    days: int
    limit: int


def _filters(
    mode: Annotated[
        Literal["live", "dry_run"] | None, Query(description="Only live or only dry_run")
    ] = None,
    days: Annotated[int, Query(ge=1, le=366, description="How many days back")] = 30,
    limit: Annotated[int, Query(ge=1, le=200, description="Maximum number of rounds")] = 50,
) -> _Filters:
    """Read the optional filters from the query.

    Args:
        mode: Optional keeper mode.
        days: How far back a round may have begun, by its trading day.
        limit: Maximum number of rounds.

    Returns:
        The filters.
    """
    return _Filters(mode, days, limit)


@router.get("")
async def get_futures_keeper_rounds(
    request: Request,
    wallets: Annotated[list[str] | None, Depends(_readable_wallets)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    filters: Annotated[_Filters, Depends(_filters)],
) -> FuturesKeeperRoundListResponse:
    """Return the newest rounds of the futures target keeper. Read only.

    Args:
        request: Incoming request, carrying the REST tracker on app state.
        wallets: Wallets the caller may read, None for all.
        repo: Repository dependency.
        filters: Mode, window and limit.

    Returns:
        The rounds, the newest opening first.
    """
    now = datetime.now(UTC)
    query = KeeperRoundQuery(wallets, now, filters.days, filters.limit, filters.mode)
    rounds = await list_keeper_rounds(repo, query)
    tracker: SequenceTracker = request.app.state.rest_tracker
    payload = [FuturesKeeperRound(**asdict(item)) for item in rounds]
    return FuturesKeeperRoundListResponse(
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=now,
        payload=payload,
        count=len(payload),
    )
