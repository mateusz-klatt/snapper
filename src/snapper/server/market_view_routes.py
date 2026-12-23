"""Read-only REST endpoints for AI market-research views and rounds."""

from datetime import UTC
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Query
from fastapi import status

from snapper.api.schemas.ai_research import AiResearchRoundItem
from snapper.api.schemas.ai_research import MarketViewNextEvent
from snapper.api.schemas.ai_research import MarketViewOverviewResponse
from snapper.api.schemas.ai_research import MarketViewReadItem
from snapper.api.schemas.ai_research import MarketViewSourceItem
from snapper.auth.dependencies import require_permission
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.data.repository_types import MarketViewRow
from snapper.server.dependencies import get_repository_dependency

router = APIRouter(prefix="/market-views", tags=["market-views"])


def _project_market_view_item(row: MarketViewRow, *, now: datetime) -> MarketViewReadItem:
    """Project a repository market-view row with its live validity flag.

    Args:
        row: Persisted market-view row including ordered source citations.
        now: UTC timestamp captured once for the overview snapshot.

    Returns:
        Serialized market-view item with ``is_active`` computed at ``now``.
    """
    is_active = row["as_of"] <= now and row["submitted_at"] <= now and row["valid_until"] > now
    return MarketViewReadItem(
        public_id=row["public_id"],
        research_round_public_id=row["research_round_public_id"],
        trigger=row["trigger"],
        status=row["status"],
        as_of=row["as_of"],
        submitted_at=row["submitted_at"],
        valid_until=row["valid_until"],
        is_active=is_active,
        regime=row["regime"],
        bias=row["bias"],
        confidence=row["confidence"],
        horizon_hours=row["horizon_hours"],
        key_risks=row["key_risks"],
        next_events=[MarketViewNextEvent.model_validate(event) for event in row["next_events"]],
        rationale=row["rationale"],
        sources=[MarketViewSourceItem.model_validate(source) for source in row["sources"]],
    )


@router.get(
    "",
    responses={
        status.HTTP_403_FORBIDDEN: {"description": "Caller lacks market-view read access"},
    },
)
async def list_market_views_overview_route(
    _principal: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.READ_MARKET_VIEWS)),
    ],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> MarketViewOverviewResponse:
    """Return the active market view alongside recent views and research rounds.

    Args:
        _principal: Authenticated caller holding ``READ_MARKET_VIEWS``.
        repo: Repository handle used for the read snapshot.
        limit: Maximum number of recent views and rounds to return.

    Returns:
        Overview payload containing the active view, recent views, and recent rounds.
    """
    now = datetime.now(UTC)
    active_row = await repo.get_latest_market_view(replay_at=now)
    view_rows = await repo.list_market_views(limit=limit)
    round_rows = await repo.list_ai_research_rounds(limit=limit)
    return MarketViewOverviewResponse(
        active_view=(
            _project_market_view_item(active_row, now=now) if active_row is not None else None
        ),
        views=[_project_market_view_item(row, now=now) for row in view_rows],
        recent_rounds=[AiResearchRoundItem.model_validate(row) for row in round_rows],
    )
