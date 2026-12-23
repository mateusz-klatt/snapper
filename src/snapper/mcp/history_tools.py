"""Read-only MCP tools for the history of AI reviews and market views.

The assistant of the owner reads with them what the AI decided and wrote
earlier. The agents that write reviews and market views don't see these tools,
see :data:`snapper.mcp.tool_catalog.MCP_TOOL_VISIBILITY_POLICY`.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from functools import partial
from typing import Annotated
from typing import Literal
from uuid import UUID

from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import field_validator

from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository_types import AiResearchRoundRow
from snapper.data.repository_types import AiReviewHistoryQuery
from snapper.data.repository_types import AiReviewHistoryRow
from snapper.data.repository_types import MarketViewRow
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.tool_catalog import is_mcp_tool_visible

_ExactText = Annotated[str, Field(min_length=1, max_length=128)]
_ListLimit = Annotated[int, Field(strict=True, ge=1, le=100)]

_FULL_TEXT_FIELDS = frozenset({"key_risks", "next_events", "rationale"})
"""Fields of a market view that only ``get_market_view`` shows."""

_ROUND_STATUSES = {
    "pending": "waiting",
    "completed": "finished",
    "superseded": "replaced",
    "expired": "expired",
}
"""Plain words for the stored statuses of a research round."""


class AiReviewFilters(BaseModel):
    """Optional filters for the list of finished AI reviews. All of them must match."""

    model_config = ConfigDict(extra="forbid")

    wallet_public_id: UUID | None = Field(default=None, description="ID of the wallet.")
    exchange: _ExactText | None = Field(default=None, description="Exchange, such as kraken.")
    instrument: _ExactText | None = Field(
        default=None, description="Symbol on the exchange, such as BTC-USD."
    )
    strategy_public_id: UUID | None = Field(
        default=None, description="ID of the strategy that asked for the review."
    )
    status: Literal["resolved_approved", "resolved_rejected", "timeout", "superseded"] | None = (
        Field(default=None, description="How the review ended.")
    )
    decision: Literal["approve", "reject"] | None = Field(
        default=None, description="What the AI decided. Reviews without a decision don't match."
    )

    @field_validator("*", mode="before")
    @classmethod
    def read_null_text(cls, value: object) -> object:
        """Read the text ``null`` as a missing filter, like in every other tool argument.

        Args:
            value: Raw value of one filter.

        Returns:
            ``None`` for the text ``null``, otherwise the value itself.
        """
        return None if isinstance(value, str) and value.strip() == "null" else value


@dataclass(frozen=True)
class _HistoryAccess:
    """Login and repository of one admitted call."""

    claims: TokenClaims
    repo: Repository


def _open_history_tool(
    tool_name: str,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
) -> _HistoryAccess | CallToolResult:
    """Check the login with the rule that also decides whether it sees the tool.

    Args:
        tool_name: Registered name of the tool that was called.
        repository_getter: Returns the repository, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.

    Returns:
        The login and the repository, or the refusal to send back.
    """
    claims = claims_getter()
    if not is_mcp_tool_visible(tool_name, claims):
        return to_call_tool_result(
            success=False,
            error_code="permission_denied",
            message=f"This login may not use {tool_name}.",
            details={},
        )
    repo = repository_getter()
    if repo is None:
        return to_call_tool_result(
            success=False,
            error_code="service_unavailable",
            message="The server is still starting. Try again in a moment.",
            details={},
        )
    return _HistoryAccess(claims=claims, repo=repo)


@dataclass(frozen=True)
class _ReviewListRequest:
    """Arguments of one ``list_ai_reviews`` call."""

    filters: AiReviewFilters
    since: str | None
    until: str | None
    limit: int
    offset: int


def _read_time(value: str) -> datetime:
    """Read an ISO 8601 time that names its time zone.

    Args:
        value: Text sent by the client.

    Returns:
        The time in UTC.

    Raises:
        ValueError: When the text isn't such a time.
        OverflowError: When the time in UTC lies before the year 1 or after 9999.
    """
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"The time zone is missing: {value!r}")
    return parsed.astimezone(UTC)


def _review_query(delegate_public_id: str, request: _ReviewListRequest) -> AiReviewHistoryQuery:
    """Turn the arguments of the client into a query for one delegate.

    Args:
        delegate_public_id: Delegate of the login, never an argument of the client.
        request: Arguments of the call.

    Returns:
        The query. Without ``until`` the range ends now.

    Raises:
        ValueError: When a time can't be read.
        OverflowError: When a time doesn't fit into UTC.
    """
    filters = request.filters
    wallet = filters.wallet_public_id
    strategy = filters.strategy_public_id
    return {
        "delegate_public_id": delegate_public_id,
        "since": None if request.since is None else _read_time(request.since),
        "until": datetime.now(UTC) if request.until is None else _read_time(request.until),
        "wallet_public_id": None if wallet is None else str(wallet),
        "exchange": filters.exchange,
        "instrument": filters.instrument,
        "strategy_public_id": None if strategy is None else str(strategy),
        "status": filters.status,
        "decision": filters.decision,
        "limit": request.limit,
        "offset": request.offset,
    }


def _serialize_review(row: AiReviewHistoryRow) -> JsonObject:
    """Write one review of the list as JSON.

    Args:
        row: Finished review that the login may open.

    Returns:
        IDs, times, status, decision, wallet, market and strategy.
    """
    resolved_at = row["resolved_at"]
    return {
        "review_public_id": row["public_id"],
        "status": row["status"],
        "decision": row["decision"],
        "created_at": row["created_at"].isoformat(),
        "deadline": row["deadline"].isoformat(),
        "resolved_at": None if resolved_at is None else resolved_at.isoformat(),
        "wallet_public_id": row["wallet_public_id"],
        "exchange": row["exchange"],
        "instrument": row["instrument"],
        "instrument_public_id": row["instrument_public_id"],
        "strategy_public_id": row["strategy_public_id"],
    }


async def _list_ai_reviews(access: _HistoryAccess, request: _ReviewListRequest) -> CallToolResult:
    """Read one page of the finished reviews that the login may open.

    Args:
        access: Login and repository of the call.
        request: Arguments of the call.

    Returns:
        Envelope with the page, or a refusal.
    """
    delegate = await access.repo.get_ai_delegate_by_user_public_id(access.claims.user_public_id)
    if delegate is None:
        return to_call_tool_result(
            success=False,
            error_code="not_a_delegate",
            message="The list of AI reviews needs the login of a registered AI delegate.",
            details={},
        )
    try:
        query = _review_query(delegate["public_id"], request)
    except (ValueError, OverflowError) as exc:
        return to_call_tool_result(
            success=False,
            error_code="invalid_argument",
            message="since and until must be ISO 8601 times with a zone (2026-12-01T00:00:00Z).",
            details=sanitize_output(
                {"since": request.since, "until": request.until, "error": str(exc)}
            ),
        )
    page = await access.repo.list_finished_ai_reviews_for_delegate(query)
    reviews = [_serialize_review(row) for row in page["reviews"]]
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned {len(reviews)} of {page['total_count']} finished AI reviews.",
        details=sanitize_output(
            {
                "reviews": reviews,
                "total_count": page["total_count"],
                "until": query["until"].isoformat(),
            }
        ),
    )


def serialize_market_view(row: MarketViewRow) -> JsonObject:
    """Write a complete market view with its sources in their order as JSON.

    Args:
        row: Stored market view.

    Returns:
        All fields of the view. ``status`` is the stored one and doesn't tell
        whether the view is still valid.
    """
    return {
        "public_id": row["public_id"],
        "research_round_public_id": row["research_round_public_id"],
        "trigger": row["trigger"],
        "status": row["status"],
        "as_of": row["as_of"].isoformat(),
        "submitted_at": row["submitted_at"].isoformat(),
        "valid_until": row["valid_until"].isoformat(),
        "regime": row["regime"],
        "bias": row["bias"],
        "confidence": row["confidence"],
        "horizon_hours": row["horizon_hours"],
        "key_risks": list(row["key_risks"]),
        "next_events": [
            {
                "when_utc": event["when_utc"].isoformat(),
                "name": event["name"],
                "severity": event["severity"],
            }
            for event in row["next_events"]
        ],
        "rationale": row["rationale"],
        "sources": [
            {
                "public_id": source["public_id"],
                "market_view_public_id": source["market_view_public_id"],
                "ordinal": source["ordinal"],
                "url": source["url"],
                "title": source["title"],
                "retrieved_at": source["retrieved_at"].isoformat(),
            }
            for source in row["sources"]
        ],
    }


def _market_view_status(row: MarketViewRow, current_public_id: str | None, now: datetime) -> str:
    """Say whether a market view counts now, and if not, why.

    Args:
        row: Stored market view.
        current_public_id: ID of the view that ``get_latest_research`` shows now.
        now: Time at which that view was looked up.

    Returns:
        ``current`` for that one view, ``expired`` when the time of the view is
        over, ``upcoming`` when it hasn't started, and ``replaced`` when a newer
        view counts instead.
    """
    if row["public_id"] == current_public_id:
        return "current"
    if row["valid_until"] <= now:
        return "expired"
    if row["as_of"] > now or row["submitted_at"] > now:
        return "upcoming"
    return "replaced"


async def _current_market_view_id(repo: Repository, now: datetime) -> str | None:
    """Look up the one view that ``get_latest_research`` shows at a time.

    Args:
        repo: Repository of the call.
        now: Time to look at.

    Returns:
        ID of the view, or ``None`` when no view is valid.
    """
    current = await repo.get_latest_market_view(replay_at=now)
    return None if current is None else current["public_id"]


async def _list_market_views(repo: Repository, limit: int) -> CallToolResult:
    """Read the newest market views without their long texts.

    Args:
        repo: Repository of the call.
        limit: Largest number of views.

    Returns:
        Envelope with the views and the time at which their status was right.
    """
    now = datetime.now(UTC)
    current = await _current_market_view_id(repo, now)
    views = [
        {
            **{
                name: value
                for name, value in serialize_market_view(row).items()
                if name not in _FULL_TEXT_FIELDS
            },
            "status": _market_view_status(row, current, now),
        }
        for row in await repo.list_market_views(limit=limit)
    ]
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned the {len(views)} newest market views.",
        details=sanitize_output({"market_views": views, "checked_at": now.isoformat()}),
    )


async def _get_market_view(repo: Repository, market_view_public_id: str) -> CallToolResult:
    """Read one complete market view.

    Args:
        repo: Repository of the call.
        market_view_public_id: ID as sent by the client.

    Returns:
        Envelope with the view. An ID that doesn't exist and a text that is no
        ID get the same refusal.
    """
    now = datetime.now(UTC)
    try:
        row = await repo.get_market_view(str(UUID(market_view_public_id)))
    except ValueError:
        row = None
    if row is None:
        return to_call_tool_result(
            success=False,
            error_code="market_view_not_found",
            message="There is no market view with this ID.",
            details=sanitize_output({"market_view_public_id": market_view_public_id}),
        )
    status = _market_view_status(row, await _current_market_view_id(repo, now), now)
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned a market view with the status {status}.",
        details=sanitize_output(
            {
                "market_view": {**serialize_market_view(row), "status": status},
                "checked_at": now.isoformat(),
            }
        ),
    )


def _serialize_round(row: AiResearchRoundRow) -> JsonObject:
    """Write one research round as JSON.

    Args:
        row: Stored round.

    Returns:
        ID, trigger, times, and the status in plain words.
    """
    resolved_at = row["resolved_at"]
    return {
        "research_round_public_id": row["public_id"],
        "trigger": row["trigger"],
        "status": _ROUND_STATUSES.get(row["status"], row["status"]),
        "created_at": row["created_at"].isoformat(),
        "resolved_at": None if resolved_at is None else resolved_at.isoformat(),
    }


async def _list_research_rounds(repo: Repository, limit: int) -> CallToolResult:
    """Read the newest research rounds.

    Args:
        repo: Repository of the call.
        limit: Largest number of rounds.

    Returns:
        Envelope with the rounds.
    """
    rounds = [_serialize_round(row) for row in await repo.list_ai_research_rounds(limit=limit)]
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"Returned the {len(rounds)} newest research rounds.",
        details=sanitize_output({"rounds": rounds}),
    )


def register_history_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the read-only history tools.

    Args:
        mcp_server: Server that gets the tools.
        repository_getter: Returns the repository, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """
    read_only = ToolAnnotations(
        read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
    )
    open_tool = partial(
        _open_history_tool, repository_getter=repository_getter, claims_getter=claims_getter
    )

    @mcp_server.tool(annotations=read_only)
    async def list_ai_reviews(
        filters: AiReviewFilters | None = None,
        since: str | None = None,
        until: str | None = None,
        limit: _ListLimit = 20,
        offset: Annotated[int, Field(strict=True, ge=0, le=10_000)] = 0,
    ) -> CallToolResult:
        """List finished AI reviews, newest first.

        Every review in the list can be opened with ``get_ai_review_aftermath``.
        The list leaves out reviews that still wait for a decision. It also
        leaves out reviews that this login may not open and doesn't tell how
        many there are. It never contains the prompt, the signal or the reasons
        of the AI.

        Args:
            filters: Optional filters: wallet_public_id, exchange, instrument,
                strategy_public_id, status and decision. All of them must match.
                A wallet that doesn't exist and a wallet that this login may
                not see both give an empty list.
            since: Only reviews created at this time or later. ISO 8601 with a
                time zone, such as 2026-12-01T00:00:00Z.
            until: Only reviews created before this time. Same format. Without
                it the range ends now.
            limit: Number of reviews on one page, 1 to 100.
            offset: Number of newer reviews to skip, for the next page.

        Returns:
            Envelope with ``details.reviews``, ``details.total_count`` and
            ``details.until``. Each review has ``review_public_id``, ``status``,
            ``decision``, ``created_at``, ``deadline``, ``resolved_at``,
            ``wallet_public_id``, ``exchange``, ``instrument``,
            ``instrument_public_id`` and ``strategy_public_id``. ``total_count``
            is the number of reviews on all pages. Send ``details.until`` as
            ``until`` with the next page, then new reviews don't move the pages.
        """
        access = open_tool("list_ai_reviews")
        if isinstance(access, CallToolResult):
            return access
        return await _list_ai_reviews(
            access,
            _ReviewListRequest(
                filters=filters or AiReviewFilters(),
                since=since,
                until=until,
                limit=limit,
                offset=offset,
            ),
        )

    @mcp_server.tool(annotations=read_only)
    async def list_market_views(limit: _ListLimit = 10) -> CallToolResult:
        """List earlier and current market views, newest first.

        A market view is an analysis of the whole market that the research agent
        wrote. This list is history. For a decision now, use
        ``get_latest_research``: it shows only a view that is valid now.

        Args:
            limit: Number of views, 1 to 100. The list has no more pages.

        Returns:
            Envelope with ``details.market_views``. Each view has ``public_id``,
            ``research_round_public_id``, ``trigger``, ``status``, ``as_of``,
            ``submitted_at``, ``valid_until``, ``regime``, ``bias``,
            ``confidence``, ``horizon_hours`` and ``sources``. Send ``public_id``
            to ``get_market_view`` for the reasons, the risks and the events.
            The status is right at ``details.checked_at``: ``current`` is the
            one view that ``get_latest_research`` shows, ``expired`` is past its
            ``valid_until``, ``replaced`` means that a newer view counts
            instead, and ``upcoming`` hasn't started. Only ``current`` is valid.
        """
        access = open_tool("list_market_views")
        if isinstance(access, CallToolResult):
            return access
        return await _list_market_views(access.repo, limit)

    @mcp_server.tool(annotations=read_only)
    async def get_market_view(market_view_public_id: str) -> CallToolResult:
        """Return one complete market view by its ID, also an old one.

        Look at ``status`` before you use it. Only a view with the status
        ``current`` is valid now.

        Args:
            market_view_public_id: The ``public_id`` from ``list_market_views``.

        Returns:
            Envelope with ``details.market_view``: all fields of the list, and
            ``rationale``, ``key_risks`` and ``next_events``. The status is
            right at ``details.checked_at``. An unknown ID returns
            ``market_view_not_found``.
        """
        access = open_tool("get_market_view")
        if isinstance(access, CallToolResult):
            return access
        return await _get_market_view(access.repo, market_view_public_id)

    @mcp_server.tool(annotations=read_only)
    async def list_research_rounds(limit: _ListLimit = 20) -> CallToolResult:
        """List the research rounds behind the market views, newest first.

        A round asks the research agent for one market view.

        Args:
            limit: Number of rounds, 1 to 100. The list has no more pages.

        Returns:
            Envelope with ``details.rounds``. Each round has
            ``research_round_public_id``, ``trigger``, ``status``,
            ``created_at`` and ``resolved_at``. The status is ``waiting`` while
            no view has arrived, ``finished`` when a market view with the same
            ``research_round_public_id`` exists, ``replaced`` when a newer round
            started first, and ``expired`` when nobody answered in time.
        """
        access = open_tool("list_research_rounds")
        if isinstance(access, CallToolResult):
            return access
        return await _list_research_rounds(access.repo, limit)
