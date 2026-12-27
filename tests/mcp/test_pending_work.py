"""Exercise the MCP wake recovery contract against authenticated dispatch and SQLite."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid7

import pytest
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import func
from sqlalchemy import select

from snapper.auth.domain.roles import UserRole
from snapper.core.json_types import JsonObject
from snapper.data.models import AiResearchRound
from snapper.data.models import AiReview
from snapper.data.models import AiReviewEvent
from snapper.data.models import MarketView
from snapper.data.models import MarketViewSource
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AiReviewInsertRow
from snapper.mcp import tools as mcp_tools
from snapper.mcp.tools import register_mcp_tools
from tests.data.test_ai_review_repository import _add_instrument_grant
from tests.data.test_ai_review_repository import _add_membership
from tests.data.test_ai_review_repository import _add_underlying_grant
from tests.data.test_ai_review_repository import _seed_delegate
from tests.data.test_ai_review_repository import _seed_user_operator_wallet_instrument
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_submit_ai_review_decision import _make_claims

_REVIEWS = "list_pending_ai_reviews"
_ROUNDS = "list_pending_research_rounds"
_NOW = datetime(2026, 12, 7, 18, tzinfo=UTC)
_CREATED = _NOW - timedelta(seconds=40)


@pytest.fixture
async def repository(tmp_path: Path) -> SQLAlchemyRepository:
    """Create a repository isolated from the default test database."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'pending.db').as_posix()}")
    await repo.create_all()
    return repo


def _server(
    role: UserRole, repo: Repository | None = None, user_id: str = "wake-user"
) -> MCPServer[None]:
    """Register the production tools for a single authenticated principal."""
    server: MCPServer[None] = MCPServer("pending-work")
    register_mcp_tools(
        server,
        repository_getter=lambda: repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: _make_claims(role=role, user_public_id=user_id),
    )
    return server


async def _call(server: MCPServer[None], name: str, arguments: JsonObject) -> JsonObject:
    """Decode the standard MCP text envelope from real tool dispatch."""
    result = await call_raw_tool(server, name, arguments)
    assert isinstance(result, CallToolResult)
    content = result.content[0]
    assert isinstance(content, TextContent)
    return cast(JsonObject, json.loads(content.text))


@pytest.mark.asyncio
async def test_pending_tools_use_the_submission_permission_errors() -> None:
    """Review and research permissions stay independent at tool invocation.

    Given: One researcher token and one delegate token.
    When: Each calls the other principal's discovery tool.
    Then: The tool uses the corresponding submission permission error.
    """
    researcher = _server(UserRole.AI_RESEARCHER)
    with pytest.raises(ToolError, match="requires permission 'submit:ai_review_decision'"):
        await _call(researcher, _REVIEWS, {})

    delegate = _server(UserRole.AI_DELEGATE)
    denied = await _call(delegate, _ROUNDS, {})
    assert denied["success"] is False
    assert denied["error_code"] == "permission_denied"
    assert denied["details"] == {}

    unavailable = await _call(researcher, _ROUNDS, {})
    assert unavailable["error_code"] == "service_unavailable"


@pytest.mark.asyncio
async def test_pending_reviews_require_operational_delegate(
    repository: SQLAlchemyRepository,
) -> None:
    """A permitted token with no registered delegate gets the submit path's refusal.

    Given: A decision-capable token without an operational delegate row.
    When: It requests pending consults.
    Then: It receives the submission path's unregistered-caller error.
    """
    result = await _call(_server(UserRole.AI_REVIEWER, repository), _REVIEWS, {})
    assert result["success"] is False
    assert result["error_code"] == "not_authorized"
    assert result["details"] == {"caller_user_public_id": "wake-user"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "role", "default", "maximum"),
    [(_REVIEWS, UserRole.AI_DELEGATE, 10, 50), (_ROUNDS, UserRole.AI_RESEARCHER, 5, 20)],
)
async def test_pending_limit_wire_contract(
    name: str, role: UserRole, default: int, maximum: int
) -> None:
    """The catalog advertises and dispatch enforces each integer limit.

    Given: The review and research discovery tools in the MCP catalog.
    When: Clients inspect the input schemas and invoke each tool around its bounds.
    Then: Only valid integers in the advertised ranges reach the repository.
    """
    repo = Mock(spec=Repository)
    repo.get_ai_delegate_by_user_public_id = AsyncMock(return_value={"public_id": "delegate"})
    repo.list_decidable_ai_reviews = AsyncMock(return_value=[])
    repo.list_pending_ai_research_rounds = AsyncMock(return_value=[])
    server = _server(role, repo)
    tool = next(tool for tool in await server.list_tools() if tool.name == name)
    assert set(tool.input_schema["properties"]) == {"limit"}
    schema = tool.input_schema["properties"]["limit"]
    assert schema["type"] == "integer"
    assert schema["default"] == default
    assert schema["minimum"] == 1
    assert schema["maximum"] == maximum
    assert tool.annotations is not None
    assert tool.annotations.read_only_hint is True
    assert tool.annotations.destructive_hint is False
    assert tool.annotations.idempotent_hint is True
    assert tool.annotations.open_world_hint is False

    for rejected in (0, -1, maximum + 1, 1.5, True, "1"):
        with pytest.raises(ToolError, match="limit"):
            await _call(server, name, {"limit": rejected})
    repo.list_decidable_ai_reviews.assert_not_awaited()
    repo.list_pending_ai_research_rounds.assert_not_awaited()
    for accepted in ({}, {"limit": 1}, {"limit": maximum}):
        result = await _call(server, name, accepted)
        assert result["success"] is True
    calls = (repo.list_decidable_ai_reviews.await_args_list or []) + (
        repo.list_pending_ai_research_rounds.await_args_list or []
    )
    assert [call.kwargs["limit"] for call in calls] == [default, 1, maximum]


async def _seed_review_scope(repo: SQLAlchemyRepository) -> tuple[dict[str, str], str, str, str]:
    """Give two delegates equivalent direct and underlying scope on separate desks."""
    scope = await _seed_user_operator_wallet_instrument(repo, as_of=_CREATED)
    owner_user = scope["user_public_id"]
    peer_user = str(uuid7())
    peer_operator = str(uuid7())
    await _add_membership(
        repo,
        user_public_id=owner_user,
        operator_public_id=scope["operator_public_id"],
        as_of=_CREATED,
    )
    await _add_membership(
        repo, user_public_id=peer_user, operator_public_id=peer_operator, as_of=_CREATED
    )
    await _add_instrument_grant(
        repo,
        operator_public_id=scope["operator_public_id"],
        wallet_public_id=scope["wallet_public_id"],
        instrument_public_id=scope["instrument_public_id"],
        granted_by_user_public_id=owner_user,
        as_of=_CREATED,
    )
    await _add_underlying_grant(
        repo,
        operator_public_id=peer_operator,
        wallet_public_id=scope["wallet_public_id"],
        underlying_public_id=scope["underlying_public_id"],
        granted_by_user_public_id=peer_user,
        as_of=_CREATED,
    )
    owner = await _seed_delegate(repo, user_public_id=owner_user, as_of=_CREATED)
    peer = await _seed_delegate(repo, user_public_id=peer_user, as_of=_CREATED)
    return scope, owner, peer_user, peer


def _review(scope: dict[str, str], owner: str) -> AiReviewInsertRow:
    """Build a consult whose deadline and fanout can be adjusted independently."""
    return {
        "public_id": str(uuid7()),
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "user_public_id": scope["user_public_id"],
        "operator_public_id": scope["operator_public_id"],
        "wallet_public_id": scope["wallet_public_id"],
        "instrument_public_id": scope["instrument_public_id"],
        "strategy_public_id": str(uuid7()),
        "selected_delegate_public_id": owner,
        "status": "pending",
        "signal_envelope": {"proposed_side": "buy", "proposed_strength": 0.75, "thesis": "A < B"},
        "signal_snapshot_hash": "test-signal",
        "instrument_metadata": {"last_price": 21.5},
        "deadline": _NOW + timedelta(seconds=10),
        "fanout_after": _NOW + timedelta(seconds=5),
        "dispatch_version": 0,
        "created_at": _CREATED,
        "updated_at": _CREATED,
    }


async def _seed_review_rows(
    repo: SQLAlchemyRepository, review: AiReviewInsertRow, peer: str
) -> list[str]:
    """Persist selected-only, both fanout paths, and ineligible consults."""
    async with repo.session() as session:
        session.add_all(
            [
                AiReview(
                    **{
                        **review,
                        "public_id": str(uuid7()),
                        "status": "superseded",
                        "resolution_mode": "superseded_by_strategy",
                        "resolved_at": _NOW,
                    }
                ),
                AiReview(
                    **{
                        **review,
                        "public_id": str(uuid7()),
                        "status": "resolved_approved",
                        "decision": "approve",
                        "responding_delegate_public_id": peer,
                        "resolution_mode": "fanout_first_responder",
                        "resolved_at": _NOW,
                    }
                ),
            ]
        )
        await session.commit()
    return [
        await repo.insert_ai_review(review),
        await repo.insert_ai_review(
            {**review, "public_id": str(uuid7()), "selected_delegate_public_id": peer}
        ),
        await repo.insert_ai_review(
            {**review, "public_id": str(uuid7()), "status": "fanout_dispatched"}
        ),
        await repo.insert_ai_review(
            {
                **review,
                "public_id": str(uuid7()),
                "deadline": _NOW + timedelta(seconds=8),
                "fanout_after": _NOW,
            }
        ),
        await repo.insert_ai_review({**review, "public_id": str(uuid7()), "deadline": _NOW}),
        await repo.insert_ai_review(
            {
                **review,
                "public_id": str(uuid7()),
                "wallet_public_id": str(uuid7()),
                "deadline": _NOW + timedelta(seconds=1),
                "status": "fanout_dispatched",
            }
        ),
    ]


def _items(result: JsonObject, key: str) -> list[JsonObject]:
    """Extract the list from a successful MCP result."""
    assert result["success"] is True
    details = result["details"]
    assert isinstance(details, dict)
    return cast(list[JsonObject], details[key])


@pytest.mark.asyncio
async def test_pending_review_discovery_is_scoped_and_read_only(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scope, fanout, and deadline filters precede ordering and the SQL limit.

    Given: Two scoped delegates and consults in different lifecycle states.
    When: Each delegate lists pending consults.
    Then: Only actionable consults are returned in deadline order, without writes.
    """
    monkeypatch.setattr(mcp_tools, "datetime", Mock(now=Mock(return_value=_NOW)))
    scope, owner, peer_user, peer = await _seed_review_scope(repository)
    review = _review(scope, owner)
    owner_only, peer_only, dispatched, open_window, *_ = await _seed_review_rows(
        repository, review, peer
    )
    delegate = _server(UserRole.AI_DELEGATE, repository, scope["user_public_id"])
    secondary = _server(UserRole.AI_REVIEWER, repository, peer_user)
    before = await repository.list_ai_reviews(limit=50)

    owned = _items(await _call(delegate, _REVIEWS, {}), "reviews")
    shared = _items(await _call(secondary, _REVIEWS, {}), "reviews")
    assert [item["review_public_id"] for item in owned] == [open_window, owner_only, dispatched]
    assert [item["review_public_id"] for item in shared] == [open_window, peer_only, dispatched]
    assert _items(await _call(secondary, _REVIEWS, {"limit": 1}), "reviews") == shared[:1]
    assert owned[1] == {
        "review_public_id": owner_only,
        "strategy_public_id": review["strategy_public_id"],
        "wallet_public_id": review["wallet_public_id"],
        "instrument_public_id": review["instrument_public_id"],
        "side": "buy",
        "strength": 0.75,
        "signal_envelope": {
            "proposed_side": "buy",
            "proposed_strength": 0.75,
            "thesis": "A &lt; B",
        },
        "instrument_metadata": {"last_price": 21.5},
        "created_at": _CREATED.isoformat(),
        "deadline": "2026-12-07T18:00:10Z",
    }
    assert await repository.list_ai_reviews(limit=50) == before
    async with repository.session() as session:
        assert await session.scalar(select(func.count(AiReviewEvent.id))) == 0
    peer_after = await repository.get_ai_delegate_by_user_public_id(peer_user)
    assert peer_after is not None
    assert peer_after["active_reviews_count"] == 0


@pytest.mark.asyncio
async def test_pending_research_discovery_uses_round_lifecycle_without_writing(
    repository: SQLAlchemyRepository,
) -> None:
    """Only the current pending round survives supersession, expiry, and completion.

    Given: A researcher and rounds in pending and terminal lifecycle states.
    When: The researcher lists pending rounds.
    Then: Only the actionable round appears and the database state stays unchanged.
    """
    server = _server(UserRole.AI_RESEARCHER, repository)
    superseded = await repository.create_ai_research_round(
        {"trigger": "old", "created_at": _CREATED}
    )
    expired = await repository.create_ai_research_round({"trigger": "next", "created_at": _NOW})
    assert await repository.transition_ai_research_round_status(
        expired, expected_status="pending", new_status="expired", transitioned_at=_NOW
    )
    completed = str(uuid7())
    async with repository.session() as session:
        session.add(
            AiResearchRound(
                public_id=completed,
                trigger="completed",
                status="completed",
                created_at=_CREATED,
                updated_at=_NOW,
                resolved_at=_NOW,
            )
        )
        await session.commit()
    assert _items(await _call(server, _ROUNDS, {}), "rounds") == []
    pending = await repository.create_ai_research_round({"trigger": "periodic", "created_at": _NOW})
    round_ids = [superseded, expired, completed, pending]
    before = [await repository.get_ai_research_round(round_id) for round_id in round_ids]

    assert _items(await _call(server, _ROUNDS, {"limit": 1}), "rounds") == [
        {
            "round_public_id": pending,
            "trigger": "periodic",
            "created_at": _NOW.isoformat(),
            "expires_at": None,
            "superseded": False,
        }
    ]
    assert [await repository.get_ai_research_round(round_id) for round_id in round_ids] == before
    async with repository.session() as session:
        assert await session.scalar(select(func.count(MarketView.id))) == 0
        assert await session.scalar(select(func.count(MarketViewSource.id))) == 0
