"""An assistant proposes paper orders, and nothing but a proposal comes out of it."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import Tool
from mcp.types import ToolAnnotations
from sqlalchemy import update

import snapper.mcp.order_proposals as proposals
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.data.models import OAuthGrant
from snapper.data.order_proposal_store import list_proposals
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp.oauth.scopes import INITIAL_OAUTH_SCOPE_CEILING
from snapper.mcp.oauth.scopes import SNAPPER_PROPOSE
from snapper.mcp.oauth.scopes import SNAPPER_TRADE
from snapper.mcp.oauth.scopes import TOOL_OAUTH_SCOPES
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.oauth.transport import oauth_tool_list
from tests.mcp import test_order_preview
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_order_preview import _NO_LIMITS
from tests.mcp.test_order_preview import _ORDER
from tests.mcp.test_order_preview import _call
from tests.mcp.test_order_preview import _written
from tests.mcp.test_tools import _build_server
from tests.mcp.test_tools import _make_claims

repo = test_order_preview.repo
_CLIENT = "client-1"
_TOOLS = ("propose_order", "list_order_proposals", "withdraw_order_proposal")


@dataclass(frozen=True, slots=True)
class _Desk:
    """An approved assistant with a real store and the preview's stubbed market."""

    repo: AsyncMock
    store: SQLAlchemyRepository
    claims: TokenClaims
    owner: str

    async def call(
        self, tool: str, arguments: JsonObject, price: Exception | None = None
    ) -> JsonObject:
        """Call a tool as the assistant."""
        return await _call(self.repo, tool, arguments, price=price, claims=self.claims)

    async def propose(self, **changes: str) -> JsonObject:
        """Propose the usual order and return the stored proposal."""
        arguments: JsonObject = {
            "order": _ORDER,
            "reason": "Breakout",
            "idempotency_key": str(uuid7()),
            **changes,
        }
        answer = await self.call("propose_order", arguments)
        assert answer["success"] is True, answer
        return cast(JsonObject, answer["details"])

    async def statuses(self) -> list[tuple[str, str]]:
        """Return ID and status of every proposal that the owner sees."""
        async with self.store.session() as session:
            rows = await list_proposals(session, self.owner)
            return [(row.public_id, row.status) for row in rows]


def _log_in(monkeypatch: pytest.MonkeyPatch, client: str | None) -> None:
    """Sign the assistant in through an OAuth client, or without one."""
    access = AccessToken(token="t", client_id=client, scopes=[]) if client else None
    monkeypatch.setattr(proposals, "get_access_token", lambda: access)


@pytest.fixture
async def desk(
    repo: AsyncMock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_Desk]:
    """Provide an assistant whose owner approved it."""
    store = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'proposals.db'}")
    await store.create_all()
    owner, user = str(uuid7()), str(uuid7())
    async with store.session() as session:
        session.add(
            OAuthGrant(
                owner_user_public_id=owner,
                delegate_user_public_id=user,
                client_id=_CLIENT,
                resource="https://snapper.test/api/mcp",
                scopes=[],
                operator_public_id=str(uuid7()),
                created_at=datetime.now(UTC),
            )
        )
        await session.commit()
    repo.session = store.session
    repo.get_user_trading_caps.return_value = _NO_LIMITS
    _log_in(monkeypatch, _CLIENT)
    named = [Permission.READ_ACCOUNT_STATE.value, Permission.PROPOSE_ORDERS.value]
    claims = _make_claims(user_public_id=user, permissions=named).model_copy(
        update={"permission_scope_version": 4}
    )
    yield _Desk(repo, store, claims, owner)
    await store.engine.dispose()


async def test_a_proposal_waits_for_the_owner_and_creates_no_order(desk: _Desk) -> None:
    """Store what the preview checked, and nothing else.

    Given: An assistant that its owner approved.
    When: It proposes an order that would be accepted now.
    Then: The owner has one waiting proposal for an hour with the price of that moment,
        and no plan or command was written.
    """
    shown = await desk.propose()

    async with desk.store.session() as session:
        (row,) = await list_proposals(session, desk.owner)
    assert (row.public_id, row.status, row.mode) == (
        shown["proposal_public_id"],
        "waiting",
        "paper",
    )
    assert (row.instrument, row.side, row.quantity, row.price) == ("BTC-USD", "buy", 2.0, 150.0)
    assert row.reference_price == pytest.approx(150)
    assert row.expires_at - row.created_at == proposals.PAPER_PROPOSAL_VALID_FOR
    assert shown["plan_public_id"] is None
    assert _written(desk.repo) == []


async def test_the_assistant_replaces_lists_and_withdraws_its_proposals(desk: _Desk) -> None:
    """Keep every version and tell the assistant what became of it.

    Given: A waiting proposal.
    When: The assistant replaces it, then withdraws the new one twice.
    Then: Both end as withdrawn, the list shows them, and the second time is refused.
    """
    old = str((await desk.propose())["proposal_public_id"])
    new = str((await desk.propose(replaces=old))["proposal_public_id"])
    arguments: JsonObject = {"proposal_public_id": new}

    first = await desk.call("withdraw_order_proposal", arguments)
    second = await desk.call("withdraw_order_proposal", arguments)
    listed = cast(JsonObject, (await desk.call("list_order_proposals", {}))["details"])

    assert first["success"] is True
    assert second["error_code"] == "proposal_not_waiting"
    shown = cast(list[JsonObject], listed["proposals"])
    assert [(p["proposal_public_id"], p["status"]) for p in shown] == [
        (new, "withdrawn"),
        (old, "withdrawn"),
    ]
    assert all(p["decided_at"] is not None for p in shown)


async def test_a_repeated_call_is_not_checked_again(desk: _Desk) -> None:
    """Give the lost answer again, even if the order would be refused by now.

    Given: A stored proposal, and a limit that has been reached since.
    When: The assistant repeats the call, and then uses the key for another order.
    Then: It gets the stored proposal, and the other order is refused.
    """
    stored = await desk.propose(idempotency_key="k")
    desk.repo.get_user_trading_caps.return_value = {**_NO_LIMITS, "max_open_orders": 3}

    assert await desk.propose(idempotency_key="k") == stored
    other: JsonObject = {"order": {**_ORDER, "side": "sell"}, "reason": "Breakout"}
    refused = await desk.call("propose_order", {**other, "idempotency_key": "k"})

    assert refused["error_code"] == "proposal_key_reused"
    assert await desk.statuses() == [(stored["proposal_public_id"], "waiting")]


@pytest.mark.parametrize(
    ("change", "limits", "reason", "code"),
    [
        ({}, {"max_open_orders": 3}, "Breakout", "order_would_be_refused"),
        ({"exchange": "kraken"}, {}, "Breakout", "live_preview_unavailable"),
        ({}, {}, " ", "proposal_reason_invalid"),
    ],
)
async def test_a_refused_order_is_not_proposed(
    desk: _Desk, change: JsonObject, limits: JsonObject, reason: str, code: str
) -> None:
    """Store only what would be accepted now.

    Given: An order over a limit, a live order or a proposal without a reason.
    When: The assistant proposes it.
    Then: It learns the code, and the owner sees nothing.
    """
    desk.repo.get_user_trading_caps.return_value = {**_NO_LIMITS, **limits}

    answer = await desk.call(
        "propose_order", {"order": {**_ORDER, **change}, "reason": reason, "idempotency_key": "k"}
    )

    assert (answer["success"], answer["error_code"]) == (False, code)
    assert await desk.statuses() == []


async def test_no_proposal_without_a_price(desk: _Desk) -> None:
    """Refuse an order whose value nobody knows, because the owner could not judge it.

    Given: No price for the instrument, and no limit that needs one.
    When: The assistant proposes an order.
    Then: It is refused.
    """
    missing = PriceUnavailableError("source-inst-1", "no_price", "none")
    answer = await desk.call(
        "propose_order", {"order": _ORDER, "reason": "Breakout", "idempotency_key": "k"}, missing
    )

    assert answer["error_code"] == "proposal_price_unavailable"
    assert await desk.statuses() == []


async def test_only_a_login_that_its_owner_still_approves_can_propose(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Need a client and an active grant.

    Given: A login without an OAuth client, one of another client, and a revoked grant.
    When: Each proposes an order.
    Then: Each is refused, and the owner sees nothing.
    """
    arguments: JsonObject = {"order": _ORDER, "reason": "Breakout", "idempotency_key": "k"}
    for client in (None, "client-2"):
        _log_in(monkeypatch, client)
        answer = await desk.call("propose_order", arguments)
        assert answer["error_code"] == "proposal_needs_oauth_login"
    _log_in(monkeypatch, _CLIENT)
    async with desk.store.session() as session:
        await session.execute(update(OAuthGrant).values(revoked_at=datetime.now(UTC)))
        await session.commit()

    answer = await desk.call("propose_order", arguments)

    assert answer["error_code"] == "proposal_needs_oauth_login"
    assert await desk.statuses() == []


async def test_a_login_without_the_permission_or_a_database_gets_no_answer(desk: _Desk) -> None:
    """Refuse the call itself.

    Given: A delegate without the permission, and a server that hasn't started.
    When: The tools are called.
    Then: Both fail as a tool error.
    """
    for tool in ("list_order_proposals", "withdraw_order_proposal"):
        arguments: JsonObject = (
            {"proposal_public_id": "x"} if tool == "withdraw_order_proposal" else {}
        )
        with pytest.raises(ToolError, match="may not use"):
            await _call(desk.repo, tool, arguments, claims=_make_claims())
    with pytest.raises(ToolError, match="not initialized"):
        await call_raw_tool(_build_server(None, None, desk.claims), "list_order_proposals", {})


def test_the_scope_never_trades_and_nobody_can_get_it_yet() -> None:
    """Keep the way closed until the owner can confirm.

    Given: The scopes of this release.
    When: The new scope is looked up.
    Then: It allows proposals only, and neither it nor trading can be granted.
    """
    assert permissions_for_oauth_scopes([SNAPPER_PROPOSE]) == {Permission.PROPOSE_ORDERS}
    assert not {SNAPPER_PROPOSE, SNAPPER_TRADE} & INITIAL_OAUTH_SCOPE_CEILING
    assert all(SNAPPER_PROPOSE in TOOL_OAUTH_SCOPES[tool] for tool in _TOOLS)


def test_the_catalog_says_that_proposing_changes_something() -> None:
    """Don't call a tool read-only that stores a row.

    Given: A login with every scope that proposing needs.
    When: It lists a proposing tool and a reading one.
    Then: The first keeps its own description, and the second is read-only.
    """
    writes = ToolAnnotations(read_only_hint=False)
    tools = [
        Tool(name=name, input_schema={"type": "object"}, annotations=writes)
        for name in ("propose_order", "unmapped_tool", "list_orders")
    ]
    scopes = sorted(TOOL_OAUTH_SCOPES["propose_order"])
    named = [Permission.READ_ORDERS.value, Permission.PROPOSE_ORDERS.value]
    claims = _make_claims(permissions=named).model_copy(update={"permission_scope_version": 4})
    listed = oauth_tool_list(
        tools, AccessToken(token="t", client_id=_CLIENT, scopes=scopes), claims
    )

    assert [tool.annotations and tool.annotations.read_only_hint for tool in listed] == [
        False,
        True,
    ]
