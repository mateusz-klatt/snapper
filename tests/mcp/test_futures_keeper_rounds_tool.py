"""Tests for the read-only MCP tool of the futures keeper rounds (#1420)."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from pathlib import Path
from typing import NamedTuple
from typing import cast
from uuid import uuid7

import pytest
from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import func
from sqlalchemy import select

from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.json_types import JsonObject
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp import futures_keeper_rounds
from snapper.mcp.futures_keeper_rounds import TOOL_NAME
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import TOOL_OAUTH_SCOPES
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.tool_catalog import MCP_TOOL_VISIBILITY_POLICY
from snapper.mcp.tools import register_mcp_tools
from tests.helpers.keeper_rounds import KEEPER_START
from tests.helpers.keeper_rounds import closed_strategy_round
from tests.helpers.keeper_rounds import open_operator_round
from tests.mcp.raw_dispatch import call_raw_tool


class _World(NamedTuple):
    """Two wallets with keeper rounds, one of them granted to an operator."""

    repo: SQLAlchemyRepository
    operator: str
    mine: str
    foreign: str


_FIXED_NOW = KEEPER_START + timedelta(hours=1)


class _FixedDateTime(datetime):
    """Return a fixed instant for ``now()`` so fixture trading days never age out."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        """Return the fixed clock in the requested timezone."""
        return _FIXED_NOW if tz is None else _FIXED_NOW.astimezone(tz)


@pytest.fixture(autouse=True)
def _fix_tool_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the MCP tool clock next to the synthetic keeper records."""
    monkeypatch.setattr(futures_keeper_rounds, "datetime", _FixedDateTime)


def _uuid() -> str:
    """Return a new UUID7 as text."""
    return str(uuid7())


def _grant(operator: str, wallet: str, instrument: str) -> WalletOperatorScopeGrant:
    """Let an operator use one instrument on one wallet."""
    return WalletOperatorScopeGrant(
        operator_public_id=operator,
        wallet_public_id=wallet,
        granted_by_user_public_id=_uuid(),
        scope_kind="instrument",
        instrument_public_id=instrument,
        underlying_public_id=None,
        timestamp=KEEPER_START,
        session_id=_uuid(),
        sequence_id=1,
    )


async def _seed_instrument(repo: SQLAlchemyRepository, operator: str, wallet: str) -> None:
    """Store one instrument and grant it to the operator on the wallet."""
    symbol, instrument = _uuid(), _uuid()
    async with repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol,
                    native_symbol="PF_XBTUSD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    created_at=KEEPER_START,
                    timestamp=KEEPER_START,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                Instrument(
                    public_id=instrument,
                    symbol_public_id=symbol,
                    exchange="kraken_futures",
                    source_exchange=None,
                    requires_ai_review=False,
                    timestamp=KEEPER_START,
                    session_id=_uuid(),
                    sequence_id=1,
                ),
                _grant(operator, wallet, instrument),
            ]
        )
        await session.commit()


@pytest.fixture
async def world(tmp_path: Path) -> _World:
    """Seed two wallets with one round each and grant the first one to an operator."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'rounds.db').as_posix()}")
    await repo.create_all()
    mine, foreign = [
        (await repo.create_wallet(label, None, False, _uuid(), 1, KEEPER_START))["public_id"]
        for label in ("Mine", "Foreign")
    ]
    seeded = _World(repo, _uuid(), mine, foreign)
    await _seed_instrument(repo, seeded.operator, mine)
    records = [
        *closed_strategy_round(KeeperScope(mine, "live", "BTC-USD-PERP")),
        *closed_strategy_round(KeeperScope(foreign, "live", "BTC-USD-PERP")),
    ]
    assert await store_records(repo, records) == len(records)
    return seeded


def _claims(
    world: _World, scopes: tuple[str, ...] = (SNAPPER_READ,), role: UserRole = UserRole.OPERATOR
) -> TokenClaims:
    """Build a login of the operator with the permissions of OAuth scopes."""
    now = int(datetime.now(UTC).timestamp())
    user = _uuid()
    permissions = permissions_for_oauth_scopes(scopes)
    if role == UserRole.ADMIN:
        permissions = permissions | {Permission.IMPERSONATE_OPERATOR}
    return TokenClaims(
        sub=user,
        username="assistant",
        role=role,
        permissions=sorted(item.value for item in permissions),
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=now + 3600,
        iat=now,
        jti="jti",
        sid="sid",
        user_public_id=user,
        operator_public_ids=[world.operator],
    )


def _server(repo: SQLAlchemyRepository | None, claims: TokenClaims) -> MCPServer[None]:
    """Build a server with every tool, as the MCP app does."""
    server: MCPServer[None] = MCPServer("rounds-test")
    register_mcp_tools(
        server,
        repository_getter=lambda: repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )
    return server


async def _call(
    repo: SQLAlchemyRepository | None,
    claims: TokenClaims,
    arguments: JsonObject | None = None,
    tool: str = TOOL_NAME,
) -> JsonObject:
    """Call a tool the way a client does and read the envelope."""
    result = await call_raw_tool(_server(repo, claims), tool, dict(arguments or {}))
    assert isinstance(result, CallToolResult)
    content = result.content[0]
    assert isinstance(content, TextContent)
    return cast(JsonObject, json.loads(content.text))


def _rounds(envelope: JsonObject) -> list[JsonObject]:
    """Return the rounds of a successful envelope."""
    assert envelope["success"] is True, envelope
    details = cast(JsonObject, envelope["details"])
    assert (details["source"], details["read_only"]) == ("futures_keeper", True)
    assert "cancel_order cannot cancel them" in str(details["note"])
    rounds = cast(list[JsonObject], details["rounds"])
    assert details["count"] == len(rounds)
    return rounds


async def test_tool_is_registered_read_only_with_the_rule_of_list_orders(world: _World) -> None:
    """The tool reads, and needs what ``list_orders`` needs.

    Given: The registered MCP tools.
    When: The catalog and the policies are read.
    Then: The tool is read-only and shares the permission and the OAuth scope of ``list_orders``.
    """
    tools = {tool.name: tool for tool in await _server(world.repo, _claims(world)).list_tools()}

    annotations = tools[TOOL_NAME].annotations
    assert annotations is not None
    assert (annotations.read_only_hint, annotations.destructive_hint) == (True, False)
    assert MCP_TOOL_VISIBILITY_POLICY[TOOL_NAME] == MCP_TOOL_VISIBILITY_POLICY["list_orders"]
    assert TOOL_OAUTH_SCOPES[TOOL_NAME] == TOOL_OAUTH_SCOPES["list_orders"] == {SNAPPER_READ}


async def test_operator_sees_only_its_wallets_and_nothing_is_written(world: _World) -> None:
    """An operator sees the rounds of its wallets, labeled as read-only loop rounds.

    Given: Rounds in a granted and in a foreign wallet.
    When: The operator lists the rounds.
    Then: Only the granted wallet's round comes, not cancelable, and nothing is written.
    """
    async with world.repo.session() as session:
        before = await session.scalar(select(func.count()).select_from(FuturesKeeperRecord))

    rounds = _rounds(await _call(world.repo, _claims(world)))

    assert [row["wallet_public_id"] for row in rounds] == [world.mine]
    assert (rounds[0]["source"], rounds[0]["cancelable"]) == ("futures_keeper", False)
    assert (rounds[0]["initiator"], rounds[0]["outcome"], rounds[0]["result_usd"]) == (
        "strategy",
        "closed",
        "0.0017",
    )
    assert (rounds[0]["funding_usd"], rounds[0]["funding_status"]) == (None, "unknown")
    assert rounds[0]["result_with_funding_usd"] is None
    async with world.repo.session() as session:
        assert await session.scalar(select(func.count()).select_from(FuturesKeeperRecord)) == before
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0


async def test_foreign_wallet_answers_like_list_orders(world: _World) -> None:
    """A wallet out of scope is not found, exactly like in ``list_orders``.

    Given: An operator who may not read the foreign wallet.
    When: It asks both tools for that wallet.
    Then: Both answer ``order_not_found``.
    """
    arguments: JsonObject = {"wallet_public_id": world.foreign}

    rounds = await _call(world.repo, _claims(world), arguments)
    orders = await _call(world.repo, _claims(world), arguments, "list_orders")

    assert rounds["success"] is orders["success"] is False
    assert rounds["error_code"] == orders["error_code"] == "order_not_found"


async def test_admin_sees_every_wallet(world: _World) -> None:
    """A login that may impersonate operators sees every wallet, like ``list_orders``.

    Given: An admin login.
    When: It lists the rounds, and then the rounds of one wallet.
    Then: It sees both wallets, and then only the asked one.
    """
    claims = _claims(world, role=UserRole.ADMIN)

    assert {row["wallet_public_id"] for row in _rounds(await _call(world.repo, claims))} == {
        world.mine,
        world.foreign,
    }
    only = _rounds(await _call(world.repo, claims, {"wallet_public_id": world.foreign}))
    assert [row["wallet_public_id"] for row in only] == [world.foreign]


async def test_login_without_the_read_scope_is_refused(world: _World) -> None:
    """Without ``read:orders`` there is no round, as for ``list_orders``.

    Given: A login whose OAuth scopes don't include ``snapper.read``.
    When: It calls the tool and ``list_orders``.
    Then: Both answer ``permission_denied``.
    """
    claims = _claims(world, scopes=())

    rounds = await _call(world.repo, claims)
    orders = await _call(world.repo, claims, tool="list_orders")

    assert rounds["error_code"] == orders["error_code"] == "permission_denied"


async def test_mode_filter_and_empty_answer(world: _World) -> None:
    """A filter that matches nothing answers an empty list.

    Given: Live rounds only, and later a rehearsal.
    When: The rehearsals are listed before and after it.
    Then: First nothing, then only the rehearsal.
    """
    claims = _claims(world)
    assert _rounds(await _call(world.repo, claims, {"mode": "dry_run"})) == []

    rehearsal = open_operator_round("dry_run", world.mine)
    assert await store_records(world.repo, rehearsal) == len(rehearsal)

    rows = _rounds(await _call(world.repo, claims, {"mode": "dry_run", "days": 366, "limit": 5}))
    assert [(row["mode"], row["initiator"]) for row in rows] == [("dry_run", "operator")]


@pytest.mark.parametrize("arguments", [{"days": 0}, {"days": 367}, {"limit": 0}, {"limit": 201}])
async def test_out_of_bounds_arguments_are_refused(world: _World, arguments: JsonObject) -> None:
    """A window or a limit out of bounds is refused.

    Given: An out-of-bounds argument.
    When: The tool is called.
    Then: It answers ``invalid_argument``.
    """
    envelope = await _call(world.repo, _claims(world), arguments)

    assert envelope["error_code"] == "invalid_argument"


async def test_before_startup_the_service_is_unavailable(world: _World) -> None:
    """Without a repository there is nothing to read.

    Given: A server before its startup.
    When: The tool is called.
    Then: It answers ``service_unavailable``.
    """
    envelope = await _call(None, _claims(world))

    assert envelope["error_code"] == "service_unavailable"
