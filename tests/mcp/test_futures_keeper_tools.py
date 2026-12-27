"""An assistant plays tests of the futures keeper, and nothing real comes out of it."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from typing import override
from uuid import uuid7

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import update

import snapper.mcp.futures_keeper_tools as tools
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from snapper.data.models import OAuthGrant
from snapper.data.models import User
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.mcp.oauth.scopes import SNAPPER_FUTURES
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import SNAPPER_TRADE
from snapper.mcp.server import PermissionAwareMCPServer
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_tools import _make_claims

_TEST: JsonObject = {"instrument": ETH, "side": "sell", "size": "0.005"}
_END: JsonObject = {"instrument": ETH}


class _Settings(FakeSettings):
    """Settings in memory with the comparison of the real service."""

    @override
    async def replace_futures_keeper_rehearsal(
        self, value: JsonValue, expected: JsonValue, updated_by: str
    ) -> bool:
        """Store the request if the expected one is still there."""
        if self.values.get(FUTURES_KEEPER_REHEARSAL) != expected:
            return False
        await self.update_setting(FUTURES_KEEPER_REHEARSAL, value, updated_by=updated_by)
        return True


@dataclass(slots=True)
class _Desk:
    """An approved assistant with a real database and settings in memory."""

    repo: SQLAlchemyRepository
    settings: _Settings
    clock: FakeClock
    claims: TokenClaims
    is_ready: bool = True

    async def call(self, tool: str, arguments: JsonObject | None = None) -> JsonObject:
        """Call a tool as the assistant and return its envelope."""
        server = PermissionAwareMCPServer("futures-keeper-test")
        tools.register_futures_keeper_tools(
            server,
            repository_getter=lambda: self.repo,
            settings_getter=lambda: self.settings if self.is_ready else None,
            claims_getter=lambda: self.claims,
        )
        result = cast(CallToolResult, await call_raw_tool(server, tool, arguments or {}))
        (content,) = result.content
        assert isinstance(content, TextContent)
        answer = cast(JsonObject, json.loads(content.text))
        assert result.is_error is not answer["success"]
        return answer

    async def change_owner(self, **values: str | bool) -> None:
        """Change the person who approved the login."""
        async with self.repo.session() as session:
            await session.execute(update(User).values(**values))
            await session.commit()

    async def play(self, round_number: int, mode: KeeperMode = "dry_run") -> None:
        """Store an open round, as the loop does."""
        order = KeeperOrder(scope_of(mode=mode), at("12:00").date(), round_number, "open", 1)
        moment, side = self.clock.now, TradeSideEnum.BUY
        await KeeperTables(self.repo, self.settings).save(
            [
                KeeperRecord(order, SENT, side, LOT, moment, PRICE, ends_at=at("15:00")),
                KeeperRecord(order, ACCEPTED, side, LOT, moment, PRICE),
            ]
        )


def _login(user: str, grant: str, *scopes: str) -> MCPOAuthAccessTokenClaims:
    """Return the claims of an OAuth login with some scopes."""
    return MCPOAuthAccessTokenClaims(
        **_make_claims(user_public_id=user, permissions=[]).model_dump(),
        iss="https://snapper.test",
        aud="https://snapper.test/api/mcp",
        scope=" ".join(scopes),
        client_id="client-1",
        nbf=0,
        grant_id=grant,
        token_use="mcp_oauth_access",
    )


@pytest.fixture
async def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Desk]:
    """Provide an assistant of an administrator, with rehearsals switched on."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'keeper.db').as_posix()}")
    await repo.create_all()
    owner, user, grant, now = str(uuid7()), str(uuid7()), str(uuid7()), datetime.now(UTC)
    async with repo.session() as session:
        session.add(
            User(
                public_id=owner,
                username="owner",
                password_hash="x",
                role=UserRole.ADMIN.value,
                created_at=now,
                timestamp=now,
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        session.add(
            OAuthGrant(
                public_id=grant,
                owner_user_public_id=owner,
                delegate_user_public_id=user,
                client_id="client-1",
                resource="https://snapper.test/api/mcp",
                scopes=[SNAPPER_READ, SNAPPER_FUTURES],
                operator_public_id=str(uuid7()),
                created_at=now,
            )
        )
        await session.commit()
    settings = _Settings()
    settings.values = {FUTURES_KEEPER_SWITCH: "dry_run", FUTURES_KEEPER_TARGETS: {ETH: TARGET}}
    clock = FakeClock(at("12:00"))
    monkeypatch.setattr(tools, "_clock", clock)
    yield _Desk(repo, settings, clock, _login(user, grant, SNAPPER_READ, SNAPPER_FUTURES))
    await repo.engine.dispose()


async def test_a_test_is_only_asked_for_and_only_played(desk: _Desk) -> None:
    """Store a request for a rehearsal in the name of the assistant.

    Given: An assistant that an administrator approved, and rehearsals switched on.
    When: It asks for a test.
    Then: It gets a receipt at once, and the stored request says dry_run and who asked.
    """
    answer = await desk.call("start_futures_test", _TEST)

    shown = cast(JsonObject, answer["details"])
    stored = cast(JsonObject, desk.settings.values[FUTURES_KEEPER_REHEARSAL])
    assert answer["success"] is True
    assert (stored["mode"], stored["side"], stored["size"]) == ("dry_run", "sell", "0.005")
    assert stored["asked_by"] == desk.claims.user_public_id
    assert shown["mode"] == "dry_run"
    assert shown["asked_at"] == at("12:00").isoformat()
    assert shown["begins_before"] == at("12:05").isoformat()
    assert shown["round_number"] == 1 + 11 * 3600


async def test_a_second_test_is_refused_while_the_first_waits(desk: _Desk) -> None:
    """Make a repeated call harmless.

    Given: A test that the loop hasn't seen yet.
    When: The assistant asks again.
    Then: Nothing is asked for a second time.
    """
    await desk.call("start_futures_test", _TEST)
    stored = desk.settings.values[FUTURES_KEEPER_REHEARSAL]
    desk.clock.move_to("12:01")

    answer = await desk.call("start_futures_test", _TEST)

    assert answer["error_code"] == "futures_request_refused"
    assert desk.settings.values[FUTURES_KEEPER_REHEARSAL] == stored


@pytest.mark.parametrize(("round_number", "is_test"), [(7, True), (0, False)])
async def test_only_a_test_can_be_ended(desk: _Desk, round_number: int, is_test: bool) -> None:
    """Leave the rounds of the strategy alone.

    Given: An open played round, either a test or the strategy's.
    When: The assistant looks at it and asks for its end.
    Then: It sees which one it is, and only the end of a test is asked for.
    """
    await desk.play(round_number)

    seen = str((await desk.call("get_futures_keeper"))["details"])
    answer = await desk.call("end_futures_test", _END)

    assert f"'is_test': {is_test}" in seen
    assert answer["success"] is is_test
    if is_test:
        shown = cast(JsonObject, answer["details"])
        assert (shown["side"], shown["size"]) == (None, None)
        assert (shown["round_number"], shown["begins_before"]) == (None, None)
    else:
        assert "belongs to the strategy" in str(answer["message"])
        assert FUTURES_KEEPER_REHEARSAL not in desk.settings.values


@pytest.mark.parametrize("switch", ["off", "dry_run", "on"])
async def test_nothing_about_real_money_is_shown(desk: _Desk, switch: str) -> None:
    """Show only what the consent page promises.

    Given: A request and an open round with real money, next to a played round.
    When: The assistant looks at the keeper.
    Then: It sees the played round and no trace of the request, the round or the wallet.
    """
    live_request = _END | {
        "mode": "live",
        "side": "buy",
        "size": "0.001",
        "asked_at": at("11:00").isoformat(),
        "asked_by": "the-operator",
    }
    desk.settings.values |= {FUTURES_KEEPER_SWITCH: switch, FUTURES_KEEPER_REQUEST: live_request}
    await desk.play(8, "live")
    await desk.play(7)

    answer = await desk.call("get_futures_keeper")

    shown = cast(JsonObject, answer["details"])
    (contract,) = cast(list[JsonObject], shown["contracts"])
    (played,) = cast(list[JsonObject], contract["open"])
    assert set(shown) == {"is_rehearsing", "targets", "last_rehearsal", "contracts"}
    assert shown["is_rehearsing"] is (switch == "dry_run")
    assert shown["last_rehearsal"] is None
    assert (contract["mode"], contract["rounds"], played["round_number"]) == ("dry_run", 1, 7)
    seen = json.dumps(answer)
    assert not [word for word in ("the-operator", "live", WALLET) if word in seen]


@pytest.mark.parametrize("size", ["0", "-1", "NaN", "much"])
async def test_a_size_that_makes_no_sense_is_refused(desk: _Desk, size: str) -> None:
    """Explain a wrong size instead of failing.

    Given: A size that isn't a positive number.
    When: The assistant asks for a test with it.
    Then: The answer is a refusal, and nothing is stored.
    """
    answer = await desk.call("start_futures_test", {**_TEST, "size": size})

    assert answer["error_code"] == "invalid_argument"
    assert FUTURES_KEEPER_REHEARSAL not in desk.settings.values


async def test_a_write_without_an_answer_is_unknown(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell a lost answer from a refusal.

    Given: A database that breaks during the write.
    When: The assistant asks for a test.
    Then: The code says that nobody knows whether it is stored.
    """

    async def break_down(_: JsonValue, __: JsonValue, updated_by: str) -> bool:
        """Lose the connection."""
        raise ConnectionError(updated_by)

    monkeypatch.setattr(desk.settings, "replace_futures_keeper_rehearsal", break_down)

    answer = await desk.call("start_futures_test", _TEST)

    assert answer["error_code"] == "futures_request_unknown"


@pytest.mark.parametrize("change", ["role", "inactive", "revoked"])
async def test_the_owner_must_still_be_allowed_to_steer(desk: _Desk, change: str) -> None:
    """Give the assistant no more than its owner has right now.

    Given: An owner who lost the role or the account, or who took the approval back.
    When: The assistant uses any of the tools.
    Then: Each is refused, and nothing is stored.
    """
    if change == "role":
        await desk.change_owner(role=UserRole.VIEWER.value)
    if change == "inactive":
        await desk.change_owner(is_active=False)
    if change == "revoked":
        async with desk.repo.session() as session:
            await session.execute(update(OAuthGrant).values(revoked_at=datetime.now(UTC)))
            await session.commit()

    answers = [
        await desk.call("get_futures_keeper"),
        await desk.call("start_futures_test", _TEST),
        await desk.call("end_futures_test", _END),
    ]

    assert {answer["error_code"] for answer in answers} == {"futures_keeper_needs_admin"}
    assert FUTURES_KEEPER_REHEARSAL not in desk.settings.values


async def test_no_other_login_can_use_the_tools(desk: _Desk) -> None:
    """Keep the scope apart from the one for orders and from every role.

    Given: An OAuth login that may trade but not play, and an administrator's plain token.
    When: They ask for a test.
    Then: Both are turned away.
    """
    others = [
        _login(str(uuid7()), str(uuid7()), SNAPPER_READ, SNAPPER_TRADE),
        _make_claims(role=UserRole.ADMIN),
    ]
    for claims in others:
        desk.claims = claims
        with pytest.raises(ToolError, match="may not use start_futures_test"):
            await desk.call("start_futures_test", _TEST)


async def test_a_server_that_is_not_ready_asks_for_nothing(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail clearly before startup and while the database is too slow.

    Given: A server without settings, and later a database that answers too late.
    When: The assistant looks at the keeper.
    Then: Both calls fail with the reason.
    """
    desk.is_ready = False
    with pytest.raises(ToolError, match="not ready"):
        await desk.call("get_futures_keeper")
    desk.is_ready = True

    async def dawdle(_: SQLAlchemyRepository, claims: MCPOAuthAccessTokenClaims) -> bool:
        """Take too long."""
        async with asyncio.timeout(0):
            await asyncio.sleep(1)
        return bool(claims)

    monkeypatch.setattr(tools, "_may_owner_steer", dawdle)
    with pytest.raises(ToolError, match="too slow"):
        await desk.call("get_futures_keeper")


async def test_the_real_settings_compare_before_they_store(tmp_path: Path) -> None:
    """Store a request only over the one that the caller has seen.

    Given: The real settings service on an empty database.
    When: One request is stored, a second one expects the empty state, and a third one
        expects the first.
    Then: The second changes nothing and the third is stored.
    """
    url = f"sqlite+aiosqlite:///{(tmp_path / 'settings.db').as_posix()}"
    SettingsService.clear_instance()
    service = SettingsService(url, "tcp://127.0.0.1:1")
    repo = get_repository(url)
    await repo.create_all()
    tables = KeeperTables(repo, service)
    request = tools._request(ETH, None, None, "third")
    first: JsonObject = {"asked_by": "first"}
    try:
        assert await service.replace_futures_keeper_rehearsal(first, None, "first")
        assert not await tables.replace_rehearsal(request, None)
        assert await service.get_setting_fresh(FUTURES_KEEPER_REHEARSAL) == first
        assert await tables.replace_rehearsal(request, first)
        stored = await service.get_setting_fresh(FUTURES_KEEPER_REHEARSAL)
        assert stored == request.document
    finally:
        await repo.engine.dispose()
        SettingsService.clear_instance()
