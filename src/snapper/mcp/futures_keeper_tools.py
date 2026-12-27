"""MCP tools with which an assistant plays a test of the futures target keeper.

Everything here is a rehearsal. The mode of a request is always ``dry_run``, no argument can
change it, and the loop sends nothing to Kraken for it. A test with real money stays a command
of an operator on the host.

Only an OAuth login can use the tools, and only while the person who approved it may steer the
keeper themselves.
"""

import asyncio
import json
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import Literal

from loguru import logger
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations
from pydantic import ValidationError
from sqlalchemy import select

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.requests import describe_rehearsals
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.json_types import JsonObject
from snapper.data.models import OAuthGrant
from snapper.data.models import User
from snapper.data.repository import Repository
from snapper.data.repository import where_active_now
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.tool_catalog import is_mcp_tool_visible

type KeeperContractName = Literal["BTC-USD-PERP", "ETH-USD-PERP"]
type _Act = Callable[[KeeperDesk, str], Awaitable[CallToolResult]]

_OWNER_PATIENCE: Final[float] = 5.0
"""Longest wait in seconds for the look at the owner of a login."""


def _clock() -> datetime:
    """Return the current time."""
    return datetime.now(UTC)


def _annotations(*, is_reading: bool) -> ToolAnnotations:
    """Tell clients whether a tool changes something. None of them reaches Kraken."""
    return ToolAnnotations(
        read_only_hint=is_reading,
        destructive_hint=False,
        idempotent_hint=is_reading,
        open_world_hint=False,
    )


def _refused(code: str, message: str) -> CallToolResult:
    """Answer with a code and its explanation."""
    return to_call_tool_result(success=False, error_code=code, message=message, details={})


def _request(
    instrument: str, side: Literal["buy", "sell"] | None, size: str | None, asked_by: str
) -> KeeperRequest:
    """Build a played request. Its time is set when it is handed in."""
    document: JsonObject = {
        "instrument": instrument,
        "mode": "dry_run",
        "side": side,
        "size": size,
        "asked_at": _clock().isoformat(),
        "asked_by": asked_by,
    }
    return KeeperRequest.model_validate_json(json.dumps(document))


def _receipt(request: KeeperRequest, message: str) -> CallToolResult:
    """Answer with the request as it is stored."""
    is_test = request.side is not None
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=message,
        details=sanitize_output(
            {
                "instrument": request.instrument,
                "mode": request.mode,
                "side": request.side,
                "size": None if request.size is None else str(request.size),
                "asked_at": request.asked_at.isoformat(),
                "round_number": request.round_number if is_test else None,
                "begins_before": (
                    (request.asked_at + TEST_PATIENCE).isoformat() if is_test else None
                ),
            }
        ),
    )


async def _may_owner_steer(repo: Repository, claims: MCPOAuthAccessTokenClaims) -> bool:
    """Report whether the person who approved this login may steer the keeper right now."""
    async with asyncio.timeout(_OWNER_PATIENCE), repo.session() as session:
        role = await session.scalar(
            select(User.role)
            .join(OAuthGrant, OAuthGrant.owner_user_public_id == User.public_id)
            .where(
                OAuthGrant.public_id == claims.grant_id,
                OAuthGrant.revoked_at.is_(None),
                User.is_active.is_(True),
                *where_active_now(User),
            )
        )
    if role is None:
        return False
    return has_effective_permission(UserRole(role), None, None, Permission.RESET_LIVE_HALT)


async def _status(desk: KeeperDesk, _: str) -> CallToolResult:
    """Show what the settings and the records say about rehearsals."""
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Rehearsals of the futures target keeper.",
        details=sanitize_output(describe_rehearsals(await desk.read(), _clock())),
    )


@dataclass(frozen=True, slots=True)
class _Counter:
    """Runs a tool for the login of a call.

    Attributes:
        repository_getter: Returns the repository, or ``None`` before startup.
        settings_getter: Returns the settings, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """

    repository_getter: Callable[[], Repository | None]
    settings_getter: Callable[[], SettingsService | None]
    claims_getter: Callable[[], TokenClaims]

    async def answer(self, tool: str, act: _Act) -> CallToolResult:
        """Run one tool and turn a refusal into its code."""
        claims = self.claims_getter()
        if not isinstance(claims, MCPOAuthAccessTokenClaims) or not is_mcp_tool_visible(
            tool, claims
        ):
            raise ToolError(f"This login may not use {tool}.")
        repo, settings = self.repository_getter(), self.settings_getter()
        if repo is None or settings is None:
            raise ToolError("The server is not ready yet.")
        desk = KeeperDesk(KeeperTables(repo, settings), _clock, asyncio.sleep, logger.info)
        try:
            if not await _may_owner_steer(repo, claims):
                return _refused(
                    "futures_keeper_needs_admin",
                    "The person who approved this login must be an active administrator.",
                )
            return await act(desk, claims.user_public_id)
        except ValidationError as error:
            reasons = "; ".join(item["msg"] for item in error.errors())
            return _refused("invalid_argument", f"Nothing was asked for: {reasons}")
        except KeeperRequestUnknownError as error:
            return _refused("futures_request_unknown", str(error))
        except KeeperRequestError as error:
            return _refused("futures_request_refused", str(error))
        except TimeoutError as error:
            raise ToolError("The database is too slow. Nothing was asked for.") from error


def register_futures_keeper_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    settings_getter: Callable[[], SettingsService | None],
    claims_getter: Callable[[], TokenClaims],
) -> None:
    """Register the three tools for played tests of the futures target keeper.

    Args:
        mcp_server: Server that gets the tools.
        repository_getter: Returns the repository, or ``None`` before startup.
        settings_getter: Returns the settings, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
    """
    counter = _Counter(repository_getter, settings_getter, claims_getter)

    @mcp_server.tool(annotations=_annotations(is_reading=True))
    async def get_futures_keeper() -> CallToolResult:
        """Show what the futures target keeper plays, and what became of a test.

        It shows rehearsals only, nothing about real money. The keeper looks at requests
        every few seconds to minutes, so a test needs a moment to appear.

        Returns:
            Envelope with ``is_rehearsing`` (tests are only possible while it is true),
            ``targets``, ``last_rehearsal`` and ``contracts``. The ``open`` rounds of a
            contract show side, size and ``ends_at``, and ``is_test`` tells a test from the
            strategy. ``result_usd`` is played money.
        """
        return await counter.answer("get_futures_keeper", _status)

    @mcp_server.tool(annotations=_annotations(is_reading=False))
    async def start_futures_test(
        instrument: KeeperContractName, side: Literal["buy", "sell"], size: str
    ) -> CallToolResult:
        """Play a small test position in a Kraken perpetual. No real order is sent.

        The futures keeper plays the test with real prices and ends it after 60 minutes, or
        earlier with ``end_futures_test``. The answer only says that the test is asked for.
        It begins within five minutes or not at all: look at ``get_futures_keeper``.

        Refused while the switch isn't ``dry_run``, while something is open or asked for,
        after the loss limit, and from 80 minutes before the strategy may open a position.

        Args:
            instrument: ``BTC-USD-PERP`` or ``ETH-USD-PERP``.
            side: ``buy`` for a long position, ``sell`` for a short one.
            size: Size in BTC or ETH as text, for example ``0.005``. The plan of the contract
                can only lower it.

        Returns:
            Envelope with the request, its ``round_number`` and ``begins_before``.
            ``futures_request_refused`` means that nothing was asked for.
            After ``futures_request_unknown`` look at ``get_futures_keeper`` before you ask
            again.
        """

        async def act(desk: KeeperDesk, asked_by: str) -> CallToolResult:
            """Hand the test in."""
            stored = await desk.hand_in_test(_request(instrument, side, size, asked_by))
            return _receipt(stored, "The played test is asked for. It hasn't begun yet.")

        return await counter.answer("start_futures_test", act)

    @mcp_server.tool(annotations=_annotations(is_reading=False))
    async def end_futures_test(instrument: KeeperContractName) -> CallToolResult:
        """End a played test before its 60 minutes are over. No real order is sent.

        It never ends a position of the strategy. The answer only says that the end is asked
        for: look at ``get_futures_keeper`` to see it.

        Args:
            instrument: ``BTC-USD-PERP`` or ``ETH-USD-PERP``.

        Returns:
            Envelope with the request, or ``futures_request_refused`` with the reason.
        """

        async def act(desk: KeeperDesk, asked_by: str) -> CallToolResult:
            """Hand the end in."""
            stored = await desk.hand_in_end(_request(instrument, None, None, asked_by))
            return _receipt(stored, "The end of the played test is asked for.")

        return await counter.answer("end_futures_test", act)
