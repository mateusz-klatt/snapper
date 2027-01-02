"""Read-only MCP tool for the rounds of the futures target keeper.

The futures loop keeps its own journal and creates no trade commands, so ``list_orders``
doesn't show what it traded. ``list_futures_keeper_rounds`` shows it, one row per round.
It only reads. A round is no order of ``list_orders``: ``cancel_order`` can't reach it, and
every row says so with ``source="futures_keeper"`` and ``cancelable=false``.

The tool admits exactly the callers that ``list_orders`` admits: the permission
``read:orders`` (OAuth scope ``snapper.read``), and the wallets of the trade plane that
:func:`snapper.mcp.tools._resolve_target_wallets_for_mcp` resolves for ``list_orders``.
That resolver is handed in, so both tools always share one rule.
"""

from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import Literal
from typing import Protocol

from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations

from snapper.api.schemas.futures_keeper_rounds import FuturesKeeperRound
from snapper.application.futures_keeper.round_view import KeeperRoundQuery
from snapper.application.futures_keeper.round_view import list_keeper_rounds
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.tool_catalog import is_mcp_tool_visible

TOOL_NAME: Final[str] = "list_futures_keeper_rounds"
_MAX_DAYS: Final[int] = 366
_MAX_LIMIT: Final[int] = 200
_NOTE: Final[str] = (
    "Read-only rounds of the futures loop. They are not in list_orders, "
    "and cancel_order cannot cancel them."
)


class WalletResolver(Protocol):
    """Resolves the wallets of a caller the way ``list_orders`` does."""

    async def __call__(
        self, *, claims: TokenClaims, repo: Repository, wallet_public_id: str | None
    ) -> tuple[list[str] | None, bool]:
        """Return the wallets, None for all, and whether the asked wallet is out of scope.

        Args:
            claims: Claims of the caller.
            repo: Repository of the call.
            wallet_public_id: Wallet that the caller asked for, or None.

        Returns:
            The wallets and the scope violation flag.
        """
        ...


def _refused(code: str, message: str, details: JsonObject | None = None) -> CallToolResult:
    """Answer with an error code and its explanation."""
    return to_call_tool_result(success=False, error_code=code, message=message, details=details)


def _check_arguments(days: int, limit: int) -> CallToolResult | None:
    """Refuse a window or a limit out of bounds."""
    if not 1 <= days <= _MAX_DAYS or not 1 <= limit <= _MAX_LIMIT:
        return _refused(
            "invalid_argument",
            f"days must be 1 to {_MAX_DAYS} and limit 1 to {_MAX_LIMIT}.",
            {"days": days, "limit": limit},
        )
    return None


def register_futures_keeper_round_tool(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    wallet_resolver: WalletResolver,
) -> None:
    """Register the read-only list of futures keeper rounds.

    Args:
        mcp_server: Server that gets the tool.
        repository_getter: Returns the repository, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
        wallet_resolver: The wallet resolver of ``list_orders``.
    """

    @mcp_server.tool(
        annotations=ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
        )
    )
    async def list_futures_keeper_rounds(
        wallet_public_id: str | None = None,
        mode: Literal["live", "dry_run"] | None = None,
        days: int = 30,
        limit: int = 50,
    ) -> CallToolResult:
        """List the rounds of the futures loop (Kraken Futures). Read only.

        The futures target keeper trades with its own orders and journal, so its orders are
        not in ``list_orders``. Each row is one round, from its opening order to its end.
        A round is no manual order: ``cancel_order`` can't cancel it.

        Amounts are exact decimal text in USD. ``null`` means unknown, never zero.
        ``initiator`` is ``strategy`` for round 0 of a day and ``operator`` for a test that an
        operator started. ``result_usd`` is the profit after fees without funding. It is
        ``null`` while ``outcome`` is ``in_progress`` or ``unknown``. ``fee_source`` is
        ``estimated`` while an execution carries the assumed taker fee, and then the result
        is estimated too.

        ``funding_usd`` is the funding that Kraken itself has booked, above zero when it was
        received. ``result_with_funding_usd`` is the result after fees and funding, ``null``
        until ``funding_status`` is ``complete``. The status is ``partial`` while the round is
        open or a booking can be missing, ``unassigned`` when somebody else traded the
        contract, ``unknown`` before the first reading, and ``none`` for a rehearsal or a
        round that never opened.

        Args:
            wallet_public_id: Only this wallet. A wallet out of scope answers
                ``order_not_found``, like ``list_orders``.
            mode: ``live`` (real money) or ``dry_run`` (rehearsal), or both when omitted.
            days: How many days back a round may have begun, 1 to 366. Default 30.
            limit: Most rounds, 1 to 200. Default 50, newest first.

        Returns:
            Envelope with ``details.rounds``, ``details.count``, ``details.source``
            (``futures_keeper``), ``details.read_only`` (true) and ``details.note``.
        """
        claims = claims_getter()
        if not is_mcp_tool_visible(TOOL_NAME, claims):
            return _refused(
                "permission_denied",
                f"Tool requires permission '{Permission.READ_ORDERS.value}' which is not "
                f"granted to this '{claims.role.value}' token.",
                {},
            )
        invalid = _check_arguments(days, limit)
        if invalid is not None:
            return invalid
        repo = repository_getter()
        if repo is None:
            return _refused("service_unavailable", "The server is still starting.", {})
        wallets, out_of_scope = await wallet_resolver(
            claims=claims, repo=repo, wallet_public_id=wallet_public_id
        )
        if out_of_scope:
            return _refused(
                "order_not_found",
                "No futures keeper rounds found for the given filters.",
                sanitize_output({"wallet_public_id": wallet_public_id}),
            )
        now = datetime.now(UTC)
        rounds = await list_keeper_rounds(repo, KeeperRoundQuery(wallets, now, days, limit, mode))
        rows = [FuturesKeeperRound(**asdict(item)).model_dump(mode="json") for item in rounds]
        return to_call_tool_result(
            success=True,
            error_code=None,
            message=f"Returned {len(rows)} futures keeper rounds.",
            details=sanitize_output(
                {
                    "source": "futures_keeper",
                    "read_only": True,
                    "note": _NOTE,
                    "rounds": rows,
                    "count": len(rows),
                }
            ),
        )
