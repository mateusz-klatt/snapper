"""MCP tools with which an assistant proposes orders that only the owner can turn into real ones.

None of them creates a plan or a command. A proposal is a row that waits for the owner.
Only an OAuth login can use them, because its grant says which person approved it.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Literal
from typing import cast

from mcp.server import MCPServer
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from mcp.types import TextContent
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.core.order_numbers import OrderLeverage
from snapper.core.order_numbers import PositiveOrderNumber
from snapper.core.order_proposal import NewProposal
from snapper.core.order_proposal import ProposalRefusedError
from snapper.core.order_proposal import ProposedOrder
from snapper.core.order_proposal import Proposer
from snapper.data.models import OAuthGrant
from snapper.data.models import OrderProposal
from snapper.data.order_proposal_store import list_proposals
from snapper.data.order_proposal_store import store_proposal
from snapper.data.order_proposal_store import withdraw_proposal
from snapper.data.repository import Repository
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output
from snapper.mcp.tool_catalog import is_mcp_tool_visible

PAPER_PROPOSAL_VALID_FOR: Final[timedelta] = timedelta(minutes=60)

_REFUSALS: Final[dict[str, str]] = {
    "proposal_reason_invalid": "Give a reason of 1 to 500 characters.",
    "proposal_not_waiting": "No waiting proposal of this login has this ID.",
    "too_many_waiting_proposals": "Too many proposals wait already. Withdraw one first.",
    "proposal_price_unavailable": "There is no price for this instrument now. Try again later.",
    "proposal_needs_oauth_login": "Only an assistant that its owner approved can use this.",
}


class PaperOrderPreview(BaseModel):
    """Order that ``preview_order`` checks, with the fields of ``submit_manual_order``."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    exchange: str = Field(description="Only 'paper'. Live orders can't be previewed yet.")
    instrument: str = Field(description="Native symbol of the instrument.")
    instrument_public_id: str = Field(description="Its ID, from get_order_instrument.")
    side: Literal["buy", "sell"]
    order_type: str = Field(description="market, limit, stop or stop_limit.")
    quantity: PositiveOrderNumber = Field(description="Size in units of the instrument.")
    wallet_public_id: str = Field(description="Paper wallet the order would use.")
    price: PositiveOrderNumber | None = Field(
        None, description="Limit price, for limit and stop_limit only."
    )
    stop_price: PositiveOrderNumber | None = Field(
        None, description="Trigger price, for stop and stop_limit only."
    )
    leverage: OrderLeverage | None = Field(None, description="Leverage, if any.")
    post_only: bool = Field(False, description="Ask for a maker order. Paper ignores it.")
    reduce_only: bool = Field(False, description="Ask for a closing order. Paper ignores it.")


type OrderPreview = Callable[[TokenClaims, PaperOrderPreview], Awaitable[CallToolResult]]


@dataclass(frozen=True, slots=True)
class OrderWish:
    """What the assistant asked for, in its own words.

    Attributes:
        order: The order.
        reason: Why the assistant proposes it.
        replaces: ID of the proposal that it replaces, or None.
    """

    order: PaperOrderPreview
    reason: str
    replaces: str | None


class _CheckedOrder(BaseModel):
    """What ``preview_order`` says in its details, as far as a proposal needs it."""

    checked_at: datetime
    wallet_public_id: str
    exchange: str
    instrument: str
    instrument_public_id: str
    value_usd: float | None


class _Preview(BaseModel):
    """The answer of ``preview_order``."""

    details: JsonObject


def _annotations(*, is_reading: bool) -> ToolAnnotations:
    """Tell clients whether a tool changes the list of proposals. None of them trades."""
    return ToolAnnotations(
        read_only_hint=is_reading,
        destructive_hint=False,
        idempotent_hint=is_reading,
        open_world_hint=False,
    )


def _refused(code: str) -> CallToolResult:
    """Answer with a fixed code and its explanation."""
    return to_call_tool_result(success=False, error_code=code, message=_REFUSALS[code], details={})


def _proposer(tool: str, claims: TokenClaims) -> Proposer:
    """Name the assistant of this call.

    Args:
        tool: Name of the called tool.
        claims: Claims of the authenticated caller.

    Returns:
        The user of the login and its OAuth client.

    Raises:
        ToolError: This login may not use the tool.
        ProposalRefusedError: It is no OAuth login.
    """
    if not is_mcp_tool_visible(tool, claims):
        raise ToolError(f"This login may not use {tool}.")
    access = get_access_token()
    if access is None:
        raise ProposalRefusedError("proposal_needs_oauth_login")
    return Proposer(user_public_id=claims.user_public_id, client_id=access.client_id)


async def _owner_of(session: AsyncSession, proposer: Proposer) -> str:
    """Return the person who approved this login and who decides its proposals."""
    owner = await session.scalar(
        select(OAuthGrant.owner_user_public_id).where(
            OAuthGrant.delegate_user_public_id == proposer.user_public_id,
            OAuthGrant.client_id == proposer.client_id,
            OAuthGrant.revoked_at.is_(None),
        )
    )
    if owner is None:
        raise ProposalRefusedError("proposal_needs_oauth_login")
    return owner


def _describe(row: OrderProposal) -> JsonObject:
    """Show a proposal to the assistant that made it."""
    return {
        "proposal_public_id": row.public_id,
        "status": row.status,
        "refusal_code": row.refusal_code,
        "created_at": row.created_at.astimezone(UTC).isoformat(),
        "expires_at": row.expires_at.astimezone(UTC).isoformat(),
        "decided_at": row.decided_at.astimezone(UTC).isoformat() if row.decided_at else None,
        "plan_public_id": row.plan_public_id,
        "mode": row.mode,
        "wallet_public_id": row.wallet_public_id,
        "exchange": row.exchange,
        "instrument": row.instrument,
        "side": row.side,
        "order_type": row.order_type,
        "quantity": row.quantity,
        "price": row.price,
        "stop_price": row.stop_price,
        "leverage": row.leverage,
        "reduce_only": row.reduce_only,
        "post_only": row.post_only,
        "reason": row.reason,
    }


def _checked_order(preview: CallToolResult) -> _CheckedOrder | CallToolResult:
    """Read the order that the preview accepted, or return the refusal for the assistant."""
    if preview.is_error:
        return preview
    details = _Preview.model_validate_json(cast(TextContent, preview.content[0]).text).details
    if details["would_be_accepted"] is not True:
        return to_call_tool_result(
            success=False,
            error_code="order_would_be_refused",
            message="A limit would refuse this order now, so it was not proposed.",
            details=details,
        )
    return _CheckedOrder.model_validate(details)


async def _propose(
    repo: Repository, proposer: Proposer, checked: _CheckedOrder, wish: OrderWish
) -> CallToolResult:
    """Store a checked order as a proposal for the owner of the login."""
    if checked.value_usd is None:
        raise ProposalRefusedError("proposal_price_unavailable")
    async with repo.session() as session:
        row = await store_proposal(
            session,
            NewProposal(
                order=ProposedOrder(
                    wallet_public_id=checked.wallet_public_id,
                    exchange=checked.exchange,
                    instrument=checked.instrument,
                    instrument_public_id=checked.instrument_public_id,
                    mode="paper",
                    side=wish.order.side,
                    order_type=wish.order.order_type,
                    quantity=wish.order.quantity,
                    price=wish.order.price,
                    stop_price=wish.order.stop_price,
                    leverage=wish.order.leverage,
                    reduce_only=wish.order.reduce_only,
                    post_only=wish.order.post_only,
                ),
                proposer=proposer,
                owner_user_public_id=await _owner_of(session, proposer),
                reason=wish.reason,
                reference_price=checked.value_usd / wish.order.quantity,
                reference_price_at=checked.checked_at,
                valid_for=PAPER_PROPOSAL_VALID_FOR,
                replaces=wish.replaces,
            ),
        )
        details = _describe(row)
        await session.commit()
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Stored. No order exists until the owner confirms this proposal.",
        details=sanitize_output(details),
    )


async def _list(repo: Repository, proposer: Proposer) -> CallToolResult:
    """List the proposals of this login."""
    async with repo.session() as session:
        proposals = [_describe(row) for row in await list_proposals(session, proposer)]
        await session.commit()
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=f"{len(proposals)} proposals.",
        details=sanitize_output({"proposals": list(proposals)}),
    )


async def _withdraw(repo: Repository, proposer: Proposer, public_id: str) -> CallToolResult:
    """Withdraw one waiting proposal of this login."""
    async with repo.session() as session:
        is_withdrawn = await withdraw_proposal(session, public_id, proposer)
        await session.commit()
    if not is_withdrawn:
        raise ProposalRefusedError("proposal_not_waiting")
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Withdrawn. The owner can't confirm this proposal any more.",
        details=sanitize_output({"proposal_public_id": public_id, "status": "withdrawn"}),
    )


def register_order_proposal_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    preview: OrderPreview,
) -> None:
    """Register the three tools of an assistant that proposes orders.

    Args:
        mcp_server: Server that gets the tools.
        repository_getter: Returns the repository, or ``None`` before startup.
        claims_getter: Returns the claims of the authenticated caller.
        preview: Check that a proposal has to pass first.
    """

    async def answer(
        tool: str, act: Callable[[Repository, Proposer], Awaitable[CallToolResult]]
    ) -> CallToolResult:
        """Run one tool for the assistant of this call and turn a refusal into its code."""
        try:
            proposer = _proposer(tool, claims_getter())
            repo = repository_getter()
            if repo is None:
                raise ToolError("Repository not initialized.")
            return await act(repo, proposer)
        except ProposalRefusedError as refusal:
            return _refused(refusal.code)

    @mcp_server.tool(annotations=_annotations(is_reading=False))
    async def propose_order(
        order: PaperOrderPreview, reason: str, replaces: str | None = None
    ) -> CallToolResult:
        """Propose a paper order to the owner. It creates no order.

        The order is checked like in ``preview_order`` and stored only if it would be
        accepted now. The owner can confirm it for 60 minutes, and it is checked again then.
        At most 5 proposals wait at once. A proposal can't be changed, only replaced.

        Args:
            order: The order to propose.
            reason: Why, in 1 to 500 characters. The owner reads it as your words.
            replaces: ID of your waiting proposal that this one replaces, if any.

        Returns:
            Envelope with the stored proposal, its ``proposal_public_id`` and
            ``expires_at``, or the code of the refusal.
        """

        async def act(repo: Repository, proposer: Proposer) -> CallToolResult:
            """Check the order and store the proposal."""
            checked = _checked_order(await preview(claims_getter(), order))
            if isinstance(checked, CallToolResult):
                return checked
            return await _propose(repo, proposer, checked, OrderWish(order, reason, replaces))

        return await answer("propose_order", act)

    @mcp_server.tool(annotations=_annotations(is_reading=True))
    async def list_order_proposals() -> CallToolResult:
        """List your own last 50 proposals, the newest first, with what became of them.

        Returns:
            Envelope with ``proposals``. The ``status`` is ``waiting``, ``confirmed``,
            ``rejected``, ``withdrawn``, ``expired`` or ``refused``. The last one means
            that the owner confirmed, but a check said no (``refusal_code``).
        """
        return await answer("list_order_proposals", _list)

    @mcp_server.tool(annotations=_annotations(is_reading=False))
    async def withdraw_order_proposal(proposal_public_id: str) -> CallToolResult:
        """Take back your own proposal while it still waits.

        Args:
            proposal_public_id: ID from ``propose_order`` or ``list_order_proposals``.

        Returns:
            Envelope with the new status, or ``proposal_not_waiting``.
        """
        return await answer(
            "withdraw_order_proposal",
            lambda repo, proposer: _withdraw(repo, proposer, proposal_public_id),
        )
