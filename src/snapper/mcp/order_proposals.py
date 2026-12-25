"""MCP tools with which an assistant proposes orders that only the owner can turn into real ones.

None of them creates a plan or a command. A proposal is a row that waits for the owner.
Only an OAuth login can use them, because its grant says which person approved it.
"""

from collections.abc import Awaitable
from collections.abc import Callable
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
from snapper.core.order_proposal import ProposalWish
from snapper.core.order_proposal import ProposedOrder
from snapper.core.order_proposal import Proposer
from snapper.data.models import OAuthGrant
from snapper.data.models import OrderProposal
from snapper.data.order_proposal_store import find_repeated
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
    "proposal_key_invalid": "Give an idempotency key of 1 to 128 characters.",
    "proposal_key_reused": "This key belongs to a different proposal. Use a new key.",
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


class _CheckedOrder(BaseModel):
    """What ``preview_order`` says in its details, as far as a proposal needs it beyond the order."""

    checked_at: datetime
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
    """Return the person who approved this login and who decides its proposals.

    If two people approved the same login, nobody can say who decides, so it is refused.
    """
    owners = await session.scalars(
        select(OAuthGrant.owner_user_public_id)
        .distinct()
        .where(
            OAuthGrant.delegate_user_public_id == proposer.user_public_id,
            OAuthGrant.client_id == proposer.client_id,
            OAuthGrant.revoked_at.is_(None),
        )
    )
    found = owners.all()
    if len(found) != 1:
        raise ProposalRefusedError("proposal_needs_oauth_login")
    return found[0]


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


def _wish(order: PaperOrderPreview, reason: str, replaces: str | None) -> ProposalWish:
    """Turn the arguments of the assistant into the order that would be sent."""
    return ProposalWish(
        order=ProposedOrder(mode="paper", **order.model_dump()), reason=reason, replaces=replaces
    )


def _stored(row: OrderProposal) -> CallToolResult:
    """Answer with a stored proposal, the same way for the first call and a repeated one."""
    return to_call_tool_result(
        success=True,
        error_code=None,
        message="Stored. No order exists until the owner confirms this proposal.",
        details=sanitize_output(_describe(row)),
    )


async def _repeated(
    repo: Repository, proposer: Proposer, key: str, wish: ProposalWish
) -> CallToolResult | None:
    """Answer a repeated call without a new check, which could end differently by now."""
    async with repo.session() as session:
        row = await find_repeated(session, proposer, key, wish)
        answer = None if row is None else _stored(row)
        await session.commit()
    return answer


async def _propose(
    repo: Repository, proposer: Proposer, checked: _CheckedOrder, key: str, wish: ProposalWish
) -> CallToolResult:
    """Store a checked order as a proposal for the owner of the login."""
    if not checked.value_usd:
        raise ProposalRefusedError("proposal_price_unavailable")
    async with repo.session() as session:
        row = await store_proposal(
            session,
            NewProposal(
                order=wish.order,
                proposer=proposer,
                owner_user_public_id=await _owner_of(session, proposer),
                idempotency_key=key,
                reason=wish.reason,
                reference_price=checked.value_usd / wish.order.quantity,
                reference_price_at=checked.checked_at,
                valid_for=PAPER_PROPOSAL_VALID_FOR,
                replaces=wish.replaces,
            ),
        )
        answer = _stored(row)
        await session.commit()
    return answer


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
        order: PaperOrderPreview, reason: str, idempotency_key: str, replaces: str | None = None
    ) -> CallToolResult:
        """Propose a paper order to the owner. It creates no order.

        The order is checked like in ``preview_order`` and stored only if it would be
        accepted now. The owner can confirm it for 60 minutes, and it is checked again then.
        At most 5 proposals wait at once. A proposal can't be changed, only replaced.

        Args:
            order: The order to propose.
            reason: Why, in 1 to 500 characters. The owner reads it as your words.
            idempotency_key: Your own key for this proposal, 1 to 128 characters. If you
                got no answer, repeat the call with the same key and the same arguments.
                You get the proposal that is already stored instead of a second one.
            replaces: ID of your waiting proposal that this one replaces, if any.

        Returns:
            Envelope with the stored proposal, its ``proposal_public_id`` and
            ``expires_at``, or the code of the refusal.
        """

        async def act(repo: Repository, proposer: Proposer) -> CallToolResult:
            """Return the stored proposal of this key, or check the order and store it."""
            wish = _wish(order, reason, replaces)
            repeated = await _repeated(repo, proposer, idempotency_key, wish)
            if repeated is not None:
                return repeated
            checked = _checked_order(await preview(claims_getter(), order))
            if isinstance(checked, CallToolResult):
                return checked
            return await _propose(repo, proposer, checked, idempotency_key, wish)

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
