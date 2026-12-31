"""Permission policy for the authenticated MCP tool catalog."""

from collections.abc import Callable
from functools import partial

from mcp.types import Tool as MCPTool

from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.permissions import is_ai_review_decision_capable
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.mcp.oauth.scopes import SNAPPER_FUTURES

type ToolVisibilityPredicate = Callable[[TokenClaims], bool]
type ToolVisibilityRule = Permission | ToolVisibilityPredicate


def _is_ai_review_decision_visible(claims: TokenClaims) -> bool:
    """Project current and v1-compatible AI review decision capability."""
    return is_ai_review_decision_capable(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
    )


def _is_history_visible(claims: TokenClaims, permission: Permission) -> bool:
    """Admit a login that reads, but no agent that writes reviews or market views.

    Such an agent keeps the tools of its own job. The rule looks at what the
    login may do and not at its role, like every other rule in this module.

    Args:
        claims: Authenticated token claims for the current request.
        permission: Permission that the history tool needs.

    Returns:
        Whether the login may see and call the history tool.
    """
    granted = get_effective_permissions(
        claims.role,
        claims.permissions,
        claims.permission_scope_version,
    )
    is_owner_oauth = isinstance(claims, MCPOAuthAccessTokenClaims)
    is_agent = Permission.SUBMIT_MARKET_VIEW in granted or _is_ai_review_decision_visible(claims)
    return permission in granted and (is_owner_oauth or not is_agent)


def _is_futures_keeper_visible(claims: TokenClaims) -> bool:
    """Admit only an OAuth login whose owner approved the scope of the futures keeper.

    No permission stands for it, so no role and no long-lived token ever has it.
    """
    return isinstance(claims, MCPOAuthAccessTokenClaims) and SNAPPER_FUTURES in claims.scope.split()


MCP_TOOL_VISIBILITY_POLICY: dict[str, ToolVisibilityRule] = {
    "list_instruments": Permission.READ_MARKET_DATA,
    "get_order_instrument": Permission.READ_MARKET_DATA,
    "submit_manual_order": Permission.CREATE_ORDERS,
    "submit_ai_review_decision": _is_ai_review_decision_visible,
    "list_pending_ai_reviews": _is_ai_review_decision_visible,
    "submit_market_view": Permission.SUBMIT_MARKET_VIEW,
    "list_pending_research_rounds": Permission.SUBMIT_MARKET_VIEW,
    "get_latest_research": Permission.READ_MARKET_VIEWS,
    "list_market_views": partial(_is_history_visible, permission=Permission.READ_MARKET_VIEWS),
    "get_market_view": partial(_is_history_visible, permission=Permission.READ_MARKET_VIEWS),
    "list_research_rounds": partial(_is_history_visible, permission=Permission.READ_MARKET_VIEWS),
    "list_orders": Permission.READ_ORDERS,
    "list_futures_keeper_rounds": Permission.READ_ORDERS,
    "get_order_status": Permission.READ_ORDERS,
    "list_positions": Permission.READ_POSITIONS,
    "list_venue_account_states": Permission.READ_ACCOUNT_STATE,
    "get_wallet_overview": partial(_is_history_visible, permission=Permission.READ_ACCOUNT_STATE),
    "preview_order": partial(_is_history_visible, permission=Permission.READ_ACCOUNT_STATE),
    "propose_order": Permission.PROPOSE_ORDERS,
    "list_order_proposals": Permission.PROPOSE_ORDERS,
    "withdraw_order_proposal": Permission.PROPOSE_ORDERS,
    "get_futures_keeper": _is_futures_keeper_visible,
    "start_futures_test": _is_futures_keeper_visible,
    "end_futures_test": _is_futures_keeper_visible,
    "get_position_cycle": Permission.READ_POSITIONS,
    "list_ai_reviews": partial(_is_history_visible, permission=Permission.READ_SIGNALS),
    "get_ai_review_aftermath": Permission.READ_SIGNALS,
    "cancel_order": Permission.CANCEL_ORDERS,
    "get_ohlcv": Permission.READ_MARKET_DATA,
    "list_recent_signals": Permission.READ_SIGNALS,
    "market_data_health": Permission.READ_SYSTEM_STATUS,
}
"""Authoritative visibility rule for every registered MCP tool."""


def is_mcp_tool_visible(tool_name: str, claims: TokenClaims) -> bool:
    """Return whether authenticated claims may see one MCP tool.

    Args:
        tool_name: Registered MCP tool name.
        claims: Authenticated token claims for the current request.

    Returns:
        ``True`` when the central policy admits the tool. Tools missing
        from the policy are hidden from authenticated catalogs.
    """
    rule = MCP_TOOL_VISIBILITY_POLICY.get(tool_name)
    if rule is None:
        return False
    if isinstance(rule, Permission):
        effective_permissions = get_effective_permissions(
            claims.role,
            claims.permissions,
            claims.permission_scope_version,
        )
        return rule in effective_permissions
    return rule(claims)


def filter_mcp_tools(tools: list[MCPTool], claims: TokenClaims) -> list[MCPTool]:
    """Filter registered tools through the authenticated visibility policy.

    Args:
        tools: Registered tools in MCPServer catalog order.
        claims: Authenticated token claims for the current request.

    Returns:
        Tools admitted by :data:`MCP_TOOL_VISIBILITY_POLICY`, preserving
        their registration order.
    """
    return [tool for tool in tools if is_mcp_tool_visible(tool.name, claims)]
