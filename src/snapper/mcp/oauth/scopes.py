"""OAuth scope policy for the Snapper MCP tool catalog."""

from collections.abc import Iterable

from snapper.auth.domain.permissions import Permission

SNAPPER_READ = "snapper.read"
SNAPPER_ACCOUNT_READ = "snapper.account.read"
SNAPPER_PROPOSE = "snapper.propose"
"""Propose orders for the owner to confirm in the web app."""
SNAPPER_TRADE = "snapper.trade"
"""Place and cancel orders directly through MCP without web confirmation."""
SNAPPER_FUTURES = "snapper.futures"
"""Ask the futures target keeper for played tests. It trades nothing."""
SNAPPER_REVIEW_WRITE = "snapper.review.write"
SNAPPER_RESEARCH_WRITE = "snapper.research.write"
OFFLINE_ACCESS = "offline_access"

INITIAL_OAUTH_RESOURCE_SCOPES = frozenset({SNAPPER_READ})
INITIAL_OAUTH_SCOPE_CEILING = INITIAL_OAUTH_RESOURCE_SCOPES | {
    SNAPPER_ACCOUNT_READ,
    OFFLINE_ACCESS,
}

VALID_OAUTH_SCOPES = frozenset(
    {
        SNAPPER_READ,
        SNAPPER_ACCOUNT_READ,
        SNAPPER_PROPOSE,
        SNAPPER_TRADE,
        SNAPPER_FUTURES,
        SNAPPER_REVIEW_WRITE,
        SNAPPER_RESEARCH_WRITE,
        OFFLINE_ACCESS,
    }
)

SUPPORTED_SCOPE_ORDER: tuple[str, ...] = (
    SNAPPER_READ,
    SNAPPER_ACCOUNT_READ,
    SNAPPER_PROPOSE,
    SNAPPER_TRADE,
    SNAPPER_FUTURES,
    SNAPPER_REVIEW_WRITE,
    SNAPPER_RESEARCH_WRITE,
    OFFLINE_ACCESS,
)
"""Canonical order for advertising the full OAuth scope catalog."""

READING_OAUTH_SCOPES = frozenset({SNAPPER_READ, SNAPPER_ACCOUNT_READ})
"""A tool that needs nothing else changes nothing."""

_PROPOSING_SCOPES = READING_OAUTH_SCOPES | {SNAPPER_PROPOSE}
_FUTURES_SCOPES = frozenset({SNAPPER_READ, SNAPPER_FUTURES})

TOOL_OAUTH_SCOPES: dict[str, frozenset[str]] = {
    "list_instruments": frozenset({SNAPPER_READ}),
    "get_order_instrument": frozenset({SNAPPER_READ}),
    "get_latest_research": frozenset({SNAPPER_READ}),
    "list_market_views": frozenset({SNAPPER_READ}),
    "get_market_view": frozenset({SNAPPER_READ}),
    "list_research_rounds": frozenset({SNAPPER_READ}),
    "list_orders": frozenset({SNAPPER_READ}),
    "list_futures_keeper_rounds": frozenset({SNAPPER_READ}),
    "get_order_status": frozenset({SNAPPER_READ}),
    "list_positions": frozenset({SNAPPER_READ}),
    "list_venue_account_states": frozenset({SNAPPER_READ, SNAPPER_ACCOUNT_READ}),
    "get_wallet_overview": frozenset({SNAPPER_READ, SNAPPER_ACCOUNT_READ}),
    "preview_order": frozenset({SNAPPER_READ, SNAPPER_ACCOUNT_READ}),
    "propose_order": _PROPOSING_SCOPES,
    "list_order_proposals": _PROPOSING_SCOPES,
    "withdraw_order_proposal": _PROPOSING_SCOPES,
    "get_position_cycle": frozenset({SNAPPER_READ}),
    "list_ai_reviews": frozenset({SNAPPER_READ}),
    "get_ai_review_aftermath": frozenset({SNAPPER_READ}),
    "get_ohlcv": frozenset({SNAPPER_READ}),
    "list_recent_signals": frozenset({SNAPPER_READ}),
    "market_data_health": frozenset({SNAPPER_READ}),
    "submit_manual_order": frozenset({SNAPPER_READ, SNAPPER_TRADE}),
    "cancel_order": frozenset({SNAPPER_READ, SNAPPER_TRADE}),
    "get_futures_keeper": _FUTURES_SCOPES,
    "start_futures_test": _FUTURES_SCOPES,
    "end_futures_test": _FUTURES_SCOPES,
    "submit_ai_review_decision": frozenset({SNAPPER_READ, SNAPPER_REVIEW_WRITE}),
    "list_pending_ai_reviews": frozenset({SNAPPER_READ, SNAPPER_REVIEW_WRITE}),
    "submit_market_view": frozenset({SNAPPER_READ, SNAPPER_RESEARCH_WRITE}),
    "list_pending_research_rounds": frozenset({SNAPPER_READ, SNAPPER_RESEARCH_WRITE}),
}

_SCOPE_PERMISSIONS: dict[str, frozenset[Permission]] = {
    SNAPPER_READ: frozenset(
        {
            Permission.READ_MARKET_DATA,
            Permission.READ_MARKET_VIEWS,
            Permission.READ_ORDERS,
            Permission.READ_POSITIONS,
            Permission.READ_SIGNALS,
            Permission.READ_SYSTEM_STATUS,
        }
    ),
    SNAPPER_ACCOUNT_READ: frozenset({Permission.READ_ACCOUNT_STATE}),
    SNAPPER_PROPOSE: frozenset({Permission.PROPOSE_ORDERS}),
    SNAPPER_TRADE: frozenset({Permission.CREATE_ORDERS, Permission.CANCEL_ORDERS}),
    SNAPPER_FUTURES: frozenset(),
    SNAPPER_REVIEW_WRITE: frozenset({Permission.SUBMIT_AI_REVIEW_DECISION}),
    SNAPPER_RESEARCH_WRITE: frozenset({Permission.SUBMIT_MARKET_VIEW}),
    OFFLINE_ACCESS: frozenset(),
}


def permissions_for_oauth_scopes(scopes: Iterable[str]) -> frozenset[Permission]:
    """Project OAuth scopes into the existing Snapper permission ceiling.

    Args:
        scopes: OAuth scopes granted to one access token.

    Returns:
        Union of internal permissions represented by those scopes.

    Raises:
        ValueError: If any scope is outside the stable OAuth catalog.
    """
    permissions: set[Permission] = set()
    for scope in scopes:
        mapped = _SCOPE_PERMISSIONS.get(scope)
        if mapped is None:
            raise ValueError(f"Unknown MCP OAuth scope: {scope}")
        permissions.update(mapped)
    return frozenset(permissions)


def oauth_scope_ceiling(*, read_only: bool) -> frozenset[str]:
    """Return the OAuth scope ceiling selected by ``MCP_CHATGPT_READ_ONLY``.

    With ``read_only=True`` (the default), the ceiling is
    :data:`INITIAL_OAUTH_SCOPE_CEILING`. With ``read_only=False``, the ceiling
    opens to :data:`VALID_OAUTH_SCOPES` so explicitly opted-in clients can
    propose, place and cancel orders (including live orders within caps), play
    tests of the futures keeper, and submit AI review decisions and market views.

    Args:
        read_only: Value of ``MCP_CHATGPT_READ_ONLY``.

    Returns:
        Scopes that any OAuth request, grant, or token may carry.
    """
    return INITIAL_OAUTH_SCOPE_CEILING if read_only else VALID_OAUTH_SCOPES


def validate_oauth_scopes(
    scopes: Iterable[str],
    *,
    scope_ceiling: frozenset[str],
    allowed_client_scopes: Iterable[str] | None = None,
    narrow_to_client: bool = False,
) -> tuple[str, ...]:
    """Validate OAuth scopes against the configured ceiling and optional client ceiling.

    ``scope_ceiling`` has no default so every caller names the ceiling built by
    :func:`oauth_scope_ceiling`. Turning ``MCP_CHATGPT_READ_ONLY`` back to
    ``true`` immediately refuses write-scoped requests, grants, and tokens.

    Args:
        scopes: Exact case-sensitive requested scope names.
        scope_ceiling: Ceiling from :func:`oauth_scope_ceiling`.
        allowed_client_scopes: Optional registered client's scope ceiling.
        narrow_to_client: When True, apply RFC 6749 §3.3 narrowing by dropping
            otherwise-valid in-ceiling scopes outside ``allowed_client_scopes``
            instead of raising. Used only at ``/authorize`` so read-only clients
            asking for all advertised scopes still receive their registered ceiling.

    Returns:
        Valid scope names with first-occurrence order and no duplicates.

    Raises:
        ValueError: If a scope is unknown, outside ``scope_ceiling``,
            resource-less, or client-disallowed when ``narrow_to_client`` is False.
    """
    normalized = tuple(dict.fromkeys(scopes))
    requested = frozenset(normalized)
    if not requested <= VALID_OAUTH_SCOPES:
        raise ValueError("Unknown MCP OAuth scope requested")
    if not requested <= scope_ceiling & VALID_OAUTH_SCOPES:
        raise ValueError("MCP OAuth scopes exceed the configured scope ceiling")
    if allowed_client_scopes is not None:
        client_ceiling = frozenset(allowed_client_scopes)
        if narrow_to_client:
            normalized = tuple(scope for scope in normalized if scope in client_ceiling)
            requested = frozenset(normalized)
        elif not requested <= client_ceiling:
            raise ValueError("MCP OAuth scopes exceed the registered client ceiling")
    if not requested & INITIAL_OAUTH_RESOURCE_SCOPES:
        raise ValueError("MCP OAuth requires a protected-resource scope")
    return normalized


def validate_initial_oauth_scopes(
    scopes: Iterable[str],
    *,
    allowed_client_scopes: Iterable[str] | None = None,
) -> tuple[str, ...]:
    """Validate the dormant service's initial read-only scope ceiling.

    Args:
        scopes: Exact case-sensitive requested scope names.
        allowed_client_scopes: Optional registered client's additional ceiling.

    Returns:
        Valid scope names with first-occurrence order and no duplicates.

    Raises:
        ValueError: If a scope is deferred, resource-less, or client-disallowed.
    """
    normalized = tuple(dict.fromkeys(scopes))
    requested = frozenset(normalized)
    if not requested <= INITIAL_OAUTH_SCOPE_CEILING:
        raise ValueError("MCP OAuth scopes exceed the initial read-only ceiling")
    if not requested & INITIAL_OAUTH_RESOURCE_SCOPES:
        raise ValueError("MCP OAuth requires a protected-resource scope")
    if allowed_client_scopes is not None and not requested <= frozenset(allowed_client_scopes):
        raise ValueError("MCP OAuth scopes exceed the registered client ceiling")
    return normalized
