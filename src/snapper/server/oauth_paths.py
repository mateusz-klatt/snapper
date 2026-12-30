"""Shared segment-aware path matchers for private HTTP surfaces.

Used by provenance control-table suppression, uvicorn access-log query
redaction, and HTTP response no-store/no-referrer enforcement so every
HTTP-edge protection agrees on the exact protected surface.
"""

from typing import Final

OAUTH_CREDENTIAL_PREFIXES: Final[tuple[str, ...]] = (
    "/api/mcp/token",
    "/api/mcp/revoke",
    "/api/mcp/register",
    "/api/mcp/authorize",
    "/api/mcp-oauth/consent/approve",
    "/api/mcp-oauth/consent/deny",
)
"""OAuth endpoints whose request payloads carry client or grant credentials."""

OAUTH_SURFACE_PREFIXES: Final[tuple[str, ...]] = (
    "/api/mcp",
    "/api/mcp-oauth",
    "/.well-known/oauth-authorization-server",
    "/.well-known/oauth-protected-resource",
    "/.well-known/openid-configuration",
)
"""Every path prefix belonging to the MCP OAuth and MCP resource surface."""

AI_AGENT_USAGE_PREFIX: Final = "/api/ai-reviews/agent-usage"


def _matches_prefix(path: str, prefixes: tuple[str, ...]) -> bool:
    """Return True when ``path`` matches any prefix on a segment boundary.

    A path containing any ASCII control character always matches. Starlette
    compiles route patterns ending in ``$``, which Python also matches before a
    trailing newline, so ``/api/mcp/token%0A`` still reaches the real handler;
    failing closed keeps such a request inside every protection.

    Args:
        path: Request URL path without query string.
        prefixes: Normalized path prefixes without trailing slashes.

    Returns:
        True for an exact match, a segment-prefixed subpath, or a path that
        carries a control character.
    """
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in path):
        return True
    normalized = path.split("?", 1)[0].rstrip("/")
    return any(normalized == prefix or normalized.startswith(f"{prefix}/") for prefix in prefixes)


def is_oauth_credential_path(path: str) -> bool:
    """Return True when ``path`` is an OAuth credential-bearing endpoint.

    Args:
        path: Request URL path without query string.

    Returns:
        True when mutation bodies on ``path`` must never be parsed or persisted.
    """
    return _matches_prefix(path, OAUTH_CREDENTIAL_PREFIXES)


def is_oauth_surface_path(path: str) -> bool:
    """Return True when ``path`` is part of the OAuth or MCP HTTP surface.

    Args:
        path: Request URL path without query string.

    Returns:
        True when query strings must be redacted and no-store/no-referrer
        headers must be applied to responses.
    """
    return _matches_prefix(path, OAUTH_SURFACE_PREFIXES)


def is_ai_agent_usage_path(path: str) -> bool:
    """Identify telemetry routes whose payloads can contain private subscription data.

    Args:
        path: Request URL path without query string.

    Returns:
        True for the usage endpoint or a subpath covered by telemetry privacy protections.
    """
    return _matches_prefix(path, (AI_AGENT_USAGE_PREFIX,))
