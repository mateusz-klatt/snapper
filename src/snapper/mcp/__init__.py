"""MCP (Model Context Protocol) sub-application.

 Exposes ``/api/mcp`` as a Starlette sub-application mounted
under the main FastAPI app via :func:`build_mcp_app`. Because
Starlette does not propagate parent-app ``BaseHTTPMiddleware``
stacks (SlowAPIMiddleware, ClientProvenanceMiddleware) into
mounted sub-apps, the sub-app re-applies what it needs inside the
mount.
Composed layers inside :func:`build_mcp_app` (outermost first)
    1. :class:`StandaloneSseGetRejectionMiddleware` — answers a bare
       GET on the MCP root with 405 (no standalone SSE stream is
       offered) BEFORE the feature gate, so a disabled deployment
       returns 405 — not 503 — to that one request shape.
    2. :class:`FeatureFlagMiddleware` — 503 ``feature_disabled`` for
       POST (JSON-RPC) and DELETE unless ``ai_integration_enabled``
       passes the strict
       :func:`~snapper.application.services.ai_integration_flag.ai_integration_flag_enabled`
       predicate (fail-closed: an absent row, a malformed value,
       and an uninitialised settings service all count as off).
    3. :class:`BearerAuthMiddleware` — populates
       ``request.state.token_claims`` via the DB-backed
       verify + admin-bus-driven cache eviction.
    4. :class:`PrincipalRateLimitMiddleware` — per-principal
       throttle reading ``request.state.token_claims`` set by the
       middleware above.
    5. Downstream MCPServer Streamable HTTP dispatcher with tools
       registered via :func:`register_mcp_tools`.
CORS is NOT re-applied: :class:`~fastapi.middleware.cors.CORSMiddleware`
on the parent FastAPI app IS reached by sub-app requests because
it operates at the raw-ASGI layer below ``BaseHTTPMiddleware``.
Output sanitization runs inside each individual tool handler via
:func:`~snapper.mcp.output_sanitizer.sanitize_output` rather than
as a middleware layer.
"""
