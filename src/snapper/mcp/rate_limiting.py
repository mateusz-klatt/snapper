"""Per-token rate limiter for the MCP sub-app.

Parent-app slowapi middleware does not propagate into Starlette
sub-apps mounted via ``app.mount`` (the same reason
:class:`snapper.mcp.server.BearerAuthMiddleware` is re-applied
here). Without a dedicated limiter, an automated AI client in a
retry loop could pound ``/api/mcp`` faster than any other surface
in Snapper. This module closes that gap with a Starlette middleware
that spends :class:`~limits.limits.RateLimitItem` budgets keyed by
the presented token and its principal.

Design choices
    **Buckets** — every request lands in exactly one class:

    - *Handshake* traffic is what every MCP client sends on each
      spawn before doing real work: ``initialize``, ``ping``,
      ``notifications/*``, the ``*/list`` discovery calls, and the
      non-POST session requests (``GET`` event stream, ``DELETE``
      session close). It spends only the generous
      :data:`MCP_HANDSHAKE_RATE_LIMIT` per token, so a fleet of
      sessions starting together cannot exhaust the tool budget.
    - *Billable* traffic is everything else, chiefly ``tools/call``.
      It spends :data:`MCP_RATE_LIMIT` per token AND the
      :data:`MCP_PRINCIPAL_RATE_LIMIT` backstop per principal, so one
      principal holding many tokens still has a ceiling.

    A JSON-RPC batch is handshake only when every member is. A body
    that is absent, larger than :data:`_MAX_PEEK_BYTES`, or not valid
    JSON-RPC is billable, so the peek can never be used to dodge the
    budget.
    **Keying** — the per-token key combines the principal with the
      token ``jti`` from the
      :class:`~snapper.auth.schemas.tokens.TokenClaims` stashed on
      ``request.state`` by :class:`BearerAuthMiddleware`, so two
      installs of the same delegate each get their own budget. The
      principal key prefers ``user_public_id``, then ``sub``. If the
      claims never landed (misordered middleware), both keys fall
      back to the client IP so a misconfigured deployment still has
      some throttling rather than none.
    **Storage** — the slowapi :class:`Limiter` singleton
      exported by :mod:`snapper.server.rate_limiting` carries the
      same in-memory backend the REST routes use, so there is no
      separate metrics surface to maintain. Keys are namespaced
      with the ``"mcp:"`` prefix so they do not collide with REST
      or login counters.
    **Error shape** — we emit a 429 JSON body with
      ``error_code='rate_limit_exceeded'`` matching the
      vendor-neutral envelope ``docs/ai-integration.md`` documents
      and the contract tests pin.
"""

import json
from typing import Any
from typing import Final

from limits import parse
from limits.limits import RateLimitItem
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp

from snapper.auth.schemas.tokens import TokenClaims
from snapper.server.rate_limiting import limiter

MCP_RATE_LIMIT: Final[str] = "60/minute"
"""Default per-token quota for billable MCP calls.

60 billable requests per minute per token is enough for
interactive usage from a desktop MCP client with a human in the
loop, but bounds a runaway retry loop to roughly one request per
second. Raising the cap is a deployment-time choice; hard-coding a
higher default risks letting abusive traffic through on fresh
installs.
"""

MCP_HANDSHAKE_RATE_LIMIT: Final[str] = "600/minute"
"""Per-token quota for handshake and discovery traffic.

Generous because every client spawn repeats the handshake, yet still
bounded so a reconnect loop cannot flood the endpoint.
"""

MCP_PRINCIPAL_RATE_LIMIT: Final[str] = "600/minute"
"""Per-principal backstop across all tokens for billable calls."""

_MCP_RATE_LIMIT_ITEM: Final[RateLimitItem] = parse(MCP_RATE_LIMIT)
_MCP_HANDSHAKE_RATE_LIMIT_ITEM: Final[RateLimitItem] = parse(MCP_HANDSHAKE_RATE_LIMIT)
_MCP_PRINCIPAL_RATE_LIMIT_ITEM: Final[RateLimitItem] = parse(MCP_PRINCIPAL_RATE_LIMIT)

_MAX_PEEK_BYTES: Final[int] = 64 * 1024
"""Largest request body inspected to classify the JSON-RPC method."""

_HANDSHAKE_METHODS: Final[frozenset[str]] = frozenset(
    {
        "initialize",
        "ping",
        "tools/list",
        "resources/list",
        "resources/templates/list",
        "prompts/list",
    }
)
_NOTIFICATION_PREFIX: Final[str] = "notifications/"

_MCP_KEY_NAMESPACE: Final[str] = "mcp:"
"""Key prefix so MCP counters don't collide with REST login counters."""


def _principal_key(request: Request) -> str:
    """Return the limiter key for the current MCP request.

    Prefers the authenticated ``user_public_id`` so two clients
    sharing an outbound NAT IP cannot starve each other. Falls back
    to the client host when claims are absent so a partially-failed
    middleware stack still throttles.

    Args:
        request: Inbound Starlette request.

    Returns:
        Namespaced limiter key. Always non-empty so the underlying
        storage engine never receives a blank identifier.
    """
    claims: TokenClaims | None = getattr(request.state, "token_claims", None)
    if claims is not None and claims.user_public_id:
        return f"{_MCP_KEY_NAMESPACE}user:{claims.user_public_id}"
    if claims is not None and claims.sub:
        return f"{_MCP_KEY_NAMESPACE}sub:{claims.sub}"
    client = request.client
    if client is not None and client.host:
        return f"{_MCP_KEY_NAMESPACE}ip:{client.host}"
    return f"{_MCP_KEY_NAMESPACE}anonymous"


def _token_key(request: Request) -> str:
    """Return the per-token limiter key for the current MCP request.

    Args:
        request: Inbound Starlette request.

    Returns:
        Namespaced key combining the principal with the token ``jti``,
        or the principal key when no ``jti`` is available.
    """
    principal = _principal_key(request)
    claims: TokenClaims | None = getattr(request.state, "token_claims", None)
    if claims is not None and claims.jti:
        return f"{principal}:token:{claims.jti}"
    return principal


def _is_handshake_method(method: object) -> bool:
    """Return whether a JSON-RPC method name is handshake traffic.

    Args:
        method: The ``method`` member of one JSON-RPC message.

    Returns:
        ``True`` for the discovery, ping and notification methods.
    """
    if not isinstance(method, str):
        return False
    return method in _HANDSHAKE_METHODS or method.startswith(_NOTIFICATION_PREFIX)


def _is_handshake_payload(payload: object) -> bool:
    """Return whether a decoded JSON-RPC body contains only handshake calls.

    Args:
        payload: Decoded JSON body: one message or a batch.

    Returns:
        ``True`` when every message names a handshake method.
    """
    messages = payload if isinstance(payload, list) else [payload]
    if not messages:
        return False
    return all(
        isinstance(message, dict) and _is_handshake_method(message.get("method"))
        for message in messages
    )


async def _is_handshake_request(request: Request) -> bool:
    """Classify a request as handshake traffic without trusting oversize bodies.

    Args:
        request: Inbound Starlette request.

    Returns:
        ``True`` for non-POST session requests and for POST bodies of at
        most :data:`_MAX_PEEK_BYTES` that hold only handshake methods.
    """
    if request.method != "POST":
        return True
    declared = request.headers.get("content-length", "")
    if not declared.isdigit() or int(declared) > _MAX_PEEK_BYTES:
        return False
    body = await request.body()
    if len(body) > _MAX_PEEK_BYTES:
        return False
    try:
        payload = json.loads(body)
    except ValueError:
        return False
    return _is_handshake_payload(payload)


def _rate_limited_response() -> JSONResponse:
    """Build the vendor-neutral 429 response.

    Returns:
        JSON 429 with ``error_code`` and a ``Retry-After`` header.
    """
    return JSONResponse(
        status_code=429,
        content={
            "error_code": "rate_limit_exceeded",
            "detail": (
                "Per-principal MCP rate limit exceeded. Retry once the sliding window resets."
            ),
        },
        headers={"Retry-After": "60"},
    )


class PrincipalRateLimitMiddleware(BaseHTTPMiddleware):
    """Throttle MCP requests per token, with a per-principal backstop.

    Sits BELOW :class:`BearerAuthMiddleware` in the composition
    order so ``request.state.token_claims`` is already populated
    when the limiter key is derived. The middleware short-circuits
    the downstream dispatch with a 429 JSON response when the
    per-principal window is exhausted; successful calls consume
    one slot via :meth:`limiter.limiter.hit` AFTER
    :meth:`limiter.limiter.test` passes.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        rate_limit_item: RateLimitItem = _MCP_RATE_LIMIT_ITEM,
        handshake_rate_limit_item: RateLimitItem = _MCP_HANDSHAKE_RATE_LIMIT_ITEM,
        principal_rate_limit_item: RateLimitItem = _MCP_PRINCIPAL_RATE_LIMIT_ITEM,
    ) -> None:
        """Initialise with the shared slowapi backend.

        Args:
            app: Downstream ASGI app.
            rate_limit_item: Per-token billable limit (default
                :data:`_MCP_RATE_LIMIT_ITEM`); tests override to
                exercise the 429 branch with a small burst.
            handshake_rate_limit_item: Per-token handshake limit.
            principal_rate_limit_item: Per-principal billable backstop.
        """
        super().__init__(app)
        self._rate_limit_item = rate_limit_item
        self._handshake_rate_limit_item = handshake_rate_limit_item
        self._principal_rate_limit_item = principal_rate_limit_item

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        """Classify the request, spend its buckets, then dispatch or reject.

        Args:
            request: Incoming Starlette request.
            call_next: Downstream ASGI app callable.

        Returns:
            Either a 429 :class:`JSONResponse` when a bucket is
            exhausted, or the downstream response when admitted. The
            ``Retry-After`` header is set on 429 so clients with an
            HTTP-compliant backoff strategy see the window reset.
        """
        if not limiter.enabled:
            return await call_next(request)
        token_key = _token_key(request)
        if await _is_handshake_request(request):
            buckets = [(self._handshake_rate_limit_item, f"{token_key}:handshake")]
        else:
            buckets = [
                (self._rate_limit_item, token_key),
                (self._principal_rate_limit_item, f"{_principal_key(request)}:all"),
            ]
        if not all(limiter.limiter.test(item, key) for item, key in buckets):
            return _rate_limited_response()
        for item, key in buckets:
            limiter.limiter.hit(item, key)
        return await call_next(request)
