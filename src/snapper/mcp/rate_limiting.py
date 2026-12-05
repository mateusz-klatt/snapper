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

    A body counts only when the MCP SDK validates it as a single
    JSON-RPC request or notification, exactly as the transport does;
    batches are billable. A body
    that is absent, larger than :data:`_MAX_PEEK_BYTES`, or not valid
    JSON-RPC is billable, so the peek can never be used to dodge the
    budget. A body nested deeply enough to exhaust the JSON decoder's
    recursion limit is billable too, never a server error.
    **Keying** — the per-token key combines the principal with the
      token ``jti`` from the
      :class:`~snapper.auth.schemas.tokens.TokenClaims` stashed on
      ``request.state`` by :class:`BearerAuthMiddleware`, so two
      installs of the same delegate each get their own budget. The
      principal key prefers ``user_public_id``, then ``sub``. Every
      token minted today carries ``user_public_id``; only a legacy
      token without it would land in a separate ``sub:`` backstop. If the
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

from collections import deque
from typing import Final
from typing import NamedTuple

import pydantic_core
from limits import parse
from limits.limits import RateLimitItem
from mcp.types import JSONRPCNotification
from mcp.types import JSONRPCRequest
from mcp.types import jsonrpc_message_adapter
from pydantic import ValidationError
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp
from starlette.types import Message
from starlette.types import Receive
from starlette.types import Scope
from starlette.types import Send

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


def _is_handshake_method(method: str) -> bool:
    """Return whether a JSON-RPC method name is handshake traffic.

    Args:
        method: Method of one validated JSON-RPC request or notification.

    Returns:
        ``True`` for the discovery, ping and notification methods.
    """
    return method in _HANDSHAKE_METHODS or method.startswith(_NOTIFICATION_PREFIX)


def _is_handshake_payload(payload: object) -> bool:
    """Return whether a decoded body is one valid handshake message.

    Validation uses the MCP SDK's own ``jsonrpc_message_adapter``, the
    same check the Streamable HTTP transport applies, so only a message
    the transport would accept can earn handshake treatment. Batches
    are billable because the transport rejects them.

    Args:
        payload: Decoded JSON body.

    Returns:
        ``True`` for a single valid JSON-RPC request or notification
        naming a handshake method.
    """
    if isinstance(payload, list):
        return False
    try:
        message = jsonrpc_message_adapter.validate_python(payload, by_name=False)
    except ValidationError:
        return False
    if not isinstance(message, JSONRPCRequest | JSONRPCNotification):
        return False
    return _is_handshake_method(message.method)


def _is_handshake_body(body: bytes) -> bool:
    """Return whether a raw request body holds one handshake message.

    Decodes with ``pydantic_core.from_json``, the decoder the MCP
    transport uses, so a body the transport would reject as a parse
    error (for example one with a UTF-8 BOM) never earns handshake
    treatment.

    Args:
        body: Complete request body of at most :data:`_MAX_PEEK_BYTES`.

    Returns:
        ``False`` for anything the transport decoder rejects, including
        a body nested past its recursion limit, so a malformed body is
        billed instead of erroring.
    """
    try:
        payload = pydantic_core.from_json(body)
    except ValueError:
        return False
    return _is_handshake_payload(payload)


def _peekable_length(request: Request) -> int | None:
    """Return the declared body length when it allows a peek.

    The header is compared as a normalised digit string before any
    integer conversion, so an arbitrarily long (for example
    zero-padded) value can never make ``int`` raise.

    Args:
        request: Inbound Starlette request.

    Returns:
        The declared length when it is plain ASCII digits and at most
        :data:`_MAX_PEEK_BYTES`, otherwise ``None``.
    """
    declared = request.headers.get("content-length", "")
    if not (declared.isascii() and declared.isdigit()):
        return None
    normalized = declared.lstrip("0") or "0"
    if len(normalized) > len(str(_MAX_PEEK_BYTES)):
        return None
    length = int(normalized)
    return length if length <= _MAX_PEEK_BYTES else None


class _Peek(NamedTuple):
    """Outcome of a bounded body peek."""

    buffered: list[Message]
    """Every message consumed, for replay downstream."""
    body: bytes | None
    """The complete body, or ``None`` when it was not fully read."""
    disconnected: bool
    """Whether the client disconnected during the peek."""


async def _peek_body(receive: Receive, limit: int) -> _Peek:
    """Buffer request messages until the body ends or exceeds ``limit``.

    Reading stops at the first message that takes the running total
    past ``limit`` (the declared length), so a stream delivering more
    than it declared is neither buffered whole nor trusted.

    Args:
        receive: The ASGI receive callable of the inbound request.
        limit: Declared body length, at most :data:`_MAX_PEEK_BYTES`.

    Returns:
        The consumed messages, the body when it ended within ``limit``,
        and whether the client disconnected first.
    """
    buffered: list[Message] = []
    chunks: list[bytes] = []
    size = 0
    while True:
        message = await receive()
        buffered.append(message)
        if message["type"] != "http.request":
            return _Peek(buffered, None, message["type"] == "http.disconnect")
        chunk: bytes = message.get("body", b"")
        size += len(chunk)
        if size > limit:
            return _Peek(buffered, None, False)
        chunks.append(chunk)
        if not message.get("more_body", False):
            return _Peek(buffered, b"".join(chunks), False)


def _replaying_receive(buffered: list[Message], receive: Receive) -> Receive:
    """Return a receive callable that replays buffered messages first.

    Args:
        buffered: Messages already consumed by :func:`_peek_body`.
        receive: The original ASGI receive callable.

    Returns:
        A receive callable yielding ``buffered`` in order, then
        delegating to ``receive``, so the downstream app sees the exact
        original stream.
    """
    pending = deque(buffered)

    async def replay() -> Message:
        if pending:
            return pending.popleft()
        return await receive()

    return replay


class _Classified(NamedTuple):
    """How one request is billed and what the downstream app receives."""

    handshake: bool
    """Whether the request spends only the handshake bucket."""
    receive: Receive
    """Receive callable the downstream app must use."""
    disconnected: bool
    """Whether the client disconnected while the body was peeked."""


async def _classify_request(request: Request, receive: Receive) -> _Classified:
    """Classify a request as handshake traffic with a bounded body peek.

    Args:
        request: Inbound Starlette request built over the ASGI scope.
        receive: The original ASGI receive callable.

    Returns:
        The classification. Non-POST session requests are handshake. A
        POST is peeked only when :func:`_peekable_length` allows it;
        every other POST is billable and passed through unread.
    """
    if request.method != "POST":
        return _Classified(True, receive, False)
    limit = _peekable_length(request)
    if limit is None:
        return _Classified(False, receive, False)
    peek = await _peek_body(receive, limit)
    replay = _replaying_receive(peek.buffered, receive)
    handshake = peek.body is not None and _is_handshake_body(peek.body)
    return _Classified(handshake, replay, peek.disconnected)


def _spend(buckets: list[tuple[RateLimitItem, str]]) -> bool:
    """Spend every bucket when all have room; report whether admitted.

    All buckets are tested before any is hit, so a rejection spends
    nothing on the process-local store. A failed ``hit`` (possible only
    when a shared store races another worker between test and hit)
    rejects the request rather than admitting it over quota.

    Args:
        buckets: Limit items and keys the request spends.

    Returns:
        ``True`` when every bucket was spent successfully.
    """
    if not all(limiter.limiter.test(item, key) for item, key in buckets):
        return False
    spent = [limiter.limiter.hit(item, key) for item, key in buckets]
    return all(spent)


def _client_disconnected_response() -> JSONResponse:
    """Build the response that closes out a request whose client left.

    Nobody receives it; the ASGI server drops writes to a closed
    connection. It exists so enclosing middleware always sees a
    response instead of failing with "No response returned".

    Returns:
        JSON 400 with ``error_code='client_disconnected'``.
    """
    return JSONResponse(
        status_code=400,
        content={
            "error_code": "client_disconnected",
            "detail": "Client disconnected before the request body was received.",
        },
    )


def _rate_limited_response() -> JSONResponse:
    """Build the vendor-neutral 429 response.

    Returns:
        JSON 429 with ``error_code`` and a ``Retry-After`` header.
    """
    return JSONResponse(
        status_code=429,
        content={
            "error_code": "rate_limit_exceeded",
            "detail": "MCP rate limit exceeded. Retry after the window resets.",
        },
        headers={"Retry-After": "60"},
    )


class PrincipalRateLimitMiddleware:
    """Throttle MCP requests per token, with a per-principal backstop.

    A pure ASGI middleware, so the body peek can stop at
    :data:`_MAX_PEEK_BYTES` and replay exactly what it read to the
    downstream transport. Sits BELOW :class:`BearerAuthMiddleware` in
    the composition order so ``request.state.token_claims`` is already
    populated when the limiter keys are derived.

    Buckets are spent by :func:`_spend`, which fails closed. A client
    that disconnects during the body peek is billed but not
    dispatched; it gets a ``client_disconnected`` response that only
    exists to satisfy enclosing middleware.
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
        self._app = app
        self._rate_limit_item = rate_limit_item
        self._handshake_rate_limit_item = handshake_rate_limit_item
        self._principal_rate_limit_item = principal_rate_limit_item

    def _buckets(self, request: Request, handshake: bool) -> list[tuple[RateLimitItem, str]]:
        """Return the limit items and keys one request spends.

        Args:
            request: Inbound Starlette request.
            handshake: Whether the request is handshake traffic.

        Returns:
            The handshake bucket, or the per-token and per-principal
            billable buckets.
        """
        token_key = _token_key(request)
        if handshake:
            return [(self._handshake_rate_limit_item, f"{token_key}:handshake")]
        return [
            (self._rate_limit_item, token_key),
            (self._principal_rate_limit_item, f"{_principal_key(request)}:all"),
        ]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Classify the request, spend its buckets, then dispatch or reject.

        Args:
            scope: ASGI connection scope.
            receive: ASGI receive callable.
            send: ASGI send callable.
        """
        if scope["type"] != "http" or not limiter.enabled:
            await self._app(scope, receive, send)
            return
        request = Request(scope)
        classified = await _classify_request(request, receive)
        admitted = _spend(self._buckets(request, classified.handshake))
        if not admitted:
            await _rate_limited_response()(scope, classified.receive, send)
        elif classified.disconnected:
            await _client_disconnected_response()(scope, classified.receive, send)
        else:
            await self._app(scope, classified.receive, send)
