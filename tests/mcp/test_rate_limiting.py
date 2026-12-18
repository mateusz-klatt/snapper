"""Tests for the MCP per-principal rate limiter.

Covers :class:`PrincipalRateLimitMiddleware` — guards against
regressions where ``build_mcp_app`` could drop the rate-limit
surface. The suite exercises the sliding-window behaviour
through a minimal Starlette app so the assertions do not depend
on the heavier MCPServer dispatcher.
"""

import json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from limits import parse
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.types import Message
from starlette.types import Receive
from starlette.types import Scope
from starlette.types import Send

from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import VerifyOutcome
from snapper.mcp.rate_limiting import MCP_HANDSHAKE_RATE_LIMIT
from snapper.mcp.rate_limiting import MCP_PRINCIPAL_RATE_LIMIT
from snapper.mcp.rate_limiting import MCP_RATE_LIMIT
from snapper.mcp.rate_limiting import PrincipalRateLimitMiddleware
from snapper.mcp.rate_limiting import _classify_request
from snapper.mcp.rate_limiting import _is_handshake_body
from snapper.mcp.rate_limiting import _is_handshake_payload
from snapper.mcp.rate_limiting import _peek_body
from snapper.mcp.rate_limiting import _peekable_length
from snapper.mcp.rate_limiting import _principal_key
from snapper.mcp.rate_limiting import _token_key
from snapper.mcp.server import build_mcp_app
from snapper.server.rate_limiting import limiter


@pytest.fixture
def enabled_limiter() -> Iterator[None]:
    """Re-enable the slowapi limiter for tests that exercise throttling.

    The project-wide ``conftest.py`` auto-disables rate limiting so
    unrelated REST tests can run in tight loops without tripping
    429s. The limiter tests in this module need the real behaviour,
    so we flip it back on for the duration of the test and restore
    the disabled state on teardown.
    """
    previous = limiter.enabled
    limiter.enabled = True
    yield
    limiter.enabled = previous


def _claims(
    user_public_id: str = "user-ratelimit", sub: str = "user-ratelimit", jti: str = "jti-rl"
) -> TokenClaims:
    """Build a :class:`TokenClaims` for the test harness."""
    now = int(datetime.now(UTC).timestamp())
    return TokenClaims(
        sub=sub,
        username="delegate-rl",
        role=UserRole.AI_DELEGATE,
        permissions=None,
        exp=now + 3600,
        iat=now,
        jti=jti,
        sid="sid-rl",
        user_public_id=user_public_id,
        primary_operator_public_id="op-rl",
    )


class _StubClaimsMiddleware(BaseHTTPMiddleware):
    """Stash a canned :class:`TokenClaims` on request.state for tests.

    Mirrors what :class:`BearerAuthMiddleware` does in production so
    the rate limiter sees the same state it expects at runtime
    without needing a real token or TokenManager singleton.
    """

    def __init__(self, app: Any, claims: TokenClaims | None) -> None:
        """Store the canned claims handed in by the test."""
        super().__init__(app)
        self._claims = claims

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        """Attach claims and pass control downstream."""
        request.state.token_claims = self._claims
        return await call_next(request)


def _build_harness(
    claims: TokenClaims | None,
    rate_limit: str = "2/minute",
    handshake_limit: str = "3/minute",
    principal_limit: str = "100/minute",
) -> Starlette:
    """Compose a small Starlette app with the limiter middleware.

    The downstream route echoes the request body length so tests can
    prove the limiter's body peek does not consume the stream.
    """

    async def _echo(request: Request) -> JSONResponse:
        body = await request.body()
        return JSONResponse({"ok": True, "received": len(body), "body": body.decode("latin-1")})

    app = Starlette(routes=[Route("/t", _echo, methods=["POST", "GET", "DELETE"])])
    app.add_middleware(
        PrincipalRateLimitMiddleware,
        rate_limit_item=parse(rate_limit),
        handshake_rate_limit_item=parse(handshake_limit),
        principal_rate_limit_item=parse(principal_limit),
    )
    app.add_middleware(_StubClaimsMiddleware, claims=claims)
    return app


def _rpc(method: str, request_id: int | None = 1) -> dict[str, object]:
    """Build one JSON-RPC message; ``request_id=None`` makes a notification."""
    message: dict[str, object] = {"jsonrpc": "2.0", "method": method}
    if request_id is not None:
        message["id"] = request_id
    return message


class TestPrincipalKey:
    """Unit-level coverage for the limiter key derivation helper."""

    def test_prefers_user_public_id_when_present(self) -> None:
        """Given claims with a user_public_id, Then key uses it.

        Given: a request whose ``token_claims`` carries a populated
            ``user_public_id``,
        When: :func:`_principal_key` runs,
        Then: the returned key embeds that id in the namespaced
            prefix — matches the per-principal contract.
        """
        request = MagicMock()
        request.state.token_claims = _claims(user_public_id="u-42")
        assert _principal_key(request) == "mcp:user:u-42"

    def test_falls_back_to_sub_when_user_public_id_blank(self) -> None:
        """Given claims without user_public_id, Then key uses sub.

        Given: a legacy claim shape with ``user_public_id=""``,
        When: :func:`_principal_key` runs,
        Then: the key falls back to the JWT ``sub`` claim — keeps
            some throttling rather than bucketing every legacy
            token under a single key.
        """
        request = MagicMock()
        claims = _claims(user_public_id="", sub="legacy-sub")
        request.state.token_claims = claims
        assert _principal_key(request) == "mcp:sub:legacy-sub"

    def test_falls_back_to_ip_when_no_claims(self) -> None:
        """Given no claims, Then key falls back to the client IP.

        Given: a request whose ``token_claims`` is ``None`` (auth
            middleware hasn't populated it),
        When: the key is derived,
        Then: the client host is used so there is still *some*
            throttling rather than none — fail-closed.
        """
        request = MagicMock()
        request.state = MagicMock(spec=["token_claims"])
        request.state.token_claims = None
        request.client.host = "10.0.0.7"
        assert _principal_key(request) == "mcp:ip:10.0.0.7"

    def test_anonymous_key_when_no_claims_and_no_client(self) -> None:
        """Given no claims and no client info, Then key is anonymous.

        Given: request with neither claims nor client host,
        When: the key is derived,
        Then: ``mcp:anonymous`` is returned so downstream storage
            does not receive an empty string.
        """
        request = MagicMock()
        request.state = MagicMock(spec=["token_claims"])
        request.state.token_claims = None
        request.client = None
        assert _principal_key(request) == "mcp:anonymous"


class TestRateLimitMiddleware:
    """End-to-end middleware behaviour via :class:`TestClient`.

    Each test uses a unique ``user_public_id`` so the in-memory
    slowapi storage does not leak state across tests. No reset
    primitive exists on the fixed-window strategy; per-key
    isolation is simpler and still deterministic.
    """

    @pytest.mark.usefixtures("enabled_limiter")
    def test_within_quota_requests_succeed(self) -> None:
        """Requests under the cap pass through with 200.

        Given: a 2/minute quota and one authenticated principal,
        When: two sequential POSTs arrive,
        Then: both return 200 and downstream handler executes.
        """
        app = _build_harness(_claims(user_public_id="rl-under"))
        client = TestClient(app)
        r1 = client.post("/t", json={})
        r2 = client.post("/t", json={})
        assert r1.status_code == 200
        assert r2.status_code == 200

    @pytest.mark.usefixtures("enabled_limiter")
    def test_over_quota_returns_429_error_code(self) -> None:
        """Third request within window → 429 with vendor-neutral envelope.

        Given: a 2/minute quota and three rapid requests,
        When: the third hits the middleware,
        Then: it responds 429 with
            ``error_code='rate_limit_exceeded'`` and a
            ``Retry-After`` header — pins the wire contract clients
            branch on.
        """
        app = _build_harness(_claims(user_public_id="rl-over"))
        client = TestClient(app)
        for _ in range(2):
            assert client.post("/t", json={}).status_code == 200
        rejected = client.post("/t", json={})
        assert rejected.status_code == 429
        body = rejected.json()
        assert body["error_code"] == "rate_limit_exceeded"
        assert rejected.headers.get("retry-after") == "60"
        assert body["detail"] == "MCP rate limit exceeded. Retry after the window resets."

    @pytest.mark.usefixtures("enabled_limiter")
    def test_different_principals_get_separate_buckets(self) -> None:
        """Two delegates with distinct ids do not starve each other.

        Given: a 2/minute quota and two principals each sending up
            to their per-principal cap,
        When: the fourth total request — which would exhaust a
            shared pool — arrives from the second principal,
        Then: it is admitted because the limiter key includes the
            principal id. Pins the per-principal contract.
        """
        app_a = _build_harness(_claims(user_public_id="rl-alpha"))
        app_b = _build_harness(_claims(user_public_id="rl-beta"))
        client_a = TestClient(app_a)
        client_b = TestClient(app_b)
        for _ in range(2):
            assert client_a.post("/t", json={}).status_code == 200
        for _ in range(2):
            assert client_b.post("/t", json={}).status_code == 200

    def test_limiter_disabled_passes_through(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Disabled global limiter short-circuits the middleware.

        Given: the global slowapi limiter has been disabled
            (deployment opt-out),
        When: a request arrives,
        Then: it is admitted without consuming a slot — useful for
            load-test and ops deployments that want to turn
            throttling off without editing code.
        """
        monkeypatch.setattr(limiter, "enabled", False)
        app = _build_harness(_claims(user_public_id="no-limit"))
        client = TestClient(app)
        for _ in range(10):
            assert client.post("/t", json={}).status_code == 200

    def test_default_limit_constant_is_parseable(self) -> None:
        """:data:`MCP_RATE_LIMIT` parses to a valid window.

        Sanity check so a typo in the constant surfaces at import
        time rather than as a runtime throttle failure. Pinning the
        string shape ("N/unit") keeps future edits deliberate.
        """
        parsed = parse(MCP_RATE_LIMIT)
        assert parsed.amount > 0
        assert parsed.GRANULARITY.seconds > 0


class TestTokenKey:
    """Per-token key derivation."""

    def test_token_key_appends_jti(self) -> None:
        """Given claims with a jti, Then the key embeds principal and jti.

        Given: claims carrying ``user_public_id`` and ``jti``,
        When: :func:`_token_key` runs,
        Then: the key scopes the principal key by token.
        """
        request = MagicMock()
        request.state.token_claims = _claims(user_public_id="u-1", jti="tok-a")
        assert _token_key(request) == "mcp:user:u-1:token:tok-a"

    def test_token_key_without_jti_uses_principal(self) -> None:
        """Given claims with a blank jti, Then the principal key is used.

        Given: claims whose ``jti`` is empty,
        When: :func:`_token_key` runs,
        Then: it falls back to the principal key.
        """
        request = MagicMock()
        request.state.token_claims = _claims(user_public_id="u-2", jti="")
        assert _token_key(request) == "mcp:user:u-2"

    def test_token_key_without_claims_uses_ip(self) -> None:
        """Given no claims, Then the per-token key is the IP key.

        Given: a request without ``token_claims``,
        When: :func:`_token_key` runs,
        Then: the key matches the principal IP fallback.
        """
        request = MagicMock()
        request.state = MagicMock(spec=["token_claims"])
        request.state.token_claims = None
        request.client.host = "10.0.0.9"
        assert _token_key(request) == "mcp:ip:10.0.0.9"


class TestHandshakeClassification:
    """JSON-RPC payload classification."""

    @pytest.mark.parametrize(
        ("payload", "expected"),
        [
            (_rpc("initialize"), True),
            (_rpc("ping"), True),
            (_rpc("tools/list"), True),
            (_rpc("resources/list"), True),
            (_rpc("resources/templates/list"), True),
            (_rpc("prompts/list"), True),
            (_rpc("notifications/initialized", None), True),
            (_rpc("notifications/cancelled", None), True),
            ([_rpc("initialize"), _rpc("notifications/initialized", None)], False),
            (_rpc("tools/call"), False),
            ([_rpc("tools/list"), _rpc("tools/call", 2)], False),
            ([], False),
            ({"jsonrpc": "2.0", "method": 7, "id": 1}, False),
            ({"jsonrpc": "2.0", "id": 1, "result": {}}, False),
            ({"method": "ping", "id": 1}, False),
            ({"jsonrpc": "2.0", "method": "ping", "id": 1, "params": 5}, False),
            ({"jsonrpc": "1.0", "method": "initialize", "id": 1}, False),
            (["initialize"], False),
            ("initialize", False),
            (None, False),
        ],
    )
    def test_is_handshake_payload(self, payload: object, expected: bool) -> None:
        """Only payloads made entirely of handshake methods qualify.

        Given: a decoded JSON-RPC body (single, batch, or malformed),
        When: it is classified,
        Then: handshake is reported only when every message is one.
        """
        assert _is_handshake_payload(payload) is expected


class TestHandshakeBudget:
    """Handshake traffic is exempt from the billable budget."""

    @pytest.mark.usefixtures("enabled_limiter")
    def test_handshake_does_not_spend_tool_budget(self) -> None:
        """A client spawn handshake leaves the tool budget intact.

        Given: a 2/minute billable and 3/minute handshake quota,
        When: one token sends initialize, the initialized notification
            and tools/list, then two tools/call requests,
        Then: every request is admitted and the body reaches the
            downstream app unchanged.
        """
        client = TestClient(_build_harness(_claims(user_public_id="hs-free", jti="hs-1")))
        for message in (
            _rpc("initialize"),
            _rpc("notifications/initialized", None),
            _rpc("tools/list", 2),
        ):
            sent = json.dumps(message).encode()
            response = client.post("/t", content=sent, headers={"content-type": "application/json"})
            assert response.status_code == 200
            assert response.json()["body"].encode("latin-1") == sent
        for request_id in (3, 4):
            assert client.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
        assert client.post("/t", json=_rpc("tools/call", 5)).status_code == 429

    @pytest.mark.usefixtures("enabled_limiter")
    def test_handshake_has_its_own_cap(self) -> None:
        """A reconnect loop is still bounded by the handshake quota.

        Given: a 3/minute handshake quota,
        When: one token sends four initialize requests,
        Then: the fourth is rejected with 429.
        """
        client = TestClient(_build_harness(_claims(user_public_id="hs-cap", jti="hs-2")))
        for request_id in range(3):
            assert client.post("/t", json=_rpc("initialize", request_id)).status_code == 200
        assert client.post("/t", json=_rpc("initialize", 9)).status_code == 429

    @pytest.mark.usefixtures("enabled_limiter")
    def test_non_post_session_requests_are_handshake(self) -> None:
        """GET stream and DELETE session requests spend the handshake quota.

        Given: an exhausted billable quota,
        When: the token opens a GET stream and closes with DELETE,
        Then: both are admitted.
        """
        client = TestClient(_build_harness(_claims(user_public_id="hs-get", jti="hs-3")))
        for request_id in (1, 2):
            assert client.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
        assert client.get("/t").status_code == 200
        assert client.delete("/t").status_code == 200

    @pytest.mark.parametrize(
        ("content", "headers"),
        [
            (b"{not json", {"content-type": "application/json"}),
            (b"[" * 60000, {"content-type": "application/json"}),
            (
                b'{"jsonrpc":"2.0","method":"initialize","id":1}' + b" " * (64 * 1024),
                {"content-type": "application/json"},
            ),
        ],
    )
    @pytest.mark.usefixtures("enabled_limiter")
    def test_unclassifiable_bodies_are_billable(
        self, content: bytes, headers: dict[str, str]
    ) -> None:
        """Invalid, deeply nested or oversize bodies never count as handshake.

        Given: a 2/minute billable quota,
        When: a token sends three unparseable or oversize bodies,
        Then: the third is rejected, proving they spent the billable quota.
        """
        client = TestClient(
            _build_harness(_claims(user_public_id=f"hs-bad-{len(content)}", jti="hs-4"))
        )
        for _ in range(2):
            assert client.post("/t", content=content, headers=headers).status_code == 200
        assert client.post("/t", content=content, headers=headers).status_code == 429

    @pytest.mark.usefixtures("enabled_limiter")
    def test_chunked_body_without_length_is_billable(self) -> None:
        """A body without a Content-Length is never peeked.

        Given: a 2/minute billable quota,
        When: a token streams three initialize bodies without a length,
        Then: the third is rejected.
        """
        client = TestClient(_build_harness(_claims(user_public_id="hs-chunk", jti="hs-5")))

        def _stream() -> Iterator[bytes]:
            yield b'{"jsonrpc":"2.0","method":"initialize","id":1}'

        for _ in range(2):
            assert client.post("/t", content=_stream()).status_code == 200
        assert client.post("/t", content=_stream()).status_code == 429


class _ScriptedReceive:
    """ASGI receive callable that serves scripted messages and counts reads."""

    def __init__(self, messages: list[Message]) -> None:
        """Store the messages to serve, in order.

        Args:
            messages: Messages returned by successive calls.
        """
        self._messages = list(messages)
        self.calls = 0

    async def __call__(self) -> Message:
        """Return the next scripted message, then disconnects."""
        self.calls += 1
        if self._messages:
            return self._messages.pop(0)
        return {"type": "http.disconnect"}


def _post_request(content_length: bytes | None) -> Request:
    """Build a bare POST request with an optional raw Content-Length."""
    headers = [] if content_length is None else [(b"content-length", content_length)]
    return Request({"type": "http", "method": "POST", "path": "/t", "headers": headers})


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b'{"jsonrpc":"2.0","id":1,"method":"ping"}', True),
        (b'\xef\xbb\xbf{"jsonrpc":"2.0","id":1,"method":"ping"}', False),
        (b"[" * 60000, False),
        (b"{bad", False),
        (b"", False),
    ],
)
def test_is_handshake_body_uses_the_transport_decoder(body: bytes, expected: bool) -> None:
    """Raw bodies are decoded exactly as the MCP transport decodes them.

    Given: a raw request body, including a UTF-8 BOM the stdlib
        decoder would accept but the transport rejects,
    When: it is classified,
    Then: only a body the transport can decode and validate is
        handshake traffic.
    """
    assert _is_handshake_body(body) is expected


class TestBoundedPeek:
    """The body peek is bounded and replays exactly what it read."""

    @pytest.mark.asyncio
    async def test_peek_stops_reading_past_the_declared_length(self) -> None:
        """An overrunning stream is not read past its declared length.

        Given: a request declaring 10 bytes whose stream delivers
            40 KiB chunks with ``more_body`` forever,
        When: it is classified,
        Then: reading stops after the first chunk, the request is
            billable, and the replay yields that chunk first and then
            continues with the original stream.
        """
        chunk = b" " * (40 * 1024)
        messages: list[Message] = [
            {"type": "http.request", "body": chunk, "more_body": True} for _ in range(5)
        ]
        receive = _ScriptedReceive(messages)

        classified = await _classify_request(_post_request(b"10"), receive)

        assert classified.handshake is False
        assert classified.disconnected is False
        assert receive.calls == 1
        replayed = [await classified.receive() for _ in range(3)]
        assert [m["body"] for m in replayed] == [chunk, chunk, chunk]
        assert receive.calls == 3

    @pytest.mark.asyncio
    async def test_overrun_below_the_cap_is_billable(self) -> None:
        """A complete handshake body longer than declared is not trusted.

        Given: a request declaring 10 bytes that delivers a complete
            46-byte initialize body, well under 64 KiB,
        When: it is classified,
        Then: it is billable.
        """
        body = b'{"jsonrpc":"2.0","method":"initialize","id":1}'
        receive = _ScriptedReceive([{"type": "http.request", "body": body, "more_body": False}])

        classified = await _classify_request(_post_request(b"10"), receive)

        assert classified.handshake is False

    @pytest.mark.asyncio
    async def test_peek_replays_a_small_body_exactly(self) -> None:
        """A complete body in several chunks is replayed unchanged.

        Given: an initialize body split over two messages,
        When: it is classified,
        Then: it is handshake and the replay yields both messages.
        """
        first: Message = {"type": "http.request", "body": b'{"method":', "more_body": True}
        second: Message = {
            "type": "http.request",
            "body": b'"initialize","id":1,"jsonrpc":"2.0"}',
            "more_body": False,
        }
        receive = _ScriptedReceive([first, second])

        classified = await _classify_request(_post_request(b"46"), receive)

        assert classified.handshake is True
        assert [await classified.receive(), await classified.receive()] == [first, second]

    @pytest.mark.asyncio
    async def test_disconnect_during_peek_is_reported(self) -> None:
        """A client that disconnects mid-peek is reported as disconnected.

        Given: a stream that disconnects before the body ends,
        When: the body is peeked,
        Then: no body is returned, the disconnect is flagged and kept
            for replay.
        """
        receive = _ScriptedReceive([{"type": "http.request", "body": b"{", "more_body": True}])

        peek = await _peek_body(receive, 64)

        assert peek.body is None
        assert peek.disconnected is True
        assert peek.buffered[-1] == {"type": "http.disconnect"}

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (b"123", 123),
            (b"65536", 65536),
            (b"0" * 5000 + b"10", 10),
            (b"0", 0),
            (b"65537", None),
            (b"9" * 5000, None),
            (None, None),
            (b"", None),
            (b"-1", None),
            (b"1e3", None),
            ("\u00b2".encode("latin-1"), None),
        ],
    )
    def test_peekable_length_accepts_only_bounded_ascii_digits(
        self, raw: bytes | None, expected: int | None
    ) -> None:
        """Only an ASCII decimal Content-Length within the cap allows a peek.

        Given: a raw Content-Length header value or none,
        When: it is parsed,
        Then: plain ASCII digits within 64 KiB give a length, even when
            zero-padded far past ``int``'s digit limit. Anything else,
            including over-long values, gives ``None`` without raising.
        """
        assert _peekable_length(_post_request(raw)) == expected

    @pytest.mark.asyncio
    async def test_non_http_scopes_pass_through(self, enabled_limiter: None) -> None:
        """Lifespan and other non-HTTP scopes are not limited.

        Given: the enabled limiter and a lifespan scope,
        When: the middleware is called,
        Then: the downstream app receives the scope untouched.
        """
        seen: list[str] = []

        async def _app(scope: Scope, receive: Receive, send: Send) -> None:
            seen.append(scope["type"])

        async def _receive() -> Message:
            return {"type": "lifespan.startup"}

        async def _send(message: Message) -> None:
            return None

        await PrincipalRateLimitMiddleware(_app)({"type": "lifespan"}, _receive, _send)

        assert seen == ["lifespan"]


def _scope_with_claims(claims: TokenClaims, content_length: bytes) -> Scope:
    """Build a POST scope with claims already stashed by the auth layer."""
    return {
        "type": "http",
        "method": "POST",
        "path": "/t",
        "headers": [(b"content-length", content_length)],
        "state": {"token_claims": claims},
    }


class TestMiddlewareOutcomes:
    """Middleware decisions observed at the ASGI boundary."""

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("enabled_limiter")
    async def test_disconnect_during_peek_is_billed_but_not_dispatched(self) -> None:
        """A client gone mid-upload is billed but never dispatched.

        Given: a client that disconnects while its body is peeked,
        When: the middleware handles it,
        Then: the downstream app is not called, a ``client_disconnected``
            response closes the request out, and the billable bucket is
            spent once.
        """
        dispatched: list[Scope] = []
        sent: list[Message] = []

        async def _app(scope: Scope, receive: Receive, send: Send) -> None:
            dispatched.append(scope)

        async def _send(message: Message) -> None:
            sent.append(message)

        receive = _ScriptedReceive([{"type": "http.request", "body": b"{", "more_body": True}])
        middleware = PrincipalRateLimitMiddleware(_app, rate_limit_item=parse("2/minute"))
        claims = _claims(user_public_id="mw-disconnect", jti="d1")

        await middleware(_scope_with_claims(claims, b"40"), receive, _send)

        assert dispatched == []
        assert sent[0]["status"] == 400
        assert json.loads(sent[1]["body"])["error_code"] == "client_disconnected"
        stats = limiter.limiter.get_window_stats(
            parse("2/minute"), "mcp:user:mw-disconnect:token:d1"
        )
        assert stats.remaining == 1

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("enabled_limiter")
    async def test_bom_ping_spends_the_billable_buckets(self) -> None:
        """A body the transport cannot parse is billed, not handshake.

        Given: a ``ping`` body prefixed with a UTF-8 BOM,
        When: the middleware admits it,
        Then: the per-token and principal billable buckets are spent and
            the handshake bucket is untouched.
        """

        async def _app(scope: Scope, receive: Receive, send: Send) -> None:
            await JSONResponse({"ok": True})(scope, receive, send)

        async def _send(message: Message) -> None:
            return None

        body = b'\xef\xbb\xbf{"jsonrpc":"2.0","id":1,"method":"ping"}'
        receive = _ScriptedReceive([{"type": "http.request", "body": body, "more_body": False}])
        claims = _claims(user_public_id="mw-bom", jti="b1")

        await PrincipalRateLimitMiddleware(_app)(
            _scope_with_claims(claims, str(len(body)).encode()), receive, _send
        )

        token_key = "mcp:user:mw-bom:token:b1"
        billable = limiter.limiter.get_window_stats(parse(MCP_RATE_LIMIT), token_key)
        backstop = limiter.limiter.get_window_stats(
            parse(MCP_PRINCIPAL_RATE_LIMIT), "mcp:user:mw-bom:all"
        )
        handshake = limiter.limiter.get_window_stats(
            parse(MCP_HANDSHAKE_RATE_LIMIT), f"{token_key}:handshake"
        )
        assert billable.remaining == parse(MCP_RATE_LIMIT).amount - 1
        assert backstop.remaining == parse(MCP_PRINCIPAL_RATE_LIMIT).amount - 1
        assert handshake.remaining == parse(MCP_HANDSHAKE_RATE_LIMIT).amount

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("enabled_limiter")
    async def test_failed_hit_rejects_instead_of_admitting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hit lost to a shared-store race fails closed.

        Given: buckets that test as available but whose hit fails, as
            when another worker wins a race on a shared store,
        When: the middleware handles a tool call,
        Then: it answers 429 with the neutral detail and does not
            dispatch.
        """
        monkeypatch.setattr(limiter.limiter, "hit", lambda *_args: False)
        dispatched: list[Scope] = []
        sent: list[Message] = []

        async def _app(scope: Scope, receive: Receive, send: Send) -> None:
            dispatched.append(scope)

        async def _send(message: Message) -> None:
            sent.append(message)

        body = json.dumps(_rpc("tools/call")).encode()
        receive = _ScriptedReceive([{"type": "http.request", "body": body, "more_body": False}])
        claims = _claims(user_public_id="mw-race", jti="r1")

        await PrincipalRateLimitMiddleware(_app)(
            _scope_with_claims(claims, str(len(body)).encode()), receive, _send
        )

        assert dispatched == []
        assert sent[0]["status"] == 429
        assert json.loads(sent[1]["body"])["detail"] == (
            "MCP rate limit exceeded. Retry after the window resets."
        )


class TestRealTransport:
    """The limiter in front of the real MCP Streamable HTTP app."""

    @pytest.mark.usefixtures("enabled_limiter")
    def test_handshake_and_tool_call_reach_the_mcp_transport(self) -> None:
        """Peeked bodies reach the real MCP app and bill correctly.

        Given: the real MCP sub-application with the limiter enabled,
        When: a token initializes, then calls a tool,
        Then: the transport answers both from the replayed bodies, the
            handshake spends only its own bucket, and the tool call
            spends the per-token bucket.
        """
        svc = Mock(ai_integration_enabled=AsyncMock(return_value=True))
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        claims = _claims(user_public_id="real-transport", jti="real-1").model_copy(
            update={"role": UserRole.AI_REVIEWER, "permissions": [], "permission_scope_version": 2}
        )
        token_key = "mcp:user:real-transport:token:real-1"
        headers = {
            "Accept": "application/json, text/event-stream",
            "Authorization": "Bearer placeholder-not-a-secret",
        }
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(claims=claims, rejection_reason=None)
            )
            mock_get.return_value = token_manager
            with TestClient(app) as client:
                initialized = client.post(
                    "/",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": {},
                            "clientInfo": {"name": "pytest", "version": "1"},
                        },
                    },
                )
                assert initialized.status_code == 200
                assert '"serverInfo"' in initialized.text
                handshake_stats = limiter.limiter.get_window_stats(
                    parse(MCP_HANDSHAKE_RATE_LIMIT), f"{token_key}:handshake"
                )
                assert handshake_stats.remaining == parse(MCP_HANDSHAKE_RATE_LIMIT).amount - 1
                assert (
                    limiter.limiter.get_window_stats(parse(MCP_RATE_LIMIT), token_key).remaining
                    == parse(MCP_RATE_LIMIT).amount
                )
                called = client.post(
                    "/",
                    headers=headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {"name": "list_instruments", "arguments": {"exchange": "kraken"}},
                    },
                )
        assert called.status_code == 200
        assert "read:market_data" in called.text
        billable_stats = limiter.limiter.get_window_stats(parse(MCP_RATE_LIMIT), token_key)
        assert billable_stats.remaining == parse(MCP_RATE_LIMIT).amount - 1


class TestPerTokenBudget:
    """Tokens of one principal have separate budgets with a shared backstop."""

    @pytest.mark.usefixtures("enabled_limiter")
    def test_tokens_of_one_principal_get_separate_buckets(self) -> None:
        """Two installs of one delegate do not starve each other.

        Given: a 2/minute per-token quota and one principal with two tokens,
        When: each token sends two tool calls,
        Then: all four are admitted.
        """
        client_a = TestClient(_build_harness(_claims(user_public_id="tok-shared", jti="a")))
        client_b = TestClient(_build_harness(_claims(user_public_id="tok-shared", jti="b")))
        for request_id in (1, 2):
            assert client_a.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
            assert client_b.post("/t", json=_rpc("tools/call", request_id)).status_code == 200

    @pytest.mark.usefixtures("enabled_limiter")
    def test_principal_backstop_caps_all_tokens(self) -> None:
        """Many tokens of one principal still share the backstop.

        Given: a 2/minute per-token quota and a 3/minute principal backstop,
        When: three tokens of the same principal each send one tool call,
            then a fourth token sends one,
        Then: the fourth is rejected and its token budget stays unspent.
        """
        for jti in ("p1", "p2", "p3"):
            client = TestClient(
                _build_harness(
                    _claims(user_public_id="tok-backstop", jti=jti), principal_limit="3/minute"
                )
            )
            assert client.post("/t", json=_rpc("tools/call")).status_code == 200
        blocked = TestClient(
            _build_harness(
                _claims(user_public_id="tok-backstop", jti="p4"), principal_limit="3/minute"
            )
        )
        assert blocked.post("/t", json=_rpc("tools/call")).status_code == 429
        token_item = parse("2/minute")
        backstop_item = parse("3/minute")
        p4_stats = limiter.limiter.get_window_stats(token_item, "mcp:user:tok-backstop:token:p4")
        backstop_stats = limiter.limiter.get_window_stats(
            backstop_item, "mcp:user:tok-backstop:all"
        )
        assert p4_stats.remaining == 2
        assert backstop_stats.remaining == 0

    @pytest.mark.usefixtures("enabled_limiter")
    def test_token_rejection_spends_no_backstop(self) -> None:
        """A per-token rejection leaves the principal backstop untouched.

        Given: a 2/minute per-token quota and a 3/minute backstop,
        When: one token sends three tool calls,
        Then: the third is rejected and the backstop has exactly one
            call left.
        """
        client = TestClient(
            _build_harness(
                _claims(user_public_id="tok-exact", jti="e1"), principal_limit="3/minute"
            )
        )
        for request_id in (1, 2):
            assert client.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
        assert client.post("/t", json=_rpc("tools/call", 3)).status_code == 429
        stats = limiter.limiter.get_window_stats(parse("3/minute"), "mcp:user:tok-exact:all")
        assert stats.remaining == 1

    def test_default_handshake_and_principal_limits_parse(self) -> None:
        """The new default quotas parse to valid windows.

        Pins the handshake and principal defaults at or above the billable one.
        """
        billable = parse(MCP_RATE_LIMIT).amount
        assert parse(MCP_HANDSHAKE_RATE_LIMIT).amount >= billable
        assert parse(MCP_PRINCIPAL_RATE_LIMIT).amount >= billable


class TestComposedDisconnect:
    """A disconnect mid-peek through the full composed MCP sub-app."""

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("enabled_limiter")
    async def test_disconnect_through_composed_app_raises_nothing(self) -> None:
        """Enclosing middleware sees a response, not "No response returned".

        Given: the real MCP sub-application with its authentication
            middleware, and a client that disconnects mid-body,
        When: the request is handled at the ASGI boundary,
        Then: no exception escapes, the limiter's ``client_disconnected``
            response is what leaves the stack, and no 500 is attempted.
        """
        svc = Mock(ai_integration_enabled=AsyncMock(return_value=True))
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        claims = _claims(user_public_id="composed-disconnect", jti="cd-1")
        sent: list[Message] = []

        async def _send(message: Message) -> None:
            sent.append(message)

        receive = _ScriptedReceive([{"type": "http.request", "body": b"{", "more_body": True}])
        scope: Scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "https",
            "path": "/",
            "raw_path": b"/",
            "root_path": "",
            "query_string": b"",
            "headers": [
                (b"host", b"snapper.ch"),
                (b"authorization", b"Bearer placeholder-not-a-secret"),
                (b"accept", b"application/json, text/event-stream"),
                (b"content-type", b"application/json"),
                (b"content-length", b"40"),
            ],
            "client": ("127.0.0.1", 50000),
            "server": ("snapper.ch", 443),
        }
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(claims=claims, rejection_reason=None)
            )
            mock_get.return_value = token_manager
            await app(scope, receive, _send)

        starts = [m for m in sent if m["type"] == "http.response.start"]
        assert [m["status"] for m in starts] == [400]
        body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
        assert json.loads(body)["error_code"] == "client_disconnected"
