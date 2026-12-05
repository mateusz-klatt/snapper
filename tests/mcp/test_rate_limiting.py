"""Tests for the MCP per-principal rate limiter.

Covers :class:`PrincipalRateLimitMiddleware` — guards against
regressions where ``build_mcp_app`` could drop the rate-limit
surface. The suite exercises the sliding-window behaviour
through a minimal Starlette app so the assertions do not depend
on the heavier MCPServer dispatcher.
"""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from typing import Any
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from limits import parse
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.mcp.rate_limiting import MCP_HANDSHAKE_RATE_LIMIT
from snapper.mcp.rate_limiting import MCP_PRINCIPAL_RATE_LIMIT
from snapper.mcp.rate_limiting import MCP_RATE_LIMIT
from snapper.mcp.rate_limiting import PrincipalRateLimitMiddleware
from snapper.mcp.rate_limiting import _is_handshake_payload
from snapper.mcp.rate_limiting import _is_handshake_request
from snapper.mcp.rate_limiting import _principal_key
from snapper.mcp.rate_limiting import _token_key
from snapper.server.rate_limiting import limiter


@pytest.fixture
def enabled_limiter() -> Any:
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
        return JSONResponse({"ok": True, "received": len(body)})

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

    def test_within_quota_requests_succeed(self, enabled_limiter: Any) -> None:
        """Requests under the cap pass through with 200.

        Given: a 2/minute quota and one authenticated principal,
        When: two sequential POSTs arrive,
        Then: both return 200 and downstream handler executes.
        """
        _ = enabled_limiter
        app = _build_harness(_claims(user_public_id="rl-under"))
        client = TestClient(app)
        r1 = client.post("/t", json={})
        r2 = client.post("/t", json={})
        assert r1.status_code == 200
        assert r2.status_code == 200

    def test_over_quota_returns_429_error_code(self, enabled_limiter: Any) -> None:
        """Third request within window → 429 with vendor-neutral envelope.

        Given: a 2/minute quota and three rapid requests,
        When: the third hits the middleware,
        Then: it responds 429 with
            ``error_code='rate_limit_exceeded'`` and a
            ``Retry-After`` header — pins the wire contract clients
            branch on.
        """
        _ = enabled_limiter
        app = _build_harness(_claims(user_public_id="rl-over"))
        client = TestClient(app)
        for _ in range(2):
            assert client.post("/t", json={}).status_code == 200
        rejected = client.post("/t", json={})
        assert rejected.status_code == 429
        body = rejected.json()
        assert body["error_code"] == "rate_limit_exceeded"
        assert rejected.headers.get("retry-after") == "60"

    def test_different_principals_get_separate_buckets(self, enabled_limiter: Any) -> None:
        """Two delegates with distinct ids do not starve each other.

        Given: a 2/minute quota and two principals each sending up
            to their per-principal cap,
        When: the fourth total request — which would exhaust a
            shared pool — arrives from the second principal,
        Then: it is admitted because the limiter key includes the
            principal id. Pins the per-principal contract.
        """
        _ = enabled_limiter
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
            ([_rpc("initialize"), _rpc("notifications/initialized", None)], True),
            (_rpc("tools/call"), False),
            ([_rpc("tools/list"), _rpc("tools/call", 2)], False),
            ([], False),
            ({"jsonrpc": "2.0", "method": 7, "id": 1}, False),
            ({"jsonrpc": "2.0", "id": 1, "result": {}}, False),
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

    def test_handshake_does_not_spend_tool_budget(self, enabled_limiter: Any) -> None:
        """A client spawn handshake leaves the tool budget intact.

        Given: a 2/minute billable and 3/minute handshake quota,
        When: one token sends initialize, the initialized notification
            and tools/list, then two tools/call requests,
        Then: every request is admitted and the body reaches the
            downstream app unchanged.
        """
        _ = enabled_limiter
        client = TestClient(_build_harness(_claims(user_public_id="hs-free", jti="hs-1")))
        for message in (
            _rpc("initialize"),
            _rpc("notifications/initialized", None),
            _rpc("tools/list", 2),
        ):
            response = client.post("/t", json=message)
            assert response.status_code == 200
            assert response.json()["received"] > 0
        for request_id in (3, 4):
            assert client.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
        assert client.post("/t", json=_rpc("tools/call", 5)).status_code == 429

    def test_handshake_has_its_own_cap(self, enabled_limiter: Any) -> None:
        """A reconnect loop is still bounded by the handshake quota.

        Given: a 3/minute handshake quota,
        When: one token sends four initialize requests,
        Then: the fourth is rejected with 429.
        """
        _ = enabled_limiter
        client = TestClient(_build_harness(_claims(user_public_id="hs-cap", jti="hs-2")))
        for request_id in range(3):
            assert client.post("/t", json=_rpc("initialize", request_id)).status_code == 200
        assert client.post("/t", json=_rpc("initialize", 9)).status_code == 429

    def test_non_post_session_requests_are_handshake(self, enabled_limiter: Any) -> None:
        """GET stream and DELETE session requests spend the handshake quota.

        Given: an exhausted billable quota,
        When: the token opens a GET stream and closes with DELETE,
        Then: both are admitted.
        """
        _ = enabled_limiter
        client = TestClient(_build_harness(_claims(user_public_id="hs-get", jti="hs-3")))
        for request_id in (1, 2):
            assert client.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
        assert client.get("/t").status_code == 200
        assert client.delete("/t").status_code == 200

    @pytest.mark.parametrize(
        ("content", "headers"),
        [
            (b"{not json", {"content-type": "application/json"}),
            (
                b'{"jsonrpc":"2.0","method":"initialize","id":1}' + b" " * (64 * 1024),
                {"content-type": "application/json"},
            ),
        ],
    )
    def test_unclassifiable_bodies_are_billable(
        self, enabled_limiter: Any, content: bytes, headers: dict[str, str]
    ) -> None:
        """Invalid or oversize bodies never count as handshake.

        Given: a 2/minute billable quota,
        When: a token sends three unparseable or oversize bodies,
        Then: the third is rejected, proving they spent the billable quota.
        """
        _ = enabled_limiter
        client = TestClient(
            _build_harness(_claims(user_public_id=f"hs-bad-{len(content)}", jti="hs-4"))
        )
        for _ in range(2):
            assert client.post("/t", content=content, headers=headers).status_code == 200
        assert client.post("/t", content=content, headers=headers).status_code == 429

    def test_chunked_body_without_length_is_billable(self, enabled_limiter: Any) -> None:
        """A body without a Content-Length is never peeked.

        Given: a 2/minute billable quota,
        When: a token streams three initialize bodies without a length,
        Then: the third is rejected.
        """
        _ = enabled_limiter
        client = TestClient(_build_harness(_claims(user_public_id="hs-chunk", jti="hs-5")))

        def _stream() -> Iterator[bytes]:
            yield b'{"jsonrpc":"2.0","method":"initialize","id":1}'

        for _ in range(2):
            assert client.post("/t", content=_stream()).status_code == 200
        assert client.post("/t", content=_stream()).status_code == 429


@pytest.mark.asyncio
async def test_body_longer_than_declared_length_is_billable() -> None:
    """A body that overruns its declared length is never trusted.

    Given: a raw ASGI request declaring a small Content-Length but
        delivering an initialize body padded past the peek limit,
    When: it is classified,
    Then: it is billable rather than handshake.
    """
    body = b'{"jsonrpc":"2.0","method":"initialize","id":1}' + b" " * (64 * 1024)
    delivered = False

    async def _receive() -> dict[str, object]:
        nonlocal delivered
        if delivered:
            return {"type": "http.disconnect"}
        delivered = True
        return {"type": "http.request", "body": body, "more_body": False}

    scope: dict[str, object] = {
        "type": "http",
        "method": "POST",
        "path": "/t",
        "headers": [(b"content-length", b"10")],
    }
    assert await _is_handshake_request(Request(scope, _receive)) is False


class TestPerTokenBudget:
    """Tokens of one principal have separate budgets with a shared backstop."""

    def test_tokens_of_one_principal_get_separate_buckets(self, enabled_limiter: Any) -> None:
        """Two installs of one delegate do not starve each other.

        Given: a 2/minute per-token quota and one principal with two tokens,
        When: each token sends two tool calls,
        Then: all four are admitted.
        """
        _ = enabled_limiter
        client_a = TestClient(_build_harness(_claims(user_public_id="tok-shared", jti="a")))
        client_b = TestClient(_build_harness(_claims(user_public_id="tok-shared", jti="b")))
        for request_id in (1, 2):
            assert client_a.post("/t", json=_rpc("tools/call", request_id)).status_code == 200
            assert client_b.post("/t", json=_rpc("tools/call", request_id)).status_code == 200

    def test_principal_backstop_caps_all_tokens(self, enabled_limiter: Any) -> None:
        """Many tokens of one principal still share the backstop.

        Given: a 2/minute per-token quota and a 3/minute principal backstop,
        When: three tokens of the same principal each send one tool call,
            then a fourth token sends one,
        Then: the fourth is rejected and its token budget stays unspent.
        """
        _ = enabled_limiter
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
        assert limiter.limiter.test(parse("2/minute"), "mcp:user:tok-backstop:token:p4")

    def test_default_handshake_and_principal_limits_parse(self) -> None:
        """The new default quotas parse to valid windows.

        Pins the handshake and principal defaults at or above the billable one.
        """
        billable = parse(MCP_RATE_LIMIT).amount
        assert parse(MCP_HANDSHAKE_RATE_LIMIT).amount >= billable
        assert parse(MCP_PRINCIPAL_RATE_LIMIT).amount >= billable
