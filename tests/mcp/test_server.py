"""tests for the MCP sub-app factory + middleware stack.

Verifies the three-layer composition from
:func:`snapper.mcp.server.build_mcp_app`:

1. :class:`FeatureFlagMiddleware` — 503 unless ``ai_integration_enabled``
   is explicitly True; fail-closed when the flag is False, when the
   settings row is absent, and when the settings service hasn't
   initialized yet.
2. :class:`BearerAuthMiddleware` — 401 on missing / malformed /
   unverifiable Bearer; populates ``request.state.token_claims`` on
   success.
3. MCPServer downstream handler receives the request only when both
   gates admit.

The tests use Starlette's :class:`TestClient` against the sub-app
directly (not mounted), so framework-level behavior is exercised
without relying on FastAPI lifespan wiring.
"""

import json
from datetime import UTC
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from snapper.application.services.settings import SettingsService
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import REJECTION_REASON_INVALID
from snapper.auth.tokens import REJECTION_REASON_USER_DEACTIVATED
from snapper.auth.tokens import VerifyOutcome
from snapper.mcp.server import BearerAuthMiddleware
from snapper.mcp.server import FeatureFlagMiddleware
from snapper.mcp.server import build_mcp_app
from snapper.mcp.server import get_current_claims

_TEST_TOKEN_PLACEHOLDER = "dummy.value.used.by.tests.only"


def _make_settings_service(*, enabled: bool) -> Mock:
    """Build a :class:`SettingsService`-spec mock with the flag preset.

    The middleware fresh-reads the flag through the async
    ``get_setting_fresh`` (the spec'd mock auto-wraps it in an
    AsyncMock), which returns the parsed boolean the DB row yields —
    never the raw cached string.
    """
    svc = Mock(spec=SettingsService)
    svc.get_setting_fresh.return_value = enabled
    return svc


def _make_token_claims() -> TokenClaims:
    """Return a representative :class:`TokenClaims` for a delegate."""
    now = int(datetime.now(UTC).timestamp())
    return TokenClaims(
        sub="user-ai-1",
        username="ai-delegate-1",
        role=UserRole.AI_DELEGATE,
        permissions=["read:market_data", "create:orders"],
        exp=now + 3600,
        iat=now,
        jti="jti-mcp",
        sid="sid-mcp",
    )


class TestFeatureFlagMiddleware:
    """503 responses when the AI integration flag is off."""

    def test_flag_off_returns_503_feature_disabled(self) -> None:
        """Given ``ai_integration_enabled=False``, Then 503.

        Given: MCP sub-app wired to a settings service whose
            ``ai_integration_enabled`` flag returns ``False``,
        When: any POST reaches the mount point,
        Then: the response is HTTP 503 with
            ``error_code="feature_disabled"`` —
            always-mounted-but-gated semantics.
        """
        svc = _make_settings_service(enabled=False)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 503
        body = response.json()
        assert body["error_code"] == "feature_disabled"

    def test_settings_service_missing_returns_503_feature_disabled(self) -> None:
        """Lifespan-not-ready → fail-closed 503 ``feature_disabled``.

        Given: MCP sub-app whose getter returns ``None`` (FastAPI
            lifespan hasn't finished initializing settings_service),
        When: a request arrives,
        Then: the feature-flag middleware fails closed and returns
            the same 503 ``feature_disabled`` envelope as an
            explicitly disabled flag — the surface is unreachable
            before the settings service initialises. No unhandled
            500, and no pass-through to the auth layer.
        """
        app = build_mcp_app(settings_service_getter=lambda: None, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_absent_flag_row_keeps_the_surface_closed(self) -> None:
        """Key missing from settings → fresh read None, 503 ``feature_disabled``.

        Regression pin for the fail-closed contract: the documented
        AND-gate (env flag AND db flag) must not silently degrade to
        env-only when the settings row is missing.

        Given: MCP sub-app with a settings service whose
            ``get_setting_fresh`` returns ``None`` because no active
            row exists for the key,
        When: a request arrives,
        Then: the feature-flag middleware rejects it with 503
            ``feature_disabled`` — the absent row counts as OFF, and
            the middleware fresh-read exactly the flag key.
        """
        svc = Mock(spec=SettingsService)
        svc.get_setting_fresh.return_value = None
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"
        svc.get_setting_fresh.assert_awaited_with("ai_integration_enabled")

    def test_flag_on_passes_through_to_auth(self) -> None:
        """Flag explicitly on → request reaches the next middleware.

        Given: a settings service whose flag resolves to ``True``,
        When: a request without an Authorization header arrives,
        Then: the feature-flag middleware admits it and the
            downstream bearer middleware rejects the missing header
            with 401 ``missing_bearer_token`` — proving the gate
            opens only on an explicit operator enable.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 401
        assert response.json()["error_code"] == "missing_bearer_token"

    def test_parsed_string_true_keeps_the_gate_closed(self) -> None:
        """Fresh-parsed string ``'true'`` → 503 ``feature_disabled``.

        Regression pin for the representation-flip blocker: a stored
        JSON-quoted ``'"true"'`` fresh-reads (via ``_parse_value``'s
        JSON-first parse) as the *string* ``'true'`` — not the boolean
        a legitimate raw ``true`` row yields. The boolean-only
        predicate must keep the gate closed on it; the previous
        string-accepting predicate opened here.

        Given: a settings service whose fresh-read flag value is the
            string ``'true'``,
        When: a POST reaches the mount point,
        Then: the strict predicate rejects it and the middleware
            returns 503 ``feature_disabled``.
        """
        svc = Mock(spec=SettingsService)
        svc.get_setting_fresh.return_value = "true"
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_parsed_boolean_true_opens_the_gate(self) -> None:
        """Fresh-parsed boolean ``True`` → gate opens (401 downstream).

        The documented enable flow stores the raw string ``true``; the
        fresh read parses it through ``_parse_value`` to the boolean
        ``True`` before the predicate runs, so an enable takes effect
        on the very next request in every worker — no cache, no
        broadcast dependency.

        Given: a settings service whose fresh-read flag value is the
            parsed boolean ``True``,
        When: a POST without an Authorization header arrives,
        Then: the feature gate admits it and the downstream bearer
            middleware answers 401 ``missing_bearer_token``.
        """
        svc = Mock(spec=SettingsService)
        svc.get_setting_fresh.return_value = True
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 401
        assert response.json()["error_code"] == "missing_bearer_token"

    @pytest.mark.parametrize("fresh", ["true", "false", "False", "junk", 0, 1, None])
    def test_non_boolean_fresh_values_keep_the_gate_closed(self, fresh: object) -> None:
        """Non-boolean fresh-read values → 503 ``feature_disabled``.

        Given: a settings service whose fresh-read flag value is any
            non-boolean representation ``_parse_value`` can yield (the
            strings ``'true'`` / ``'false'`` / ``'False'`` / junk from
            quoted or malformed rows, the ints ``0`` / ``1``, or
            ``None`` for an absent row),
        When: a POST reaches the mount point,
        Then: the gate fails closed with 503 ``feature_disabled`` —
            only the parsed boolean ``True`` opens the surface.
        """
        svc = Mock(spec=SettingsService)
        svc.get_setting_fresh.return_value = fresh
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"


class TestBearerAuthMiddleware:
    """Bearer-header requirements when the flag is on."""

    def test_missing_bearer_header_returns_401(self) -> None:
        """No Authorization header → 401 ``missing_bearer_token``.

        Given: the feature flag is on so the request reaches auth,
        When: no ``Authorization: Bearer`` header is set,
        Then: HTTP 401 with
            ``error_code="missing_bearer_token"`` is returned, and
            MCPServer downstream is never invoked.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/mcp", json={})
        assert response.status_code == 401
        body = response.json()
        assert body["error_code"] == "missing_bearer_token"
        assert response.headers["www-authenticate"] == "Bearer"

    def test_non_bearer_scheme_returns_401(self) -> None:
        """``Authorization: Basic ...`` → 401 ``missing_bearer_token``.

        Given: the flag is on and the request carries a non-Bearer
            Authorization header,
        When: the middleware inspects the header,
        Then: HTTP 401 ``missing_bearer_token`` — the MCP transport
            requires Bearer specifically; the extractor returns
            ``None`` for any other scheme.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post(
            "/mcp",
            headers={"Authorization": "Basic dXNlcjpwYXNz"},
            json={},
        )
        assert response.status_code == 401
        assert response.json()["error_code"] == "missing_bearer_token"

    def test_repository_getter_returns_none_yields_503(self) -> None:
        """Lifespan-not-ready repo → 503 ``mcp_unavailable``.

        Given: the feature flag is on and a Bearer token is present
            but the repository_getter returns ``None`` (e.g., FastAPI
            lifespan hasn't finished wiring the DB singleton),
        When: the bearer middleware processes the request,
        Then: HTTP 503 with ``error_code="mcp_unavailable"`` is
            returned BEFORE any TokenManager call. The alternative —
            silently skipping the DB-backed check — would let
            revoked JWTs through during startup, defeating the
            DB-backed revocation contract.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: None)
        client = TestClient(app)
        response = client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}"},
            json={},
        )
        assert response.status_code == 503
        assert response.json()["error_code"] == "mcp_unavailable"

    def test_rejection_with_unexpected_none_reason_falls_back_to_invalid(self) -> None:
        """Defensive: ``None`` rejection_reason maps to ``invalid_bearer_token``.

        Pins the defensive default in ``_build_rejection_response``
        so a future ``VerifyOutcome`` with a ``None`` reason (which
        should never happen in production but could emerge from a
        refactor bug) falls through to ``invalid_bearer_token``
        instead of accidentally leaking ``user_deactivated``.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(claims=None, rejection_reason=None)
            )
            mock_get.return_value = token_manager
            response = client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}"},
                json={},
            )
        assert response.status_code == 401
        assert response.json()["error_code"] == "invalid_bearer_token"

    def test_deactivated_user_token_returns_401_user_deactivated(self) -> None:
        """Deactivated user's token → 401 ``user_deactivated``.

        Given: the flag is on, the bearer token passes JWT signature
            + expiry, but the DB-backed verify rejects it
            because ``users.is_active=False`` — ``verify_token_with_reason``
            returns a ``VerifyOutcome`` with
            ``rejection_reason=REJECTION_REASON_USER_DEACTIVATED``.
        When: the middleware processes the request,
        Then: HTTP 401 is returned with
            ``error_code="user_deactivated"`` — distinct from
            ``invalid_bearer_token`` so MCP clients surface a
            re-login prompt instead of attempting a refresh that
            would fail with the same verdict.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(
                    claims=None, rejection_reason=REJECTION_REASON_USER_DEACTIVATED
                )
            )
            mock_get.return_value = token_manager
            response = client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}"},
                json={},
            )
        assert response.status_code == 401
        assert response.json()["error_code"] == "user_deactivated"
        assert response.headers["www-authenticate"] == 'Bearer error="invalid_token"'

    def test_invalid_bearer_token_returns_401_invalid_bearer(self) -> None:
        """Unverifiable JWT → 401 ``invalid_bearer_token``.

        Given: the flag is on and a Bearer token is present but the
            :class:`TokenManager` returns ``None`` for verification,
        When: the middleware processes the request,
        Then: HTTP 401 with
            ``error_code="invalid_bearer_token"`` — distinct from
            missing-header so MCP clients know to refresh rather
            than obtain a new token from scratch.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_db = AsyncMock(return_value=None)
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(
                    claims=None,
                    rejection_reason=REJECTION_REASON_INVALID,
                )
            )
            token_manager._verify_cache = {}
            mock_get.return_value = token_manager
            response = client.post(
                "/mcp",
                headers={"Authorization": "Bearer tampered.jwt"},
                json={},
            )
        assert response.status_code == 401
        assert response.json()["error_code"] == "invalid_bearer_token"
        assert response.headers["www-authenticate"] == 'Bearer error="invalid_token"'

    def test_valid_bearer_stashes_claims_on_request_state(self) -> None:
        """Valid JWT → middleware stack admits and exposes claims downstream.

        Given: the full composed middleware chain (feature flag ON +
            bearer auth) wrapping a minimal echo downstream app that
            reflects ``request.state.token_claims`` as JSON,
        When: a Bearer-bearing request reaches the downstream,
        Then: the echo handler sees the verified :class:`TokenClaims`
            on ``request.state`` — proving the middleware populates
            the attribute for the tool-dispatch contract. The
            downstream status is 200 (MCPServer is not invoked here;
            the echo stub replaces it).
        """

        def _echo_claims(request: Request) -> JSONResponse:
            claims = getattr(request.state, "token_claims", None)
            if claims is None:
                return JSONResponse({"seen": None}, status_code=200)
            return JSONResponse({"seen": claims.username}, status_code=200)

        downstream = Starlette(routes=[Route("/mcp", _echo_claims, methods=["POST"])])
        svc = _make_settings_service(enabled=True)
        downstream.add_middleware(BearerAuthMiddleware, repository_getter=lambda: Mock())
        downstream.add_middleware(
            FeatureFlagMiddleware,
            settings_service_getter=lambda: svc,
        )
        claims = _make_token_claims()
        client = TestClient(downstream)
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_db = AsyncMock(return_value=claims)
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(
                    claims=claims,
                    rejection_reason=None,
                )
            )
            mock_get.return_value = token_manager
            response = client.post(
                "/mcp",
                headers={"Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}"},
                json={},
            )
        assert response.status_code == 200
        assert response.json()["seen"] == "ai-delegate-1"


class TestStandaloneSseGetRejection:
    """The unused standalone SSE ``GET`` stream is rejected with 405."""

    def test_get_returns_405_before_auth(self) -> None:
        """A ``GET`` is answered 405 ahead of the bearer check.

        Given: the composed MCP sub-app,
        When: a ``GET`` — the client's standalone SSE stream request —
            arrives with no Authorization header,
        Then: HTTP 405 with ``error_code="method_not_allowed"`` and an
            ``Allow: POST, DELETE`` header is returned. The outermost
            method gate rejects it before the DB-backed bearer check
            (proven by the absence of an Authorization header), so the
            SDK client skips the stream instead of holding it open and
            starving ``POST`` responses behind the production proxy.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.get("/")
        assert response.status_code == 405
        assert response.headers["allow"] == "POST, DELETE"
        assert response.json()["error_code"] == "method_not_allowed"

    def test_nested_get_passes_through_to_auth(self) -> None:
        """A nested ``GET`` is not mistaken for the standalone SSE stream."""
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.get("/.well-known/oauth-protected-resource")
        assert response.status_code == 401
        assert response.json()["error_code"] == "missing_bearer_token"

    def test_post_still_passes_through_to_auth(self) -> None:
        """A ``POST`` is forwarded past the method gate to auth.

        Given: the composed MCP sub-app,
        When: a ``POST`` with no Authorization header arrives,
        Then: the method gate forwards it and the bearer middleware
            returns 401 ``missing_bearer_token`` — confirming the GET
            rejection does not intercept the JSON-RPC request path.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        client = TestClient(app)
        response = client.post("/", json={})
        assert response.status_code == 401
        assert response.json()["error_code"] == "missing_bearer_token"


class TestMCPContext:
    """Context access used by MCPServer tool handlers."""

    def test_get_current_claims_raises_when_context_unset(self) -> None:
        """Missing ContextVar state → explicit middleware wiring error.

        Given: no :class:`BearerAuthMiddleware` has authenticated the
            current call and populated ``TOKEN_CLAIMS_CTX``,
        When: a tool handler tries to read the current claims,
        Then: :class:`RuntimeError` is raised with a message that
            points at middleware-chain misconfiguration.
        """
        with pytest.raises(RuntimeError, match="without an authenticated token_claims"):
            get_current_claims()


class TestMCPAppComposition:
    """Structural assertions on the sub-app factory output."""

    def test_build_mcp_app_returns_starlette_instance(self) -> None:
        """Factory returns a Starlette app ready to mount.

        Given: a configured settings_service_getter,
        When: :func:`build_mcp_app` is invoked,
        Then: a Starlette instance is returned (concrete type may
            be a Starlette subclass from the MCP SDK; duck-typed by
            ``routes`` attribute presence).
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        assert hasattr(app, "routes")
        assert hasattr(app, "user_middleware")

    def test_streamable_http_transport_remains_at_mount_root(self) -> None:
        """The MCP 2.0 transport path remains the mounted app root.

        Given: the MCP sub-application built with MCP 2.0,
        When: its streamable HTTP routes are inspected,
        Then: the transport is registered at ``/`` and not the new ``/mcp`` default.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        route_paths = {route.path for route in app.routes}
        assert "/" in route_paths
        assert "/mcp" not in route_paths

    def test_reverse_proxy_host_header_reaches_mcp_server_transport(self) -> None:
        """Production Host headers must not trip MCPServer localhost protection.

        Given: a mounted MCP app handling a request for the public
            ``snapper.ch`` host,
        When: a valid bearer initializes the streamable HTTP transport,
        Then: MCPServer accepts the request instead of returning
            ``421 Invalid Host header``.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        claims = _make_token_claims()
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(claims=claims, rejection_reason=None)
            )
            mock_get.return_value = token_manager
            with TestClient(app) as client:
                response = client.post(
                    "/",
                    headers={
                        "Accept": "application/json, text/event-stream",
                        "Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}",
                        "Host": "snapper.ch",
                    },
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
        assert response.status_code == 200
        assert "Invalid Host header" not in response.text

    def test_permission_error_reaches_client_as_tool_error(self) -> None:
        """Raised permission errors remain MCP tool errors.

        Given: an authenticated reviewer without market-data permission,
        When: the client calls the registered ``list_instruments`` tool,
        Then: MCP returns ``isError=true`` with the permission failure text.
        """
        svc = _make_settings_service(enabled=True)
        app = build_mcp_app(settings_service_getter=lambda: svc, repository_getter=lambda: Mock())
        claims = _make_token_claims().model_copy(
            update={
                "role": UserRole.AI_REVIEWER,
                "permissions": [],
                "permission_scope_version": 2,
            }
        )
        with patch("snapper.mcp.server.get_token_manager") as mock_get:
            token_manager = Mock()
            token_manager.verify_token_with_reason = AsyncMock(
                return_value=VerifyOutcome(claims=claims, rejection_reason=None)
            )
            mock_get.return_value = token_manager
            with TestClient(app) as client:
                response = client.post(
                    "/",
                    headers={
                        "Accept": "application/json, text/event-stream",
                        "Authorization": f"Bearer {_TEST_TOKEN_PLACEHOLDER}",
                    },
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "list_instruments",
                            "arguments": {"exchange": "kraken"},
                        },
                    },
                )
        assert response.status_code == 200
        data_line = next(line for line in response.text.splitlines() if line.startswith("data: "))
        result = json.loads(data_line.removeprefix("data: "))["result"]
        assert result["isError"] is True
        assert "read:market_data" in result["content"][0]["text"]

    def test_settings_service_getter_invoked_per_request(self) -> None:
        """Getter is called lazily at request time, not at build time.

        Given: a callable getter backed by a list the test controls,
        When: two requests hit the sub-app,
        Then: the getter is invoked twice — demonstrating lifespan
            ordering is safe (construction happens before settings
            is ready, requests happen after).
        """
        call_count: dict[str, int] = {"n": 0}
        svc = _make_settings_service(enabled=False)

        def _getter() -> Any:
            call_count["n"] += 1
            return svc

        app = build_mcp_app(settings_service_getter=_getter, repository_getter=lambda: Mock())
        client = TestClient(app)
        client.post("/mcp", json={})
        client.post("/mcp", json={})
        assert call_count["n"] == 2
