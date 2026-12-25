"""Verify opt-in full-scope OAuth access for all 27 MCP tools (#1079, #960)."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import update

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.types import ExchangeEnum
from snapper.data.models import OAuthClient
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.mcp.oauth.contracts import MCPOAuthError
from snapper.mcp.oauth.contracts import MCPOAuthServiceConfig
from snapper.mcp.oauth.scopes import INITIAL_OAUTH_SCOPE_CEILING
from snapper.mcp.oauth.scopes import OFFLINE_ACCESS
from snapper.mcp.oauth.scopes import SNAPPER_ACCOUNT_READ
from snapper.mcp.oauth.scopes import SNAPPER_PROPOSE
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import SNAPPER_RESEARCH_WRITE
from snapper.mcp.oauth.scopes import SNAPPER_REVIEW_WRITE
from snapper.mcp.oauth.scopes import SNAPPER_TRADE
from snapper.mcp.oauth.scopes import TOOL_OAUTH_SCOPES
from snapper.mcp.oauth.scopes import VALID_OAUTH_SCOPES
from snapper.mcp.oauth.scopes import oauth_scope_ceiling
from snapper.mcp.oauth.scopes import validate_oauth_scopes
from snapper.mcp.oauth.service import MCPOAuthService
from snapper.mcp.tool_catalog import MCP_TOOL_VISIBILITY_POLICY
from snapper.mcp.tool_catalog import is_mcp_tool_visible
from snapper.server import app as server_app
from snapper.server import provenance_middleware
from tests.mcp.test_oauth_http import HttpCase
from tests.mcp.test_oauth_http import _approve
from tests.mcp.test_oauth_http import _authorize_params
from tests.mcp.test_oauth_http import _basic
from tests.mcp.test_oauth_http import _build_case
from tests.mcp.test_oauth_http import _exchange
from tests.mcp.test_oauth_http import _pending
from tests.mcp.test_oauth_http import _settings
from tests.mcp.test_oauth_resource_wire import _call_tool
from tests.mcp.test_oauth_resource_wire import _catalog
from tests.mcp.test_oauth_resource_wire import _mcp_lifespan
from tests.mcp.test_oauth_resource_wire import _rpc
from tests.mcp.test_oauth_service import _CLIENT_ID
from tests.mcp.test_oauth_service import _CLIENT_SECRET
from tests.mcp.test_oauth_service import _ISSUER
from tests.mcp.test_oauth_service import _RESOURCE
from tests.mcp.test_oauth_service import _build_harness
from tests.mcp.test_oauth_service import _principal
from tests.mcp.test_oauth_service import _seed_user_with_membership

_ALL_SCOPES = (
    SNAPPER_READ,
    SNAPPER_ACCOUNT_READ,
    SNAPPER_PROPOSE,
    SNAPPER_TRADE,
    SNAPPER_REVIEW_WRITE,
    SNAPPER_RESEARCH_WRITE,
    OFFLINE_ACCESS,
)
_HISTORY_TOOLS = (
    "list_ai_reviews",
    "list_market_views",
    "get_market_view",
    "list_research_rounds",
    "get_wallet_overview",
    "preview_order",
)
_WRITE_TOOLS = (
    "submit_manual_order",
    "cancel_order",
    "submit_ai_review_decision",
    "submit_market_view",
    "propose_order",
    "withdraw_order_proposal",
)


def _grant_all_scopes(case: HttpCase) -> dict[str, object]:
    """Authorize, approve as ADMIN, and exchange all 7 OAuth scopes."""
    pending = _pending(case, **_authorize_params(scope=" ".join(_ALL_SCOPES)))
    approved = _approve(case, pending)
    token_body = _exchange(case, approved["code"][0])
    assert "access_token" in token_body
    return dict(token_body)


@pytest.fixture
async def full_scope_case(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[HttpCase]:
    """Build an isolated OAuth wire app with MCP_CHATGPT_READ_ONLY=false and all 7 scopes."""
    harness = await _build_harness(tmp_path)
    owner_id = str(uuid7())
    membership_id = await _seed_user_with_membership(
        harness.repository, user_public_id=owner_id, role=UserRole.ADMIN
    )
    owner = _principal(owner_id, membership_public_id=membership_id, role=UserRole.ADMIN)
    async with harness.repository.session() as session:
        await session.execute(
            update(OAuthClient)
            .where(OAuthClient.client_id == _CLIENT_ID)
            .values(allowed_scopes=list(_ALL_SCOPES))
        )
        await session.commit()
    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(
                server_app, "get_settings", lambda: _settings(enabled=True, read_only=False)
            )
            scoped.setattr(server_app, "get_repository_dependency", lambda: harness.repository)
            scoped.setattr(provenance_middleware, "get_repository", lambda _url: harness.repository)
            case = _build_case(harness, owner, enabled=True, read_only=False)
            case.app.router.lifespan_context = _mcp_lifespan
            with case.client:
                yield case
    finally:
        await harness.repository.engine.dispose()


def test_validate_oauth_scopes_enforces_catalog_ceiling_and_narrowing() -> None:
    """Validate ceiling gating, full-catalog opt-in scopes, and RFC 6749 narrowing.

    Given: Valid, unknown, resource-less, duplicate, out-of-ceiling, and client-exceeding lists.
    When: ``validate_oauth_scopes`` runs under read-only and full ceilings.
    Then: Read-only refuses write scopes even in narrow mode; full ceiling allows deduplication
        and RFC 6749 narrowing when ``snapper.read`` remains.
    """
    full = oauth_scope_ceiling(read_only=False)
    read_only = oauth_scope_ceiling(read_only=True)
    assert validate_oauth_scopes(
        [SNAPPER_READ, SNAPPER_TRADE, SNAPPER_READ],
        scope_ceiling=full,
        allowed_client_scopes=[SNAPPER_READ, SNAPPER_TRADE],
    ) == (SNAPPER_READ, SNAPPER_TRADE)
    assert validate_oauth_scopes(
        _ALL_SCOPES,
        scope_ceiling=full,
        allowed_client_scopes=[SNAPPER_READ, OFFLINE_ACCESS],
        narrow_to_client=True,
    ) == (SNAPPER_READ, OFFLINE_ACCESS)
    with pytest.raises(ValueError, match="configured scope ceiling"):
        validate_oauth_scopes(
            [SNAPPER_READ, SNAPPER_TRADE],
            scope_ceiling=read_only,
            allowed_client_scopes=[SNAPPER_READ, SNAPPER_TRADE],
            narrow_to_client=True,
        )
    with pytest.raises(ValueError, match="Unknown"):
        validate_oauth_scopes([SNAPPER_READ, "snapper.unknown"], scope_ceiling=full)
    with pytest.raises(ValueError, match="protected-resource"):
        validate_oauth_scopes([OFFLINE_ACCESS], scope_ceiling=full)
    with pytest.raises(ValueError, match="protected-resource"):
        validate_oauth_scopes(
            [SNAPPER_READ, SNAPPER_TRADE],
            scope_ceiling=full,
            allowed_client_scopes=[SNAPPER_TRADE],
            narrow_to_client=True,
        )
    with pytest.raises(ValueError, match="client ceiling"):
        validate_oauth_scopes(
            [SNAPPER_READ, SNAPPER_TRADE],
            scope_ceiling=full,
            allowed_client_scopes=[SNAPPER_READ],
        )


def test_discovery_metadata_follows_read_only_switch(
    full_scope_case: HttpCase,
) -> None:
    """Discovery advertises all 7 scopes only when MCP_CHATGPT_READ_ONLY is false.

    Given: An OAuth-enabled Snapper app with ``MCP_CHATGPT_READ_ONLY=false``.
    When: Protected-resource and authorization-server metadata are fetched.
    Then: ``scopes_supported`` equals all 7 valid scopes, and toggling read-only
        back to True advertises only ``snapper.read`` and ``offline_access``.
    """
    from snapper.server.mcp_oauth_routes import oauth_settings

    for path in (
        "/.well-known/oauth-protected-resource/api/mcp",
        "/api/mcp/.well-known/oauth-protected-resource",
        "/.well-known/oauth-authorization-server/api/mcp",
        "/api/mcp/.well-known/oauth-authorization-server",
    ):
        resp = full_scope_case.client.get(path)
        assert resp.status_code == 200
        assert set(resp.json()["scopes_supported"]) == VALID_OAUTH_SCOPES

    previous = full_scope_case.app.dependency_overrides[oauth_settings]
    full_scope_case.app.dependency_overrides[oauth_settings] = lambda: _settings(
        enabled=True, read_only=True
    )
    try:
        for path in (
            "/.well-known/oauth-protected-resource/api/mcp",
            "/.well-known/oauth-authorization-server/api/mcp",
        ):
            resp = full_scope_case.client.get(path)
            assert resp.status_code == 200
            assert resp.json()["scopes_supported"] == [SNAPPER_READ, OFFLINE_ACCESS]
    finally:
        full_scope_case.app.dependency_overrides[oauth_settings] = previous


async def test_read_only_kill_switch_rejects_existing_write_access_token(
    full_scope_case: HttpCase,
) -> None:
    """Flipping MCP_CHATGPT_READ_ONLY back to true rejects already-minted write JWTs.

    Given: A valid full-scope access token minted while ``MCP_CHATGPT_READ_ONLY=false``.
    When: A service configured with the read-only ceiling verifies that token.
    Then: Verification raises ``MCPOAuthError("invalid_token")``.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    read_only_service = MCPOAuthService(
        repository=full_scope_case.harness.repository,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER,
            resource=_RESOURCE,
            scope_ceiling=INITIAL_OAUTH_SCOPE_CEILING,
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    with pytest.raises(MCPOAuthError, match="invalid_token"):
        await read_only_service.verify_access_token(token)


def test_full_scope_oauth_login_sees_all_27_tools_and_revocation_kills_them(
    full_scope_case: HttpCase,
) -> None:
    """A full-scope OAuth login sees every catalog tool with accurate annotations.

    Given: An ADMIN owner approving a client registered with all 7 scopes.
    When: The access token lists tools, checks annotations, and is later revoked.
    Then: All 27 tools appear (including the 6 history/preview tools), write tools carry
        ``readOnlyHint=False``, read tools carry ``readOnlyHint=True``, and revocation
        immediately causes ``tools/list`` to return 401.
    """
    token_body = _grant_all_scopes(full_scope_case)
    token = str(token_body["access_token"])
    catalog = _catalog(_rpc(full_scope_case.client, "tools/list", {}, token=token))

    assert set(catalog) == set(TOOL_OAUTH_SCOPES) == set(MCP_TOOL_VISIBILITY_POLICY)
    assert len(catalog) == 27
    for name in _HISTORY_TOOLS:
        assert name in catalog
    for name in _WRITE_TOOLS:
        annotations = catalog[name].get("annotations")
        assert isinstance(annotations, dict)
        assert annotations.get("readOnlyHint") is False
    for name in _HISTORY_TOOLS:
        annotations = catalog[name].get("annotations")
        assert isinstance(annotations, dict)
        assert annotations.get("readOnlyHint") is True

    revoked = full_scope_case.client.post(
        "/api/mcp/revoke",
        data={"token": token, "token_type_hint": "access_token"},
        headers=_basic(_CLIENT_ID, _CLIENT_SECRET),
    )
    assert revoked.status_code == 200
    after = _rpc(full_scope_case.client, "tools/list", {}, token=token)
    assert after.status_code == 401


def test_history_tools_stay_hidden_from_standalone_pat_agents() -> None:
    """Standalone PAT review/research agents keep their isolated tool surface.

    Given: Identical effective permissions on a plain PAT ``TokenClaims`` and an
        ``MCPOAuthAccessTokenClaims``.
    When: Visibility of the 6 history/preview tools is evaluated.
    Then: Plain PAT agents do not see them while the owner OAuth login sees all 6.
    """
    perms = [
        Permission.READ_MARKET_VIEWS.value,
        Permission.READ_ACCOUNT_STATE.value,
        Permission.READ_SIGNALS.value,
        Permission.SUBMIT_AI_REVIEW_DECISION.value,
        Permission.SUBMIT_MARKET_VIEW.value,
    ]
    pat_claims = TokenClaims(
        sub="delegate-1",
        username="reviewer",
        role=UserRole.AI_DELEGATE,
        permissions=perms,
        permission_scope_version=4,
        exp=2_000_000_000,
        iat=1_700_000_000,
        jti="jti-1",
        sid="sid-1",
        user_public_id="delegate-1",
    )
    oauth_claims = MCPOAuthAccessTokenClaims(
        sub="delegate-1",
        username="chatgpt",
        role=UserRole.AI_DELEGATE,
        permissions=perms,
        permission_scope_version=4,
        exp=2_000_000_000,
        iat=1_700_000_000,
        jti="jti-2",
        sid="sid-2",
        user_public_id="delegate-1",
        iss=_ISSUER,
        aud=_RESOURCE,
        scope=" ".join(_ALL_SCOPES),
        client_id=_CLIENT_ID,
        nbf=1_700_000_000,
        grant_id="grant-1",
        token_use="mcp_oauth_access",
    )

    for tool_name in _HISTORY_TOOLS:
        assert is_mcp_tool_visible(tool_name, pat_claims) is False
        assert is_mcp_tool_visible(tool_name, oauth_claims) is True


async def test_full_scope_oauth_live_manual_order_refuses_without_caps_row(
    full_scope_case: HttpCase,
) -> None:
    """A full-scope ``snapper.trade`` delegate with no live caps row cannot place live orders.

    Given: An approved full-scope OAuth grant bound to a fresh ``ai_delegate`` with no
        ``user_trading_caps`` row and a live Kraken wallet.
    When: The delegate clears the OAuth gate on ``submit_manual_order`` and enters
        ``TradingCapsEnforcer.guard`` for a live order.
    Then: The OAuth gate does not return ``insufficient_scope``, and caps enforcement
        refuses the live submit with ``live_caps_row_required``.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    full_service = MCPOAuthService(
        repository=full_scope_case.harness.repository,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER,
            resource=_RESOURCE,
            scope_ceiling=VALID_OAUTH_SCOPES,
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    repo = full_scope_case.harness.repository
    now = datetime.now(UTC)
    live_wallet_id = str(uuid7())
    inst_id = str(uuid7())
    sid = str(uuid7())
    async with repo.session() as session:
        session.add(
            Wallet(
                public_id=live_wallet_id,
                label="OAuth Live Test",
                is_paper=False,
                timestamp=now,
                session_id=sid,
                sequence_id=1,
            )
        )
        session.add(
            WalletOperatorScopeGrant(
                public_id=str(uuid7()),
                wallet_public_id=live_wallet_id,
                operator_public_id=full_scope_case.owner.primary_operator_public_id,
                granted_by_user_public_id=full_scope_case.owner.user_public_id,
                scope_kind="instrument",
                instrument_public_id=inst_id,
                timestamp=now,
                session_id=sid,
                sequence_id=2,
            )
        )
        await session.commit()

    caps_row = await repo.get_user_trading_caps(verified.principal.user_public_id)
    assert caps_row is not None
    assert not caps_row["max_order_quantity_per_instrument"]
    assert caps_row["max_open_orders"] is None
    assert caps_row["max_daily_notional_usd"] is None
    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    submission = TradeCommandSubmission(
        user_public_id=verified.principal.user_public_id,
        operator_public_id=full_scope_case.owner.primary_operator_public_id,
        wallet_public_id=live_wallet_id,
        instrument_public_id=inst_id,
        command_type="create",
        side="buy",
        order_type="market",
        quantity=Decimal("0.01"),
        price=None,
        source_surface="mcp",
        idempotency_key=f"oauth-live-{uuid7()}",
        execution_exchange=ExchangeEnum.KRAKEN.value,
        round_to_lot=True,
    )
    with pytest.raises(CapsViolationError) as exc_info:
        async with enforcer.guard(submission):
            raise AssertionError("live submit without caps row must be refused")
    assert exc_info.value.cap_type == LIVE_CAPS_ROW_REQUIRED

    wire_result = _call_tool(
        full_scope_case,
        "submit_manual_order",
        {
            "exchange": ExchangeEnum.KRAKEN.value,
            "instrument": "BTC-EUR",
            "instrument_public_id": inst_id,
            "side": "buy",
            "order_type": "market",
            "quantity": 0.01,
            "idempotency_key": f"oauth-wire-{uuid7()}",
            "wallet_public_id": live_wallet_id,
        },
        token,
    )
    assert "insufficient_scope" not in str(wire_result.get("content"))
    assert "OAuth grant does not allow" not in str(wire_result.get("content"))
