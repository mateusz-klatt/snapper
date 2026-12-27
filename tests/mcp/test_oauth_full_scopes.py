"""Verify opt-in full-scope OAuth access for all 27 MCP tools (#1079, #960)."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.plans import service as plans_service_mod
from snapper.application.plans.cancel_service import OAuthPlanCancelRequest
from snapper.application.plans.cancel_service import PlansCancelService
from snapper.application.plans.cancel_service import PlanScopeError
from snapper.application.trade import caps_enforcer as caps_enforcer_mod
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.tokens import MCPOAuthAccessTokenClaims
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.types import AssetTypeEnum
from snapper.core.types import ExchangeEnum
from snapper.data import repository as repository_mod
from snapper.data.live_halt_store import OAUTH_LIVE_HALT_FENCE_PARAM
from snapper.data.live_halt_store import LiveHaltCancelBlockedError
from snapper.data.models import ExecutionPlan
from snapper.data.models import Instrument
from snapper.data.models import OAuthClient
from snapper.data.models import OAuthGrant
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import UserTradingCaps
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import ExecutionPlanCancelClaim
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.mcp.auth import WALLET_SCOPE_ERROR_CODE
from snapper.mcp.auth import validate_user_instrument_scope
from snapper.mcp.oauth.contracts import MCPOAuthError
from snapper.mcp.oauth.contracts import MCPOAuthServiceConfig
from snapper.mcp.oauth.scopes import INITIAL_OAUTH_SCOPE_CEILING
from snapper.mcp.oauth.scopes import OFFLINE_ACCESS
from snapper.mcp.oauth.scopes import SNAPPER_ACCOUNT_READ
from snapper.mcp.oauth.scopes import SNAPPER_FUTURES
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
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server import app as server_app
from snapper.server import provenance_middleware
from snapper.server.mcp_oauth_routes import oauth_settings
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
    SNAPPER_FUTURES,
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
    "start_futures_test",
    "end_futures_test",
)


def _grant_all_scopes(case: HttpCase) -> dict[str, object]:
    """Authorize, approve as ADMIN, and exchange all 8 OAuth scopes."""
    pending = _pending(case, **_authorize_params(scope=" ".join(_ALL_SCOPES)))
    approved = _approve(case, pending)
    token_body = _exchange(case, approved["code"][0])
    assert "access_token" in token_body
    return dict(token_body)


@pytest.fixture
async def full_scope_case(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[HttpCase]:
    """Build an isolated OAuth wire app with MCP_CHATGPT_READ_ONLY=false and all 8 scopes."""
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
            real_enforcer = TradingCapsEnforcer(harness.repository, AsyncMock())
            scoped.setattr(server_app, "_safe_get_caps_enforcer", lambda: real_enforcer)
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
    """Discovery advertises all 8 scopes only when MCP_CHATGPT_READ_ONLY is false.

    Given: An OAuth-enabled Snapper app with ``MCP_CHATGPT_READ_ONLY=false``.
    When: Protected-resource and authorization-server metadata are fetched.
    Then: ``scopes_supported`` equals all 8 valid scopes, and toggling read-only
        back to True advertises only ``snapper.read`` and ``offline_access``.
    """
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


def test_full_scope_oauth_login_sees_all_30_tools_and_revocation_kills_them(
    full_scope_case: HttpCase,
) -> None:
    """A full-scope OAuth login sees every catalog tool with accurate annotations.

    Given: An ADMIN owner approving a client registered with all 8 scopes.
    When: The access token lists tools, checks annotations, and is later revoked.
    Then: All 30 tools appear (including the 6 history/preview tools), write tools carry
        ``readOnlyHint=False``, read tools carry ``readOnlyHint=True``, and revocation
        immediately causes ``tools/list`` to return 401.
    """
    token_body = _grant_all_scopes(full_scope_case)
    token = str(token_body["access_token"])
    catalog = _catalog(_rpc(full_scope_case.client, "tools/list", {}, token=token))

    assert set(catalog) == set(TOOL_OAUTH_SCOPES) == set(MCP_TOOL_VISIBILITY_POLICY)
    assert len(catalog) == 30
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
        btc_sym_id = str(uuid7())
        session.add(
            Symbol(
                public_id=btc_sym_id,
                native_symbol="BTC-EUR",
                base="BTC",
                quote="EUR",
                asset_type=AssetTypeEnum.CRYPTO,
                created_at=now,
                timestamp=now,
                session_id=sid,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=inst_id,
                symbol_public_id=btc_sym_id,
                exchange=ExchangeEnum.KRAKEN.value,
                source_exchange=None,
                requires_ai_review=False,
                timestamp=now,
                session_id=sid,
                sequence_id=2,
            )
        )
        session.add(
            Wallet(
                public_id=live_wallet_id,
                label="OAuth Live Test",
                is_paper=False,
                timestamp=now,
                session_id=sid,
                sequence_id=3,
            )
        )
        session.add(
            WalletCredential(
                wallet_public_id=live_wallet_id,
                exchange=ExchangeEnum.KRAKEN.value,
                credential_type="api_key_secret",
                encrypted_payload="fixture",
                timestamp=now,
                session_id=sid,
                sequence_id=5,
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
                sequence_id=4,
            )
        )
        await session.commit()

    caps_row = await repo.get_user_trading_caps(verified.principal.user_public_id)
    assert caps_row is not None
    assert not caps_row["max_order_quantity_per_instrument"]
    assert caps_row["max_open_orders"] is None
    assert caps_row["max_daily_notional_usd"] is None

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
    assert wire_result["isError"] is True
    assert LIVE_CAPS_ROW_REQUIRED in str(wire_result.get("content"))
    async with repo.session() as session:
        commands = (await session.execute(select(TradeCommand))).scalars().all()
        assert commands == []


async def test_verify_access_token_rejects_jwt_when_signed_scope_removed(
    full_scope_case: HttpCase,
) -> None:
    """Removing a signed scope from the client or grant rejects the JWT without narrowing.

    Given: A valid access JWT minted with all 8 scopes.
    When: ``snapper.trade`` is removed from ``client.allowed_scopes``, then restored and removed
        from ``grant.scopes``.
    Then: Both verifications raise ``MCPOAuthError("invalid_token")``.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    reduced = [s for s in _ALL_SCOPES if s != SNAPPER_TRADE]
    async with repo.session() as session:
        await session.execute(
            update(OAuthClient)
            .where(OAuthClient.client_id == _CLIENT_ID)
            .values(allowed_scopes=reduced)
        )
        await session.commit()
    with pytest.raises(MCPOAuthError, match="invalid_token"):
        await full_service.verify_access_token(token)

    async with repo.session() as session:
        await session.execute(
            update(OAuthClient)
            .where(OAuthClient.client_id == _CLIENT_ID)
            .values(allowed_scopes=list(_ALL_SCOPES))
        )
        await session.execute(update(OAuthGrant).values(scopes=reduced))
        await session.commit()
    with pytest.raises(MCPOAuthError, match="invalid_token"):
        await full_service.verify_access_token(token)


async def test_oauth_live_cancel_enforces_caps_and_halt_while_rest_cancel_passes(
    full_scope_case: HttpCase,
) -> None:
    """OAuth live cancels require live caps and a clear halt latch; REST cancels remain open.

    Given: A full-scope OAuth delegate with an empty caps row and live Kraken plans (standard
        and protective).
    When: OAuth cancels run without caps and after ``latch_live_halt`` is set.
    Then: OAuth live cancels refuse with ``live_caps_row_required`` and ``live_halt_latched``,
        while ``enforce_live_cancel_caps=False`` (REST/emergency path) passes.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    now = datetime.now(UTC)
    sid = str(uuid7())
    live_wallet_id = str(uuid7())
    btc_inst_id = str(uuid7())
    eth_inst_id = str(uuid7())
    live_plan_id = str(uuid7())
    prot_plan_id = str(uuid7())
    op_id = full_scope_case.owner.primary_operator_public_id
    async with repo.session() as session:
        session.add(
            Wallet(
                public_id=live_wallet_id,
                label="Shared Live Wallet",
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
                operator_public_id=op_id,
                granted_by_user_public_id=full_scope_case.owner.user_public_id,
                scope_kind="instrument",
                instrument_public_id=btc_inst_id,
                timestamp=now,
                session_id=sid,
                sequence_id=2,
            )
        )
        for seq, plan_id, plan_type, inst_id, params in (
            (
                3,
                live_plan_id,
                "manual_once",
                btc_inst_id,
                {"child_client_order_id": "cid-live", "native_instrument": "BTC-EUR"},
            ),
            (
                4,
                prot_plan_id,
                "bracket",
                btc_inst_id,
                {"stop_client_order_id": "cid-stop", "native_instrument": "BTC-EUR"},
            ),
            (
                5,
                str(uuid7()),
                "manual_once",
                eth_inst_id,
                {"child_client_order_id": "cid-eth", "native_instrument": "ETH-EUR"},
            ),
        ):
            session.add(
                ExecutionPlan(
                    public_id=plan_id,
                    plan_type=plan_type,
                    created_by_user_id=full_scope_case.owner.user_public_id,
                    created_via="api",
                    instrument_public_id=inst_id,
                    exchange=ExchangeEnum.KRAKEN.value,
                    mode="live",
                    shard_key="kraken:live",
                    wallet_public_id=live_wallet_id,
                    operator_public_id=op_id,
                    total_quantity=0.01,
                    side="buy",
                    params=params,
                    status="active",
                    created_at=now,
                    timestamp=now,
                    session_id=sid,
                    sequence_id=seq,
                )
            )
        await session.commit()

    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    tracker = SequenceTracker()
    for target_plan in (live_plan_id, prot_plan_id):
        with pytest.raises(CapsViolationError) as exc_info:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=target_plan,
                    idempotency_key=f"oauth-cancel-{target_plan}",
                    principal=verified.principal,
                    repo=repo,
                    tracker=tracker,
                    caps_enforcer=enforcer,
                )
            )
        assert exc_info.value.cap_type == LIVE_CAPS_ROW_REQUIRED

    async with repo.session() as session:
        eth_plan_id = (
            await session.execute(
                select(ExecutionPlan.public_id).where(
                    ExecutionPlan.instrument_public_id == eth_inst_id
                )
            )
        ).scalar_one()
    with pytest.raises(PlanScopeError):
        await PlansCancelService.cancel_oauth_plan(
            OAuthPlanCancelRequest(
                plan_public_id=eth_plan_id,
                idempotency_key="oauth-cancel-eth",
                principal=verified.principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
        )
    with pytest.raises(PermissionError, match=WALLET_SCOPE_ERROR_CODE):
        await validate_user_instrument_scope(verified.claims, live_wallet_id, eth_inst_id, repo)
    await validate_user_instrument_scope(verified.claims, live_wallet_id, btc_inst_id, repo)

    cancel_sub = TradeCommandSubmission(
        user_public_id=verified.principal.user_public_id,
        operator_public_id=op_id,
        wallet_public_id=live_wallet_id,
        instrument_public_id=btc_inst_id,
        command_type="cancel",
        side="buy",
        order_type="limit",
        quantity=None,
        price=None,
        source_surface="rest",
        idempotency_key=None,
        execution_exchange=ExchangeEnum.KRAKEN.value,
        enforce_live_cancel_caps=False,
    )
    async with enforcer.guard(cancel_sub):
        pass

    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps)
            .where(UserTradingCaps.user_public_id == verified.principal.user_public_id)
            .values(max_open_orders=1)
        )
        await session.commit()
    async with repo.session() as session:
        await latch_live_halt(session, "test stop", LiveHaltActor("system", "test", "system"))
        await session.commit()

    oauth_cancel_sub = TradeCommandSubmission(
        user_public_id=verified.principal.user_public_id,
        operator_public_id=op_id,
        wallet_public_id=live_wallet_id,
        instrument_public_id=btc_inst_id,
        command_type="cancel",
        side="buy",
        order_type="limit",
        quantity=None,
        price=None,
        source_surface="mcp",
        idempotency_key=None,
        execution_exchange=ExchangeEnum.KRAKEN.value,
        enforce_live_cancel_caps=True,
    )
    with pytest.raises(CapsViolationError) as halt_exc:
        async with enforcer.guard(oauth_cancel_sub):
            raise AssertionError("halted OAuth live cancel must be refused")
    assert halt_exc.value.cap_type == LIVE_HALT_LATCHED

    async with enforcer.guard(cancel_sub):
        pass


async def _seed_coverage_live_wallet_and_plans(
    repo: object,
    owner: object,
    now: datetime,
) -> tuple[str, str, str, tuple[str, str, str, str]]:
    """Seed BTC/ETH symbols, live wallet, BTC grant, and four child-less live plans."""
    assert isinstance(repo, SQLAlchemyRepository)
    assert isinstance(owner, AuthPrincipal)
    sid = str(uuid7())
    live_wallet_id = str(uuid7())
    btc_sym_id = str(uuid7())
    btc_inst_id = str(uuid7())
    eth_sym_id = str(uuid7())
    eth_inst_id = str(uuid7())
    plan_ids = (str(uuid7()), str(uuid7()), str(uuid7()), str(uuid7()))
    async with repo.session() as session:
        for seq, sym_id, sym, base, inst_id in (
            (1, btc_sym_id, "BTC-EUR", "BTC", btc_inst_id),
            (2, eth_sym_id, "ETH-EUR", "ETH", eth_inst_id),
        ):
            session.add(
                Symbol(
                    public_id=sym_id,
                    native_symbol=sym,
                    base=base,
                    quote="EUR",
                    asset_type=AssetTypeEnum.CRYPTO,
                    created_at=now,
                    timestamp=now,
                    session_id=sid,
                    sequence_id=seq,
                )
            )
            session.add(
                Instrument(
                    public_id=inst_id,
                    symbol_public_id=sym_id,
                    exchange=ExchangeEnum.KRAKEN.value,
                    source_exchange=None,
                    requires_ai_review=False,
                    timestamp=now,
                    session_id=sid,
                    sequence_id=seq + 10,
                )
            )
        session.add(
            Wallet(
                public_id=live_wallet_id,
                label="Coverage Live Wallet",
                is_paper=False,
                timestamp=now,
                session_id=sid,
                sequence_id=20,
            )
        )
        session.add(
            WalletCredential(
                wallet_public_id=live_wallet_id,
                exchange=ExchangeEnum.KRAKEN.value,
                credential_type="api_key_secret",
                encrypted_payload="fixture",
                timestamp=now,
                session_id=sid,
                sequence_id=21,
            )
        )
        session.add(
            WalletOperatorScopeGrant(
                public_id=str(uuid7()),
                wallet_public_id=live_wallet_id,
                operator_public_id=owner.primary_operator_public_id,
                granted_by_user_public_id=owner.user_public_id,
                scope_kind="instrument",
                instrument_public_id=btc_inst_id,
                timestamp=now,
                session_id=sid,
                sequence_id=22,
            )
        )
        for seq, pid in enumerate(plan_ids, start=30):
            session.add(
                ExecutionPlan(
                    public_id=pid,
                    plan_type="manual_once",
                    created_by_user_id=owner.user_public_id,
                    created_via="api",
                    instrument_public_id=btc_inst_id,
                    exchange=ExchangeEnum.KRAKEN.value,
                    mode="live",
                    shard_key="kraken:live",
                    wallet_public_id=live_wallet_id,
                    operator_public_id=owner.primary_operator_public_id,
                    total_quantity=0.01,
                    side="buy",
                    params={},
                    status="active",
                    created_at=now,
                    timestamp=now,
                    session_id=sid,
                    sequence_id=seq,
                )
            )
        await session.commit()
    return live_wallet_id, btc_inst_id, eth_inst_id, plan_ids


async def test_instrument_scope_and_cancel_edge_branches_for_full_coverage(
    full_scope_case: HttpCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover bypass, empty-operator, paper cancel, unreadable halt, child-less, and wire paths.

    Given: A full-scope OAuth delegate, shared live wallet, and a child-less live plan.
    When: Edge branches in ``validate_user_instrument_scope``, ``TradingCapsEnforcer``,
        ``PlansCancelService._claim_cancel_without_child``, and MCP wire handlers run.
    Then: Every authorization, cap, halt-read-failure, replay, and wire refusal matches policy.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    op_id = full_scope_case.owner.primary_operator_public_id
    now = datetime.now(UTC)
    (
        live_wallet_id,
        btc_inst_id,
        eth_inst_id,
        (childless_plan_id, childless_replay_plan_id, childless_ok_plan_id, replay_ok_plan_id),
    ) = await _seed_coverage_live_wallet_and_plans(repo, full_scope_case.owner, now)

    admin_claims = verified.claims.model_copy(
        update={
            "role": UserRole.ADMIN,
            "permissions": [Permission.IMPERSONATE_OPERATOR.value],
        }
    )
    await validate_user_instrument_scope(admin_claims, live_wallet_id, eth_inst_id, repo)
    with pytest.raises(PermissionError, match=WALLET_SCOPE_ERROR_CODE):
        await validate_user_instrument_scope(
            verified.claims.model_copy(update={"operator_public_ids": []}),
            live_wallet_id,
            btc_inst_id,
            repo,
        )

    wire_ungranted = _call_tool(
        full_scope_case,
        "submit_manual_order",
        {
            "exchange": ExchangeEnum.KRAKEN.value,
            "instrument": "ETH-EUR",
            "instrument_public_id": eth_inst_id,
            "side": "buy",
            "order_type": "market",
            "quantity": 0.01,
            "idempotency_key": f"oauth-eth-{uuid7()}",
            "wallet_public_id": live_wallet_id,
        },
        token,
    )
    assert wire_ungranted["isError"] is True
    assert WALLET_SCOPE_ERROR_CODE in str(wire_ungranted.get("content"))

    wire_cancel = _call_tool(
        full_scope_case,
        "cancel_order",
        {"plan_public_id": childless_plan_id, "idempotency_key": f"wire-cancel-{uuid7()}"},
        token,
    )
    assert wire_cancel["isError"] is True
    assert LIVE_CAPS_ROW_REQUIRED in str(wire_cancel.get("content"))

    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    async with enforcer.guard(
        TradeCommandSubmission(
            user_public_id=verified.principal.user_public_id,
            operator_public_id=op_id,
            wallet_public_id=live_wallet_id,
            instrument_public_id=btc_inst_id,
            command_type="cancel",
            side="buy",
            order_type="limit",
            quantity=None,
            price=None,
            source_surface="mcp",
            idempotency_key=None,
            execution_exchange=ExchangeEnum.PAPER.value,
            enforce_live_cancel_caps=True,
        )
    ):
        pass

    tracker = SequenceTracker()
    with pytest.raises(CapsViolationError) as childless_exc:
        await PlansCancelService.cancel_oauth_plan(
            OAuthPlanCancelRequest(
                plan_public_id=childless_plan_id,
                idempotency_key=f"cl-{uuid7()}",
                principal=verified.principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
        )
    assert childless_exc.value.cap_type == LIVE_CAPS_ROW_REQUIRED

    fake_replay_plan = await repo.get_execution_plan(childless_replay_plan_id, as_of=now)
    assert fake_replay_plan is not None
    with monkeypatch.context() as scoped:
        scoped.setattr(
            PlansCancelService,
            "_reclassify_post_caps_rejection",
            AsyncMock(return_value=fake_replay_plan),
        )
        replayed_on_caps = await PlansCancelService.cancel_oauth_plan(
            OAuthPlanCancelRequest(
                plan_public_id=childless_replay_plan_id,
                idempotency_key=f"clr-{uuid7()}",
                principal=verified.principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
        )
    assert replayed_on_caps["public_id"] == childless_replay_plan_id

    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps)
            .where(UserTradingCaps.user_public_id == verified.principal.user_public_id)
            .values(max_open_orders=1)
        )
        await session.commit()

    def _boom(_session: object) -> object:
        raise RuntimeError("halt db unavailable")

    with monkeypatch.context() as scoped:
        scoped.setattr(caps_enforcer_mod, "read_live_halt", _boom)
        with pytest.raises(CapsViolationError) as unreadable_exc:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=childless_ok_plan_id,
                    idempotency_key=f"clu-{uuid7()}",
                    principal=verified.principal,
                    repo=repo,
                    tracker=tracker,
                    caps_enforcer=enforcer,
                )
            )
    assert unreadable_exc.value.cap_type == LIVE_HALT_STATE_UNAVAILABLE

    cancelled = await PlansCancelService.cancel_oauth_plan(
        OAuthPlanCancelRequest(
            plan_public_id=childless_ok_plan_id,
            idempotency_key=f"clok-{uuid7()}",
            principal=verified.principal,
            repo=repo,
            tracker=tracker,
            caps_enforcer=enforcer,
        )
    )
    assert cancelled["status"] == "cancel_requested"

    with monkeypatch.context() as scoped:
        scoped.setattr(
            PlansCancelService,
            "_claim_cancel_transition_for_request",
            AsyncMock(return_value={"outcome": "replay", "plan": cancelled}),
        )
        replayed = await PlansCancelService.cancel_oauth_plan(
            OAuthPlanCancelRequest(
                plan_public_id=replay_ok_plan_id,
                idempotency_key=f"clok2-{uuid7()}",
                principal=verified.principal,
                repo=repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
        )
    assert replayed["public_id"] == childless_ok_plan_id

    with pytest.raises(PlanScopeError):
        await PlansCancelService.cancel_oauth_plan(
            OAuthPlanCancelRequest(
                plan_public_id=childless_ok_plan_id,
                idempotency_key="noop-cancel",
                principal=verified.principal.model_copy(update={"operator_public_ids": []}),
                repo=repo,
                tracker=tracker,
                caps_enforcer=enforcer,
            )
        )


async def test_fenced_halt_blocks_oauth_cancel_even_after_enforcer_precheck_passes(
    full_scope_case: HttpCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A halt committed after the enforcer pre-check still blocks OAuth cancel writes.

    Given: A live plan, an OAuth delegate with live caps, and a latched live halt.
    When: ``caps_enforcer.read_live_halt`` is forced unlatched (simulating the TOCTOU window)
        and both ``cancel_oauth_plan`` and ``insert_plan_cancel_command_if_absent`` run.
    Then: Fenced checks inside both write transactions refuse with ``live_halt_latched`` /
        ``LiveHaltCancelBlockedError``, leaving the plan active and zero cancel commands stored.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    now = datetime.now(UTC)
    live_wallet_id, btc_inst_id, _eth_inst_id, (plan_id, cmd_plan_id, _p3, _p4) = (
        await _seed_coverage_live_wallet_and_plans(repo, full_scope_case.owner, now)
    )
    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps)
            .where(UserTradingCaps.user_public_id == verified.principal.user_public_id)
            .values(max_open_orders=1)
        )
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == cmd_plan_id)
            .values(status="cancel_requested")
        )
        await session.commit()
    async with repo.session() as session:
        await latch_live_halt(session, "toctou stop", LiveHaltActor("system", "test", "system"))
        await session.commit()

    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    tracker = SequenceTracker()
    with monkeypatch.context() as scoped:
        scoped.setattr(
            caps_enforcer_mod,
            "read_live_halt",
            AsyncMock(
                return_value=LiveHaltState(
                    latched=False,
                    episode_id=None,
                    reason="",
                    actor_kind="system",
                    actor="test",
                    latched_at=None,
                    changed_at=now,
                )
            ),
        )
        with pytest.raises(CapsViolationError) as exc_info:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=plan_id,
                    idempotency_key="toctou-oauth-cancel",
                    principal=verified.principal,
                    repo=repo,
                    tracker=tracker,
                    caps_enforcer=enforcer,
                )
            )
    assert exc_info.value.cap_type == LIVE_HALT_LATCHED
    after_plan = await repo.get_execution_plan(plan_id, as_of=datetime.now(UTC))
    assert after_plan is not None
    assert after_plan["status"] == "active"

    with pytest.raises(LiveHaltCancelBlockedError, match=LIVE_HALT_LATCHED):
        await repo.claim_execution_plan_cancel_fenced(
            ExecutionPlanCancelClaim(
                public_id=plan_id,
                idempotency_key="toctou-claim",
                bus_time=datetime.now(UTC),
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence("service.cancel"),
                cancel_requested_at=now,
                require_live_halt_clear=True,
            )
        )
    with pytest.raises(LiveHaltCancelBlockedError, match=LIVE_HALT_LATCHED):
        await repo.insert_plan_cancel_command_if_absent(
            plan_public_id=cmd_plan_id,
            row={
                "command_type": "cancel",
                "shard_key": "kraken:live",
                "exchange": ExchangeEnum.KRAKEN.value,
                "instrument": "BTC-EUR",
                "mode": "live",
                "strategy_id": "manual",
                "client_order_id": "cid-toctou",
                "venue_client_id": "cid-toctou",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.01,
                "price": None,
                "leverage": None,
                "reduce_only": False,
                "status": "created",
                "created_at": now,
                "correlation_id": cmd_plan_id,
                "session_id": tracker.session_id,
                "sequence_id": tracker.next_sequence("service.cancel"),
                "timestamp": now,
                "wallet_public_id": live_wallet_id,
                "operator_public_id": full_scope_case.owner.primary_operator_public_id,
                "user_public_id": verified.principal.user_public_id,
                "plan_public_id": cmd_plan_id,
                "exchange_order_id": None,
                "source_surface": "mcp",
            },
            require_live_halt_clear=True,
        )
    async with repo.session() as session:
        assert (await session.execute(select(TradeCommand))).scalars().all() == []
    _ = btc_inst_id

    rest_cancelled = await PlansCancelService.cancel_by_plan_public_id(
        plan_public_id=plan_id,
        idempotency_key="rest-emergency-cancel",
        principal=verified.principal,
        repo=repo,
        tracker=tracker,
        caps_enforcer=enforcer,
        source_surface="rest",
    )
    assert rest_cancelled["status"] == "cancel_requested"


async def _seed_linked_working_child_command(
    repo: SQLAlchemyRepository,
    plan_id: str,
    child_cid: str,
    now: datetime,
) -> None:
    """Persist an accepted create TradeCommand linked to ``plan_id``."""
    plan = await repo.get_execution_plan(plan_id, as_of=now)
    assert plan is not None
    async with repo.session() as session:
        session.add(
            TradeCommand(
                command_type="create",
                shard_key="kraken:live",
                exchange=ExchangeEnum.KRAKEN.value,
                instrument="BTC-EUR",
                mode="live",
                strategy_id="manual",
                client_order_id=child_cid,
                venue_client_id=child_cid,
                side="buy",
                order_type="limit",
                quantity=0.01,
                price=None,
                leverage=None,
                reduce_only=False,
                status="accepted",
                created_at=now,
                correlation_id=plan_id,
                session_id=str(uuid7()),
                sequence_id=90,
                timestamp=now,
                wallet_public_id=plan["wallet_public_id"],
                operator_public_id=plan["operator_public_id"],
                user_public_id=plan["created_by_user_id"],
                plan_public_id=plan_id,
                exchange_order_id="ox-mid-1",
                source_surface="mcp",
            )
        )
        await session.commit()


async def _assert_recovery_respects_halt_fence(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    plan: ExecutionPlanRow,
) -> None:
    """Assert startup recovery calls ``insert_plan_cancel_command_if_absent`` fenced."""
    real_insert = repo.insert_plan_cancel_command_if_absent
    recovery_calls: list[tuple[bool, str | None]] = []

    async def _spy_recovery_insert(
        *,
        plan_public_id: str,
        row: TradeCommandInsertRow,
        require_live_halt_clear: bool = False,
    ) -> tuple[bool, ExecutionPlanRow | None]:
        try:
            res = await real_insert(
                plan_public_id=plan_public_id,
                row=row,
                require_live_halt_clear=require_live_halt_clear,
            )
        except LiveHaltCancelBlockedError as exc:
            recovery_calls.append((require_live_halt_clear, exc.cap_type))
            raise
        recovery_calls.append((require_live_halt_clear, None))
        return res

    with monkeypatch.context() as scoped:
        scoped.setattr(plans_service_mod, "get_repository", lambda _url: repo)
        scoped.setattr(repo, "insert_plan_cancel_command_if_absent", _spy_recovery_insert)
        recovery_service = plans_service_mod.PlanExecutorService()
        await recovery_service._reemit_stranded_cancel(plan)
    assert recovery_calls == [(True, LIVE_HALT_LATCHED)]


@pytest.mark.parametrize("is_protective", [False, True])
async def test_fenced_halt_between_claim_and_command_insert_blocks_both_paths(
    full_scope_case: HttpCase, monkeypatch: pytest.MonkeyPatch, is_protective: bool
) -> None:
    """A halt latched between claim and cancel-command insert blocks both cancel paths.

    Given: Either a non-protective live plan with a child order or a protective bracket plan.
    When: Live halt latches after ``claim_execution_plan_cancel_fenced`` succeeds and just
        before ``insert_plan_cancel_command_if_absent`` runs inside the OAuth cancel call.
    Then: The call raises ``CapsViolationError(LIVE_HALT_LATCHED)``, zero cancel commands
        are stored, and the non-protective plan is compensated back to ``active``.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    now = datetime.now(UTC)
    _wallet_id, _btc_inst_id, _eth_inst_id, (plan_id, _p2, _p3, _p4) = (
        await _seed_coverage_live_wallet_and_plans(repo, full_scope_case.owner, now)
    )
    child_cid = "cid-prot-mid" if is_protective else "cid-child-mid"
    plan_params: dict[str, object] = {
        "child_client_order_id": child_cid,
        "native_instrument": "BTC-EUR",
    }
    if is_protective:
        plan_params["order_type"] = "stop"
    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps)
            .where(UserTradingCaps.user_public_id == verified.principal.user_public_id)
            .values(max_open_orders=1)
        )
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == plan_id)
            .values(
                plan_type="bracket" if is_protective else "manual_once",
                params=plan_params,
            )
        )
        await session.commit()
    await _seed_linked_working_child_command(repo, plan_id, child_cid, now)

    real_insert = repo.insert_plan_cancel_command_if_absent

    async def _latch_then_insert(
        *,
        plan_public_id: str,
        row: TradeCommandInsertRow,
        require_live_halt_clear: bool = False,
    ) -> tuple[bool, ExecutionPlanRow | None]:
        async with repo.session() as halt_session:
            await latch_live_halt(
                halt_session, "mid-cancel halt", LiveHaltActor("system", "test", "system")
            )
            await halt_session.commit()
        return await real_insert(
            plan_public_id=plan_public_id,
            row=row,
            require_live_halt_clear=require_live_halt_clear,
        )

    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    with monkeypatch.context() as scoped:
        scoped.setattr(repo, "insert_plan_cancel_command_if_absent", _latch_then_insert)
        with pytest.raises(CapsViolationError) as exc_info:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=plan_id,
                    idempotency_key=f"mid-halt-{is_protective}",
                    principal=verified.principal,
                    repo=repo,
                    tracker=SequenceTracker(),
                    caps_enforcer=enforcer,
                )
            )
    assert exc_info.value.cap_type == LIVE_HALT_LATCHED
    after = await repo.get_execution_plan(plan_id, as_of=datetime.now(UTC))
    assert after is not None
    assert after["status"] == "cancel_requested"
    assert after["params"][OAUTH_LIVE_HALT_FENCE_PARAM] is True
    cancel_query = select(TradeCommand).where(TradeCommand.command_type == "cancel")
    async with repo.session() as session:
        assert (await session.execute(cancel_query)).scalars().all() == []

    await _assert_recovery_respects_halt_fence(repo, monkeypatch, after)
    async with repo.session() as session:
        assert (await session.execute(cancel_query)).scalars().all() == []

    with monkeypatch.context() as scoped:
        scoped.setattr(
            caps_enforcer_mod,
            "read_live_halt",
            AsyncMock(
                return_value=LiveHaltState(
                    latched=False,
                    episode_id=None,
                    reason="",
                    actor_kind="system",
                    actor="test",
                    latched_at=None,
                    changed_at=now,
                )
            ),
        )
        with pytest.raises(CapsViolationError) as retry_exc:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=plan_id,
                    idempotency_key=f"mid-halt-{is_protective}",
                    principal=verified.principal,
                    repo=repo,
                    tracker=SequenceTracker(),
                    caps_enforcer=enforcer,
                )
            )
    assert retry_exc.value.cap_type == LIVE_HALT_LATCHED
    async with repo.session() as session:
        assert (await session.execute(cancel_query)).scalars().all() == []

    rest_cancelled = await PlansCancelService.cancel_by_plan_public_id(
        plan_public_id=plan_id,
        idempotency_key=None,
        principal=verified.principal,
        repo=repo,
        tracker=SequenceTracker(),
        caps_enforcer=enforcer,
        source_surface="rest",
    )
    assert rest_cancelled["status"] == "cancel_requested"
    async with repo.session() as session:
        assert len((await session.execute(cancel_query)).scalars().all()) == 1


async def test_unreadable_fenced_halt_and_mcp_wire_halt_and_out_of_instrument_cancel(
    full_scope_case: HttpCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover unreadable 2nd halt check plus MCP wire halt and instrument-scope refusals.

    Given: Live BTC-EUR and ETH-EUR plans where the OAuth delegate has only BTC-EUR grant
        and live caps configured.
    When: (a) ``read_fenced_live_halt`` raises during the post-claim command insert,
        (b) ``cancel_order`` runs over MCP wire against the ETH-EUR plan, and
        (c) ``cancel_order`` runs over MCP wire against a BTC-EUR plan while halt is latched.
    Then: (a) ``LIVE_HALT_STATE_UNAVAILABLE`` is raised with the plan left ``cancel_requested``
        (never terminal ``failed``), (b) wire cancel refuses with anti-enumeration
        ``order_not_found`` leaving the plan ``active``, and (c) wire cancel refuses with
        ``LIVE_HALT_LATCHED``.
    """
    token = str(_grant_all_scopes(full_scope_case)["access_token"])
    repo = full_scope_case.harness.repository
    full_service = MCPOAuthService(
        repository=repo,
        token_manager=full_scope_case.harness.service.token_manager,
        config=MCPOAuthServiceConfig(
            issuer=_ISSUER, resource=_RESOURCE, scope_ceiling=VALID_OAUTH_SCOPES
        ),
        delegate_service=full_scope_case.harness.service.delegate_service,
    )
    verified = await full_service.verify_access_token(token)
    now = datetime.now(UTC)
    (
        _wallet_id,
        _btc_inst_id,
        eth_inst_id,
        (unreadable_plan_id, oos_plan_id, halted_plan_id, _p4),
    ) = await _seed_coverage_live_wallet_and_plans(repo, full_scope_case.owner, now)
    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps)
            .where(UserTradingCaps.user_public_id == verified.principal.user_public_id)
            .values(max_open_orders=1)
        )
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == unreadable_plan_id)
            .values(
                params={"child_client_order_id": "cid-unreadable", "native_instrument": "BTC-EUR"}
            )
        )
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == oos_plan_id)
            .values(instrument_public_id=eth_inst_id)
        )
        await session.commit()

    wire_oos = _call_tool(
        full_scope_case,
        "cancel_order",
        {"plan_public_id": oos_plan_id, "idempotency_key": f"wire-oos-{uuid7()}"},
        token,
    )
    assert wire_oos["isError"] is True
    assert "order_not_found" in str(wire_oos.get("content"))
    oos_after = await repo.get_execution_plan(oos_plan_id, as_of=datetime.now(UTC))
    assert oos_after is not None
    assert oos_after["status"] == "active"

    real_insert = repo.insert_plan_cancel_command_if_absent

    async def _fail_halt_then_insert(
        *,
        plan_public_id: str,
        row: TradeCommandInsertRow,
        require_live_halt_clear: bool = False,
    ) -> tuple[bool, ExecutionPlanRow | None]:
        with monkeypatch.context() as inner:
            inner.setattr(
                repository_mod,
                "read_fenced_live_halt",
                AsyncMock(side_effect=RuntimeError("fenced halt db down")),
            )
            return await real_insert(
                plan_public_id=plan_public_id,
                row=row,
                require_live_halt_clear=require_live_halt_clear,
            )

    enforcer = TradingCapsEnforcer(repo, AsyncMock())
    with monkeypatch.context() as scoped:
        scoped.setattr(repo, "insert_plan_cancel_command_if_absent", _fail_halt_then_insert)
        with pytest.raises(CapsViolationError) as unavailable_exc:
            await PlansCancelService.cancel_oauth_plan(
                OAuthPlanCancelRequest(
                    plan_public_id=unreadable_plan_id,
                    idempotency_key="unreadable-2nd-check",
                    principal=verified.principal,
                    repo=repo,
                    tracker=SequenceTracker(),
                    caps_enforcer=enforcer,
                )
            )
    assert unavailable_exc.value.cap_type == LIVE_HALT_STATE_UNAVAILABLE
    after = await repo.get_execution_plan(unreadable_plan_id, as_of=datetime.now(UTC))
    assert after is not None
    assert after["status"] == "cancel_requested"

    async with repo.session() as session:
        await latch_live_halt(session, "wire halt", LiveHaltActor("system", "test", "system"))
        await session.commit()
    wire_halted = _call_tool(
        full_scope_case,
        "cancel_order",
        {"plan_public_id": halted_plan_id, "idempotency_key": f"wire-halt-{uuid7()}"},
        token,
    )
    assert wire_halted["isError"] is True
    assert LIVE_HALT_LATCHED in str(wire_halted.get("content"))
