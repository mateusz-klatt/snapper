"""Verify the audited admin-only write boundary of the live cap opt-in."""

import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy import create_engine
from sqlalchemy import select
from typer.testing import CliRunner

from snapper.application.process_manager import registry_syncer
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.application.services import settings as settings_service
from snapper.application.services.settings import SettingsService
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.tokens import TokenClaims
from snapper.cli.app import app as cli_app
from snapper.config import settings_routes
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LiveRiskSettingError
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import Control
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.seed.loader import SeedSetting
from snapper.data.seed.loader import seed_settings
from snapper.mcp.tools import register_mcp_tools
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.mcp.raw_dispatch import call_raw_tool

_KEY = LIVE_CAP_REDUCTION_EXEMPTION
_ADMIN = AuthPrincipal(username="reviewing-admin", role=UserRole.ADMIN, user_public_id=str(uuid7()))


@pytest.fixture
async def policy_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Use a scratch SQLite database and no settings broadcast connection."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'policy.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()
        SettingsService.clear_instance()


def _settings_app(
    repo: SQLAlchemyRepository, principal: AuthPrincipal, monkeypatch: pytest.MonkeyPatch
) -> tuple[FastAPI, SettingsService]:
    """Wire the actual route and permission dependency to the local repository."""
    config = MagicMock(spec=AppSettings, db_url=repo.db_url, zmq_broker_xsub="inproc://test")
    service = SettingsService(config.db_url, config.zmq_broker_xsub)
    monkeypatch.setattr(settings_service, "get_repository", lambda _url: repo)
    monkeypatch.setattr(settings_routes, "get_repository", lambda _url: repo)
    monkeypatch.setattr(settings_routes, "get_settings", lambda: config)
    monkeypatch.setattr(settings_routes, "get_settings_service", AsyncMock(return_value=service))
    app = FastAPI()
    app.state.rest_tracker = SequenceTracker()
    app.include_router(settings_routes.router)
    app.dependency_overrides[require_authentication] = lambda: principal
    app.dependency_overrides[validate_csrf_token] = lambda: None
    return app, service


def _mutation(kind: str, payload: JsonObject) -> JsonObject:
    """Build the client provenance envelope for a REST mutation."""
    return {
        "type": kind,
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "public_id": str(uuid7()),
        "timestamp": datetime.now(UTC).isoformat(),
        "payload": payload,
    }


@pytest.mark.parametrize("before", ["false", None, "invalid"])
async def test_admin_rest_writes_temporal_setting_and_audit(
    policy_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, before: str | None
) -> None:
    """Turn the setting on and back off through the audited admin route.

    Given: An administrator and a false, missing or invalid policy.
    When: The administrator writes true and false, then attempts an invalid value and removal.
    Then: The policy history and two audit rows agree, and both unsupported requests fail.
    """
    if before is not None:
        await seed_cap_reduction_exemption(policy_repo, before)
    app, service = _settings_app(policy_repo, _ADMIN, monkeypatch)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for value in ("true", "false"):
            response = await client.post(
                f"/settings/{_KEY}/set",
                json=_mutation("setting_update", {"value": value, "category": "other"}),
            )
            assert response.status_code == 200
            assert response.json()["payload"]["value"] == value
        invalid = await client.post(
            f"/settings/{_KEY}/set",
            json=_mutation("setting_update", {"value": "yes"}),
        )
        assert invalid.status_code == 422
        remove = await client.post(
            f"/settings/{_KEY}/remove", json=_mutation("remove_setting_request", {})
        )
        assert remove.status_code == 409
    assert await service.get_setting_fresh(_KEY) is False
    async with policy_repo.session() as session:
        settings = (
            await session.scalars(select(Setting).where(Setting.key == _KEY).order_by(Setting.id))
        ).all()
        audits = (await session.scalars(select(Control).order_by(Control.id))).all()
    earlier, latest = settings[-2:]
    assert (earlier.value, latest.value, latest.category) == ("true", "false", "risk")
    assert earlier.known_to == latest.timestamp
    assert [audit.message_type for audit in audits] == ["live-cap-reduction-exemption-set"] * 2
    documents = [json.loads(audit.payload or "{}") for audit in audits]
    assert [(row["actor"], row["before"], row["after"]) for row in documents] == [
        (_ADMIN.username, "false" if before == "false" else None, "true"),
        (_ADMIN.username, "true", "false"),
    ]


@pytest.mark.parametrize(
    "principal",
    [
        AuthPrincipal(username="operator", role=UserRole.OPERATOR),
        AuthPrincipal(username="viewer", role=UserRole.VIEWER),
        AuthPrincipal(username="auditor", role=UserRole.AUDITOR),
        AuthPrincipal(
            username="delegate",
            role=UserRole.AI_DELEGATE,
            permissions=[Permission.CONFIGURE_SYSTEM.value],
        ),
        AuthPrincipal(username="reviewer", role=UserRole.AI_REVIEWER),
        AuthPrincipal(username="researcher", role=UserRole.AI_RESEARCHER),
        _ADMIN.model_copy(update={"permissions": []}),
        _ADMIN.model_copy(update={"is_active": False}),
        _ADMIN.model_copy(update={"delegate_public_id": str(uuid7())}),
    ],
)
async def test_unauthorized_principals_cannot_change_policy(
    policy_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, principal: AuthPrincipal
) -> None:
    """Refuse policy writes from a principal without sufficient authority.

    Given: A non-admin, scoped-down admin or delegate principal.
    When: The caller tries the REST route and the service writer.
    Then: Both paths refuse and persist neither a policy nor an audit row.
    """
    app, service = _settings_app(policy_repo, principal, monkeypatch)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            f"/settings/{_KEY}/set",
            json=_mutation("setting_update", {"value": "true"}),
        )
    assert response.status_code == 403
    with pytest.raises(PermissionError, match="configure:system"):
        await service.set_live_cap_reduction_exemption("true", principal)
    assert await policy_repo.get_active_setting_value(_KEY) is None
    async with policy_repo.session() as session:
        assert await session.scalar(select(Control.id)) is None


async def test_strategy_writer_cannot_set_the_system_policy(
    policy_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep strategy configuration in its own namespace.

    Given: A strategy configuration named after the risk policy.
    When: The caller tries the generic writer and creates the process configuration.
    Then: Only the namespaced process record is written.
    """
    _, service = _settings_app(policy_repo, _ADMIN, monkeypatch)
    with pytest.raises(LiveRiskSettingError, match="audited admin writer"):
        await service.update_setting(_KEY, "true", updated_by="strategy")
    config = MagicMock(spec=AppSettings, db_url=policy_repo.db_url)
    monkeypatch.setattr(registry_syncer, "get_repository", lambda _url: policy_repo)
    await ProcessRegistrySyncer(config).create_process_config(
        name=_KEY,
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="run",
        enabled=False,
        mode="process",
        parameters={_KEY: True},
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )
    assert await policy_repo.get_active_setting_value(f"process_{_KEY}") is not None
    assert await policy_repo.get_active_setting_value(_KEY) is None


def test_cli_seed_and_caps_set_cannot_enable_policy() -> None:
    """Refuse policy opt-ins through the CLI settings and caps writers.

    Given: A seed profile entry and a caps-set argument that request the opt-in.
    When: The writers validate both requests.
    Then: Both paths reject the request before changing any setting.
    """
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as conn, pytest.raises(
            LiveRiskSettingError, match="initialize the live cap opt-in as false"
        ):
            seed_settings(conn, [SeedSetting(_KEY, "true", "risk", "")], SequenceTracker())
    finally:
        engine.dispose()
    result = CliRunner().invoke(cli_app, ["caps-set", "--live-cap-reduction-exemption-enabled"])
    assert result.exit_code != 0


async def test_mcp_has_no_policy_mutation(policy_repo: SQLAlchemyRepository) -> None:
    """Keep the policy writer unavailable through MCP.

    Given: An authenticated delegate and the registered MCP tools.
    When: The delegate attempts to dispatch a setting mutation.
    Then: The tool call is refused and the policy remains absent.
    """
    now = int(datetime.now(UTC).timestamp())
    claims = TokenClaims(
        sub=str(uuid7()),
        username="agent",
        role=UserRole.AI_DELEGATE,
        exp=now + 60,
        iat=now,
        jti=str(uuid7()),
        sid=str(uuid7()),
        permissions=[Permission.CONFIGURE_SYSTEM.value],
    )
    mcp = MCPServer("test")
    register_mcp_tools(
        mcp,
        repository_getter=lambda: policy_repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )
    with pytest.raises(ToolError, match="Unknown tool"):
        await call_raw_tool(mcp, "set_setting", {"key": _KEY, "value": "true"})
    assert await policy_repo.get_active_setting_value(_KEY) is None
