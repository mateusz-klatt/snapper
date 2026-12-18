"""Tests for AI researcher principal provisioning."""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import bcrypt
import pytest
from fastapi import HTTPException
from fastapi import Request
from fastapi.testclient import TestClient
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy import update

from snapper.api.schemas.ai_delegates import DelegateCapsBody
from snapper.api.schemas.ai_delegates import DelegateCreateBody
from snapper.api.schemas.ai_delegates import DelegateDeactivateBody
from snapper.api.schemas.ai_researchers import ResearcherCreateBody
from snapper.api.schemas.ai_researchers import ResearcherCreateRequest
from snapper.api.schemas.ai_researchers import ResearcherDeactivateRequest
from snapper.application.ai_delegates.service import DelegateProliferationError
from snapper.application.ai_delegates.service import DelegateService
from snapper.application.ai_researchers.service import ResearcherProliferationError
from snapper.application.ai_researchers.service import ResearcherService
from snapper.auth.dependencies import require_authentication
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.responses import UserDirectoryResponse
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import hash_token
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import UserService
from snapper.config.ai_principal_limits import DELEGATE_LIMIT
from snapper.config.ai_principal_limits import RESEARCHER_LIMIT
from snapper.config.ai_principal_limits import AiPrincipalLimit
from snapper.config.ai_principal_limits import load_ai_principal_limit
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiDelegate
from snapper.data.models import Setting
from snapper.data.models import User
from snapper.data.models import UserActiveToken
from snapper.data.models import UserOperatorMembership
from snapper.data.models import UserTradingCaps
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server import ai_delegate_routes
from snapper.server import ai_researcher_routes
from snapper.server.app import create_app

_BCRYPT_FAKE_DIGEST = "$2b$12$" + "x" * 53


def _fresh_manager() -> TokenManager:
    """Return a newly initialized token-manager singleton."""
    TokenManager.clear_instance()
    TokenManager._initialized = False
    return TokenManager()


def _fake_gensalt() -> bytes:
    """Return a deterministic bcrypt salt for fast service tests."""
    return b"unused-test-salt"


def _fake_hashpw(_password: bytes, _salt: bytes) -> bytes:
    """Return a structurally valid deterministic password digest."""
    return _BCRYPT_FAKE_DIGEST.encode("utf-8")


@pytest.fixture(autouse=True)
def _fast_password_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace bcrypt work while preserving each service hashing call."""
    monkeypatch.setattr(bcrypt, "gensalt", _fake_gensalt)
    monkeypatch.setattr(bcrypt, "hashpw", _fake_hashpw)
    ResearcherService._owner_locks.clear()


@pytest.fixture
async def repo() -> SQLAlchemyRepository:
    """Return an isolated in-memory repository with the complete schema."""
    repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repository.create_all()
    return repository


async def _seed_owner(
    repo: SQLAlchemyRepository,
    public_id: str,
    username: str,
) -> None:
    """Insert the operator that owns provisioned automation principals."""
    seed_time = datetime(2026, 1, 1, tzinfo=UTC)
    async with repo.session() as session:
        session.add(
            User(
                public_id=public_id,
                session_id="seed",
                sequence_id=1,
                timestamp=seed_time,
                known_to=KNOWN_TO_MAX,
                username=username,
                email=f"{username}@example.test",
                password_hash=_BCRYPT_FAKE_DIGEST,
                role=UserRole.OPERATOR.value,
                is_active=True,
                created_at=seed_time,
            )
        )
        await session.commit()


async def _seed_owned_users(
    repo: SQLAlchemyRepository,
    owner_public_id: str,
    role: UserRole,
    count: int,
) -> None:
    """Insert active owned users for a role-specific cap boundary."""
    seed_time = datetime(2026, 1, 2, tzinfo=UTC)
    async with repo.session() as session:
        for index in range(count):
            session.add(
                User(
                    public_id=str(uuid7()),
                    session_id="seed-owned",
                    sequence_id=index + 1,
                    timestamp=seed_time,
                    known_to=KNOWN_TO_MAX,
                    username=f"{role.value}-{owner_public_id}-{index}",
                    email=None,
                    password_hash=_BCRYPT_FAKE_DIGEST,
                    role=role.value,
                    is_active=True,
                    created_at=seed_time,
                    created_by_user_public_id=owner_public_id,
                )
            )
        await session.commit()


def _owner(
    user_public_id: str,
    operator_public_id: str = "operator-1",
) -> AuthPrincipal:
    """Build an operator principal eligible to provision automation users."""
    return AuthPrincipal(
        username="owner",
        role=UserRole.OPERATOR,
        user_public_id=user_public_id,
        operator_public_ids=[operator_public_id],
        primary_operator_public_id=operator_public_id,
    )


def _request() -> Request:
    """Build a request carrying the REST provenance tracker."""
    request = MagicMock(spec=Request)
    request.app.state.rest_tracker = SequenceTracker()
    return cast(Request, request)


def _create_request(
    label: str,
    permissions: list[Permission] | None = None,
) -> ResearcherCreateRequest:
    """Build a valid researcher creation request envelope."""
    return ResearcherCreateRequest(
        session_id="request-session",
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        payload=ResearcherCreateBody(label=label, permissions=permissions),
    )


class TestResearcherProvisioning:
    """Researcher creation persists only identity and token inventory."""

    @pytest.mark.asyncio
    async def test_default_token_and_rows_are_research_only(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given an owner, provisioning creates only a researcher user and PAT.

        Given: An active operator and the default researcher role grant.
        When: The dedicated route provisions a researcher.
        Then: The token has the exact role grant and no trading, membership,
            or delegate runtime rows exist for the principal.
        """
        await _seed_owner(repo, "owner-default", "owner-default")
        manager = _fresh_manager()
        response = await ai_researcher_routes.create_researcher(
            request=_request(),
            body=_create_request("Macro Research"),
            owner=_owner("owner-default"),
            repo=repo,
            _csrf=None,
        )
        researcher = response.payload.researcher
        outcome = await manager.verify_token_with_reason(
            response.payload.access_token, repo, expected_token_type=TOKEN_TYPE_ACCESS
        )
        assert outcome.claims is not None
        assert outcome.rejection_reason is None
        assert outcome.claims.role == UserRole.AI_RESEARCHER
        assert set(outcome.claims.permissions or []) == {
            Permission.MANAGE_SELF_ACCOUNT.value,
            Permission.READ_MARKET_DATA.value,
            Permission.READ_MARKET_VIEWS.value,
            Permission.READ_SCOPE_GRANTS.value,
            Permission.SUBMIT_MARKET_VIEW.value,
        }
        assert outcome.claims.operator_public_ids == []
        assert outcome.claims.primary_operator_public_id == ""
        assert researcher.username.startswith("ai-research-macroresearch-")
        assert researcher.created_by_user_public_id == "owner-default"
        async with repo.session() as session:
            users = (
                (await session.execute(select(User).where(User.public_id == researcher.public_id)))
                .scalars()
                .all()
            )
            tokens = (
                (
                    await session.execute(
                        select(UserActiveToken).where(
                            UserActiveToken.user_public_id == researcher.public_id
                        )
                    )
                )
                .scalars()
                .all()
            )
            caps = (
                (
                    await session.execute(
                        select(UserTradingCaps).where(
                            UserTradingCaps.user_public_id == researcher.public_id
                        )
                    )
                )
                .scalars()
                .all()
            )
            memberships = (
                (
                    await session.execute(
                        select(UserOperatorMembership).where(
                            UserOperatorMembership.user_public_id == researcher.public_id
                        )
                    )
                )
                .scalars()
                .all()
            )
            delegate_rows = (
                (
                    await session.execute(
                        select(AiDelegate).where(AiDelegate.user_public_id == researcher.public_id)
                    )
                )
                .scalars()
                .all()
            )
        assert len(users) == 1
        assert users[0].role == UserRole.AI_RESEARCHER.value
        assert users[0].password_hash == _BCRYPT_FAKE_DIGEST
        assert len(tokens) == 1
        assert tokens[0].token_type == "access"
        assert tokens[0].token_hash == hash_token(response.payload.access_token)
        assert caps == []
        assert memberships == []
        assert delegate_rows == []
        assert await repo.get_ai_delegate_by_user_public_id(researcher.public_id) is None

    @pytest.mark.asyncio
    async def test_narrow_token_retains_only_requested_research_permission(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given a narrower grant, token minting cannot restore role permissions.

        Given: A researcher request scoped only to reading market views.
        When: The service mints and verifies its access token.
        Then: The token contains only that requested permission.
        """
        await _seed_owner(repo, "owner-narrow", "owner-narrow")
        manager = _fresh_manager()
        tracker = SequenceTracker()
        service = ResearcherService(repo, manager, tracker=tracker)
        payload = await service.create_researcher(
            owner=_owner("owner-narrow"),
            body=ResearcherCreateBody(
                label="Narrow",
                permissions=[Permission.READ_MARKET_VIEWS],
            ),
        )
        outcome = await manager.verify_token_with_reason(
            payload.access_token, repo, expected_token_type=TOKEN_TYPE_ACCESS
        )
        assert outcome.claims is not None
        assert outcome.claims.permissions == [Permission.READ_MARKET_VIEWS.value]
        assert service._tracker is tracker

    @pytest.mark.asyncio
    async def test_order_scope_is_rejected_and_transaction_rolls_back(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given an order permission, provisioning fails without a partial user.

        Given: A researcher request that asks for CREATE_ORDERS.
        When: The route validates the requested PAT permission ceiling.
        Then: It returns 422 and the flushed researcher user is rolled back.
        """
        await _seed_owner(repo, "owner-forbidden", "owner-forbidden")
        _fresh_manager()
        error_request = _request()
        error_body = _create_request("Forbidden", [Permission.CREATE_ORDERS])
        error_owner = _owner("owner-forbidden")
        with pytest.raises(HTTPException) as exc:
            await ai_researcher_routes.create_researcher(
                request=error_request,
                body=error_body,
                owner=error_owner,
                repo=repo,
                _csrf=None,
            )
        assert exc.value.status_code == 422
        async with repo.session() as session:
            users = (
                (
                    await session.execute(
                        select(User).where(User.created_by_user_public_id == "owner-forbidden")
                    )
                )
                .scalars()
                .all()
            )
        assert users == []

    @pytest.mark.asyncio
    async def test_blank_owner_is_mapped_to_unauthorized(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given a legacy blank owner ID, the route rejects provisioning.

        Given: An authenticated principal without a stable user public ID.
        When: The researcher route invokes its service boundary.
        Then: It returns 401 before opening a provisioning transaction.
        """
        _fresh_manager()
        error_request = _request()
        error_body = _create_request("Blank")
        error_owner = _owner("")
        with pytest.raises(HTTPException) as exc:
            await ai_researcher_routes.create_researcher(
                request=error_request,
                body=error_body,
                owner=error_owner,
                repo=repo,
                _csrf=None,
            )
        assert exc.value.status_code == 401

    def test_punctuation_only_label_uses_researcher_fallback(self) -> None:
        """Given punctuation-only text, normalization yields a stable label.

        Given: A label containing no username-safe characters.
        When: The service normalizes the label.
        Then: It uses the researcher fallback rather than an empty segment.
        """
        assert ResearcherService._slugify_label("!!!") == "researcher"


class TestIndependentProvisioningCaps:
    """Delegate and researcher proliferation limits remain independent."""

    @pytest.mark.asyncio
    async def test_full_delegate_cap_does_not_consume_researcher_slots(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given a full delegate cap, researcher slots remain independently available.

        Given: An owner already at the delegate cap.
        When: It fills the researcher slots and attempts one more.
        Then: Only the researcher-specific cap rejects the final request with 409.
        """
        owner_public_id = "owner-delegate-cap"
        await _seed_owner(repo, owner_public_id, owner_public_id)
        await _seed_owned_users(
            repo,
            owner_public_id,
            UserRole.AI_DELEGATE,
            DELEGATE_LIMIT.default,
        )
        manager = _fresh_manager()
        service = ResearcherService(repo, manager)
        for index in range(RESEARCHER_LIMIT.default):
            await service.create_researcher(
                owner=_owner(owner_public_id),
                body=ResearcherCreateBody(label=f"research-{index}"),
            )
        error_request = _request()
        error_body = _create_request("one-too-many")
        error_owner = _owner(owner_public_id)
        with pytest.raises(HTTPException) as exc:
            await ai_researcher_routes.create_researcher(
                request=error_request,
                body=error_body,
                owner=error_owner,
                repo=repo,
                _csrf=None,
            )
        assert exc.value.status_code == 409
        assert f"limit {RESEARCHER_LIMIT.default}" in str(exc.value.detail)

    @pytest.mark.asyncio
    async def test_full_researcher_cap_does_not_consume_delegate_slots(
        self,
        repo: SQLAlchemyRepository,
    ) -> None:
        """Given a full researcher cap, the last delegate slot remains available.

        Given: An owner at the researcher cap with one delegate slot available.
        When: It provisions two additional delegates.
        Then: Only the second attempt hits the delegate-specific cap.
        """
        owner_public_id = "owner-researcher-cap"
        await _seed_owner(repo, owner_public_id, owner_public_id)
        await _seed_owned_users(
            repo,
            owner_public_id,
            UserRole.AI_RESEARCHER,
            RESEARCHER_LIMIT.default,
        )
        await _seed_owned_users(
            repo,
            owner_public_id,
            UserRole.AI_DELEGATE,
            DELEGATE_LIMIT.default - 1,
        )
        service = DelegateService(repo, _fresh_manager())
        last = await service.create_delegate(
            owner=_owner(owner_public_id, "operator-cap"),
            body=DelegateCreateBody(label="last", caps=DelegateCapsBody()),
        )
        assert last.delegate.is_active is True
        error_owner = _owner(owner_public_id, "operator-cap")
        error_body = DelegateCreateBody(label="over-limit", caps=DelegateCapsBody())
        with pytest.raises(DelegateProliferationError):
            await service.create_delegate(
                owner=error_owner,
                body=error_body,
            )


def test_researcher_router_is_mounted_on_api_app() -> None:
    """Given the server app, the dedicated researcher path is registered.

    Given: A freshly built FastAPI application.
    When: Its route paths are inspected.
    Then: POST provisioning is mounted at ``/api/ai-researchers``.
    """
    app = create_app()
    researcher_path = app.openapi()["paths"]["/api/ai-researchers"]
    assert set(researcher_path) == {"get", "post"}
    assert "get" in app.openapi()["paths"]["/api/ai-researchers/{researcher_public_id}"]
    assert "post" in app.openapi()["paths"]["/api/ai-researchers/{researcher_public_id}/deactivate"]


def test_researcher_proliferation_error_is_role_specific() -> None:
    """Given the new cap exception, it remains distinct from delegate errors.

    Given: The two provisioning proliferation exception classes.
    When: Their inheritance relationship is inspected.
    Then: Researcher failures cannot be mistaken for delegate-cap failures.
    """
    assert not issubclass(ResearcherProliferationError, DelegateProliferationError)


async def _write_limit(repo: SQLAlchemyRepository, setting: AiPrincipalLimit, value: str) -> None:
    """Replace the limit's active fixture value to simulate a live configuration change."""
    async with repo.session() as session:
        existing = await session.scalar(select(Setting).where(Setting.key == setting.key))
        if existing is None:
            session.add(
                Setting(
                    key=setting.key,
                    value=value,
                    category="ai_integration",
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=datetime.now(UTC),
                )
            )
        else:
            existing.value = value
        await session.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize(("setting", "expected"), [(DELEGATE_LIMIT, 10), (RESEARCHER_LIMIT, 5)])
async def test_missing_ai_principal_limit_uses_bounded_default(
    repo: SQLAlchemyRepository, setting: AiPrincipalLimit, expected: int
) -> None:
    """Keep the per-owner cap in force when its configuration row is absent.

    Given: A settings table without a row for the requested AI principal limit.
    When: Provisioning or a management list reads the current limit.
    Then: The loader returns the built-in cap for that principal kind.
    """
    async with repo.session() as session:
        assert await session.scalar(select(Setting.key).where(Setting.key == setting.key)) is None
        assert await load_ai_principal_limit(session, setting) == expected


@pytest.mark.asyncio
async def test_live_limits_are_read_by_provisioning_and_owner_lists(
    repo: SQLAlchemyRepository,
) -> None:
    """Read both caps live, including an override applied after the services were created.

    Given: Existing services with one active principal of each kind.
    When: An operator lowers both limits to one and later raises them.
    Then: Provisioning and list responses use the current setting.
    """
    owner = _owner("owner-live-limits")
    await _seed_owner(repo, owner.user_public_id, owner.username)
    token_manager = _fresh_manager()
    researchers = ResearcherService(repo, token_manager)
    delegates = DelegateService(repo, token_manager)
    delegate_body = DelegateCreateBody(label="delegate")
    researcher_body = ResearcherCreateBody(label="researcher")
    await researchers.create_researcher(owner, researcher_body)
    await delegates.create_delegate(owner, delegate_body)

    await _write_limit(repo, RESEARCHER_LIMIT, "1")
    await _write_limit(repo, DELEGATE_LIMIT, "1")
    with pytest.raises(ResearcherProliferationError, match=r"limit 1"):
        await researchers.create_researcher(owner, researcher_body)
    with pytest.raises(DelegateProliferationError, match=r"limit 1"):
        await delegates.create_delegate(owner, delegate_body)
    assert (await ai_researcher_routes.list_researchers(_request(), owner, repo)).active_limit == 1
    assert (await ai_delegate_routes.list_delegates(_request(), owner, repo)).active_limit == 1

    await _write_limit(repo, RESEARCHER_LIMIT, "2")
    await _write_limit(repo, DELEGATE_LIMIT, "invalid")
    assert (await ai_delegate_routes.list_delegates(_request(), owner, repo)).active_limit == 10
    await researchers.create_researcher(owner, researcher_body)
    await delegates.create_delegate(owner, delegate_body)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reader_role", "grant"),
    [(UserRole.AUDITOR, Permission.READ_USERS), (UserRole.ADMIN, Permission.MANAGE_USERS)],
)
async def test_user_directory_exposes_review_registration_without_identifier(
    repo: SQLAlchemyRepository, reader_role: UserRole, grant: Permission
) -> None:
    """Expose the registration flag without disclosing any operational delegate ID.

    Given: A user directory with a delegate and researcher owned by another user.
    When: A caller with only the directory read or management permission lists profiles.
    Then: The delegate has a true registration flag, and no profile includes its delegate ID.
    """
    owner = _owner("owner-directory")
    await _seed_owner(repo, owner.user_public_id, owner.username)
    manager = _fresh_manager()
    delegate = await DelegateService(repo, manager).create_delegate(
        owner, DelegateCreateBody(label="review")
    )
    researcher = await ResearcherService(repo, manager).create_researcher(
        owner, ResearcherCreateBody(label="research")
    )
    user_service = UserService()
    user_service.repository = repo
    app = create_app()
    app.state.rest_tracker = SequenceTracker()
    reader = AuthPrincipal(
        username="directory-reader",
        user_public_id=str(uuid7()),
        role=reader_role,
        permissions=[grant.value],
        permission_scope_version=4,
    )
    app.dependency_overrides[require_authentication] = lambda: reader
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as client:
        response = await client.get("/api/auth/users")
    assert response.status_code == 200
    directory = {
        profile.public_id: profile
        for profile in UserDirectoryResponse.model_validate_json(response.content).payload
    }
    registered = await repo.get_ai_delegate_by_user_public_id(delegate.delegate.public_id)
    assert registered is not None
    assert registered["public_id"] not in response.text
    assert '"delegate_public_id"' not in response.text
    reviewer = directory[delegate.delegate.public_id]
    assert reviewer.has_active_delegate_registration is True
    assert Permission.SUBMIT_AI_REVIEW_DECISION in reviewer.effective_permissions
    research_profile = directory[researcher.researcher.public_id]
    assert research_profile.has_active_delegate_registration is False
    assert Permission.SUBMIT_AI_REVIEW_DECISION not in research_profile.effective_permissions


@pytest.mark.asyncio
async def test_researcher_reads_expose_expiry_without_credentials(
    repo: SQLAlchemyRepository,
) -> None:
    """List and detail expose expiry for owned researchers without sharing their credentials.

    Given: A researcher with an unrevoked access token and a delegate owned by the same caller.
    When: The caller lists researchers, reads detail, and revokes the token.
    Then: Only the researcher and its expiry are projected, and the expiry clears on revocation.
    """
    owner = _owner("owner-reader")
    await _seed_owner(repo, owner.user_public_id, owner.username)
    service = ResearcherService(repo, _fresh_manager())
    created = await service.create_researcher(owner, ResearcherCreateBody(label="Market Data"))
    researcher_id = created.researcher.public_id
    await _seed_owned_users(repo, owner.user_public_id, UserRole.AI_DELEGATE, 1)
    listing = await ai_researcher_routes.list_researchers(_request(), owner, repo)
    detail = await ai_researcher_routes.get_researcher(_request(), researcher_id, owner, repo)
    assert listing.count == 1
    assert listing.active_limit == RESEARCHER_LIMIT.default
    assert listing.payload == [detail.payload] == [created.researcher]
    assert detail.payload.label == "marketdata"
    assert detail.payload.token_expires_at is not None
    assert "access_token" not in listing.model_dump_json()
    assert created.access_token not in detail.model_dump_json()
    async with repo.session() as session:
        await session.execute(update(UserActiveToken).values(revoked_at=datetime.now(UTC)))
        await session.commit()
    assert (
        await service.get_researcher(researcher_id, owner.user_public_id)
    ).token_expires_at is None


@pytest.mark.asyncio
async def test_researcher_reads_enforce_creator_and_global_authority(
    repo: SQLAlchemyRepository,
) -> None:
    """An auditor has global read access only while their token carries the global capability.

    Given: A researcher owned by another user and a globally authorized auditor.
    When: The auditor lists and reads the researcher, then repeats using a scoped token.
    Then: Only the global token sees the researcher, and another creator cannot deactivate it.
    """
    service = ResearcherService(repo, _fresh_manager())
    created = await service.create_researcher(
        _owner("owner-global"), ResearcherCreateBody(label="lab")
    )
    researcher_id = created.researcher.public_id
    auditor = AuthPrincipal(username="audit", user_public_id="auditor-user", role=UserRole.AUDITOR)
    global_list = await ai_researcher_routes.list_researchers(_request(), auditor, repo)
    assert global_list.payload == [created.researcher]
    assert global_list.active_limit is None
    assert (
        await ai_researcher_routes.get_researcher(_request(), researcher_id, auditor, repo)
    ).payload == created.researcher

    scoped = auditor.model_copy(
        update={
            "permissions": [Permission.READ_AI_INTEGRATION.value],
            "permission_scope_version": 4,
        }
    )
    assert (await ai_researcher_routes.list_researchers(_request(), scoped, repo)).payload == []
    with pytest.raises(HTTPException) as error:
        await ai_researcher_routes.get_researcher(_request(), researcher_id, scoped, repo)
    assert error.value.status_code == 404
    with pytest.raises(HTTPException) as error:
        await ai_researcher_routes.deactivate_researcher(
            _request(), researcher_id, None, _owner("other"), repo
        )
    assert error.value.status_code == 404


@pytest.mark.asyncio
async def test_researcher_reads_reject_blank_owner(repo: SQLAlchemyRepository) -> None:
    """Return 401 for a principal without a usable creator scope.

    Given: A creator-scoped token with an empty user identifier.
    When: The list and detail routes resolve the caller scope.
    Then: Both return 401.
    """
    _fresh_manager()
    with pytest.raises(HTTPException) as error:
        await ai_researcher_routes.list_researchers(_request(), _owner(""), repo)
    assert error.value.status_code == 401
    with pytest.raises(HTTPException) as error:
        await ai_researcher_routes.get_researcher(_request(), "missing", _owner(""), repo)
    assert error.value.status_code == 401


@pytest.mark.asyncio
async def test_researcher_deactivation_revokes_token_publishes_event_and_frees_slot(
    repo: SQLAlchemyRepository,
) -> None:
    """Use the user kill switch for token revocation and the session-closing broadcast.

    Given: A live researcher occupying the only available slot.
    When: The owner deactivates it with a rotation reason.
    Then: The token is revoked, the deactivation event is sent, and a replacement fits.
    """
    owner = _owner("owner-revoke")
    await _seed_owner(repo, owner.user_public_id, owner.username)
    await _write_limit(repo, RESEARCHER_LIMIT, "1")
    manager = _fresh_manager()
    researcher_service = ResearcherService(repo, manager)
    created = await researcher_service.create_researcher(
        owner, ResearcherCreateBody(label="rotate")
    )
    researcher_id = created.researcher.public_id
    service = UserService()
    service.repository = repo
    publisher = AsyncMock(spec=MessagePublisher)
    service.set_msg_publisher(publisher)
    now = datetime.now(UTC)
    body = ResearcherDeactivateRequest(
        session_id=str(uuid7()),
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=now,
        payload=DelegateDeactivateBody(reason="Rotation"),
    )

    result = await ai_researcher_routes.deactivate_researcher(
        _request(), researcher_id, body, owner, repo
    )

    assert result.payload.is_active is False
    assert result.payload.token_expires_at is None
    assert (await ai_researcher_routes.list_researchers(_request(), owner, repo)).payload == []
    with pytest.raises(HTTPException) as missing:
        await ai_researcher_routes.get_researcher(_request(), researcher_id, owner, repo)
    assert missing.value.status_code == 404
    outcome = await manager.verify_token_with_reason(
        created.access_token, repo, expected_token_type=TOKEN_TYPE_ACCESS
    )
    assert outcome.claims is None
    publisher.send.assert_awaited_once()
    topic, event = publisher.send.await_args.args
    assert topic == "admin.user_deactivated"
    assert event.user_public_id == researcher_id
    assert event.reason == "Rotation"
    replacement = await researcher_service.create_researcher(
        owner, ResearcherCreateBody(label="replacement")
    )
    assert replacement.researcher.is_active


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", [False, True])
async def test_researcher_deactivation_handles_concurrent_user_changes(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, conflict: bool
) -> None:
    """Map a vanished current user to 404 and a conflicting authority update to 409.

    Given: The target researcher is active when ownership is checked.
    When: The shared kill switch encounters a missing row or an authority conflict.
    Then: The route maps the result to 404 or 409.
    """
    service = ResearcherService(repo, _fresh_manager())
    owner = _owner("owner-race")
    created = await service.create_researcher(owner, ResearcherCreateBody(label="race"))
    deactivation = AsyncMock(return_value=False)
    if conflict:
        deactivation.side_effect = UserAuthorityConflictError("authority changed")
    monkeypatch.setattr(UserService, "deactivate_user", deactivation)
    with pytest.raises(HTTPException) as error:
        await ai_researcher_routes.deactivate_researcher(
            _request(), created.researcher.public_id, None, owner, repo
        )
    assert error.value.status_code == (409 if conflict else 404)
    deactivation.assert_awaited_once_with(created.researcher.public_id, None)


def test_researcher_http_checks_permissions_csrf_and_feature_flag() -> None:
    """Apply the integration permission, CSRF, and feature checks on the mounted endpoints.

    Given: The researcher APIs mounted with a controlled caller and feature flag.
    When: Callers lack permission or CSRF, or the feature is disabled.
    Then: The routes reject the requests before accessing researcher state.
    """
    app = create_app()
    principal = _owner("researcher-http-owner")

    def current_principal() -> AuthPrincipal:
        """Return the identity for the next request."""
        return principal

    app.dependency_overrides[require_authentication] = current_principal
    app.state.settings_service = MagicMock(ai_integration_enabled=AsyncMock(return_value=True))
    client = TestClient(app)
    path = "/api/ai-researchers/unknown/deactivate"
    bearer = {"Authorization": "Bearer synthetic-test-token"}

    csrf = client.post(path)
    assert csrf.status_code == 403
    assert csrf.json()["detail"] == "CSRF token required"
    principal = principal.model_copy(update={"role": UserRole.AUDITOR})
    assert client.post(path, headers=bearer).status_code == 403
    principal = principal.model_copy(update={"role": UserRole.AI_RESEARCHER})
    assert client.get("/api/ai-researchers", headers=bearer).status_code == 403
    assert client.get("/api/ai-researchers/unknown", headers=bearer).status_code == 403
    principal = _owner("researcher-http-owner")
    app.state.settings_service.ai_integration_enabled.return_value = False
    assert client.get("/api/ai-researchers", headers=bearer).status_code == 503
    assert client.get("/api/ai-researchers/unknown", headers=bearer).status_code == 503
    assert client.post(path, headers=bearer).status_code == 503
