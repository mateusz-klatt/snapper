"""Actual PostgreSQL races for the dormant OAuth transaction/authority boundary."""

import asyncio
import os
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import asyncpg
import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from httpx import Response
from sqlalchemy import ColumnElement
from sqlalchemy import Executable
from sqlalchemy import Result
from sqlalchemy import Select
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.ai_delegates.service import DelegateProliferationError
from snapper.application.ai_delegates.service import DelegateService
from snapper.application.ai_delegates.service import OAuthDelegateIdentity
from snapper.application.ai_delegates.service import OAuthDelegateRequest
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.routes import router as auth_router
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.user import UserProfile
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import hash_token
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import UserService
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiDelegate
from snapper.data.models import Base
from snapper.data.models import OAuthAuthorizationCode
from snapper.data.models import OAuthAuthorizationRequest
from snapper.data.models import OAuthClient
from snapper.data.models import OAuthGrant
from snapper.data.models import OAuthRefreshToken
from snapper.data.models import Operator
from snapper.data.models import User
from snapper.data.models import UserActiveToken
from snapper.data.models import UserOperatorMembership
from snapper.data.models import UserTradingCaps
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import close_and_insert
from snapper.data.repository_types import DeskMembershipDetach
from snapper.mcp.oauth.contracts import MCPOAuthError
from snapper.mcp.oauth.contracts import MCPOAuthServiceConfig
from snapper.mcp.oauth.contracts import OAuthAuthorizationRequestCreate
from snapper.mcp.oauth.contracts import OAuthCodeExchangeCommand
from snapper.mcp.oauth.contracts import OAuthConsentApprovalCommand
from snapper.mcp.oauth.contracts import OAuthRefreshExchangeCommand
from snapper.mcp.oauth.contracts import OAuthRefreshReuseDetectedError
from snapper.mcp.oauth.contracts import OAuthRevocationCommand
from snapper.mcp.oauth.contracts import OAuthTokenExchangeResult
from snapper.mcp.oauth.scopes import OFFLINE_ACCESS
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.service import REFRESH_REUSE_GRACE
from snapper.mcp.oauth.service import MCPOAuthService
from snapper.mcp.oauth.transaction import OAuthTransaction
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.mcp.test_oauth_service import _CLIENT_ID
from tests.mcp.test_oauth_service import _CLIENT_SECRET
from tests.mcp.test_oauth_service import _CLIENT_SECRET_HASH
from tests.mcp.test_oauth_service import _ISSUER
from tests.mcp.test_oauth_service import _OPERATOR_A
from tests.mcp.test_oauth_service import _OTHER_CLIENT_ID
from tests.mcp.test_oauth_service import _OTHER_SECRET_HASH
from tests.mcp.test_oauth_service import _PASSWORD_HASH
from tests.mcp.test_oauth_service import _REDIRECT_URI
from tests.mcp.test_oauth_service import _RESOURCE
from tests.mcp.test_oauth_service import _VERIFIER
from tests.mcp.test_oauth_service import _fresh_token_manager
from tests.mcp.test_oauth_service import _pkce_s256
from tests.mcp.test_oauth_service import _principal
from tests.mcp.test_oauth_service import _seed_user_with_membership

_PG_URL = os.getenv("SNAPPER_OAUTH_TEST_PG_URL", "")
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not _PG_URL, reason="Owned local PostgreSQL fixture not requested"),
]


@dataclass(frozen=True)
class PGFrame:
    """One uniquely created test database, two independent pools, and native lock observer."""

    first: MCPOAuthService
    second: MCPOAuthService
    repository: SQLAlchemyRepository
    other_repository: SQLAlchemyRepository
    admin: asyncpg.Connection
    second_application: str


def _create_oauth_tables(connection: Connection) -> None:
    """Create the real tables needed by the isolated protocol and authority races."""
    models = [
        User,
        UserTradingCaps,
        UserOperatorMembership,
        Operator,
        AiDelegate,
        OAuthClient,
        OAuthGrant,
        OAuthAuthorizationRequest,
        OAuthAuthorizationCode,
        OAuthRefreshToken,
        UserActiveToken,
    ]
    Base.metadata.create_all(connection, tables=[model.__table__ for model in models])


def _service(repository: SQLAlchemyRepository, manager: TokenManager) -> MCPOAuthService:
    """Build another actual service instance with no shared owner mutex requirement."""
    return MCPOAuthService(
        repository=repository,
        token_manager=manager,
        config=MCPOAuthServiceConfig(_ISSUER, _RESOURCE),
        delegate_service=DelegateService(repository=repository, token_manager=manager),
    )


@pytest_asyncio.fixture
async def pg_frame() -> AsyncIterator[PGFrame]:
    """Create and remove a dedicated database on the explicitly selected owned loopback server."""
    url = make_url(_PG_URL)
    if url.host != "127.0.0.1" or url.database != "snapper_oauth_tests" or not url.port:
        raise ValueError("OAuth PG tests require the dedicated loopback snapper_oauth_tests server")
    admin = await asyncpg.connect(
        host=url.host,
        port=url.port,
        user=url.username,
        password=url.password,
        database=url.database,
    )
    database = "snapper_oauth_case_" + uuid7().hex
    await admin.execute(f'CREATE DATABASE "{database}"')
    child = url.set(database=database).render_as_string(hide_password=False)
    repository = SQLAlchemyRepository(child)
    other_repository = SQLAlchemyRepository(child)
    application = "oauth_second_" + uuid7().hex
    try:
        async with repository.engine.begin() as connection:
            await connection.run_sync(_create_oauth_tables)
        async with other_repository.session() as session:
            await session.execute(
                text("SELECT set_config('application_name', :name, false)"), {"name": application}
            )
            await session.execute(
                text("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            )
            await session.commit()
        manager = _fresh_token_manager()
        first, second = _service(repository, manager), _service(other_repository, manager)
        now = datetime.now(UTC)
        for client_id, secret_hash in [
            (_CLIENT_ID, _CLIENT_SECRET_HASH),
            (_OTHER_CLIENT_ID, _OTHER_SECRET_HASH),
        ]:
            await first.store.add_client(
                OAuthClient(
                    client_id=client_id,
                    client_secret_hash=secret_hash,
                    client_name="isolated race fixture",
                    redirect_uris=[_REDIRECT_URI],
                    token_endpoint_auth_method="client_secret_basic",
                    allowed_scopes=[SNAPPER_READ, OFFLINE_ACCESS],
                    is_active=True,
                    created_at=now,
                )
            )
        yield PGFrame(first, second, repository, other_repository, admin, application)
    finally:
        await repository.engine.dispose()
        await other_repository.engine.dispose()
        await admin.execute(f'DROP DATABASE "{database}" WITH (FORCE)')
        assert not await admin.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname=$1)", database
        )
        await admin.close()


async def _wait_for_native_lock(frame: PGFrame) -> None:
    """Require an actual PostgreSQL lock wait from the second independent service pool."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if await frame.admin.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock')",
            frame.second_application,
        ):
            return
        await asyncio.sleep(0.01)
    raise AssertionError("second OAuth transaction never entered an actual PostgreSQL lock wait")


async def _pending(service: MCPOAuthService, state: str = "race") -> str:
    """Create one real, resource-bound request without an external HTTP route."""
    result = await service.create_authorization_request(
        OAuthAuthorizationRequestCreate(
            client_id=_CLIENT_ID,
            redirect_uri=_REDIRECT_URI,
            scopes=(SNAPPER_READ, OFFLINE_ACCESS),
            code_challenge=_pkce_s256(_VERIFIER),
            code_challenge_method="S256",
            resource=_RESOURCE,
            state=state,
        )
    )
    return result.raw_request_id


def _code(raw_code: str) -> OAuthCodeExchangeCommand:
    """Return one exact-client, redirect-bound S256 exchange command."""
    return OAuthCodeExchangeCommand(
        client_id=_CLIENT_ID,
        client_secret=_CLIENT_SECRET,
        auth_method="client_secret_basic",
        raw_code=raw_code,
        code_verifier=_VERIFIER,
        redirect_uri=_REDIRECT_URI,
        resource=_RESOURCE,
    )


def _refresh(raw: str) -> OAuthRefreshExchangeCommand:
    """Return one authentic client refresh command for the dedicated test grant."""
    return OAuthRefreshExchangeCommand(
        client_id=_CLIENT_ID,
        client_secret=_CLIENT_SECRET,
        auth_method="client_secret_basic",
        raw_refresh_token=raw,
        resource=_RESOURCE,
    )


async def _tokens(
    frame: PGFrame, owner_id: str | None = None
) -> tuple[str, OAuthTokenExchangeResult]:
    """Seed one actual owner and complete one consent/code exchange for a race.

    Args:
        frame: Isolated database and services used to grant tokens.
        owner_id: Optional fixed ID when the test seeds multiple owners.

    Returns:
        The owner's ID and the tokens from the real exchange.
    """
    owner_id = owner_id or str(uuid7())
    membership = await _seed_user_with_membership(frame.repository, user_public_id=owner_id)
    owner = _principal(owner_id, membership_public_id=membership)
    approved = await frame.first.approve_authorization_request(
        OAuthConsentApprovalCommand(await _pending(frame.first), owner)
    )
    return owner_id, await frame.first.exchange_authorization_code(_code(approved.raw_code))


async def test_two_services_absent_binding_serialize_on_existing_owner(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two independent pools reuse one absent binding after a witnessed native lock wait.

    Given two independent PostgreSQL service pools and no existing binding.
    When both approve consent while one owner lock is held.
    Then the native lock wait resolves to one delegate and one shared grant.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    owner = _principal(owner_id, membership_public_id=membership)
    requests = [await _pending(pg_frame.first, str(n)) for n in range(2)]
    entered, release = asyncio.Event(), asyncio.Event()
    original = DelegateService._load_oauth_delegate

    async def hold_empty(
        session: AsyncSession, *, owner_public_id: str, operator_public_id: str, client_id: str
    ) -> OAuthGrant | None:
        """Pause only the first absent-binding lookup after its owner lock exists."""
        row = await original(
            session,
            owner_public_id=owner_public_id,
            operator_public_id=operator_public_id,
            client_id=client_id,
        )
        if row is None and not entered.is_set():
            entered.set()
            await release.wait()
        return row

    monkeypatch.setattr(DelegateService, "_load_oauth_delegate", staticmethod(hold_empty))
    first = asyncio.create_task(
        pg_frame.first.approve_authorization_request(
            OAuthConsentApprovalCommand(requests[0], owner)
        )
    )
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(
            pg_frame.second.approve_authorization_request(
                OAuthConsentApprovalCommand(requests[1], owner)
            )
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        one, two = await asyncio.wait_for(asyncio.gather(first, second), 10)
        assert one.grant_public_id == two.grant_public_id
        async with pg_frame.repository.session() as session:
            assert (
                len(
                    (
                        await session.execute(
                            select(User).where(User.created_by_user_public_id == owner_id)
                        )
                    )
                    .scalars()
                    .all()
                )
                == 1
            )
            assert len((await session.execute(select(OAuthGrant))).scalars().all()) == 1
            assert len((await session.execute(select(OAuthAuthorizationCode))).scalars().all()) == 2
    finally:
        release.set()
        for task in [first, second]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *[task for task in [first, second] if task is not None], return_exceptions=True
        )


async def test_code_one_use_race_leaves_one_successor_family(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One real code exchange commits; the waiting exchange cannot consume it twice.

    Given one approved code and two independent PostgreSQL pools.
    When both exchange that code through an actual database lock wait.
    Then one exchange succeeds and exactly one refresh family is stored.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    approved = await pg_frame.first.approve_authorization_request(
        OAuthConsentApprovalCommand(
            await _pending(pg_frame.first), _principal(owner_id, membership_public_id=membership)
        )
    )
    entered, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.consume_code

    async def hold_claim(tx: OAuthTransaction, code: OAuthAuthorizationCode, now: datetime) -> None:
        """Hold the first successful real claim before its enclosing commit."""
        await original(tx, code, now)
        entered.set()
        await release.wait()

    monkeypatch.setattr(OAuthTransaction, "consume_code", hold_claim)
    first = asyncio.create_task(
        pg_frame.first.exchange_authorization_code(_code(approved.raw_code))
    )
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(
            pg_frame.second.exchange_authorization_code(_code(approved.raw_code))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        token = await asyncio.wait_for(first, 10)
        assert token.refresh_token is not None
        with pytest.raises(MCPOAuthError):
            await asyncio.wait_for(second, 10)
        async with pg_frame.repository.session() as session:
            assert len((await session.execute(select(OAuthRefreshToken))).scalars().all()) == 1
            assert list((await session.execute(select(UserActiveToken))).scalars()) == []
    finally:
        release.set()
        for task in [first, second]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *[task for task in [first, second] if task is not None], return_exceptions=True
        )


async def test_refresh_race_has_one_winner_and_only_a_later_reuse_revokes_the_grant(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The waiting request gets nothing at first, and strict revocation follows after the grace period.

    Given two refresh families on one grant and an unrelated live grant.
    When two PostgreSQL pools race to use one predecessor, which comes again later.
    Then the race has one winner and revokes nothing, and the later reuse retires the
    affected grant and every attached family only.
    """
    owner_id, tokens = await _tokens(pg_frame)
    assert tokens.refresh_token is not None
    same_owner = _principal(owner_id)
    sibling_consent = await pg_frame.first.approve_authorization_request(
        OAuthConsentApprovalCommand(await _pending(pg_frame.first, "sibling"), same_owner)
    )
    sibling = await pg_frame.first.exchange_authorization_code(_code(sibling_consent.raw_code))
    _unrelated_owner, unrelated = await _tokens(pg_frame)
    entered, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.rotate_refresh

    async def hold_rotation(
        tx: OAuthTransaction,
        predecessor: OAuthRefreshToken,
        successor: OAuthRefreshToken | None,
        now: datetime,
    ) -> None:
        """Pause only after the first real atomic predecessor claim."""
        await original(tx, predecessor, successor, now)
        entered.set()
        await release.wait()

    monkeypatch.setattr(OAuthTransaction, "rotate_refresh", hold_rotation)
    first = asyncio.create_task(
        pg_frame.first.exchange_refresh_token(_refresh(tokens.refresh_token))
    )
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(
            pg_frame.second.exchange_refresh_token(_refresh(tokens.refresh_token))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        rotated = await asyncio.wait_for(first, 10)
        with pytest.raises(MCPOAuthError, match="temporarily_unavailable"):
            await asyncio.wait_for(second, 10)
        assert await pg_frame.first.verify_access_token(rotated.access_token)
        assert await pg_frame.first.verify_access_token(sibling.access_token)
        async with pg_frame.repository.session() as session:
            await session.execute(
                update(OAuthRefreshToken)
                .where(OAuthRefreshToken.token_hash == hash_token(tokens.refresh_token))
                .values(used_at=datetime.now(UTC) - REFRESH_REUSE_GRACE)
            )
            await session.commit()
        with pytest.raises(OAuthRefreshReuseDetectedError):
            await pg_frame.second.exchange_refresh_token(_refresh(tokens.refresh_token))
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.verify_access_token(rotated.access_token)
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.verify_access_token(sibling.access_token)
        assert await pg_frame.first.verify_access_token(unrelated.access_token)
        async with pg_frame.repository.session() as session:
            grants = (
                (
                    await session.execute(
                        select(OAuthGrant).where(OAuthGrant.owner_user_public_id == owner_id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(grants) == 1 and grants[0].revoked_at is not None
            rows = (
                (
                    await session.execute(
                        select(OAuthRefreshToken).where(
                            OAuthRefreshToken.grant_public_id == grants[0].public_id
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert len(rows) == 3 and all(row.revoked_at is not None for row in rows)
    finally:
        release.set()
        for task in [first, second]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *[task for task in [first, second] if task is not None], return_exceptions=True
        )


async def test_terminal_access_only_refresh_race_still_detects_replay(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A terminal access-only narrowing consumes its predecessor under a real lock.

    Given one read/offline refresh family and an unrelated live grant.
    When one PostgreSQL pool narrows to snapper.read (no successor) and holds its claim,
    and a second pool presents the same predecessor while waiting on the row lock.
    Then the first returns access only, the second is replay, and only the affected
    grant and its refresh rows are revoked.
    """
    owner_id, tokens = await _tokens(pg_frame)
    assert tokens.refresh_token is not None
    _unrelated_owner, unrelated = await _tokens(pg_frame)
    entered, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.rotate_refresh

    async def hold_terminal_claim(
        tx: OAuthTransaction,
        predecessor: OAuthRefreshToken,
        successor: OAuthRefreshToken | None,
        now: datetime,
    ) -> None:
        """Pause only after the real compare-and-swap claim of a terminal exchange."""
        assert successor is None
        await original(tx, predecessor, successor, now)
        entered.set()
        await release.wait()

    monkeypatch.setattr(OAuthTransaction, "rotate_refresh", hold_terminal_claim)
    narrowed_command = replace(_refresh(tokens.refresh_token), scopes=(SNAPPER_READ,))
    first = asyncio.create_task(pg_frame.first.exchange_refresh_token(narrowed_command))
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(
            pg_frame.second.exchange_refresh_token(_refresh(tokens.refresh_token))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        narrowed = await asyncio.wait_for(first, 10)
        assert narrowed.refresh_token is None
        with pytest.raises(OAuthRefreshReuseDetectedError):
            await asyncio.wait_for(second, 10)
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.verify_access_token(narrowed.access_token)
        assert await pg_frame.first.verify_access_token(unrelated.access_token)
        async with pg_frame.repository.session() as session:
            grant = (
                await session.execute(
                    select(OAuthGrant).where(OAuthGrant.owner_user_public_id == owner_id)
                )
            ).scalar_one()
            rows = (
                (
                    await session.execute(
                        select(OAuthRefreshToken).where(
                            OAuthRefreshToken.grant_public_id == grant.public_id
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert grant.revoked_at is not None
        assert len(rows) == 1
        assert rows[0].used_at is not None and rows[0].replaced_by_public_id is None
        assert rows[0].revoked_at is not None
    finally:
        release.set()
        for task in [first, second]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *[task for task in [first, second] if task is not None], return_exceptions=True
        )


def _revoke(raw: str) -> OAuthRevocationCommand:
    """Return one authentic client revocation for the dedicated test grant."""
    return OAuthRevocationCommand(_CLIENT_ID, _CLIENT_SECRET, "client_secret_basic", raw)


async def _grant_rows(frame: PGFrame, owner_id: str) -> tuple[OAuthGrant, list[OAuthRefreshToken]]:
    """Read one owner's grant and every refresh row attached to it after both commits."""
    async with frame.repository.session() as session:
        grant = (
            await session.execute(
                select(OAuthGrant).where(OAuthGrant.owner_user_public_id == owner_id)
            )
        ).scalar_one()
        rows = list(
            (
                await session.execute(
                    select(OAuthRefreshToken).where(
                        OAuthRefreshToken.grant_public_id == grant.public_id
                    )
                )
            )
            .scalars()
            .all()
        )
    return grant, rows


async def _cancel_all(tasks: list[asyncio.Task[object] | None]) -> None:
    """Cancel and drain unfinished tasks so a failed ordering never leaks a transaction."""
    for task in tasks:
        if task is not None and not task.done():
            task.cancel()
    await asyncio.gather(*[task for task in tasks if task is not None], return_exceptions=True)


def _user_service(repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch) -> UserService:
    """Bind an independent user service to the supplied PostgreSQL pool.

    Args:
        repository: Pool the service should use for each attempt.
        monkeypatch: Restores the original singleton and factory after the test.

    Returns:
        A user service bound to the requested pool.
    """
    monkeypatch.setattr(UserService, "_instance", None)
    monkeypatch.setattr(UserService, "_initialized", False)
    monkeypatch.setattr("snapper.auth.user_service.get_repository", lambda _: repository)
    return UserService()


async def _current_user(frame: PGFrame, owner_id: str) -> User:
    """Read the owner's one current SCD2 row through a fresh session.

    Args:
        frame: Isolated test database and pools.
        owner_id: Owner whose committed version is needed.

    Returns:
        The single current owner row.
    """
    async with frame.repository.session() as session:
        result = await session.execute(
            select(User).where(User.public_id == owner_id, User.known_to == KNOWN_TO_MAX)
        )
        return result.scalar_one()


async def _post_admin_deactivation(
    users: UserService, username: str, operation: str, monkeypatch: pytest.MonkeyPatch
) -> Response:
    """Call a real admin deactivation route under a test principal.

    Args:
        users: Real user service running on the second pool.
        username: User account the route must deactivate.
        operation: Final route segment, either deactivate or update.
        monkeypatch: Restores the admin routes' service factory after the test.

    Returns:
        The route's HTTP response.
    """
    app = FastAPI()
    app.state.rest_tracker = SequenceTracker()
    app.include_router(auth_router, prefix="/api")
    admin = _principal(str(uuid7()), role=UserRole.ADMIN)
    app.dependency_overrides[require_authentication] = lambda: admin
    app.dependency_overrides[validate_csrf_token] = lambda: None
    monkeypatch.setattr("snapper.auth.routes.get_user_service", lambda: users)
    payload = {"is_active": False} if operation == "update" else {"reason": None}
    envelope = {
        "type": "update_user_request" if operation == "update" else "deactivate_user_request",
        "public_id": str(uuid7()),
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "timestamp": datetime.now(UTC).isoformat(),
        "payload": payload,
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.post(f"/api/auth/users/{username}/{operation}", json=envelope)


async def _replace_owner_version(writer: AsyncSession, owner: User) -> None:
    """Close the locked owner row and flush its successor at the current time.

    Args:
        writer: Transaction holding the original owner lock.
        owner: Locked owner row whose profile is copied.
    """
    await close_and_insert(
        writer,
        User,
        [User.public_id == owner.public_id],
        {
            "username": owner.username,
            "email": owner.email,
            "password_hash": owner.password_hash,
            "role": owner.role,
            "is_active": owner.is_active,
            "default_language": owner.default_language,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "created_at": owner.created_at,
        },
        datetime.now(UTC),
    )
    await writer.flush()


@pytest.mark.parametrize("operation", ["deactivate", "update"])
async def test_account_deactivation_retries_after_scd2_preference_change(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """Retry an admin deactivation when its target row closes during a lock wait.

    Given a real self-preference writer paused after flushing its new owner version.
    When either admin route waits for the user's row lock and the writer commits.
    Then the route retries once, preserving the preference in one inactive row and revoking OAuth.
    """
    owner_id, _ = await _tokens(pg_frame)
    username = (await _current_user(pg_frame, owner_id)).username
    first = _user_service(pg_frame.repository, monkeypatch)
    second = _user_service(pg_frame.other_repository, monkeypatch)
    monkeypatch.setattr(
        "snapper.auth.user_service.get_token_manager", lambda: pg_frame.second.token_manager
    )
    entered, release = asyncio.Event(), asyncio.Event()
    open_session = pg_frame.repository.session
    prepare = second._prepare_oauth_authority_reduction
    attempts = 0

    @asynccontextmanager
    async def hold_preference_commit() -> AsyncIterator[AsyncSession]:
        """Yield the first pool's session with its commit held after a real flush.

        Yields:
            The preference writer's transaction.
        """
        async with open_session() as session:
            commit = session.commit

            async def wait_to_commit() -> None:
                """Hold the changed row until PostgreSQL observes the competing lock wait."""
                await session.flush()
                entered.set()
                await release.wait()
                await commit()

            monkeypatch.setattr(session, "commit", wait_to_commit)
            yield session

    async def count_preparation(session: AsyncSession, target: ColumnElement[bool]) -> None:
        """Count each real deactivation attempt at its first database operation.

        Args:
            session: Transaction opened by the attempt.
            target: Target predicate the authority preparation uses.
        """
        nonlocal attempts
        attempts += 1
        await prepare(session, target)

    monkeypatch.setattr(pg_frame.repository, "session", hold_preference_commit)
    monkeypatch.setattr(second, "_prepare_oauth_authority_reduction", count_preparation)
    preference = asyncio.create_task(first.update_self_preferences(username, "pl"))
    deactivation = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        deactivation = asyncio.create_task(
            _post_admin_deactivation(second, username, operation, monkeypatch)
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        assert await asyncio.wait_for(preference, 10) is not None
        response = await asyncio.wait_for(deactivation, 10)
        assert response.status_code == 200, response.text
    finally:
        release.set()
        await _cancel_all([preference, deactivation])
    assert attempts == 2
    current = await _current_user(pg_frame, owner_id)
    assert not current.is_active and current.default_language == "pl"
    grant, rows = await _grant_rows(pg_frame, owner_id)
    assert grant.revoked_at is not None
    assert len(rows) == 1 and rows[0].revoked_at == grant.revoked_at


async def test_self_preferences_preserve_a_concurrent_account_deactivation(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never copy stale active authority over a committed deactivation.

    Given a self-preference update paused immediately after selecting its source row.
    When the second pool deactivates the selected user.
    Then the current version stays inactive once deactivation commits, retaining the preference.
    """
    owner_id, _ = await _tokens(pg_frame)
    username = (await _current_user(pg_frame, owner_id)).username
    first = _user_service(pg_frame.repository, monkeypatch)
    second = _user_service(pg_frame.other_repository, monkeypatch)
    monkeypatch.setattr(
        "snapper.auth.user_service.get_token_manager", lambda: pg_frame.second.token_manager
    )
    entered, release = asyncio.Event(), asyncio.Event()
    open_session = pg_frame.repository.session

    @asynccontextmanager
    async def hold_preference_read() -> AsyncIterator[AsyncSession]:
        """Yield the preference session with a pause after its first SELECT.

        Yields:
            The preference writer's transaction.
        """
        async with open_session() as session:
            execute = session.execute

            async def wait_after_select(statement: Executable) -> Result[tuple[object, ...]]:
                """Pause after obtaining the result and before the writer computes its mutation.

                Args:
                    statement: Statement the first pool's preference writer executes.

                Returns:
                    Query result from the real session.
                """
                result = await execute(statement)
                if isinstance(statement, Select) and not entered.is_set():
                    entered.set()
                    await release.wait()
                return result

            monkeypatch.setattr(session, "execute", wait_after_select)
            yield session

    monkeypatch.setattr(pg_frame.repository, "session", hold_preference_read)
    preference = asyncio.create_task(first.update_self_preferences(username, "pl"))
    deactivation = lock_wait = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        deactivation = asyncio.create_task(second.deactivate_user(owner_id, reason=None))
        lock_wait = asyncio.create_task(_wait_for_native_lock(pg_frame))
        await asyncio.wait_for(
            asyncio.wait({deactivation, lock_wait}, return_when=asyncio.FIRST_COMPLETED), 10
        )
        if deactivation.done():
            assert deactivation.result()
            assert not (await _current_user(pg_frame, owner_id)).is_active
        else:
            await lock_wait
        release.set()
        assert await asyncio.wait_for(deactivation, 10)
        assert await asyncio.wait_for(preference, 10) is not None
        current = await _current_user(pg_frame, owner_id)
        assert not current.is_active
        assert current.default_language == "pl"
    finally:
        release.set()
        await _cancel_all([preference, deactivation, lock_wait])


@pytest.mark.parametrize("target", ["owner", "delegate"])
async def test_account_deactivation_serializes_with_in_flight_refresh(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    """Deactivation follows owner lock order and revokes a concurrent successor.

    Given a rotation paused with a newly inserted successor and its locks held.
    When independent owner/delegate deactivation waits and the rotation commits.
    Then deactivation commits without deadlock and revokes both refresh rows.
    """
    owner_id, tokens = await _tokens(pg_frame)
    assert tokens.refresh_token is not None
    identity = await pg_frame.first.verify_access_token(tokens.access_token)
    target_id = owner_id if target == "owner" else identity.principal.user_public_id
    monkeypatch.setattr(UserService, "_instance", None)
    monkeypatch.setattr(UserService, "_initialized", False)
    monkeypatch.setattr(
        "snapper.auth.user_service.get_repository", lambda _: pg_frame.other_repository
    )
    monkeypatch.setattr(
        "snapper.auth.user_service.get_token_manager", lambda: pg_frame.second.token_manager
    )
    users = UserService()
    started, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.rotate_refresh

    async def hold_rotation(
        tx: OAuthTransaction,
        predecessor: OAuthRefreshToken,
        successor: OAuthRefreshToken | None,
        rotated_at: datetime,
    ) -> None:
        """Hold the existing lock set until the second backend is waiting."""
        await original(tx, predecessor, successor, rotated_at)
        started.set()
        await release.wait()

    monkeypatch.setattr(OAuthTransaction, "rotate_refresh", hold_rotation)
    rotation = asyncio.create_task(
        pg_frame.first.exchange_refresh_token(_refresh(tokens.refresh_token))
    )
    deactivation = None
    try:
        await asyncio.wait_for(started.wait(), 10)
        deactivation = asyncio.create_task(users.deactivate_user(target_id, reason=None))
        await _wait_for_native_lock(pg_frame)
        release.set()
        successor = await asyncio.wait_for(rotation, 10)
        assert await asyncio.wait_for(deactivation, 10)
        grant, rows = await _grant_rows(pg_frame, owner_id)
        assert grant.revoked_at is not None
        assert len(rows) == 2 and all(row.revoked_at == grant.revoked_at for row in rows)
        with pytest.raises(MCPOAuthError, match="invalid_token"):
            await pg_frame.first.verify_access_token(successor.access_token)
    finally:
        release.set()
        await _cancel_all([rotation, deactivation])


@pytest.mark.parametrize("close_first", [False, True], ids=["stale-row", "empty-lock-result"])
async def test_delegate_deactivation_retries_a_closed_owner_lock(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch, close_first: bool
) -> None:
    """Retry delegate deactivation against the committed successor owner row.

    Given a current grant and a writer holding the owner's row lock.
    When the writer closes the row before or after the lock query starts.
    Then deactivation reacquires a current lock and revokes the grant and its refresh rows.
    """
    owner_id, tokens = await _tokens(pg_frame)
    identity = await pg_frame.first.verify_access_token(tokens.access_token)
    users = _user_service(pg_frame.other_repository, monkeypatch)
    monkeypatch.setattr(
        "snapper.auth.user_service.get_token_manager", lambda: pg_frame.second.token_manager
    )
    deactivation = None
    async with pg_frame.repository.session() as writer:
        owner = await writer.scalar(
            select(User).where(User.public_id == owner_id).with_for_update()
        )
        assert owner is not None
        try:
            if close_first:
                await _replace_owner_version(writer, owner)
            deactivation = asyncio.create_task(
                users.deactivate_user(identity.principal.user_public_id, reason=None)
            )
            await _wait_for_native_lock(pg_frame)
            if not close_first:
                await _replace_owner_version(writer, owner)
            await writer.commit()
            assert await asyncio.wait_for(deactivation, 10)
        finally:
            await _cancel_all([deactivation])
    grant, rows = await _grant_rows(pg_frame, owner_id)
    assert grant.revoked_at is not None
    assert len(rows) == 1 and rows[0].revoked_at == grant.revoked_at
    delegate = await _current_user(pg_frame, identity.principal.user_public_id)
    assert not delegate.is_active
    with pytest.raises(MCPOAuthError, match="invalid_token"):
        await pg_frame.first.verify_access_token(tokens.access_token)


@pytest.mark.parametrize("writer", ["update_self_preferences", "change_password"])
async def test_user_writers_under_repeatable_read_retry_instead_of_40001(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch, writer: str
) -> None:
    """Ordinary user writers pin READ COMMITTED on a REPEATABLE READ pool.

    Uses ``pg_frame.other_repository`` (already configured with
    ``SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ``
    and the second pool's ``application_name`` because
    ``SQLAlchemyRepository.__init__`` takes only ``db_url``) and verifies that a
    default session on that pool runs under ``repeatable read``. While pool A holds
    the active user's row lock, the writer waits on the row lock, pool A replaces
    the row and commits, and the writer retries instead of failing with SQLSTATE 40001.

    Given a user row locked by pool A and a writer on a REPEATABLE READ pool.
    When the writer blocks on the lock and pool A replaces and commits the row.
    Then the writer retries or raises UserAuthorityConflictError, never DBAPIError, leaving one current row.

    Args:
        pg_frame: Isolated database with a READ COMMITTED and REPEATABLE READ pool.
        monkeypatch: Binds the user services to each independent repository pool.
        writer: Ordinary User SCD2 writer under test.
    """
    first = _user_service(pg_frame.repository, monkeypatch)
    created = await first.create_user(f"rr-{uuid7().hex[:8]}", "initial-password")
    async with pg_frame.other_repository.session() as check:
        assert await check.scalar(text("SHOW transaction_isolation")) == "repeatable read"
    second = _user_service(pg_frame.other_repository, monkeypatch)
    writing: asyncio.Task[UserProfile | bool | None] | None = None
    async with pg_frame.repository.session() as holder:
        owner = await holder.scalar(
            select(User).where(User.public_id == created.public_id).with_for_update()
        )
        assert owner is not None
        try:
            writing = asyncio.create_task(
                second.update_self_preferences(created.username, "pl")
                if writer == "update_self_preferences"
                else second.change_password(created.username, "initial-password", "next-password")
            )
            await _wait_for_native_lock(pg_frame)
            await _replace_owner_version(holder, owner)
            await holder.commit()
            outcome = await asyncio.wait_for(writing, 10)
        except UserAuthorityConflictError:
            outcome = None
        finally:
            await _cancel_all([writing])
    current = await _current_user(pg_frame, created.public_id)
    if outcome is not None:
        if writer == "update_self_preferences":
            assert current.default_language == "pl"
        else:
            assert outcome is True
            assert second._verify_password("next-password", current.password_hash)


async def test_postgresql_membership_close_revokes_its_oauth_authority(pg_frame: PGFrame) -> None:
    """Verify the normal PostgreSQL desk transaction permanently retires its grant.

    Given an existing grant and an owner whose role now allows desk detachment.
    When the membership is closed through the production repository entry point.
    Then the grant and its refresh rows carry the same committed boundary.
    """
    owner_id, tokens = await _tokens(pg_frame)
    now = datetime.now(UTC)
    session_id = str(uuid7())
    async with pg_frame.repository.session() as session:
        session.add(
            Operator(
                public_id=_OPERATOR_A,
                label="oauth-race",
                timestamp=now,
                session_id=session_id,
                sequence_id=1,
            )
        )
        await session.execute(
            update(User).where(User.public_id == owner_id).values(role=UserRole.VIEWER.value)
        )
        await session.commit()

    async def revoke_sessions(user_public_id: str) -> None:
        """Keep the existing legacy revocation callback observable."""
        assert user_public_id == owner_id

    request = DeskMembershipDetach(
        f"owner-{owner_id[-4:]}", _OPERATOR_A, datetime.now(UTC), session_id, 2
    )
    result = await pg_frame.other_repository.detach_viewer_from_desk(request, revoke_sessions)
    assert result is not None
    grant, rows = await _grant_rows(pg_frame, owner_id)
    assert grant.revoked_at == result.detached_at
    assert [row.revoked_at for row in rows] == [result.detached_at]
    with pytest.raises(MCPOAuthError, match="invalid_token"):
        await pg_frame.first.verify_access_token(tokens.access_token)


async def test_revocation_waiting_on_a_rotation_revokes_its_committed_successor(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Order 1: rotation holds its locks first; revocation waits, then retires the successor.

    Given a rotation paused after its real compare-and-swap claim, still uncommitted.
    When a second pool revokes the predecessor and enters an actual PostgreSQL lock wait,
    and the rotation is then released and commits.
    Then the revocation completes, the grant and BOTH rows are revoked, and the
    successor refresh token and its access token are unusable.
    """
    owner_id, tokens = await _tokens(pg_frame)
    assert tokens.refresh_token is not None
    entered, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.rotate_refresh

    async def hold_rotation(
        tx: OAuthTransaction,
        predecessor: OAuthRefreshToken,
        successor: OAuthRefreshToken | None,
        now: datetime,
    ) -> None:
        """Pause only after the rotation's real claim, before its commit."""
        await original(tx, predecessor, successor, now)
        entered.set()
        await release.wait()

    monkeypatch.setattr(OAuthTransaction, "rotate_refresh", hold_rotation)
    rotation = asyncio.create_task(
        pg_frame.first.exchange_refresh_token(_refresh(tokens.refresh_token))
    )
    revocation: asyncio.Task[object] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        revocation = asyncio.create_task(
            pg_frame.second.revoke_token(_revoke(tokens.refresh_token))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        rotated = await asyncio.wait_for(rotation, 10)
        await asyncio.wait_for(revocation, 10)
        assert rotated.refresh_token is not None
        grant, rows = await _grant_rows(pg_frame, owner_id)
        assert grant.revoked_at is not None
        assert len(rows) == 2 and all(row.revoked_at is not None for row in rows)
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.exchange_refresh_token(_refresh(rotated.refresh_token))
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.verify_access_token(rotated.access_token)
    finally:
        release.set()
        await _cancel_all([rotation, revocation])


async def test_revocation_retries_after_owner_version_closes_during_lock_wait(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry token revocation when PostgreSQL returns the now-closed owner row.

    Given a real grant with two refresh rows and a held PostgreSQL owner lock.
    When revocation waits and the owner is then closed and replaced after its lock cutoff.
    Then a fresh attempt revokes the entire target family and leaves an unrelated grant live.
    """
    owner_id, tokens = await _tokens(pg_frame, "01910000-0000-7000-8000-000000000001")
    unrelated_id, _ = await _tokens(pg_frame, "01910000-0000-7000-8000-000000000002")
    assert tokens.refresh_token is not None
    successor = await pg_frame.first.exchange_refresh_token(_refresh(tokens.refresh_token))
    assert successor.refresh_token is not None
    entered, release = asyncio.Event(), asyncio.Event()
    lock_owner = OAuthTransaction.lock_owner_identity
    owner_locks: list[str] = []

    async def replace_owner_after_wait() -> None:
        """Acquire the lock before revocation and set the close timestamp during its wait."""
        async with pg_frame.repository.session() as writer:
            owner = await writer.scalar(
                select(User).where(User.public_id == owner_id).with_for_update()
            )
            assert owner is not None
            entered.set()
            await release.wait()
            await _replace_owner_version(writer, owner)
            await writer.commit()

    async def record_owner_lock(tx: OAuthTransaction, owner_public_id: str) -> None:
        """Track each lock attempt while running the unchanged PostgreSQL operation.

        Args:
            tx: Real revocation transaction from the second pool.
            owner_public_id: Owner of the exact client's grant.
        """
        owner_locks.append(owner_public_id)
        await lock_owner(tx, owner_public_id)

    monkeypatch.setattr(OAuthTransaction, "lock_owner_identity", record_owner_lock)
    replacement = asyncio.create_task(replace_owner_after_wait())
    revocation = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        revocation = asyncio.create_task(
            pg_frame.second.revoke_token(_revoke(tokens.refresh_token))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        await asyncio.wait_for(replacement, 10)
        await asyncio.wait_for(revocation, 10)
    finally:
        release.set()
        await _cancel_all([replacement, revocation])
    assert owner_locks == [owner_id, owner_id]
    grant, rows = await _grant_rows(pg_frame, owner_id)
    assert grant.revoked_at is not None
    assert len(rows) == 2 and all(row.revoked_at == grant.revoked_at for row in rows)
    unrelated, unrelated_rows = await _grant_rows(pg_frame, unrelated_id)
    assert unrelated.revoked_at is None
    assert len(unrelated_rows) == 1 and unrelated_rows[0].revoked_at is None


async def test_rotation_waiting_on_a_revocation_creates_no_successor(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Order 2: revocation holds its locks first; the waiting rotation then refuses.

    Given a revocation paused after revoking the grant and its rows, still uncommitted.
    When a second pool refreshes the same token and enters an actual PostgreSQL lock wait,
    and the revocation is then released and commits.
    Then the rotation fails with invalid_grant and no successor row is ever created.
    """
    owner_id, tokens = await _tokens(pg_frame)
    assert tokens.refresh_token is not None
    entered, release = asyncio.Event(), asyncio.Event()
    original = OAuthTransaction.revoke_grant

    async def hold_revocation(tx: OAuthTransaction, grant_public_id: str, now: datetime) -> bool:
        """Pause only after the real grant and family revocation, before its commit."""
        revoked = await original(tx, grant_public_id, now)
        entered.set()
        await release.wait()
        return revoked

    monkeypatch.setattr(OAuthTransaction, "revoke_grant", hold_revocation)
    revocation = asyncio.create_task(pg_frame.first.revoke_token(_revoke(tokens.refresh_token)))
    rotation: asyncio.Task[object] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        rotation = asyncio.create_task(
            pg_frame.second.exchange_refresh_token(_refresh(tokens.refresh_token))
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        await asyncio.wait_for(revocation, 10)
        with pytest.raises(MCPOAuthError, match="invalid_grant"):
            await asyncio.wait_for(rotation, 10)
        grant, rows = await _grant_rows(pg_frame, owner_id)
        assert grant.revoked_at is not None
        assert len(rows) == 1
        assert rows[0].revoked_at is not None and rows[0].used_at is None
        with pytest.raises(MCPOAuthError):
            await pg_frame.first.verify_access_token(tokens.access_token)
    finally:
        release.set()
        await _cancel_all([revocation, rotation])


@pytest.mark.parametrize("change", ["role", "membership", "scd2_role"])
async def test_waiting_owner_authority_refuses_committed_demotion(
    pg_frame: PGFrame, change: str
) -> None:
    """Read-committed live authority rejects a role/membership change committed during its wait.

    Given a waiting PostgreSQL exchange and an owner authority writer.
    When the writer commits role, membership or SCD2 demotion before releasing its lock.
    Then fresh authority denies exchange without an orphan or consumed code.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    raw = await _pending(pg_frame.first)
    owner = _principal(owner_id, membership_public_id=membership)
    waiter = None
    async with pg_frame.repository.session() as writer:
        now = datetime.now(UTC)
        if change == "membership":
            await writer.execute(
                update(UserOperatorMembership)
                .where(UserOperatorMembership.user_public_id == owner_id)
                .values(known_to=now)
            )
        elif change == "role":
            await writer.execute(
                update(User).where(User.public_id == owner_id).values(role=UserRole.VIEWER.value)
            )
        else:
            row = (
                await writer.execute(select(User).where(User.public_id == owner_id))
            ).scalar_one()
            await writer.execute(update(User).where(User.id == row.id).values(known_to=now))
            writer.add(
                User(
                    public_id=owner_id,
                    username=row.username,
                    email=row.email,
                    password_hash=row.password_hash,
                    role=UserRole.VIEWER.value,
                    is_active=True,
                    created_at=row.created_at,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                    session_id=str(uuid7()),
                    sequence_id=3,
                )
            )
            await writer.flush()
        try:
            waiter = asyncio.create_task(
                pg_frame.second.approve_authorization_request(
                    OAuthConsentApprovalCommand(raw, owner)
                )
            )
            await _wait_for_native_lock(pg_frame)
            await writer.commit()
            with pytest.raises((PermissionError, MCPOAuthError)):
                await asyncio.wait_for(waiter, 10)
        finally:
            if waiter is not None and not waiter.done():
                waiter.cancel()
            if waiter is not None:
                await asyncio.gather(waiter, return_exceptions=True)
    assert (
        await pg_frame.first.store.get_pending_authorization_request(raw, now=datetime.now(UTC))
        is not None
    )
    async with pg_frame.repository.session() as session:
        assert list((await session.execute(select(OAuthGrant))).scalars()) == []
        assert list((await session.execute(select(OAuthAuthorizationCode))).scalars()) == []
        assert (
            list(
                (
                    await session.execute(
                        select(User).where(User.created_by_user_public_id == owner_id)
                    )
                ).scalars()
            )
            == []
        )


async def test_owner_lock_prevents_cross_client_delegate_cap_race(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Different clients serialize on the owner and cannot turn four delegates into six.

    Given an owner with four delegates and two different OAuth clients.
    When independent PostgreSQL pools race to create the fifth delegate.
    Then the owner lock prevents a sixth delegate across client locks.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    owner = _principal(owner_id, membership_public_id=membership)
    async with pg_frame.repository.session() as session:
        for _ in range(4):
            uid = str(uuid7())
            session.add(
                User(
                    public_id=uid,
                    username="existing-" + uid,
                    password_hash=_PASSWORD_HASH,
                    role=UserRole.AI_DELEGATE.value,
                    created_by_user_public_id=owner_id,
                    is_active=True,
                    created_at=datetime.now(UTC),
                    timestamp=datetime.now(UTC),
                    known_to=KNOWN_TO_MAX,
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
        await session.commit()
    entered, release = asyncio.Event(), asyncio.Event()
    original = DelegateService._load_oauth_delegate

    async def hold_first(
        session: AsyncSession, *, owner_public_id: str, operator_public_id: str, client_id: str
    ) -> OAuthGrant | None:
        """Hold the existing owner lock before the first absent-binding create."""
        row = await original(
            session,
            owner_public_id=owner_public_id,
            operator_public_id=operator_public_id,
            client_id=client_id,
        )
        if client_id == _CLIENT_ID and row is None:
            entered.set()
            await release.wait()
        return row

    monkeypatch.setattr(DelegateService, "_load_oauth_delegate", staticmethod(hold_first))
    first = asyncio.create_task(
        pg_frame.first.delegate_service.get_or_create_oauth_delegate(
            owner, OAuthDelegateRequest(_CLIENT_ID, _RESOURCE, (SNAPPER_READ,))
        )
    )
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(
            pg_frame.second.delegate_service.get_or_create_oauth_delegate(
                owner, OAuthDelegateRequest(_OTHER_CLIENT_ID, _RESOURCE, (SNAPPER_READ,))
            )
        )
        await _wait_for_native_lock(pg_frame)
        release.set()
        await asyncio.wait_for(first, 10)
        with pytest.raises(DelegateProliferationError):
            await asyncio.wait_for(second, 10)
        async with pg_frame.repository.session() as session:
            assert (
                len(
                    (
                        await session.execute(
                            select(User).where(User.created_by_user_public_id == owner_id)
                        )
                    )
                    .scalars()
                    .all()
                )
                == 5
            )
            assert len((await session.execute(select(OAuthGrant))).scalars().all()) == 1
    finally:
        release.set()
        for task in [first, second]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *[task for task in [first, second] if task is not None], return_exceptions=True
        )


async def test_commit_failure_rolls_back_whole_postgresql_consent(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed commit publishes no credential and leaves no delegate, grant, code, or resolved request.

    Given valid consent on an actual PostgreSQL database.
    When the outer commit fails before publication.
    Then request, delegate and grant changes all roll back.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    raw = await _pending(pg_frame.first)
    original = pg_frame.other_repository.session
    attempts = 0

    @asynccontextmanager
    async def fail_commit() -> AsyncIterator[AsyncSession]:
        """Fail only the actual outer commit; the repository still performs real rollback."""
        async with original() as session:

            async def refuse_commit() -> None:
                """Count the single attempted commit without dispatching it."""
                nonlocal attempts
                attempts += 1
                raise RuntimeError("injected commit failure")

            monkeypatch.setattr(session, "commit", refuse_commit)
            yield session

    monkeypatch.setattr(pg_frame.other_repository, "session", fail_commit)
    with pytest.raises(RuntimeError, match="injected commit failure"):
        await pg_frame.second.approve_authorization_request(
            OAuthConsentApprovalCommand(raw, _principal(owner_id, membership_public_id=membership))
        )
    assert attempts == 1
    assert await pg_frame.first.store.get_pending_authorization_request(raw, now=datetime.now(UTC))
    async with pg_frame.repository.session() as session:
        assert list((await session.execute(select(OAuthGrant))).scalars()) == []
        assert list((await session.execute(select(OAuthAuthorizationCode))).scalars()) == []
        assert (
            list(
                (
                    await session.execute(
                        select(User).where(User.created_by_user_public_id == owner_id)
                    )
                ).scalars()
            )
            == []
        )


async def test_actual_asyncpg_binding_conflict_rolls_back_and_reuses_winner(
    pg_frame: PGFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry only the actual asyncpg active-binding constraint after complete rollback.

    Given an independently committed binding and pending consent on PostgreSQL.
    When a duplicate active binding raises the real SQLAlchemy asyncpg error.
    Then the outer transaction rolls back before one retry reuses the winner.
    """
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(pg_frame.repository, user_public_id=owner_id)
    owner = _principal(owner_id, membership_public_id=membership)
    request = OAuthDelegateRequest(
        _CLIENT_ID, _RESOURCE, (SNAPPER_READ, OFFLINE_ACCESS), _OPERATOR_A
    )
    winner = await pg_frame.first.delegate_service.get_or_create_oauth_delegate(owner, request)
    raw = await _pending(pg_frame.first)
    original = pg_frame.first.delegate_service.resolve_oauth_delegate_in_tx
    attempts = 0

    async def duplicate_once(
        session: AsyncSession, caller: AuthPrincipal, binding: OAuthDelegateRequest
    ) -> OAuthDelegateIdentity:
        """Trigger the actual named unique index through the service-owned transaction."""
        nonlocal attempts
        attempts += 1
        identity = await original(session, caller, binding)
        if attempts == 1:
            session.add(
                OAuthGrant(
                    public_id=str(uuid7()),
                    owner_user_public_id=owner_id,
                    delegate_user_public_id=identity.principal.user_public_id,
                    client_id=_CLIENT_ID,
                    resource=_RESOURCE,
                    scopes=list(binding.scopes),
                    operator_public_id=_OPERATOR_A,
                    created_at=datetime.now(UTC),
                )
            )
            await session.flush()
        return identity

    monkeypatch.setattr(
        pg_frame.first.delegate_service, "resolve_oauth_delegate_in_tx", duplicate_once
    )
    approved = await pg_frame.first.approve_authorization_request(
        OAuthConsentApprovalCommand(raw, owner)
    )
    assert approved.grant_public_id == winner.grant_public_id
    assert attempts == 2
    async with pg_frame.repository.session() as session:
        assert len((await session.execute(select(OAuthGrant))).scalars().all()) == 1
        assert len((await session.execute(select(User))).scalars().all()) == 2
        assert len((await session.execute(select(OAuthAuthorizationCode))).scalars().all()) == 1
