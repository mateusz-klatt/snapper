"""Tests for authentication roles and permissions."""

from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Generator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from functools import partial
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from fastapi import Response
from fastapi.testclient import TestClient
from sqlalchemy import Select

from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.routes import get_current_user_profile
from snapper.auth.routes import router
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.user import UserDirectoryProfile
from snapper.auth.schemas.user import UserProfile
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import UserService
from snapper.auth.user_service import get_user_service
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import User
from snapper.data.repository import TemporalVersionConflictError
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _make_rest_request() -> MagicMock:
    """Create a mock FastAPI Request with rest_tracker."""
    mock_request = MagicMock()
    mock_request.app.state.rest_tracker = SequenceTracker()
    return mock_request


@pytest.mark.asyncio
async def test_get_current_user_profile_returns_user_from_db() -> None:
    """Test get_current_user_profile loads user from DB via user_service.

    Given: An AuthPrincipal and a mocked user_service returning a UserProfile.
    When: get_current_user_profile is called with the principal.
    Then: The UserProfile from the service is returned.
    """
    principal = AuthPrincipal(
        username="testuser",
        role=UserRole.VIEWER,
        is_active=True,
    )
    expected_profile = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="testuser",
        role=UserRole.VIEWER,
        is_active=True,
        created_at=datetime.now(UTC),
    )
    mock_service = AsyncMock()
    mock_service.get_user_with_operators = AsyncMock(return_value=expected_profile)
    with patch("snapper.auth.routes.get_user_service", return_value=mock_service):
        result = await get_current_user_profile(
            request=_make_rest_request(), response=Response(), current_user=principal
        )
    assert result.payload.username == "testuser"
    assert result.payload.role == UserRole.VIEWER
    assert result.payload.active_wallet_public_id == principal.active_wallet_public_id
    assert set(result.payload.effective_permissions) == ROLE_PERMISSIONS[UserRole.VIEWER]
    assert result.payload.delegate_public_id is None
    mock_service.get_user_with_operators.assert_awaited_once_with("testuser")


@pytest.mark.asyncio
async def test_get_current_user_profile_user_deleted_returns_404() -> None:
    """Test get_current_user_profile returns 404 when user no longer exists.

    Given: An AuthPrincipal for a user that was deleted after token issuance.
    When: get_current_user_profile is called.
    Then: HTTPException with 404 status is raised.
    """
    principal = AuthPrincipal(
        username="deleted_user",
        role=UserRole.VIEWER,
    )
    mock_service = AsyncMock()
    mock_service.get_user_with_operators = AsyncMock(return_value=None)
    deleted_user_request = _make_rest_request()
    with (
        patch("snapper.auth.routes.get_user_service", return_value=mock_service),
        pytest.raises(HTTPException) as exc_info,
    ):
        await get_current_user_profile(
            request=deleted_user_request, response=Response(), current_user=principal
        )
    assert exc_info.value.status_code == 404


@pytest.mark.asyncio
async def test_current_profile_projects_effective_scope_and_delegate_state() -> None:
    """The authenticated profile reflects token scope rather than role ceiling.

    Given: A narrowed AI delegate principal with operational lifecycle state,
    When: The current-profile route projects its session data,
    Then: The response exposes only the effective token grant and delegate ID.
    """
    principal = AuthPrincipal(
        username="delegate",
        role=UserRole.AI_DELEGATE,
        permissions=[Permission.READ_SIGNALS.value],
        permission_scope_version=4,
        delegate_public_id="delegate-public-id",
    )
    profile = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="delegate",
        role=UserRole.AI_DELEGATE,
        created_at=datetime.now(UTC),
    )
    mock_service = AsyncMock()
    mock_service.get_user_with_operators = AsyncMock(return_value=profile)

    with patch("snapper.auth.routes.get_user_service", return_value=mock_service):
        result = await get_current_user_profile(
            request=_make_rest_request(),
            response=Response(),
            current_user=principal,
        )

    assert result.payload.effective_permissions == [Permission.READ_SIGNALS]
    assert result.payload.delegate_public_id == "delegate-public-id"


app = FastAPI()
app.include_router(router)
client = TestClient(app)


def teardown_module(module: object) -> None:
    """Close the module-scoped TestClient after the test module completes."""
    client.close()


class TestUserManagementBasic:
    """Test suite for user management API authorization."""

    def test_get_users_unauthorized(self) -> None:
        """Test GET /auth/users returns 401 without authentication.

        Given: An unauthenticated HTTP client.
        When: A GET request is made to /auth/users.
        Then: The response status code is 401 Unauthorized.
        """
        response = client.get("/auth/users")
        assert response.status_code == 401

    def test_create_user_unauthorized(self) -> None:
        """Test POST /auth/users returns 401 without authentication.

        Given: An unauthenticated HTTP client and user creation data.
        When: A POST request is made to /auth/users with user data.
        Then: The response status code is 401 Unauthorized.
        """
        user_data = {
            "username": "newuser",
            "password": "testpassword123",
            "email": "newuser@example.com",
            "role": "operator",
            "is_active": True,
        }
        response = client.post("/auth/users", json=user_data)
        assert response.status_code == 401

    def test_update_user_unauthorized(self) -> None:
        """Test POST /auth/users/{id}/update returns 401 without authentication.

        Given: An unauthenticated HTTP client and user update data.
        When: A POST request is made to /auth/users/some-id/update.
        Then: The response status code is 401 Unauthorized.
        """
        update_data = {
            "email": "new@example.com",
            "role": "operator",
            "is_active": False,
        }
        response = client.post("/auth/users/some-id/update", json=update_data)
        assert response.status_code == 401

    def test_deactivate_user_unauthorized(self) -> None:
        """Test POST /auth/users/{id}/deactivate returns 401 without authentication.

        Given: An unauthenticated HTTP client.
        When: A POST request is made to /auth/users/some-id/deactivate.
        Then: The response status code is 401 Unauthorized.
        """
        body = {
            "public_id": "test-pid",
            "session_id": "test-sid",
            "sequence_id": 0,
            "timestamp": "2024-01-01T00:00:00Z",
            "payload": {},
        }
        response = client.post("/auth/users/some-id/deactivate", json=body)
        assert response.status_code == 401

    def test_change_password_unauthorized(self) -> None:
        """Test POST /auth/users/{id}/change-password returns 401 without authentication.

        Given: An unauthenticated HTTP client and password change data.
        When: A POST request is made to /auth/users/some-id/change-password.
        Then: The response status code is 401 Unauthorized.
        """
        password_data = {
            "current_password": "oldpass",
            "new_password": "newpass",
        }
        response = client.post("/auth/users/some-id/change-password", json=password_data)
        assert response.status_code == 401

    @patch("snapper.auth.routes.require_permission")
    @patch("snapper.auth.routes.get_user_service")
    def test_get_users_admin_success(
        self, mock_get_service: MagicMock, mock_require_permission: MagicMock
    ) -> None:
        """Test GET /auth/users route exists and is accessible for admin.

        Given: Mocked user service and admin permission dependencies.
        When: Router routes are inspected.
        Then: The /auth/users endpoint exists in the router.
        """
        mock_user_service = AsyncMock()
        mock_user_service.get_all_users.return_value = [
            UserDirectoryProfile(
                session_id="test-sid",
                sequence_id=1,
                public_id="test-pid",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                username="testuser",
                role=UserRole.VIEWER,
                is_active=True,
                has_active_delegate_registration=False,
                created_at=datetime.now(UTC),
            )
        ]
        mock_get_service.return_value = mock_user_service
        mock_admin_user = AuthPrincipal(
            username="admin",
            role=UserRole.ADMIN,
            is_active=True,
        )
        mock_require_permission.return_value = lambda: mock_admin_user
        with patch("snapper.auth.routes.Depends") as mock_depends:
            mock_depends.return_value = mock_admin_user
            assert hasattr(router, "routes")
            routes = [route.path for route in router.routes if hasattr(route, "path")]
            assert "/auth/users" in routes


class TestUserService:
    """Test suite for UserService class methods."""

    @pytest.fixture
    def mock_db_user(self) -> User:
        """Create a mock database User object for testing."""
        db_user = MagicMock(spec=User)
        db_user.id = 1
        db_user.public_id = "fake-public-id"
        db_user.session_id = "fake-session-id"
        db_user.sequence_id = 1
        db_user.username = "testuser"
        db_user.email = "test@example.com"
        db_user.password_hash = "hashed_password"
        db_user.role = "viewer"
        db_user.is_active = True
        db_user.default_language = None
        db_user.created_at = datetime.now(UTC)
        db_user.timestamp = datetime.now(UTC)
        db_user.known_to = KNOWN_TO_MAX
        return db_user

    @pytest.fixture
    def user_service(self) -> UserService:
        """Create a UserService instance with mocked repository."""
        with patch("snapper.auth.user_service.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_get_repo.return_value = mock_repo
            return UserService()

    def test_hash_password(self, user_service: UserService) -> None:
        """Test password hashing generates unique bcrypt hash each time.

        Given: A UserService instance and a plain text password.
        When: hash_password is called twice with the same password.
        Then: Different bcrypt hashes starting with ``$2b$`` are generated.
        """
        password = "testpassword123"
        hash1 = user_service.hash_password(password)
        hash2 = user_service.hash_password(password)
        assert hash1 != hash2
        assert hash1.startswith("$2b$")
        assert hash2.startswith("$2b$")

    @pytest.mark.asyncio
    async def test_authenticate_user_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test successful user authentication with valid credentials.

        Given: A user exists in the database and password verification succeeds.
        When: authenticate_user is called with correct username and password.
        Then: The authenticated user profile is returned and a login event is recorded.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch.object(user_service, "_verify_password", return_value=True):
            auth_user = await user_service.authenticate_user("testuser", "testpassword")
        assert auth_user is not None
        assert auth_user.username == "testuser"
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_authenticate_user_not_found(self, user_service: UserService) -> None:
        """Test authentication fails when user does not exist.

        Given: No user exists with the given username.
        When: authenticate_user is called with a nonexistent username.
        Then: None is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.authenticate_user("nonexistent", "password")
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_authenticate_user_wrong_password(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test authentication fails with incorrect password.

        Given: A user exists but password verification fails.
        When: authenticate_user is called with wrong password.
        Then: None is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch.object(user_service, "_verify_password", return_value=False):
            auth_user = await user_service.authenticate_user("testuser", "wrongpassword")
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_get_user_by_id_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test successful user retrieval by ID.

        Given: A user exists in the database with the given ID.
        When: get_user_by_id is called with an existing user ID.
        Then: The user profile is returned with correct ID.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.get_user_by_id("test_user")
        assert auth_user is not None
        assert auth_user.username == "testuser"

    @pytest.mark.asyncio
    async def test_get_user_by_id_not_found(self, user_service: UserService) -> None:
        """Test get_user_by_id returns None for nonexistent ID.

        Given: No user exists with the given ID.
        When: get_user_by_id is called with a nonexistent ID.
        Then: None is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.get_user_by_id("nonexistent")
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_get_user_by_username_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test successful user retrieval by username.

        Given: A user exists in the database with the given username.
        When: get_user_by_username is called with an existing username.
        Then: The user profile is returned with correct username.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.get_user_by_username("testuser")
        assert auth_user is not None
        assert auth_user.username == "testuser"

    @pytest.mark.asyncio
    async def test_get_user_by_username_not_found(self, user_service: UserService) -> None:
        """Test get_user_by_username returns None for nonexistent username.

        Given: No user exists with the given username.
        When: get_user_by_username is called with a nonexistent username.
        Then: None is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.get_user_by_username("nonexistent")
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_get_all_users(self, user_service: UserService, mock_db_user: User) -> None:
        """Test get_all_users returns list of active users.

        Given: Users exist in the database.
        When: get_all_users is called without parameters.
        Then: A list of user profiles is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.all.return_value = [(mock_db_user, False)]
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        users = await user_service.get_all_users()
        assert len(users) == 1
        assert users[0].username == "testuser"
        assert users[0].has_active_delegate_registration is False
        assert set(users[0].effective_permissions) == ROLE_PERMISSIONS[UserRole(mock_db_user.role)]

    @pytest.mark.asyncio
    async def test_get_all_users_include_inactive(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test get_all_users can include inactive users.

        Given: Users exist in the database including inactive ones.
        When: get_all_users is called with include_inactive=True.
        Then: All users including inactive ones are returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.all.return_value = [(mock_db_user, False)]
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        users = await user_service.get_all_users(include_inactive=True)
        assert len(users) == 1

    @pytest.mark.asyncio
    async def test_get_all_users_with_as_of(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test get_all_users accepts as_of for point-in-time query.

        Given: Users exist in the database.
        When: get_all_users is called with an explicit as_of timestamp.
        Then: A list of user profiles is returned using temporal filtering.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.all.return_value = [(mock_db_user, False)]
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        historical_date = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC)
        users = await user_service.get_all_users(as_of=historical_date)
        assert len(users) == 1
        assert users[0].username == "testuser"

    @pytest.mark.asyncio
    async def test_create_user_success(self, user_service: UserService) -> None:
        """Test successful user creation with full parameters.

        Given: No user with the given username exists.
        When: create_user is called with username, password, email, and role.
        Then: A new user is added to the database and committed.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result

        def _fake_refresh(obj: User) -> None:
            """Simulate session.refresh populating server-side defaults."""
            obj.public_id = "fake-new-public-id"

        mock_session.refresh = AsyncMock(side_effect=_fake_refresh)
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch.object(user_service, "hash_password", return_value="hash"):
            await user_service.create_user(
                username="newuser",
                password="password",
                email="new@example.com",
                role=UserRole.VIEWER,
            )
        assert mock_session.add.called
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_create_user_already_exists(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test create_user raises error when username already exists.

        Given: A user with the given username already exists.
        When: create_user is called with the same username.
        Then: ValueError is raised with appropriate message.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with pytest.raises(ValueError, match="User with username 'testuser' already exists"):
            await user_service.create_user(
                username="testuser", password="password", email="test@example.com"
            )

    @pytest.mark.asyncio
    async def test_create_user_minimal_params(self, user_service: UserService) -> None:
        """Test user creation with only required parameters.

        Given: No user with the given username exists.
        When: create_user is called with only username and password.
        Then: A new user is created with default values.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result

        def _fake_refresh(obj: User) -> None:
            """Simulate session.refresh populating server-side defaults."""
            obj.public_id = "fake-new-public-id"

        mock_session.refresh = AsyncMock(side_effect=_fake_refresh)
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch.object(user_service, "hash_password", return_value="hash"):
            await user_service.create_user("newuser", "password")
        assert mock_session.add.called

    @pytest.mark.asyncio
    async def test_update_user_success(self, user_service: UserService, mock_db_user: User) -> None:
        """Test successful user update via close+insert.

        Given: A user exists with the given ID.
        When: update_user is called with new email and role.
        Then: close_and_insert is called, committed, and refreshed.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [mock_select_result, mock_ci_result, AsyncMock()]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_user(
            user_id="test_user", email="updated@example.com", role=UserRole.OPERATOR
        )
        assert auth_user is not None
        assert mock_session.commit.called
        assert mock_session.refresh.called

    @pytest.mark.asyncio
    async def test_update_user_not_found(self, user_service: UserService) -> None:
        """Test update_user returns None for nonexistent user.

        Given: No user exists with the given ID.
        When: update_user is called with a nonexistent user ID.
        Then: None is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_user(
            user_id="nonexistent", email="updated@example.com"
        )
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_update_user_deactivate(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test user can be deactivated via close+insert.

        Given: A user exists with the given ID.
        When: update_user is called with is_active=False.
        Then: close_and_insert is called with is_active=False.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [
            mock_select_result,
            mock_ci_result,
            MagicMock(),
            MagicMock(),
            MagicMock(),
        ]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_user(user_id="test_user", is_active=False)
        assert auth_user is not None

    @pytest.mark.asyncio
    async def test_delete_user_success(self, user_service: UserService, mock_db_user: User) -> None:
        """Test successful user deletion via close+insert with is_active=False.

        Given: A user exists with the given ID.
        When: delete_user is called with the user ID.
        Then: True is returned and close_and_insert is called.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [
            mock_select_result,
            mock_ci_result,
            MagicMock(),
            MagicMock(),
            MagicMock(),
        ]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        result = await user_service.delete_user("test_user")
        assert result is True
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_update_self_preferences_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Self-service language update via SCD2 close+insert.

        Given: An active user row exists.
        When: ``update_self_preferences`` is called with a new
            ``default_language``.
        Then: close_and_insert is invoked, the session commits, and the
            returned profile reflects the new language.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [mock_select_result, mock_ci_result, AsyncMock()]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_self_preferences(
            user_id="testuser", default_language="pl"
        )
        assert auth_user is not None
        assert mock_session.commit.called
        assert mock_session.refresh.called

    @pytest.mark.asyncio
    async def test_update_self_preferences_clears_with_none(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Passing ``default_language=None`` is a valid clear operation."""
        mock_db_user.default_language = "pl"
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [mock_select_result, mock_ci_result, AsyncMock()]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_self_preferences(
            user_id="testuser", default_language=None
        )
        assert auth_user is not None
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_update_self_preferences_not_found(self, user_service: UserService) -> None:
        """Returns ``None`` when the active row vanished.

        Surfaces between auth resolution and the SCD2 close+insert.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        auth_user = await user_service.update_self_preferences(
            user_id="nonexistent", default_language="pl"
        )
        assert auth_user is None

    @pytest.mark.asyncio
    async def test_delete_user_not_found(self, user_service: UserService) -> None:
        """Test delete_user returns False for nonexistent user.

        Given: No user exists with the given ID.
        When: delete_user is called with a nonexistent ID.
        Then: False is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        result = await user_service.delete_user("nonexistent")
        assert result is False

    @pytest.mark.asyncio
    async def test_change_password_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test successful password change via close+insert.

        Given: A user exists and the old password is correct.
        When: change_password is called with correct old password.
        Then: True is returned and close_and_insert is called.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        mock_session.begin_nested = MagicMock(return_value=AsyncMock())
        mock_session.scalar.return_value = mock_db_user.password_hash
        mock_select_result = MagicMock()
        mock_select_result.scalar_one_or_none.return_value = mock_db_user
        mock_ci_result = MagicMock()
        mock_ci_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.side_effect = [mock_select_result, mock_ci_result, AsyncMock()]
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with (
            patch.object(user_service, "_verify_password", return_value=True) as verify,
            patch.object(user_service, "hash_password", return_value="new_hash"),
        ):
            result = await user_service.change_password("test_user", "old_password", "new_password")
        assert result is True
        verify.assert_called_once_with("old_password", mock_db_user.password_hash)
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_change_password_wrong_old_password(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test change_password fails with incorrect old password.

        Given: A user exists but old password verification fails.
        When: change_password is called with wrong old password.
        Then: False is returned and password is not changed.
        """
        mock_session = AsyncMock()
        mock_session.scalar.return_value = mock_db_user.password_hash
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch.object(user_service, "_verify_password", return_value=False) as verify:
            result = await user_service.change_password(
                "test_user", "wrong_password", "new_password"
            )
        assert result is False
        verify.assert_called_once_with("wrong_password", mock_db_user.password_hash)
        mock_session.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_change_password_user_not_found(self, user_service: UserService) -> None:
        """Test change_password returns False for nonexistent user.

        Given: No user exists with the given ID.
        When: change_password is called with a nonexistent user ID.
        Then: False is returned.
        """
        mock_session = AsyncMock()
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        result = await user_service.change_password("nonexistent", "old_password", "new_password")
        assert result is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_conflict", [False, True])
    async def test_change_password_retries_when_hash_changes_before_lock(
        self,
        user_service: UserService,
        mock_db_user: User,
        second_conflict: bool,
    ) -> None:
        """A password hash change between verify and lock triggers one retry.

        Given an unlocked read whose password hash changes before the write lock.
        When change_password retries and the second locked read either matches or changes again.
        Then the retry commits the change on a match or raises UserAuthorityConflictError.

        Args:
            user_service: Real service with a mocked repository.
            mock_db_user: Base database user row cloned for each locked attempt.
            second_conflict: Whether the retry's locked read also sees a changed hash.
        """
        read_one = AsyncMock()
        read_one.scalar.return_value = "hash-v1"
        read_two = AsyncMock()
        read_two.scalar.return_value = "hash-v2"

        locked_one = MagicMock(spec=User)
        locked_one.known_to = KNOWN_TO_MAX
        locked_one.password_hash = "hash-v2"
        write_one = AsyncMock()
        write_one.execute.return_value = MagicMock(
            scalar_one_or_none=MagicMock(return_value=locked_one)
        )

        locked_two = MagicMock(spec=User)
        locked_two.known_to = KNOWN_TO_MAX
        locked_two.username = mock_db_user.username
        locked_two.email = mock_db_user.email
        locked_two.role = mock_db_user.role
        locked_two.is_active = True
        locked_two.default_language = mock_db_user.default_language
        locked_two.created_at = mock_db_user.created_at
        locked_two.password_hash = "hash-v3" if second_conflict else "hash-v2"
        write_two = AsyncMock()
        write_two.execute.return_value = MagicMock(
            scalar_one_or_none=MagicMock(return_value=locked_two)
        )

        contexts = [MagicMock() for _ in range(4)]
        for ctx, sess in zip(contexts, [read_one, write_one, read_two, write_two], strict=True):
            ctx.__aenter__.return_value = sess
            ctx.__aexit__.return_value = False

        with (
            patch.object(user_service.repository, "session", side_effect=contexts),
            patch.object(user_service, "_verify_password", return_value=True) as verify,
            patch.object(user_service, "hash_password", return_value="new_hash"),
            patch(
                "snapper.auth.user_service.close_and_insert_existing", return_value=locked_two
            ) as mutate,
        ):
            if second_conflict:
                with pytest.raises(UserAuthorityConflictError, match="User version changed"):
                    await user_service.change_password("testuser", "old", "new")
            else:
                assert await user_service.change_password("testuser", "old", "new") is True
        assert verify.call_count == 2
        assert verify.call_args_list[0].args == ("old", "hash-v1")
        assert verify.call_args_list[1].args == ("old", "hash-v2")
        write_one.commit.assert_not_awaited()
        if second_conflict:
            write_two.commit.assert_not_awaited()
            mutate.assert_not_awaited()
        else:
            write_two.commit.assert_awaited_once()
            mutate.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_change_password_returns_false_when_user_vanishes_before_lock(
        self, user_service: UserService
    ) -> None:
        """Concurrent deactivation after unlocked verify returns False without writing.

        Given an unlocked read returning a valid password hash and verify succeeding.
        When the locked write read sees no active user and no visible successor.
        Then change_password returns False without calling close_and_insert or commit.

        Args:
            user_service: Real service with a mocked repository.
        """
        read_session = AsyncMock()
        read_session.scalar.return_value = "hash-v1"
        read_ctx = MagicMock()
        read_ctx.__aenter__.return_value = read_session
        read_ctx.__aexit__.return_value = False

        write_session = AsyncMock()
        write_session.execute.return_value = MagicMock(
            scalar_one_or_none=MagicMock(return_value=None)
        )
        write_session.scalar.return_value = None
        write_ctx = MagicMock()
        write_ctx.__aenter__.return_value = write_session
        write_ctx.__aexit__.return_value = False

        with (
            patch.object(user_service.repository, "session", side_effect=[read_ctx, write_ctx]),
            patch.object(user_service, "_verify_password", return_value=True),
            patch.object(user_service, "hash_password", return_value="new_hash"),
            patch("snapper.auth.user_service.close_and_insert_existing") as mutate,
        ):
            result = await user_service.change_password("testuser", "old", "new")
        assert result is False
        mutate.assert_not_awaited()
        write_session.commit.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("dialect", ["postgresql", "sqlite", "mysql"])
    async def test_begin_user_write_dialect_behavior(
        self, user_service: UserService, dialect: str
    ) -> None:
        """_begin_user_write pins SQLite immediate locking and PG READ COMMITTED only.

        Given a user service bound to SQLite, PostgreSQL, or another dialect.
        When _begin_user_write is called on a session.
        Then BEGIN IMMEDIATE runs on SQLite, READ COMMITTED on PostgreSQL, and nothing otherwise.

        Args:
            user_service: Service under test.
            dialect: Database dialect name to simulate.
        """
        session = AsyncMock()
        with patch.object(user_service.repository, "dialect_name", dialect):
            await user_service._begin_user_write(session)
        if dialect == "sqlite":
            session.execute.assert_awaited_once()
            assert str(session.execute.await_args.args[0]) == "BEGIN IMMEDIATE"
        elif dialect == "postgresql":
            session.execute.assert_awaited_once()
            assert (
                str(session.execute.await_args.args[0])
                == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
            )
        else:
            session.execute.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "writer",
        [
            pytest.param(
                partial(
                    UserService.change_password,
                    user_id="testuser",
                    old_password="old",
                    new_password="new",
                ),
                id="change-password",
            ),
            pytest.param(
                partial(UserService.admin_reset_password, user_id="testuser", new_password="new"),
                id="admin-reset-password",
            ),
            pytest.param(
                partial(
                    UserService.reset_password_by_username,
                    username="testuser",
                    new_password="new",
                ),
                id="cli-reset-password",
            ),
        ],
    )
    async def test_password_writers_keep_bcrypt_outside_transactions(
        self,
        user_service: UserService,
        mock_db_user: User,
        writer: Callable[[UserService], Awaitable[bool | None]],
    ) -> None:
        """Password writers run bcrypt verify and hash outside any open session.

        Given a SQLite repository whose active session depth is tracked around bcrypt calls.
        When any password writer executes its normal write path.
        Then verify/hash run with zero open sessions and BEGIN IMMEDIATE starts the write session.

        Args:
            user_service: Service under test.
            mock_db_user: Active user row returned by the locked select.
            writer: Password writer under test.
        """
        active_sessions = 0
        bcrypt_depths: list[int] = []
        write_session = AsyncMock()
        write_session.execute.side_effect = [
            MagicMock(),
            MagicMock(scalar_one_or_none=MagicMock(return_value=mock_db_user)),
        ]
        read_session = AsyncMock()
        read_session.scalar.return_value = mock_db_user.password_hash
        is_change_password = getattr(writer, "func", None) is UserService.change_password
        queue = [read_session, write_session] if is_change_password else [write_session]

        @asynccontextmanager
        async def track_session() -> AsyncIterator[AsyncMock]:
            """Track whether a database session is open around bcrypt work."""
            nonlocal active_sessions
            session = queue.pop(0)
            active_sessions += 1
            try:
                yield session
            finally:
                active_sessions -= 1

        def record_verify(_old: str, _hashed: str) -> bool:
            """Record active session count during password verification."""
            bcrypt_depths.append(active_sessions)
            return True

        def record_hash(_new: str) -> str:
            """Record active session count during password hashing."""
            bcrypt_depths.append(active_sessions)
            return "new_hash"

        with (
            patch.object(user_service.repository, "dialect_name", "sqlite"),
            patch.object(user_service.repository, "session", side_effect=track_session),
            patch.object(user_service, "_verify_password", side_effect=record_verify),
            patch.object(user_service, "hash_password", side_effect=record_hash),
            patch("snapper.auth.user_service.close_and_insert_existing", return_value=mock_db_user),
        ):
            await writer(user_service)
        assert bcrypt_depths and all(depth == 0 for depth in bcrypt_depths)
        assert str(write_session.execute.await_args_list[0].args[0]) == "BEGIN IMMEDIATE"

    def test_get_user_service_singleton(self) -> None:
        """Test get_user_service returns the same singleton instance.

        Given: The get_user_service function.
        When: get_user_service is called multiple times.
        Then: The same instance is returned each time.
        """
        service1 = get_user_service()
        service2 = get_user_service()
        assert service1 is service2

    def test_singleton_returns_existing_instance(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test UserService singleton pattern returns existing instance.

        Given: UserService _instance is reset to None.
        When: UserService is instantiated multiple times.
        Then: The same singleton instance is returned and stored.

        The singleton slot is cleared through ``monkeypatch`` so pytest
        restores whatever instance the process held before this test,
        leaving no cross-test residue behind.
        """
        with patch("snapper.auth.user_service.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_get_repo.return_value = mock_repo
            monkeypatch.setattr(UserService, "_instance", None)
            service1 = UserService()
            assert UserService._instance is service1
            service2 = UserService()
            assert service2 is service1
            assert UserService._instance is service1

    def test_verify_password_bcrypt(self, user_service: UserService) -> None:
        """Test bcrypt password verification succeeds with correct password.

        Given: A password hashed with bcrypt via hash_password.
        When: _verify_password is called with the correct password.
        Then: True is returned.
        """
        password = "secure_password_123"
        hashed = user_service.hash_password(password)
        assert user_service._verify_password(password, hashed) is True

    def test_verify_password_bcrypt_wrong(self, user_service: UserService) -> None:
        """Test bcrypt password verification fails with wrong password.

        Given: A password hashed with bcrypt via hash_password.
        When: _verify_password is called with an incorrect password.
        Then: False is returned.
        """
        password = "secure_password_123"
        hashed = user_service.hash_password(password)
        assert user_service._verify_password("wrong_password", hashed) is False

    @pytest.mark.asyncio
    async def test_admin_reset_password_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test admin_reset_password succeeds for existing user.

        Given: A user exists in the database.
        When: admin_reset_password is called with new password.
        Then: close_and_insert is called and session is committed.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch("snapper.auth.user_service.close_and_insert_existing", new_callable=AsyncMock):
            await user_service.admin_reset_password("testuser", "newpassword123")
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_admin_reset_password_user_not_found(self, user_service: UserService) -> None:
        """Test admin_reset_password raises ValueError for missing user.

        Given: No user with the given username exists.
        When: admin_reset_password is called.
        Then: ValueError is raised.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with pytest.raises(ValueError, match="not found"):
            await user_service.admin_reset_password("missing", "newpassword")

    @pytest.mark.asyncio
    async def test_reset_password_by_username_success(
        self, user_service: UserService, mock_db_user: User
    ) -> None:
        """Test reset_password_by_username succeeds for existing user.

        Given: A user exists in the database.
        When: reset_password_by_username is called with new password.
        Then: close_and_insert is called and session is committed.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_db_user
        mock_result.scalars.return_value.first.return_value = mock_db_user
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with patch("snapper.auth.user_service.close_and_insert_existing", new_callable=AsyncMock):
            await user_service.reset_password_by_username("testuser", "newpassword123")
        assert mock_session.commit.called

    @pytest.mark.asyncio
    async def test_reset_password_by_username_user_not_found(
        self, user_service: UserService
    ) -> None:
        """Test reset_password_by_username raises ValueError for missing user.

        Given: No user with the given username exists.
        When: reset_password_by_username is called.
        Then: ValueError is raised.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_session.scalar.return_value = None
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        with pytest.raises(ValueError, match="not found"):
            await user_service.reset_password_by_username("missing", "newpassword")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_conflict", [False, True])
    @pytest.mark.parametrize(
        "writer",
        [
            pytest.param(
                partial(
                    UserService.update_self_preferences, user_id="testuser", default_language="pl"
                ),
                id="preferences",
            ),
            pytest.param(
                partial(
                    UserService.change_password,
                    user_id="testuser",
                    old_password="old",
                    new_password="new",
                ),
                id="change-password",
            ),
            pytest.param(
                partial(UserService.admin_reset_password, user_id="testuser", new_password="new"),
                id="admin-reset-password",
            ),
            pytest.param(
                partial(
                    UserService.reset_password_by_username, username="testuser", new_password="new"
                ),
                id="cli-reset-password",
            ),
        ],
    )
    async def test_self_service_and_password_writers_retry_the_locked_read(
        self,
        user_service: UserService,
        mock_db_user: User,
        writer: Callable[[UserService], Awaitable[UserProfile | bool | None]],
        second_conflict: bool,
    ) -> None:
        """Preference and password writers take a fresh lock before copying.

        Given the first locking select misses a current row visible to the probe.
        When a preference or password writer retries in a fresh transaction.
        Then it uses the locked version for its write or propagates the second conflict.

        Args:
            user_service: Real service with a mocked repository.
            mock_db_user: Current user version returned after the lock.
            writer: Public SCD2 writer with its arguments bound.
            second_conflict: Whether the second locking select also misses.
        """
        missing = MagicMock(scalar_one_or_none=MagicMock(return_value=None))
        first = AsyncMock()
        first.execute.return_value = missing
        first.scalar.return_value = mock_db_user.id
        first_context = MagicMock()
        first_context.__aenter__.return_value = first
        mock_db_user.email = "current@example.com"

        async def _lock(statement: Select[tuple[User]]) -> MagicMock:
            """Check the lock and expose the fields available in that snapshot.

            Args:
                statement: Select issued to load the current user.

            Returns:
                The result of the locking read.
            """
            first_context.__aexit__.assert_awaited_once()
            assert "FOR UPDATE" in str(statement)
            assert statement.get_execution_options()["populate_existing"] is True
            mock_db_user.is_active = "users.is_active" in str(statement.whereclause)
            return (
                missing
                if second_conflict
                else MagicMock(scalar_one_or_none=MagicMock(return_value=mock_db_user))
            )

        second = AsyncMock()
        second.execute.side_effect = _lock
        second.scalar.return_value = mock_db_user.id
        second_context = MagicMock()
        second_context.__aenter__.return_value = second
        read_session = AsyncMock()
        read_session.scalar.return_value = mock_db_user.password_hash
        read_context = MagicMock()
        read_context.__aenter__.return_value = read_session
        read_context.__aexit__.return_value = False
        is_change_password = getattr(writer, "func", None) is UserService.change_password
        contexts = (
            [read_context, first_context, read_context, second_context]
            if is_change_password
            else [first_context, second_context]
        )
        with (
            patch.object(user_service.repository, "session", side_effect=contexts),
            patch.object(user_service, "_verify_password", return_value=True),
            patch.object(user_service, "hash_password", return_value="new_hash"),
            patch(
                "snapper.auth.user_service.close_and_insert_existing", return_value=mock_db_user
            ) as mutate,
        ):
            if second_conflict:
                with pytest.raises(UserAuthorityConflictError):
                    await writer(user_service)
            else:
                await writer(user_service)
        first.commit.assert_not_awaited()
        if second_conflict:
            second.commit.assert_not_awaited()
            mutate.assert_not_awaited()
        else:
            second.commit.assert_awaited_once()
            mutate.assert_awaited_once()
            mutation = mutate.await_args_list[0].kwargs
            assert mutation["session"] is second
            values = mutation["new_values"]
            assert values["email"] == mock_db_user.email
            assert values["is_active"] is mock_db_user.is_active

    @staticmethod
    def _make_session_attempt(
        locked_user: User | None,
        scalar_value: object = None,
        scalars_value: list[str] | None = None,
    ) -> tuple[AsyncMock, MagicMock]:
        """Create a mocked AsyncSession and async context manager for one attempt.

        Args:
            locked_user: User returned by ``execute(...).scalar_one_or_none()``.
            scalar_value: Value returned by ``session.scalar(...)``.
            scalars_value: Sequence returned by ``session.scalars(...)``.

        Returns:
            Tuple of the mocked session and its async context manager.
        """
        session = AsyncMock(add=MagicMock())
        session.execute.return_value = MagicMock(
            scalar_one_or_none=MagicMock(return_value=locked_user)
        )
        session.scalar.return_value = scalar_value
        session.scalars.return_value = scalars_value or []
        context = MagicMock()
        context.__aenter__ = AsyncMock(return_value=session)
        context.__aexit__ = AsyncMock(return_value=False)
        return session, context

    @classmethod
    def _build_writer_contexts(
        cls,
        writer_func: object,
        mock_db_user: User,
    ) -> tuple[list[MagicMock], AsyncMock, AsyncMock]:
        """Assemble mocked repository session contexts for a writer retry run.

        Args:
            writer_func: Unbound ``UserService`` writer method being exercised.
            mock_db_user: Locked user row returned on each write attempt.

        Returns:
            Ordered session contexts, first write session, and second write session.
        """
        first, first_context = cls._make_session_attempt(mock_db_user)
        second, second_context = cls._make_session_attempt(mock_db_user, scalars_value=["late-jti"])
        if writer_func is UserService.deactivate_user:
            _, preflight_context = cls._make_session_attempt(None, scalar_value=mock_db_user.id)
            return [preflight_context, first_context, second_context], first, second
        if writer_func is UserService.change_password:
            _, read_one = cls._make_session_attempt(None, scalar_value=mock_db_user.password_hash)
            _, read_two = cls._make_session_attempt(None, scalar_value=mock_db_user.password_hash)
            return [read_one, first_context, read_two, second_context], first, second
        return [first_context, second_context], first, second

    @staticmethod
    def _make_successor_user(mock_db_user: User, writer_func: object) -> User:
        """Build a User-like successor row returned by ``close_and_insert``.

        Args:
            mock_db_user: Baseline user fixture whose unchanged columns are copied.
            writer_func: Unbound ``UserService`` writer method being exercised.

        Returns:
            Mock ``User`` row representing the newly inserted version.
        """
        successor = MagicMock(spec=User)
        successor.public_id = mock_db_user.public_id
        successor.timestamp = mock_db_user.timestamp
        successor.session_id = mock_db_user.session_id
        successor.sequence_id = 2
        successor.username = mock_db_user.username
        successor.email = "updated@example.com"
        successor.password_hash = "new_hash"
        successor.role = mock_db_user.role
        successor.is_active = writer_func is not UserService.deactivate_user
        successor.default_language = "pl"
        successor.created_at = mock_db_user.created_at
        return cast(User, successor)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("second_conflict", [False, True])
    @pytest.mark.parametrize(
        "writer",
        [
            pytest.param(
                partial(
                    UserService.update_user,
                    user_id="testuser",
                    email="updated@example.com",
                ),
                id="update-user",
            ),
            pytest.param(
                partial(
                    UserService.update_self_preferences,
                    user_id="testuser",
                    default_language="pl",
                ),
                id="preferences",
            ),
            pytest.param(
                partial(
                    UserService.deactivate_user,
                    user_public_id="fake-public-id",
                    reason="policy",
                ),
                id="deactivate",
            ),
            pytest.param(
                partial(
                    UserService.change_password,
                    user_id="testuser",
                    old_password="old",
                    new_password="new",
                ),
                id="change-password",
            ),
            pytest.param(
                partial(
                    UserService.admin_reset_password,
                    user_id="testuser",
                    new_password="new",
                ),
                id="admin-reset-password",
            ),
            pytest.param(
                partial(
                    UserService.reset_password_by_username,
                    username="testuser",
                    new_password="new",
                ),
                id="cli-reset-password",
            ),
        ],
    )
    async def test_all_user_writers_retry_and_map_temporal_version_conflict(
        self,
        user_service: UserService,
        mock_db_user: User,
        writer: Callable[[UserService], Awaitable[UserProfile | bool | None]],
        second_conflict: bool,
    ) -> None:
        """All six User SCD2 writers retry once and map repeat conflicts.

        Given close_and_insert raises TemporalVersionConflictError on the first attempt
            and either succeeds or raises TemporalVersionConflictError on the retry.
        When any of the six public UserService writers is invoked.
        Then the writer succeeds after retry with single post-commit side effects,
            or raises UserAuthorityConflictError chained from TemporalVersionConflictError.

        Args:
            user_service: Real service with a mocked repository.
            mock_db_user: Locked user row returned on each write attempt.
            writer: Public SCD2 writer with its arguments bound.
            second_conflict: Whether the retry's close_and_insert also raises.
        """
        writer_func = getattr(writer, "func", None)
        contexts, first_session, second_session = self._build_writer_contexts(
            writer_func, mock_db_user
        )
        successor = self._make_successor_user(mock_db_user, writer_func)
        closed_at = datetime(2026, 1, 1, tzinfo=UTC)
        bus_time = datetime(2026, 1, 2, tzinfo=UTC)
        first_conflict = TemporalVersionConflictError("users", 1, closed_at, bus_time)
        second_error = TemporalVersionConflictError("users", 1, closed_at, bus_time)
        mutate = AsyncMock(
            side_effect=[first_conflict, second_error if second_conflict else successor]
        )
        token_manager = MagicMock(
            revoke_user_sessions=AsyncMock(return_value=0),
            blacklist_token_immediately=MagicMock(),
        )
        publisher = MagicMock(send=AsyncMock())
        with (
            patch.object(user_service.repository, "dialect_name", "sqlite"),
            patch.object(user_service.repository, "session", side_effect=contexts),
            patch.object(user_service, "_verify_password", return_value=True),
            patch.object(user_service, "hash_password", return_value="new_hash"),
            patch.object(user_service, "_msg_publisher", publisher),
            patch("snapper.auth.user_service.get_token_manager", return_value=token_manager),
            patch("snapper.auth.user_service.close_and_insert_existing", new=mutate),
        ):
            if second_conflict:
                with pytest.raises(
                    UserAuthorityConflictError,
                    match="User version changed. Retry the request.",
                ) as raised:
                    await writer(user_service)
                assert isinstance(raised.value.__cause__, TemporalVersionConflictError)
                assert raised.value.__cause__ is second_error
                assert mutate.await_count == 2
                first_session.commit.assert_not_awaited()
                second_session.commit.assert_not_awaited()
                token_manager.blacklist_token_immediately.assert_not_called()
                publisher.send.assert_not_awaited()
                return
            result = await writer(user_service)
        assert mutate.await_count == 2
        first_session.commit.assert_not_awaited()
        second_session.commit.assert_awaited_once()
        if writer_func in {UserService.update_user, UserService.update_self_preferences}:
            assert result == user_service._db_user_to_auth_user(successor)
        elif writer_func in {UserService.deactivate_user, UserService.change_password}:
            assert result is True
        else:
            assert result is None
        if writer_func is UserService.deactivate_user:
            token_manager.blacklist_token_immediately.assert_called_once_with("late-jti")
            publisher.send.assert_awaited_once()
            assert publisher.send.await_args is not None
            assert publisher.send.await_args.args[0] == "admin.user_deactivated"
            assert publisher.send.await_args.args[1].user_public_id == mock_db_user.public_id
        else:
            token_manager.blacklist_token_immediately.assert_not_called()
            publisher.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_list_login_events_returns_results(self, user_service: UserService) -> None:
        """Verify list_login_events queries with where_active filter.

        Given: A mock session returning login events,
        When: list_login_events is called,
        Then: Results are returned from the scalars query.
        """
        mock_session = AsyncMock()
        mock_event = MagicMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = [mock_event]
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        events = await user_service.list_login_events("user-pub-id")
        assert events == [mock_event]

    @pytest.mark.asyncio
    async def test_close_login_event_found(self, user_service: UserService) -> None:
        """Verify close_login_event returns True when event exists.

        Given: An active login event found by public_id,
        When: close_login_event is called,
        Then: True is returned and UPDATE + commit are executed.
        """
        mock_session = AsyncMock()
        mock_existing = MagicMock()
        mock_existing.id = 42
        mock_select_result = MagicMock()
        mock_select_result.scalars.return_value.first.return_value = mock_existing
        mock_session.execute = AsyncMock(return_value=mock_select_result)
        mock_session.add = MagicMock()
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        result = await user_service.close_login_event("evt-pub-id")
        assert result is True

    @pytest.mark.asyncio
    async def test_close_login_event_not_found(self, user_service: UserService) -> None:
        """Verify close_login_event returns False when event not found.

        Given: No active login event for the given public_id,
        When: close_login_event is called,
        Then: False is returned.
        """
        mock_session = AsyncMock()
        mock_result = MagicMock()
        mock_result.scalars.return_value.first.return_value = None
        mock_session.execute.return_value = mock_result
        user_service.repository.session = MagicMock()
        user_service.repository.session.return_value = AsyncMock()
        user_service.repository.session.return_value.__aenter__.return_value = mock_session
        result = await user_service.close_login_event("missing-pub-id")
        assert result is False


class TestBuildAuthPrincipal:
    """Tests for ``UserService.build_auth_principal`` multi-tenant population."""

    def _make_profile(self, role: UserRole) -> UserProfile:
        return UserProfile(
            public_id="user-public-id-1",
            timestamp=datetime.now(UTC),
            session_id="seed-session",
            sequence_id=1,
            username="alice",
            email="alice@example.com",
            role=role,
            is_active=True,
            created_at=datetime.now(UTC),
        )

    @pytest.fixture
    def user_service_with_repo(self) -> Generator[UserService]:
        """Yield a UserService whose repository has the multi-tenant lookups mocked."""
        with patch("snapper.auth.user_service.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_repo.list_active_operators = AsyncMock()
            mock_repo.get_user_operator_memberships = AsyncMock()
            mock_repo.get_ai_delegate_by_user_public_id = AsyncMock(return_value=None)
            mock_get_repo.return_value = mock_repo
            UserService.clear_instance()
            service = UserService()
            yield service
            UserService.clear_instance()

    @pytest.mark.asyncio
    async def test_admin_receives_every_active_operator(
        self, user_service_with_repo: UserService
    ) -> None:
        """ADMIN role gets the operator set covering every active operator.

        Given: Three active operators in the DB and an explicit primary
            membership row for the admin user,
        When: ``build_auth_principal`` is invoked for an ADMIN profile,
        Then: ``operator_public_ids`` mirrors all three operators and
            ``primary_operator_public_id`` is taken from the membership row.
        """
        repo = user_service_with_repo.repository
        repo.list_active_operators.return_value = [
            {
                "public_id": "op-1",
                "label": "alpha",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 1,
            },
            {
                "public_id": "op-2",
                "label": "beta",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 2,
            },
            {
                "public_id": "op-3",
                "label": "gamma",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 3,
            },
        ]
        repo.get_user_operator_memberships.return_value = [
            {
                "public_id": "m-1",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-2",
                "is_primary": True,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 10,
            }
        ]

        principal = await user_service_with_repo.build_auth_principal(
            self._make_profile(UserRole.ADMIN)
        )

        assert principal.role == UserRole.ADMIN
        assert principal.user_public_id == "user-public-id-1"
        assert principal.operator_public_ids == ["op-1", "op-2", "op-3"]
        assert principal.operator_membership_public_ids == {}
        assert principal.primary_operator_public_id == "op-2"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("role", [UserRole.OPERATOR, UserRole.AUDITOR])
    async def test_operator_receives_only_explicit_memberships(
        self, user_service_with_repo: UserService, role: UserRole
    ) -> None:
        """Operator and auditor identities preserve only actual memberships.

        Given: A profile with two membership rows (one primary),
        When: ``build_auth_principal`` is invoked,
        Then: ``operator_public_ids`` lists only the membership operators
            (NOT the full active set), and ``primary_operator_public_id``
            is the one flagged ``is_primary``.
        """
        repo = user_service_with_repo.repository
        repo.get_user_operator_memberships.return_value = [
            {
                "public_id": "m-1",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-77",
                "is_primary": False,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 11,
            },
            {
                "public_id": "m-2",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-99",
                "is_primary": True,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 12,
            },
        ]

        principal = await user_service_with_repo.build_auth_principal(self._make_profile(role))

        repo.list_active_operators.assert_not_awaited()
        assert principal.role == role
        assert principal.operator_public_ids == ["op-77", "op-99"]
        assert principal.operator_membership_public_ids == {
            "op-77": "m-1",
            "op-99": "m-2",
        }
        assert principal.primary_operator_public_id == "op-99"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("role", [UserRole.VIEWER, UserRole.AUDITOR])
    async def test_user_with_no_memberships_yields_empty_primary(
        self, user_service_with_repo: UserService, role: UserRole
    ) -> None:
        """A viewer or global auditor without memberships has no execution identity.

        Given: A profile with zero membership rows,
        When: ``build_auth_principal`` is invoked,
        Then: ``operator_public_ids`` is an empty list and
            ``primary_operator_public_id`` is the empty string sentinel.
        """
        repo = user_service_with_repo.repository
        repo.get_user_operator_memberships.return_value = []

        principal = await user_service_with_repo.build_auth_principal(self._make_profile(role))

        assert principal.operator_public_ids == []
        assert principal.operator_membership_public_ids == {}
        assert principal.primary_operator_public_id == ""
        assert principal.user_public_id == "user-public-id-1"
        repo.list_active_operators.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_delegate_identity_comes_from_operational_state(
        self, user_service_with_repo: UserService
    ) -> None:
        """A decision-capable named set receives its lifecycle identifier.

        Given: A delegate user backed by an operational lifecycle row,
        When: Its authentication principal is built,
        Then: The principal carries the lifecycle identifier without a role branch.
        """
        repo = user_service_with_repo.repository
        repo.get_user_operator_memberships.return_value = []
        repo.get_ai_delegate_by_user_public_id.return_value = {"public_id": "delegate-public-id-1"}

        principal = await user_service_with_repo.build_auth_principal(
            self._make_profile(UserRole.AI_DELEGATE)
        )

        assert principal.delegate_public_id == "delegate-public-id-1"
        repo.get_ai_delegate_by_user_public_id.assert_awaited_once_with("user-public-id-1")


class TestGetUserWithOperators:
    """Tests for ``UserService.get_user_with_operators`` enrichment.

    The enrichment layer is consumed by ``/auth/me`` so the frontend
    operator picker can render the accessible operator set without a
    second round trip. It mirrors the resolution rules from
    ``build_auth_principal``: ADMIN receives every active operator,
    OPERATOR / VIEWER receive only their explicit memberships, and
    ``primary_operator_public_id`` is taken from the membership row
    flagged ``is_primary``.
    """

    def _make_db_user(self, role: UserRole) -> User:
        now = datetime.now(UTC)
        return User(
            public_id="user-public-id-1",
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed-session",
            sequence_id=1,
            username="alice",
            email="alice@example.com",
            password_hash="hash",
            role=role.value,
            is_active=True,
            created_at=now,
        )

    @pytest.fixture
    def user_service_with_repo(self) -> Generator[UserService]:
        """Yield a UserService whose repository + session are mocked."""
        with patch("snapper.auth.user_service.get_repository") as mock_get_repo:
            mock_repo = MagicMock()
            mock_repo.list_active_operators = AsyncMock()
            mock_repo.get_user_operator_memberships = AsyncMock()
            mock_session = AsyncMock()
            mock_repo.session = MagicMock()
            mock_repo.session.return_value = AsyncMock()
            mock_repo.session.return_value.__aenter__.return_value = mock_session
            mock_get_repo.return_value = mock_repo
            UserService.clear_instance()
            service = UserService()
            yield service
            UserService.clear_instance()

    def _wire_session_user(self, user_service: UserService, db_user: User | None) -> None:
        """Configure the mocked session to return ``db_user`` from its select."""
        mock_session = user_service.repository.session.return_value.__aenter__.return_value
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = db_user
        mock_session.execute = AsyncMock(return_value=mock_result)

    @pytest.mark.asyncio
    async def test_admin_enrichment_includes_every_operator(
        self, user_service_with_repo: UserService
    ) -> None:
        """ADMIN: enriched profile contains every active operator's public_id.

        Given: Three active operators and one primary membership row,
        When: ``get_user_with_operators`` is called,
        Then: ``operator_public_ids`` lists all three and
            ``primary_operator_public_id`` comes from the membership row.
        """
        self._wire_session_user(user_service_with_repo, self._make_db_user(UserRole.ADMIN))
        repo = user_service_with_repo.repository
        repo.list_active_operators.return_value = [
            {
                "public_id": "op-1",
                "label": "alpha",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 1,
            },
            {
                "public_id": "op-2",
                "label": "beta",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 2,
            },
            {
                "public_id": "op-3",
                "label": "gamma",
                "description": None,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 3,
            },
        ]
        repo.get_user_operator_memberships.return_value = [
            {
                "public_id": "m-1",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-2",
                "is_primary": True,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 10,
            }
        ]

        enriched = await user_service_with_repo.get_user_with_operators("alice")

        assert enriched is not None
        assert enriched.role == UserRole.ADMIN
        assert enriched.operator_public_ids == ["op-1", "op-2", "op-3"]
        assert enriched.primary_operator_public_id == "op-2"

    @pytest.mark.asyncio
    async def test_operator_enrichment_limits_to_memberships(
        self, user_service_with_repo: UserService
    ) -> None:
        """OPERATOR: enrichment lists only explicit membership operators.

        Given: Two membership rows and no ADMIN expansion,
        When: ``get_user_with_operators`` is called,
        Then: ``operator_public_ids`` contains only the memberships and
            ``list_active_operators`` is never awaited.
        """
        self._wire_session_user(user_service_with_repo, self._make_db_user(UserRole.OPERATOR))
        repo = user_service_with_repo.repository
        repo.get_user_operator_memberships.return_value = [
            {
                "public_id": "m-1",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-77",
                "is_primary": False,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 11,
            },
            {
                "public_id": "m-2",
                "user_public_id": "user-public-id-1",
                "operator_public_id": "op-99",
                "is_primary": True,
                "timestamp": datetime.now(UTC),
                "session_id": "s",
                "sequence_id": 12,
            },
        ]

        enriched = await user_service_with_repo.get_user_with_operators("alice")

        assert enriched is not None
        repo.list_active_operators.assert_not_awaited()
        assert enriched.operator_public_ids == ["op-77", "op-99"]
        assert enriched.primary_operator_public_id == "op-99"

    @pytest.mark.asyncio
    async def test_viewer_without_memberships_yields_empty(
        self, user_service_with_repo: UserService
    ) -> None:
        """VIEWER with zero memberships: empty list + None primary sentinel.

        Given: No membership rows,
        When: ``get_user_with_operators`` is called,
        Then: Enriched profile has an empty operator list and a
            ``primary_operator_public_id`` of ``None``.
        """
        self._wire_session_user(user_service_with_repo, self._make_db_user(UserRole.VIEWER))
        repo = user_service_with_repo.repository
        repo.get_user_operator_memberships.return_value = []

        enriched = await user_service_with_repo.get_user_with_operators("alice")

        assert enriched is not None
        assert enriched.operator_public_ids == []
        assert enriched.primary_operator_public_id is None

    @pytest.mark.asyncio
    async def test_missing_user_returns_none(self, user_service_with_repo: UserService) -> None:
        """Unknown user: enrichment short-circuits to None.

        Given: ``get_user_by_id`` resolves to None,
        When: ``get_user_with_operators`` is called,
        Then: Returns None without consulting the multi-tenant lookups.
        """
        self._wire_session_user(user_service_with_repo, None)
        repo = user_service_with_repo.repository

        result = await user_service_with_repo.get_user_with_operators("ghost")

        assert result is None
        repo.get_user_operator_memberships.assert_not_awaited()
        repo.list_active_operators.assert_not_awaited()
