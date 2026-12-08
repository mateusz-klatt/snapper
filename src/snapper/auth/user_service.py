"""User service module.

This module provides user management operations including
authentication, CRUD operations, and password management.
All User mutations use SCD Type 2 close+insert via close_and_insert.
Login events are temporal: inserted on login, closeable for corrections,
queryable via where_active for point-in-time audit.
"""

from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from typing import cast
from uuid import uuid7

import bcrypt
from loguru import logger
from sqlalchemy import ColumnElement
from sqlalchemy import SQLColumnExpression
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import get_effective_permissions
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.domain.permissions import has_global_read_permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.user import UserDirectoryProfile
from snapper.auth.schemas.user import UserProfile
from snapper.auth.tokens import get_token_manager
from snapper.config.settings import get_settings
from snapper.data.models import AiDelegate
from snapper.data.models import OAuthGrant
from snapper.data.models import User
from snapper.data.models import UserActiveToken
from snapper.data.models import UserLoginEvent
from snapper.data.oauth_grant_revocation import revoke_oauth_grants_in_tx
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import TemporalVersionConflictError
from snapper.data.repository import assert_scd2_write_reserved
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert_existing
from snapper.data.repository import get_repository
from snapper.data.repository import upsert_scd2
from snapper.data.repository import where_active
from snapper.data.repository import where_active_now
from snapper.data.repository_types import DeskMemberRow
from snapper.data.repository_types import DeskMembershipAttach
from snapper.data.repository_types import DeskMembershipDetach
from snapper.data.repository_types import DeskMembershipDetachResult
from snapper.data.repository_types import UserOperatorMembershipRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.admin import MembershipRevokedData
from snapper.messaging.schemas.data import UserDeactivatedData
from snapper.messaging.topics.builders import admin_topic

_USERS_TOPIC = "users"
_LOGIN_EVENTS_TOPIC = "login_events"
_USER_DEACTIVATED_TOPIC = "user_deactivated"
_MEMBERSHIP_REVOKED_TOPIC = "membership_revoked"
_DESK_MEMBERSHIPS_TOPIC = "desk_memberships"


class DeskMembershipAuthorizationError(Exception):
    """Raised when a caller lacks the requested access to the target desk."""


class UserAuthorityConflictError(RuntimeError):
    """Concurrent account authority replacement requires a new attempt."""


class UserService:
    """User management service singleton.

    Provides user authentication, creation, update, and
    password management operations.
    """

    _instance: UserService | None = None
    _initialized: bool = False

    def __new__(cls) -> UserService:
        """Create or return singleton user service instance."""
        if cls._instance is None:
            instance = super().__new__(cls)
            cls._instance = instance
        return cls._instance

    def __init__(self) -> None:
        """Initialize the user service with database repository."""
        if self._initialized:
            return
        self._initialized = True
        settings = get_settings()
        self.repository = get_repository(settings.db_url)
        self._tracker = SequenceTracker()
        self._msg_publisher: MessagePublisher | None = None

    def set_msg_publisher(self, publisher: MessagePublisher | None) -> None:
        """Inject the bus publisher used for administrative authority events.

        Called from the FastAPI lifespan once a ZMQ broker connection
        is available. Injection (rather than self-managed socket) keeps
        the singleton testable: tests substitute a stub implementing
        `send(stream_key, data)` without binding a real ZMQ socket. The same
        publisher emits user deactivation and desk-membership revocation wake-ups.

        Args:
            publisher: Configured `MessagePublisher` or `None` to clear.
        """
        self._msg_publisher = publisher

    def hash_password(self, password: str) -> str:
        """Hash password using bcrypt.

        Args:
            password: Plain text password.

        Returns:
            Bcrypt-encoded password hash string.
        """
        hashed: bytes = bcrypt.hashpw(password.encode(), bcrypt.gensalt())
        return hashed.decode()

    async def attach_viewer_to_desk(
        self,
        principal: AuthPrincipal,
        operator_public_id: str,
        username: str,
    ) -> UserOperatorMembershipRow:
        """Attach a human VIEWER to a desk for the target's next login.

        No bus event or live-principal rebuild occurs because attachment
        intentionally takes effect only when the target next logs in.

        Args:
            principal: Authenticated caller.
            operator_public_id: Target desk public ID.
            username: Exact username of the target VIEWER.

        Returns:
            Existing or newly created active membership.

        Raises:
            DeskMembershipAuthorizationError: Caller lacks the capability
                or is outside the target desk without being global ADMIN.
        """
        now = datetime.now(UTC)
        await self._authorize_desk_membership_management(principal, operator_public_id, now)
        return await self.repository.attach_viewer_to_desk(
            DeskMembershipAttach(
                username=username,
                operator_public_id=operator_public_id,
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_DESK_MEMBERSHIPS_TOPIC),
            )
        )

    async def list_desk_members(
        self,
        principal: AuthPrincipal,
        operator_public_id: str,
        as_of: datetime | None = None,
    ) -> list[UserProfile]:
        """List desk members at one time after checking the caller live.

        Args:
            principal: Authenticated caller requesting the directory.
            operator_public_id: Public ID of the target desk.
            as_of: Optional point-in-time membership horizon.

        Returns:
            Desk-scoped profiles for active human members.
        """
        now = datetime.now(UTC)
        if has_effective_permission(
            principal.role,
            principal.permissions,
            principal.permission_scope_version,
            Permission.READ_DESK_MEMBERSHIPS,
        ):
            await self._authorize_desk_membership_read(principal, operator_public_id, now)
        else:
            await self._authorize_desk_membership_management(principal, operator_public_id, now)
        rows = await self.repository.list_human_desk_members(
            operator_public_id=operator_public_id,
            as_of=as_of or now,
        )
        return [self._desk_member_to_profile(row) for row in rows]

    async def _live_desk_reader_role(self, principal: AuthPrincipal, as_of: datetime) -> UserRole:
        """Resolve an active reader's current canonical desk-directory capability."""
        if not principal.user_public_id:
            raise DeskMembershipAuthorizationError("Active caller identity is required")
        async with self.repository.session() as session:
            live_role_value = await session.scalar(
                select(User.role).where(
                    User.public_id == principal.user_public_id,
                    User.is_active.is_(True),
                    *where_active(User, as_of),
                )
            )
        if live_role_value is None:
            raise DeskMembershipAuthorizationError("Active caller identity is required")
        try:
            live_role = UserRole(live_role_value)
        except ValueError as exc:
            raise DeskMembershipAuthorizationError(
                "Live user role cannot read desk memberships"
            ) from exc
        read_permissions = {Permission.READ_DESK_MEMBERSHIPS, Permission.MANAGE_DESK_MEMBERSHIPS}
        if get_effective_permissions(live_role).isdisjoint(read_permissions):
            raise DeskMembershipAuthorizationError("Live user role cannot read desk memberships")
        return live_role

    async def _authorize_desk_membership_read(
        self, principal: AuthPrincipal, operator_public_id: str, as_of: datetime
    ) -> None:
        """Check live scope after the caller's token granted directory read access.

        Global read authority is required in both the token and live role.
        Other readers need the target desk in their token and current
        memberships. This read path never authorizes membership mutations.
        """
        live_role = await self._live_desk_reader_role(principal, as_of)
        if has_global_read_permission(
            principal.role, principal.permissions, principal.permission_scope_version
        ) and has_global_read_permission(live_role):
            return
        if operator_public_id not in principal.operator_public_ids:
            raise DeskMembershipAuthorizationError(
                "Target desk is outside the authenticated token scope"
            )
        memberships = await self.repository.get_user_operator_memberships(
            user_public_id=principal.user_public_id, as_of=as_of
        )
        if operator_public_id not in {
            membership["operator_public_id"] for membership in memberships
        }:
            raise DeskMembershipAuthorizationError(
                "Current membership in the target desk is required"
            )

    async def detach_viewer_from_desk(
        self,
        principal: AuthPrincipal,
        operator_public_id: str,
        username: str,
    ) -> DeskMembershipDetachResult | None:
        """Detach a human VIEWER, revoke sessions, and broadcast the reduction.

        Args:
            principal: Authenticated caller performing the detachment.
            operator_public_id: Public ID of the target desk.
            username: Exact username of the human VIEWER target.

        Returns:
            Committed detachment facts, or ``None`` when already detached.
        """
        now = datetime.now(UTC)
        await self._authorize_desk_membership_management(principal, operator_public_id, now)
        result = await self.repository.detach_viewer_from_desk(
            DeskMembershipDetach(
                username=username,
                operator_public_id=operator_public_id,
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_DESK_MEMBERSHIPS_TOPIC),
            ),
            self._revoke_membership_authority,
        )
        if result is not None:
            get_token_manager().invalidate_user_cache(result.user_public_id)
            await self._publish_membership_revoked(
                result=result,
                revoked_by_user_public_id=principal.user_public_id or None,
            )
        return result

    async def _authorize_desk_membership_management(
        self,
        principal: AuthPrincipal,
        operator_public_id: str,
        as_of: datetime,
    ) -> None:
        """Require token ceiling, live canonical capability, and desk scope.

        The signed token remains the maximum authority the request may use, but
        a role change after issuance must take effect without waiting for token
        expiry. The active SCD2 user row is therefore re-read on every desk
        management request. Global scope is granted only when both the signed
        permission set and the live canonical role carry operator
        impersonation authority.
        """
        token_can_manage = has_effective_permission(
            principal.role,
            principal.permissions,
            principal.permission_scope_version,
            Permission.MANAGE_DESK_MEMBERSHIPS,
        )
        if not token_can_manage:
            raise DeskMembershipAuthorizationError("MANAGE_DESK_MEMBERSHIPS permission is required")
        if not principal.user_public_id:
            raise DeskMembershipAuthorizationError("Active caller identity is required")
        async with self.repository.session() as session:
            live_role_value = await session.scalar(
                select(User.role).where(
                    User.public_id == principal.user_public_id,
                    User.is_active.is_(True),
                    *where_active(User, as_of),
                )
            )
        if live_role_value is None:
            raise DeskMembershipAuthorizationError("Active caller identity is required")
        try:
            live_role = UserRole(live_role_value)
        except ValueError as exc:
            raise DeskMembershipAuthorizationError(
                "Live user role cannot manage desk memberships"
            ) from exc
        if not has_effective_permission(
            live_role,
            None,
            None,
            Permission.MANAGE_DESK_MEMBERSHIPS,
        ):
            raise DeskMembershipAuthorizationError("Live user role cannot manage desk memberships")
        token_has_global_authority = has_effective_permission(
            principal.role,
            principal.permissions,
            principal.permission_scope_version,
            Permission.IMPERSONATE_OPERATOR,
        )
        live_role_has_global_authority = has_effective_permission(
            live_role,
            None,
            None,
            Permission.IMPERSONATE_OPERATOR,
        )
        if token_has_global_authority and live_role_has_global_authority:
            return
        if operator_public_id not in principal.operator_public_ids:
            raise DeskMembershipAuthorizationError(
                "Target desk is outside the authenticated token scope"
            )
        memberships = await self.repository.get_user_operator_memberships(
            user_public_id=principal.user_public_id,
            as_of=as_of,
        )
        if operator_public_id not in {
            membership["operator_public_id"] for membership in memberships
        }:
            raise DeskMembershipAuthorizationError(
                "Current membership in the target desk is required"
            )

    async def _revoke_membership_authority(self, user_public_id: str) -> None:
        """Revoke target credentials and the local positive-verification cache."""
        token_manager = get_token_manager()
        await token_manager.revoke_user_sessions(
            user_public_id,
            self.repository,
            immediate=True,
        )
        token_manager.invalidate_user_cache(user_public_id)

    @staticmethod
    def _desk_member_to_profile(row: DeskMemberRow) -> UserProfile:
        """Project a desk-directory row through the existing user response contract."""
        role = UserRole(row["role"])
        return UserProfile(
            public_id=row["user_public_id"],
            timestamp=row["user_timestamp"],
            session_id=row["user_session_id"],
            sequence_id=row["user_sequence_id"],
            username=row["username"],
            email=None,
            role=role,
            is_active=row["is_active"],
            created_at=row["created_at"],
            operator_public_ids=[row["operator_public_id"]],
            primary_operator_public_id=(row["operator_public_id"] if row["is_primary"] else None),
            default_language=None,
        )

    def _verify_password(self, password: str, password_hash: str) -> bool:
        """Verify password against stored bcrypt hash.

        Args:
            password: Plain text password to verify.
            password_hash: Stored bcrypt password hash.

        Returns:
            True if password matches.
        """
        matched: bool = bcrypt.checkpw(password.encode(), password_hash.encode())
        return matched

    def _db_user_to_auth_user(self, db_user: User) -> UserProfile:
        """Convert database User to UserProfile.

        Args:
            db_user: Database user model.

        Returns:
            UserProfile schema instance.
        """
        return UserProfile(
            public_id=db_user.public_id,
            timestamp=db_user.timestamp,
            session_id=db_user.session_id,
            sequence_id=db_user.sequence_id,
            username=db_user.username,
            email=db_user.email,
            role=UserRole(db_user.role),
            is_active=db_user.is_active,
            created_at=db_user.created_at,
            default_language=db_user.default_language,
        )

    async def build_auth_principal(self, user: UserProfile) -> AuthPrincipal:
        """Build a fully-populated ``AuthPrincipal`` from a ``UserProfile``.

        Resolves the multi-tenant fields (``user_public_id``,
        ``operator_public_ids``, ``operator_membership_public_ids``,
        ``primary_operator_public_id``) from the repository. Named permission
        sets carrying
        :data:`Permission.IMPERSONATE_OPERATOR` automatically receive the
        operator set covering every active operator; other users get only
        their explicit memberships from ``user_operator_memberships``.
        ``active_wallet_public_id``
        is intentionally NOT populated here — it is UI state set by the
        client and round-tripped through token claims.

        Args:
            user: The authenticated user profile.

        Returns:
            ``AuthPrincipal`` ready to feed into ``TokenManager.create_tokens``.
        """
        now = datetime.now(UTC)
        memberships = await self.repository.get_user_operator_memberships(
            user_public_id=user.public_id, as_of=now
        )
        if has_effective_permission(
            user.role,
            None,
            None,
            Permission.IMPERSONATE_OPERATOR,
        ):
            operators = await self.repository.list_active_operators(now)
            operator_public_ids = [op["public_id"] for op in operators]
            operator_membership_public_ids: dict[str, str] = {}
        else:
            operator_public_ids = [m["operator_public_id"] for m in memberships]
            operator_membership_public_ids = {
                membership["operator_public_id"]: membership["public_id"]
                for membership in memberships
            }
        delegate_public_id: str | None = None
        delegate_row = await self.repository.get_ai_delegate_by_user_public_id(user.public_id)
        if delegate_row is not None:
            delegate_public_id = delegate_row["public_id"]
        primary_match = next((m for m in memberships if m["is_primary"]), None)
        primary_operator_public_id = (
            primary_match["operator_public_id"] if primary_match is not None else ""
        )
        return AuthPrincipal(
            username=user.username,
            role=user.role,
            email=user.email,
            is_active=user.is_active,
            user_public_id=user.public_id,
            operator_public_ids=operator_public_ids,
            operator_membership_public_ids=operator_membership_public_ids,
            primary_operator_public_id=primary_operator_public_id,
            delegate_public_id=delegate_public_id,
        )

    async def authenticate_user(self, username: str, password: str) -> UserProfile | None:
        """Authenticate user by username and password.

        Records a login event in user_login_events on success.

        Args:
            username: User's username.
            password: User's password.

        Returns:
            UserProfile if authenticated, None otherwise.
        """
        async with self.repository.session() as session:
            stmt = select(User).where(
                User.username == username, User.is_active, *where_active_now(User)
            )
            result = await session.execute(stmt)
            db_user = result.scalar_one_or_none()
            if not db_user:
                return None
            if not self._verify_password(password, db_user.password_hash):
                return None
            now = datetime.now(UTC)
            login_event = UserLoginEvent(
                user_public_id=db_user.public_id,
                logged_at=now,
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(_LOGIN_EVENTS_TOPIC),
            )
            session.add(login_event)
            await session.commit()
            return self._db_user_to_auth_user(db_user)

    async def get_user_by_id(self, user_id: str) -> UserProfile | None:
        """Get active user by ID.

        Args:
            user_id: User's unique identifier (username).

        Returns:
            UserProfile if found and active, None otherwise.
        """
        async with self.repository.session() as session:
            stmt = select(User).where(
                User.username == user_id, User.is_active, *where_active_now(User)
            )
            result = await session.execute(stmt)
            db_user = result.scalar_one_or_none()
            if not db_user:
                return None
            return self._db_user_to_auth_user(db_user)

    async def get_user_with_operators(self, user_id: str) -> UserProfile | None:
        """Get active user enriched with operator membership fields.

        Applies the same resolution rule as ``build_auth_principal``:
        named sets carrying ``IMPERSONATE_OPERATOR`` receive every active
        operator's ``public_id``, while other sets receive only their
        explicit ``user_operator_memberships`` entries. The
        ``primary_operator_public_id`` is taken from the membership row
        marked ``is_primary=TRUE`` when present.

        Used by ``/auth/me`` so the frontend OperatorPicker can render
        the accessible operator set without a second round trip.

        Args:
            user_id: User's unique identifier (username).

        Returns:
            UserProfile with operator fields populated, or None.
        """
        profile = await self.get_user_by_id(user_id)
        if profile is None:
            return None
        now = datetime.now(UTC)
        memberships = await self.repository.get_user_operator_memberships(
            user_public_id=profile.public_id, as_of=now
        )
        if has_effective_permission(
            profile.role,
            None,
            None,
            Permission.IMPERSONATE_OPERATOR,
        ):
            operators = await self.repository.list_active_operators(now)
            operator_public_ids = [op["public_id"] for op in operators]
        else:
            operator_public_ids = [m["operator_public_id"] for m in memberships]
        primary_match = next((m for m in memberships if m["is_primary"]), None)
        primary_operator_public_id = (
            primary_match["operator_public_id"] if primary_match is not None else None
        )
        return profile.model_copy(
            update={
                "operator_public_ids": operator_public_ids,
                "primary_operator_public_id": primary_operator_public_id,
            }
        )

    async def get_user_by_username(self, username: str) -> UserProfile | None:
        """Get active user by username.

        Args:
            username: User's username.

        Returns:
            UserProfile if found and active, None otherwise.
        """
        async with self.repository.session() as session:
            stmt = select(User).where(
                User.username == username, User.is_active, *where_active_now(User)
            )
            result = await session.execute(stmt)
            db_user = result.scalar_one_or_none()
            if not db_user:
                return None
            return self._db_user_to_auth_user(db_user)

    async def get_all_users(
        self,
        include_inactive: bool = False,
        as_of: datetime | None = None,
    ) -> list[UserDirectoryProfile]:
        """Get all users.

        Args:
            include_inactive: If True, includes inactive users.
            as_of: Optional point-in-time query (UTC). Defaults to now.

        Returns:
            Directory profiles with account permissions and reviewer registration status.
        """
        processing_date = as_of or datetime.now(UTC)
        async with self.repository.session() as session:
            registration = (
                select(1)
                .select_from(AiDelegate)
                .where(
                    AiDelegate.user_public_id == User.public_id,
                    AiDelegate.created_at <= processing_date,
                    User.is_active,
                )
                .exists()
            )
            base = select(User, registration).where(*where_active(User, processing_date))
            stmt = base if include_inactive else base.where(User.is_active)
            result = await session.execute(stmt)
            return [
                UserDirectoryProfile(
                    public_id=db_user.public_id,
                    timestamp=db_user.timestamp,
                    session_id=db_user.session_id,
                    sequence_id=db_user.sequence_id,
                    username=db_user.username,
                    email=db_user.email,
                    role=UserRole(db_user.role),
                    is_active=db_user.is_active,
                    created_at=db_user.created_at,
                    default_language=db_user.default_language,
                    effective_permissions=sorted(get_effective_permissions(UserRole(db_user.role))),
                    has_active_delegate_registration=has_registration,
                )
                for db_user, has_registration in result.all()
            ]

    async def create_user(
        self,
        username: str,
        password: str,
        email: str | None = None,
        role: UserRole = UserRole.VIEWER,
        is_active: bool = True,
    ) -> UserProfile:
        """Create a new user.

        Args:
            username: Unique username.
            password: Plain text password.
            email: Optional email address.
            role: User role (default VIEWER).
            is_active: Whether account is active.

        Returns:
            Created UserProfile.

        Raises:
            ValueError: If username already exists.
        """
        password_hash = self.hash_password(password)
        now = datetime.now(UTC)

        def _decide_create(existing: User | None) -> Mapping[str, object]:
            if existing is not None:
                raise ValueError(f"User with username '{username}' already exists")
            return {
                "username": username,
                "email": email,
                "password_hash": password_hash,
                "role": role.value,
                "is_active": is_active,
                "created_at": now,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }

        async with self.repository.session() as session:
            await begin_scd2_write(session)
            outcome = await upsert_scd2(
                session,
                Scd2UpsertSpec(
                    model=User,
                    match_filters=[User.username == username],
                    bus_time=now,
                    decide=_decide_create,
                    active_only=True,
                ),
            )
            db_user = cast(User, outcome.row)
            await session.commit()
            await session.refresh(db_user)
            return self._db_user_to_auth_user(db_user)

    async def update_user(
        self,
        user_id: str,
        email: str | None = None,
        role: UserRole | None = None,
        is_active: bool | None = None,
    ) -> UserProfile | None:
        """Update user attributes via SCD Type 2 close+insert.

        Only provided (non-None) attributes are changed.
        The old row is closed and a new row is inserted carrying
        the same public_id and username.

        Args:
            user_id: User's username.
            email: New email address.
            role: New role.
            is_active: New active status.

        Returns:
            Updated UserProfile or None if not found.

        Raises:
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        try:
            return await self._update_user_once(user_id, email, role, is_active)
        except UserAuthorityConflictError:
            return await self._update_user_once(user_id, email, role, is_active)

    async def _update_user_once(
        self,
        user_id: str,
        email: str | None,
        role: UserRole | None,
        is_active: bool | None,
    ) -> UserProfile | None:
        """Apply an admin update in a fresh transaction.

        Args:
            user_id: Target username.
            email: Replacement email, if supplied.
            role: Replacement role, if supplied.
            is_active: Replacement active status, if supplied.

        Returns:
            The updated user, or None if the username is absent.

        Raises:
            UserAuthorityConflictError: If the user or an OAuth owner version changed.
        """
        async with self.repository.session() as session:
            target = User.username == user_id
            if is_active is False:
                await self._prepare_oauth_authority_reduction(session, target)
            else:
                await self._begin_user_write(session)
            db_user = await self._lock_current_user(session, target)
            if db_user is None:
                return None
            now = datetime.now(UTC)
            new_values: dict[str, object] = {
                "username": db_user.username,
                "email": email if email is not None else db_user.email,
                "password_hash": db_user.password_hash,
                "role": role.value if role is not None else db_user.role,
                "is_active": is_active if is_active is not None else db_user.is_active,
                "default_language": db_user.default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            new_row = await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            if is_active is False:
                await self._revoke_oauth_authority(session, db_user.public_id, now)
            await session.commit()
            await session.refresh(new_row)
            return self._db_user_to_auth_user(new_row)

    async def update_self_preferences(
        self,
        user_id: str,
        default_language: str | None,
    ) -> UserProfile | None:
        """Update the caller's self-service preferences via SCD2 close+insert.

        Writes a new current ``users`` row with the caller's
        ``default_language`` preference while preserving the other
        profile fields. The admin-facing :meth:`update_user` is
        intentionally separate so ``MANAGE_USERS`` permission stays
        narrowly scoped.

        Args:
            user_id: Caller's username (from auth principal).
            default_language: New ``default_language`` value. Passing
                ``None`` clears the preference (alert pipeline reverts
                to English emission for that user).

        Returns:
            Updated UserProfile or ``None`` if the user was not found.

        Raises:
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        try:
            return await self._update_self_preferences_once(user_id, default_language)
        except UserAuthorityConflictError:
            return await self._update_self_preferences_once(user_id, default_language)

    async def _update_self_preferences_once(
        self, user_id: str, default_language: str | None
    ) -> UserProfile | None:
        """Write the preference using the current locked user version.

        Args:
            user_id: Caller's username.
            default_language: Preferred language, or None to clear it.

        Returns:
            The updated user, or None if the username is absent.

        Raises:
            UserAuthorityConflictError: If the current user version changed.
        """
        async with self.repository.session() as session:
            await self._begin_user_write(session)
            target = User.username == user_id
            db_user = await self._lock_current_user(session, target)
            if db_user is None:
                return None
            now = datetime.now(UTC)
            new_values: dict[str, object | None] = {
                "username": db_user.username,
                "email": db_user.email,
                "password_hash": db_user.password_hash,
                "role": db_user.role,
                "is_active": db_user.is_active,
                "default_language": default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            new_row = await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            await session.commit()
            await session.refresh(new_row)
            return self._db_user_to_auth_user(new_row)

    async def deactivate_user(self, user_public_id: str, reason: str | None) -> bool:
        """Deactivate a user as the SOLE publisher of `admin.user_deactivated`.

        Implements the canonical kill-switch flow:
        1. SCD2 close+insert on the active `users` row with an inactive state,
           retiring OAuth grants and their refresh rows in the same transaction.
        2. `TokenManager.revoke_user_sessions(...)` — direct in-process call
           that revokes every active token row in the `user_active_tokens`
           inventory and seeds the local fast-path blacklist. The token
           method commits its own transaction (`Repository.revoke_user_active_tokens`
           opens its own session) and deliberately does NOT publish a bus
           event so the single-publisher rule is preserved. On SQLite this
           separate write runs after preflight and before the user transaction,
           which revokes any tokens issued before it acquired the writer lock.
        3. Commit the user SCD2 mutation. Token revocation has already
           landed; if this commit fails the user row stays active but
           tokens remain revoked — the safer failure mode (kill switch
           wins over availability).
        4. Publish `admin.user_deactivated` AFTER the commit so
           subscribers always see the committed state. Cross-instance
           `TokenManager` LRU eviction is driven exclusively by this
           bus event.

        Args:
            user_public_id: UUID7 of the user row to deactivate.
            reason: Optional admin-supplied rationale, forwarded
                verbatim to the bus payload for audit.

        Returns:
            ``True`` when the user was found and deactivated, ``False``
            when no active row matches ``user_public_id``.

        Raises:
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        sqlite = self.repository.dialect_name == "sqlite"
        if sqlite and not await self._sqlite_revoke_legacy_sessions(user_public_id):
            return False
        try:
            committed = await self._deactivate_user_once(user_public_id, sqlite)
        except UserAuthorityConflictError:
            committed = await self._deactivate_user_once(user_public_id, sqlite)
        if committed is None:
            return False
        now, late_jtis = committed
        for jti in late_jtis:
            get_token_manager().blacklist_token_immediately(jti)
        await self._publish_user_deactivated(
            user_public_id=user_public_id,
            reason=reason,
            deactivated_at=now,
        )
        return True

    async def _deactivate_user_once(
        self, user_public_id: str, sqlite: bool
    ) -> tuple[datetime, list[str]] | None:
        """Deactivate an active user and retire credentials in one attempt.

        Args:
            user_public_id: Public identity of the target user.
            sqlite: Whether legacy session revocation already ran outside this transaction.

        Returns:
            The committed deactivation time and late JTIs, or None if no active user matches.

        Raises:
            UserAuthorityConflictError: If the user or an OAuth owner version changed.
        """
        late_jtis: list[str] = []
        async with self.repository.session() as session:
            target = User.public_id == user_public_id
            await self._prepare_oauth_authority_reduction(session, target)
            db_user = await self._lock_current_user(session, target, (User.is_active,))
            if db_user is None:
                return None
            now = datetime.now(UTC)
            new_values: dict[str, object | None] = {
                "username": db_user.username,
                "email": db_user.email,
                "password_hash": db_user.password_hash,
                "role": db_user.role,
                "is_active": False,
                "default_language": db_user.default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            await self._revoke_oauth_authority(session, user_public_id, now)
            if sqlite:
                late_jtis = list(
                    await session.scalars(
                        update(UserActiveToken)
                        .where(
                            UserActiveToken.user_public_id == user_public_id,
                            UserActiveToken.revoked_at.is_(None),
                        )
                        .values(revoked_at=now)
                        .returning(UserActiveToken.jti)
                    )
                )
            else:
                await get_token_manager().revoke_user_sessions(user_public_id, self.repository)
            await session.commit()
        return now, late_jtis

    async def _lock_current_user(
        self,
        session: AsyncSession,
        target_predicate: ColumnElement[bool],
        extra_predicates: tuple[SQLColumnExpression[bool], ...] = (),
    ) -> User | None:
        """Lock and refresh the version used to copy fields into its successor.

        PostgreSQL can recheck a row closed by a concurrent transaction without seeing
        its successor in the same statement. A new snapshot distinguishes replacement
        from absence.

        Args:
            session: Transaction in which to hold the user row lock.
            target_predicate: Predicate identifying the target user.
            extra_predicates: Additional conditions for a qualifying user.

        Returns:
            The locked current user, or None if no qualifying version is visible.

        Raises:
            UserAuthorityConflictError: If a qualifying version is visible after the lock miss.
        """
        stmt = (
            select(User)
            .where(target_predicate, *extra_predicates, *where_active_now(User))
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        result = await session.execute(stmt)
        db_user = result.scalar_one_or_none()
        if db_user is not None and db_user.known_to > datetime.now(UTC):
            return db_user
        visible_id = await session.scalar(
            select(User.id).where(target_predicate, *extra_predicates, *where_active_now(User))
        )
        if visible_id is not None:
            raise UserAuthorityConflictError("User version changed. Retry the request.")
        return None

    @staticmethod
    async def _close_and_insert_user(
        session: AsyncSession,
        target: ColumnElement[bool],
        new_values: dict[str, object | None],
        bus_time: datetime,
    ) -> User:
        """Close the current user version and insert its successor.

        Maps :class:`TemporalVersionConflictError` from ``close_and_insert``
        to :class:`UserAuthorityConflictError` so public writers retry once
        and repeat conflicts surface as HTTP 409.

        Args:
            session: Active transaction holding the user row lock.
            target: Predicate identifying the target user row.
            new_values: Column values for the replacement ``User`` version.
            bus_time: Processing timestamp used for close and insert.

        Returns:
            The newly inserted ``User`` version.

        Raises:
            UserAuthorityConflictError: If the matching user version was
                already closed before ``close_and_insert`` ran.
        """
        try:
            assert_scd2_write_reserved(session)
            new_row = await close_and_insert_existing(
                session=session,
                model=User,
                match_filters=[target],
                new_values=new_values,
                bus_time=bus_time,
            )
        except TemporalVersionConflictError as error:
            raise UserAuthorityConflictError("User version changed. Retry the request.") from error
        return cast(User, new_row)

    async def _sqlite_revoke_legacy_sessions(self, user_public_id: str) -> bool:
        """Run the legacy credential barrier outside SQLite's user write transaction."""
        async with self.repository.session() as session:
            user_id = await session.scalar(
                select(User.id).where(
                    User.public_id == user_public_id, User.is_active, *where_active_now(User)
                )
            )
        if user_id is None:
            return False
        await get_token_manager().revoke_user_sessions(user_public_id, self.repository)
        return True

    async def _begin_user_write(self, session: AsyncSession) -> None:
        """Start an immediate SQLite write or pin PostgreSQL to READ COMMITTED.

        SQLite keeps legacy transaction control here and ignores ``FOR UPDATE``,
        so plain reads do not open a transaction or block concurrent writers.
        Emitting ``BEGIN IMMEDIATE`` first serializes user SCD2 writers and
        records the session reservation flag. On PostgreSQL, pinning
        ``READ COMMITTED`` prevents ``REPEATABLE READ`` or ``SERIALIZABLE``
        role/database defaults from failing with SQLSTATE 40001 instead of
        letting ``_lock_current_user`` detect and retry races.

        Args:
            session: Open database session for the write attempt.
        """
        dialect = self.repository.dialect_name
        if dialect == "sqlite":
            if isinstance(session, AsyncSession):
                await begin_scd2_write(session)
                return
            await session.execute(text("BEGIN IMMEDIATE"))
        elif dialect == "postgresql":
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
            await begin_scd2_write(session)

    async def _prepare_oauth_authority_reduction(
        self, session: AsyncSession, target: ColumnElement[bool]
    ) -> None:
        """Pin transaction isolation/lock start and follow owner-before-delegate lock order.

        Args:
            session: Open transaction for the authority-reducing write.
            target: Predicate identifying the target user row.

        Raises:
            UserAuthorityConflictError: If an active grant owner version changed.
        """
        await self._begin_user_write(session)
        if self.repository.dialect_name == "postgresql":
            delegate_id = (
                select(User.public_id)
                .where(target, *where_active_now(User))
                .correlate(None)
                .scalar_subquery()
            )
            owner_ids = frozenset(
                await session.scalars(
                    select(OAuthGrant.owner_user_public_id).where(
                        OAuthGrant.delegate_user_public_id == delegate_id,
                        OAuthGrant.revoked_at.is_(None),
                    )
                )
            )
            if not owner_ids:
                return
            result = await session.scalars(
                select(User)
                .where(User.public_id.in_(owner_ids), *where_active_now(User))
                .order_by(User.public_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            now = datetime.now(UTC)
            locked_owner_ids = {row.public_id for row in result if row.known_to > now}
            if locked_owner_ids != owner_ids:
                raise UserAuthorityConflictError("OAuth grant owner changed. Retry the request.")

    @staticmethod
    async def _revoke_oauth_authority(
        session: AsyncSession,
        user_public_id: str,
        revoked_at: datetime,
    ) -> None:
        """Revoke every OAuth grant and refresh token bound to the inactive user.

        Args:
            session: User-deactivation transaction.
            user_public_id: Deactivated OAuth owner or delegate identity.
            revoked_at: UTC deactivation boundary.
        """
        await revoke_oauth_grants_in_tx(
            session,
            revoked_at,
            or_(
                OAuthGrant.owner_user_public_id == user_public_id,
                OAuthGrant.delegate_user_public_id == user_public_id,
            ),
        )

    async def _publish_user_deactivated(
        self,
        *,
        user_public_id: str,
        reason: str | None,
        deactivated_at: datetime,
    ) -> None:
        """Emit `admin.user_deactivated` after the deactivation commit.

        Best-effort fast path: a missing publisher or send failure
        logs instead of raising because the committed
        inactive SCD2-active ``users`` row is the durable deactivation
        registry. Every lifespan-wired auth listener also polls that
        registry, so a broker hiccup delays cross-instance fanout by
        the fallback scan interval instead of rolling back the kill
        switch.
        """
        if self._msg_publisher is None:
            logger.warning(
                "admin.user_deactivated NOT broadcast for user_public_id={}: "
                "UserService publisher unavailable; DB fallback scanners will converge",
                user_public_id,
            )
            return
        topic = admin_topic(_USER_DEACTIVATED_TOPIC)
        payload = UserDeactivatedData(
            public_id=str(uuid7()),
            timestamp=deactivated_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            user_public_id=user_public_id,
            deactivated_at=deactivated_at,
            reason=reason,
        )
        try:
            await self._msg_publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(
                "Failed to broadcast admin.user_deactivated for user_public_id={}; "
                "DB fallback scanners will converge: {}",
                user_public_id,
                exc,
            )

    async def _publish_membership_revoked(
        self,
        *,
        result: DeskMembershipDetachResult,
        revoked_by_user_public_id: str | None,
    ) -> None:
        """Emit ``admin.membership_revoked`` after the detach commit."""
        if self._msg_publisher is None:
            logger.warning(
                "admin.membership_revoked NOT broadcast for user_public_id={} "
                "operator_public_id={}: UserService publisher unavailable; "
                "DB fallback checks will converge",
                result.user_public_id,
                result.operator_public_id,
            )
            return
        topic = admin_topic(_MEMBERSHIP_REVOKED_TOPIC)
        payload = MembershipRevokedData(
            public_id=str(uuid7()),
            timestamp=result.detached_at,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence(topic),
            membership_public_id=result.membership_public_id,
            user_public_id=result.user_public_id,
            username=result.username,
            operator_public_id=result.operator_public_id,
            detached_at=result.detached_at,
            revoked_by_user_public_id=revoked_by_user_public_id,
            promoted_operator_public_id=result.promoted_operator_public_id,
            reason="desk_membership_revoked",
        )
        try:
            await self._msg_publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(
                "Failed to broadcast admin.membership_revoked for user_public_id={} "
                "operator_public_id={}; DB fallback checks will converge: {}",
                result.user_public_id,
                result.operator_public_id,
                exc,
            )

    async def delete_user(self, user_id: str) -> bool:
        """Soft-delete user via SCD Type 2 close+insert with inactive state.

        Args:
            user_id: User's username.

        Returns:
            True if deleted, False if not found.

        Raises:
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        return await self.update_user(user_id, is_active=False) is not None

    async def change_password(self, user_id: str, old_password: str, new_password: str) -> bool:
        """Change user's password via SCD Type 2 close+insert.

        Verifies old password before creating new version.

        Args:
            user_id: User's username.
            old_password: Current password for verification.
            new_password: New password to set.

        Returns:
            True if changed, False if user not found or wrong password.

        Raises:
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        try:
            return await self._change_password_once(user_id, old_password, new_password)
        except UserAuthorityConflictError:
            return await self._change_password_once(user_id, old_password, new_password)

    async def _change_password_once(
        self, user_id: str, old_password: str, new_password: str
    ) -> bool:
        """Verify outside the write lock, then replace the password on the locked version.

        Args:
            user_id: Target username.
            old_password: Current password for verification.
            new_password: New password to set.

        Returns:
            Whether the password was changed.

        Raises:
            UserAuthorityConflictError: If the current user version changed.
        """
        target = User.username == user_id
        async with self.repository.session() as session:
            read_hash = await session.scalar(
                select(User.password_hash).where(
                    target,
                    User.is_active,
                    *where_active_now(User),
                )
            )
        if read_hash is None:
            return False
        if not self._verify_password(old_password, read_hash):
            return False
        new_hash = self.hash_password(new_password)
        async with self.repository.session() as session:
            await self._begin_user_write(session)
            db_user = await self._lock_current_user(session, target, (User.is_active,))
            if db_user is None:
                return False
            if db_user.password_hash != read_hash:
                raise UserAuthorityConflictError("User version changed. Retry the request.")
            now = datetime.now(UTC)
            new_values: dict[str, object | None] = {
                "username": db_user.username,
                "email": db_user.email,
                "password_hash": new_hash,
                "role": db_user.role,
                "is_active": db_user.is_active,
                "default_language": db_user.default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            await session.commit()
            return True

    async def admin_reset_password(self, user_id: str, new_password: str) -> None:
        """Reset user password via admin action (close+insert).

        Args:
            user_id: Username of the target user.
            new_password: New plain-text password.

        Raises:
            ValueError: If user not found.
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        try:
            await self._admin_reset_password_once(user_id, new_password)
        except UserAuthorityConflictError:
            await self._admin_reset_password_once(user_id, new_password)

    async def _admin_reset_password_once(self, user_id: str, new_password: str) -> None:
        """Apply an admin password reset using the current locked user version.

        Args:
            user_id: Target username.
            new_password: New plain-text password.

        Raises:
            ValueError: If the username is absent.
            UserAuthorityConflictError: If the current user version changed.
        """
        password_hash = self.hash_password(new_password)
        async with self.repository.session() as session:
            await self._begin_user_write(session)
            target = User.username == user_id
            db_user = await self._lock_current_user(session, target)
            if db_user is None:
                raise ValueError(f"User '{user_id}' not found")
            now = datetime.now(UTC)
            new_values: dict[str, object | None] = {
                "username": db_user.username,
                "email": db_user.email,
                "password_hash": password_hash,
                "role": db_user.role,
                "is_active": db_user.is_active,
                "default_language": db_user.default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            await session.commit()

    async def reset_password_by_username(self, username: str, new_password: str) -> None:
        """Reset user password by username (for CLI).

        Args:
            username: Username of the target user.
            new_password: New plain-text password.

        Raises:
            ValueError: If user not found.
            UserAuthorityConflictError: If concurrent replacement prevents both attempts.
        """
        try:
            await self._reset_password_by_username_once(username, new_password)
        except UserAuthorityConflictError:
            await self._reset_password_by_username_once(username, new_password)

    async def _reset_password_by_username_once(self, username: str, new_password: str) -> None:
        """Apply a CLI password reset using the current locked user version.

        Args:
            username: Target username.
            new_password: New plain-text password.

        Raises:
            ValueError: If the username is absent.
            UserAuthorityConflictError: If the current user version changed.
        """
        password_hash = self.hash_password(new_password)
        async with self.repository.session() as session:
            await self._begin_user_write(session)
            target = User.username == username
            db_user = await self._lock_current_user(session, target)
            if db_user is None:
                raise ValueError(f"User '{username}' not found")
            now = datetime.now(UTC)
            new_values: dict[str, object | None] = {
                "username": db_user.username,
                "email": db_user.email,
                "password_hash": password_hash,
                "role": db_user.role,
                "is_active": db_user.is_active,
                "default_language": db_user.default_language,
                "created_at": db_user.created_at,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence(_USERS_TOPIC),
            }
            await self._close_and_insert_user(
                session=session,
                target=target,
                new_values=new_values,
                bus_time=now,
            )
            await session.commit()

    async def list_login_events(
        self,
        user_public_id: str,
        at: datetime | None = None,
    ) -> list[UserLoginEvent]:
        """List active login events for a user at a point in time.

        Args:
            user_public_id: User's public UUID.
            at: Point-in-time for temporal query. Defaults to now.

        Returns:
            List of active login events ordered by logged_at descending.
        """
        t = at or datetime.now(UTC)
        async with self.repository.session() as session:
            result = await session.execute(
                select(UserLoginEvent)
                .where(
                    UserLoginEvent.user_public_id == user_public_id,
                    *where_active(UserLoginEvent, t),
                )
                .order_by(UserLoginEvent.logged_at.desc())
            )
            return list(result.scalars().all())

    async def close_login_event(self, public_id: str, bus_time: datetime | None = None) -> bool:
        """Close a login event (soft delete).

        Sets known_to on the active login event, hiding it from current
        queries while preserving it for historical audit via as_of.

        Args:
            public_id: Public UUID of the login event to close.
            bus_time: Processing time for the close. Defaults to now.

        Returns:
            True if event was found and closed, False if not found.
        """
        t = bus_time or datetime.now(UTC)
        async with self.repository.session() as session:
            existing = (
                (
                    await session.execute(
                        select(UserLoginEvent).where(
                            UserLoginEvent.public_id == public_id,
                            *where_active(UserLoginEvent, t),
                        )
                    )
                )
                .scalars()
                .first()
            )
            if not existing:
                return False
            await session.execute(
                update(UserLoginEvent).where(UserLoginEvent.id == existing.id).values(known_to=t)
            )
            await session.commit()
            return True

    @classmethod
    def get_instance(cls) -> UserService:
        """Get singleton instance.

        Returns:
            UserService singleton.
        """
        if cls._instance is None:
            cls._instance = UserService()
        return cls._instance

    @classmethod
    def clear_instance(cls) -> None:
        """Clear singleton for testing."""
        cls._instance = None


def get_user_service() -> UserService:
    """Get UserService singleton.

    Returns:
        UserService instance.
    """
    return UserService.get_instance()
